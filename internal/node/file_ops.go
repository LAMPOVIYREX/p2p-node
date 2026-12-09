package node

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
)

const (
	fileBlockKind = "file-block"
	fileBlockSize = 24 * 1024
	maxFileSize   = 8 * 1024 * 1024
	fileTimeout   = 2 * time.Minute
)

type fileMetadata struct {
	ID     uuid.UUID         `json:"id"`
	Name   string            `json:"name"`
	Size   int               `json:"size"`
	SHA256 [sha256.Size]byte `json:"sha256"`
	Blocks int               `json:"blocks"`
}

type fileBlock struct {
	fileMetadata
	Index int    `json:"index"`
	Data  []byte `json:"data"`
}

func fileBlocks(size int) int {
	return blocksForSize(size, fileBlockSize)
}

func blocksForSize(size, blockSize int) int {
	return max(1, (size+blockSize-1)/blockSize)
}

func validFileName(name string) bool {
	return name != "" && name != "." && name != ".." && len(name) <= 180 &&
		!strings.ContainsAny(name, "/\\\x00\n\r")
}

func (n *Node) SendFile(dest routing.NodeID, path string) (string, int, error) {
	name := filepath.Base(path)
	if !validFileName(name) {
		return "", 0, errors.New("invalid file name")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	if !info.Mode().IsRegular() || info.Size() > int64(n.cfg.MaxFileBytes) {
		return "", 0, errors.New("expected a regular file within configured limit")
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(n.cfg.MaxFileBytes)+1))
	if err != nil {
		return "", 0, err
	}
	if len(data) > n.cfg.MaxFileBytes {
		return "", 0, errors.New("file exceeds configured limit")
	}
	meta := fileMetadata{ID: uuid.New(), Name: name, Size: len(data),
		SHA256: sha256.Sum256(data), Blocks: blocksForSize(len(data), n.cfg.FileBlockBytes)}
	for i := range meta.Blocks {
		offset := i * n.cfg.FileBlockBytes
		block := fileBlock{fileMetadata: meta, Index: i, Data: data[offset:min(offset+n.cfg.FileBlockBytes, len(data))]}
		payload, err := json.Marshal(block)
		if err != nil {
			return "", 0, err
		}
		if _, err := n.sendApplication(dest, fileBlockKind, payload); err != nil {
			return "", 0, fmt.Errorf("block %d of %d: %w", i+1, meta.Blocks, err)
		}
	}
	return meta.ID.String(), len(data), nil
}

type fileKey struct {
	source routing.NodeID
	id     uuid.UUID
}

type incomingFile struct {
	meta     fileMetadata
	data     []byte
	digests  [][sha256.Size]byte
	deadline time.Time
}

type fileReceiver struct {
	config *Config
	mu     sync.Mutex
	active map[fileKey]*incomingFile
}

func (r *fileReceiver) expire(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.expireLocked(now)
}

func (r *fileReceiver) expireLocked(now time.Time) {
	for key, file := range r.active {
		if !now.Before(file.deadline) {
			delete(r.active, key)
		}
	}
}

func (r *fileReceiver) receive(stateDir string, source routing.NodeID, payload []byte) error {
	blockSize, fileLimit, timeout := fileBlockSize, maxFileSize, fileTimeout
	if r.config != nil {
		blockSize, fileLimit = r.config.FileBlockBytes, r.config.MaxFileBytes
		timeout = time.Duration(r.config.FileTimeoutMs) * time.Millisecond
	}
	var block fileBlock
	if err := json.Unmarshal(payload, &block); err != nil {
		return err
	}
	if block.ID == uuid.Nil || !validFileName(block.Name) || block.Size < 0 || block.Size > fileLimit ||
		block.Blocks != blocksForSize(block.Size, blockSize) || block.Index < 0 || block.Index >= block.Blocks {
		return errors.New("invalid file metadata")
	}
	expected := min(blockSize, block.Size-block.Index*blockSize)
	if len(block.Data) != expected {
		return errors.New("invalid block length")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	r.expireLocked(now)
	if r.active == nil {
		r.active = make(map[fileKey]*incomingFile)
	}
	key := fileKey{source: source, id: block.ID}
	file := r.active[key]
	if file == nil {
		if block.Index != 0 || len(r.active) >= 32 {
			return errors.New("file transfer cannot be started")
		}
		file = &incomingFile{meta: block.fileMetadata, deadline: now.Add(timeout)}
		r.active[key] = file
	}
	if file.meta != block.fileMetadata {
		return errors.New("inconsistent file metadata")
	}
	digest := sha256.Sum256(block.Data)
	if block.Index < len(file.digests) {
		if file.digests[block.Index] == digest {
			return nil
		}
		return errors.New("duplicate block differs")
	}
	if block.Index != len(file.digests) {
		return errors.New("out-of-order block")
	}
	file.data = append(file.data, block.Data...)
	if block.Index == block.Blocks-1 {
		sum := sha256.Sum256(file.data)
		if !bytes.Equal(sum[:], block.SHA256[:]) {
			delete(r.active, key)
			return errors.New("file SHA-256 mismatch")
		}
		if err := saveReceivedFile(stateDir, block.fileMetadata, file.data); err != nil {
			file.data = file.data[:len(file.data)-len(block.Data)]
			return err
		}
		file.data = nil
	}
	file.digests = append(file.digests, digest)
	file.deadline = now.Add(timeout)
	return nil
}

func saveReceivedFile(stateDir string, meta fileMetadata, data []byte) error {
	dir := filepath.Join(stateDir, "received")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".incoming-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(data)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	return os.Link(f.Name(), filepath.Join(dir, meta.ID.String()+"-"+meta.Name))
}
