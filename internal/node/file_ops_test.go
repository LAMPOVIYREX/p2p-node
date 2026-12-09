package node

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"

	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
)

func TestFileReceiver(t *testing.T) {
	dir := t.TempDir()
	var receiver fileReceiver
	data := bytes.Repeat([]byte{0x42}, fileBlockSize+17)
	meta := fileMetadata{ID: uuid.New(), Name: "probe.bin", Size: len(data),
		SHA256: sha256.Sum256(data), Blocks: 2}
	deliver := func(meta fileMetadata, index int, content []byte) error {
		t.Helper()
		payload, err := json.Marshal(fileBlock{fileMetadata: meta, Index: index, Data: content})
		if err != nil {
			t.Fatal(err)
		}
		return receiver.receive(dir, routing.NodeID{}, payload)
	}
	badName := meta
	badName.Name = "../probe.bin"
	if err := deliver(badName, 0, data[:fileBlockSize]); err == nil {
		t.Fatal("unsafe name accepted")
	}
	if err := deliver(meta, 1, data[fileBlockSize:]); err == nil {
		t.Fatal("out-of-order file block accepted")
	}
	if err := deliver(meta, 0, data[:fileBlockSize]); err != nil {
		t.Fatal(err)
	}
	corrupt := make([]byte, 17)
	if err := deliver(meta, 1, corrupt); err == nil {
		t.Fatal("corrupted file accepted")
	}
	path := filepath.Join(dir, "received", meta.ID.String()+"-"+meta.Name)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("corrupted file was written: %v", err)
	}

	for range 2 {
		if err := deliver(meta, 0, data[:fileBlockSize]); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := deliver(meta, 1, data[fileBlockSize:]); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("received file differs: %v", err)
	}
}
