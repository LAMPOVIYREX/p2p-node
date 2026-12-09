package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/dht"
	"github.com/LAMPOVIYREX/p2p-node/internal/node"
)

type experimentRequest struct {
	Operation string `json:"operation"`
	Target    string `json:"target"`
	Alias     string `json:"alias"`
	TunnelID  string `json:"tunnel_id"`
	Message   string `json:"message"`
	Path      string `json:"path"`
}

func runExperiment(n *node.Node) error {
	if err := n.Start(); err != nil {
		return err
	}
	defer n.Stop()
	if err := n.BootstrapPeers(); err != nil {
		return err
	}
	decoder, encoder := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	if err := encoder.Encode(n.DumpTable()); err != nil {
		return err
	}
	for {
		var req experimentRequest
		if err := decoder.Decode(&req); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		result, err := executeExperiment(n, req)
		if err != nil {
			result = map[string]string{"error": err.Error()}
		}
		if err := encoder.Encode(result); err != nil {
			return err
		}
	}
}

func executeExperiment(n *node.Node, req experimentRequest) (any, error) {
	switch req.Operation {
	case "table":
		return n.DumpTable(), nil
	case "lookup", "build", "send", "routes", "file":
		target, err := parseHexNodeID(req.Target)
		if err != nil {
			return nil, err
		}
		start := time.Now()
		switch req.Operation {
		case "lookup":
			return measureLookup(n, target), nil
		case "build":
			tun, err := n.BuildTunnel(target)
			if err != nil {
				return nil, err
			}
			return map[string]any{"tunnel_id": tun.ID, "duration_ns": time.Since(start).Nanoseconds()}, nil
		case "file":
			id, size, err := n.SendFile(target, req.Path)
			if err != nil {
				return nil, err
			}
			return map[string]any{"file_id": id, "bytes": size, "duration_ns": time.Since(start).Nanoseconds()}, nil
		case "routes":
			routes := make(map[string][]string)
			for _, id := range n.TunnelManager().ActiveTunnelsForDest(n.Identity().NodeID, target) {
				if tun, ok := n.TunnelManager().Get(id); ok {
					for _, relay := range tun.Relayers {
						routes[id] = append(routes[id], fmt.Sprintf("%x", relay))
					}
				}
			}
			return routes, nil
		case "send":
			id, err := n.SendApplicationMessage(target, []byte(req.Message))
			if err != nil {
				return nil, err
			}
			delivery, _ := n.MessageHistory().Get(id)
			return map[string]any{"message_id": id, "tunnel_id": delivery.TunnelID, "duration_ns": time.Since(start).Nanoseconds()}, nil
		}
	case "send-on":
		start := time.Now()
		err := n.SendViaTunnel(req.TunnelID, []byte(req.Message))
		return map[string]any{"delivered": err == nil, "duration_ns": time.Since(start).Nanoseconds()}, nil
	case "profiles":
		return n.RelayerProfiles(), nil
	case "incoming":
		return n.MessageHistory().Incoming(), nil
	case "put":
		rec := dht.NewNodeRecord(n.Identity(), []string{n.SelfContact().Addr()}, 1, n.RecordTTL(), req.Alias)
		rec.E2EPubKey = n.E2EPublicKey()
		if err := rec.Sign(n.Identity().Private); err != nil {
			return nil, err
		}
		if err := n.PutRecord(rec); err != nil {
			return nil, err
		}
		return rec.ToWire(), nil
	case "get":
		key := sha256.Sum256([]byte("alias:" + dht.NormalizeAlias(req.Alias)))
		rec, err := n.GetRecord(key)
		if err != nil {
			return nil, err
		}
		return rec.ToWire(), nil
	}
	return nil, fmt.Errorf("unknown experiment operation %q", req.Operation)
}
