package node

import (
	"bytes"
	"testing"

	"github.com/LAMPOVIYREX/p2p-node/internal/crypto"
	"github.com/LAMPOVIYREX/p2p-node/internal/protocol"
)

func TestTunnelCiphertextAuthenticatesDeliveryMetadata(t *testing.T) {
	sourcePublic, sourcePrivate, err := crypto.GenerateX25519Keypair()
	if err != nil {
		t.Fatal(err)
	}
	destPublic, destPrivate, err := crypto.GenerateX25519Keypair()
	if err != nil {
		t.Fatal(err)
	}
	message := protocol.TunnelData{TunnelID: "route", MessageID: "message", Kind: "text", Seq: 42, TTL: 8}
	plain := []byte("authenticated payload")
	sealed, err := encryptTunnelPayloadE2E(sourcePrivate, destPublic, plain, tunnelDataAAD(message))
	if err != nil {
		t.Fatal(err)
	}

	for name, tamper := range map[string]func(*protocol.TunnelData){
		"route":    func(m *protocol.TunnelData) { m.TunnelID += "-other" },
		"identity": func(m *protocol.TunnelData) { m.MessageID += "-other" },
		"sequence": func(m *protocol.TunnelData) { m.Seq++ },
		"kind":     func(m *protocol.TunnelData) { m.Kind = "file-block" },
	} {
		t.Run(name, func(t *testing.T) {
			sample := message
			tamper(&sample)
			if _, err := decryptTunnelPayloadE2E(destPrivate, sourcePublic, sealed, tunnelDataAAD(sample)); err == nil {
				t.Fatal("modified metadata authenticated")
			}
		})
	}
	message.TTL--
	got, err := decryptTunnelPayloadE2E(destPrivate, sourcePublic, sealed, tunnelDataAAD(message))
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("decrementing hop limit changed authenticated data: %q %v", got, err)
	}
}
