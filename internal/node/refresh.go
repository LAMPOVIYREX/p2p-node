package node

import (
	"crypto/rand"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
)

func (n *Node) refreshLoop() {
	defer n.refreshWG.Done()
	ticker := time.NewTicker(n.cfg.RefreshInterval())
	defer ticker.Stop()
	nextBucket := 0
	for {
		select {
		case <-n.stopRefresh:
			return
		case <-ticker.C:
			nextBucket = n.refreshRouting(nextBucket)
		}
	}
}

// Refresh one occupied distance range per tick, rotating through the table.
// An empty table attempts to rejoin through its configured entry points.
func (n *Node) refreshRouting(next int) int {
	var occupied [256]bool
	for _, contact := range n.table.AllContacts() {
		occupied[routing.BucketIndex(n.self.NodeID, contact.NodeID)] = true
	}
	for offset := range len(occupied) {
		bucket := (next + offset) % len(occupied)
		if occupied[bucket] {
			n.LookupNode(refreshTarget(n.self.NodeID, bucket))
			return (bucket + 1) % len(occupied)
		}
	}
	if err := n.BootstrapPeers(); err != nil {
		n.logger.Debug("refresh bootstrap failed", "err", err)
	}
	return 0
}

func refreshTarget(self routing.NodeID, bucket int) routing.NodeID {
	var entropy [32]byte
	rand.Read(entropy[:])
	index := 31 - bucket/8
	bit := byte(1 << (bucket % 8))
	self[index] ^= bit | entropy[index]&(bit-1)
	for i := index + 1; i < len(self); i++ {
		self[i] ^= entropy[i]
	}
	return self
}
