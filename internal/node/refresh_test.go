package node

import (
	"errors"
	"testing"

	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
	"github.com/LAMPOVIYREX/p2p-node/internal/rpc"
)

func TestRefreshTargets(t *testing.T) {
	self := routing.NodeID{0x5a, 0x35}
	for bucket := range 256 {
		if got := routing.BucketIndex(self, refreshTarget(self, bucket)); got != bucket {
			t.Fatalf("bucket %d, got %d", bucket, got)
		}
	}
}

func TestPeriodicRefreshDiscoversNewMember(t *testing.T) {
	cfg := mkCfg(t)
	cfg.RefreshIntervalMs = 30
	a := startTestNode(t, cfg)
	b := startTestNode(t, mkCfg(t))
	a.table.AddOrUpdate(b.SelfContact())

	c := startTestNode(t, mkCfg(t))
	if containsID(a.TableSnapshot(), c.Identity().NodeID) {
		t.Fatal("new member is already known")
	}
	b.table.AddOrUpdate(c.SelfContact())
	waitFor(t, func() bool { return containsID(a.TableSnapshot(), c.Identity().NodeID) })
}

func TestLookupRejectsUnexpectedSessionPeer(t *testing.T) {
	a := startTestNode(t, mkCfg(t))
	b := startTestNode(t, mkCfg(t))
	c := startTestNode(t, mkCfg(t))
	contact := c.SelfContact()
	contact.Port = b.SelfContact().Port
	if _, err := a.findNodeRPC(contact, c.Identity().NodeID); !errors.Is(err, rpc.ErrUnexpectedPeer) {
		t.Fatalf("want ErrUnexpectedPeer, got %v", err)
	}
}
