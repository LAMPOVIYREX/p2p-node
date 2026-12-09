package node

import (
	"net"
	"sort"
	"testing"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/session"
)

func TestUnfinishedFrameDoesNotBlockOtherPeer(t *testing.T) {
	target := startTestNode(t, mkCfg(t))
	probe := startTestNode(t, mkCfg(t))
	slow := startTestNode(t, mkCfg(t))

	sample := func(label string) {
		t.Helper()
		const count = 50
		durations := make([]time.Duration, 0, count)
		for range count {
			start := time.Now()
			got, err := probe.pingPeer(target.Addr().String())
			if err != nil || got.NodeID != target.Identity().NodeID {
				t.Fatalf("%s: ping failed: %v", label, err)
			}
			durations = append(durations, time.Since(start))
		}
		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
		t.Logf("%s: %d/%d successful, median=%s p95=%s max=%s", label, count, count,
			(durations[24]+durations[25])/2, durations[47], durations[49])
	}

	if _, err := probe.pingPeer(target.Addr().String()); err != nil {
		t.Fatal(err)
	}
	sample("baseline")

	raw, err := net.DialTimeout("tcp", target.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	sess, err := session.ClientHandshake(raw, slow.Identity())
	if err != nil {
		t.Fatal(err)
	}
	// A correctly authenticated record contains only the version byte of
	// the inner frame; its other bytes are withheld while probes run.
	if _, err := session.NewSecureConn(raw, sess).Write([]byte{byte(target.cfg.ProtocolVersion)}); err != nil {
		t.Fatal(err)
	}
	sample("unfinished frame")
}
