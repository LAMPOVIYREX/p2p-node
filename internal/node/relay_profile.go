package node

import (
	"fmt"
	"math/rand/v2"
	"net/netip"
	"sort"
	"sync"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
)

type RelayerProfile struct {
	Successes  int       `json:"successes"`
	Failures   int       `json:"failures"`
	Streak     int       `json:"consecutive_failures"`
	SuccessEMA float64   `json:"success_ema"`
	RTTMillis  float64   `json:"rtt_ema_ms"`
	ObservedAt time.Time `json:"observed_at"`
	Subnet     string    `json:"subnet"`
}

type relayerProfiles struct {
	mu   sync.Mutex
	byID map[routing.NodeID]RelayerProfile
}

func (n *Node) probeRelayer(c *routing.Contact) bool {
	start := time.Now()
	ok := n.pingContact(c)
	elapsed := time.Since(start)
	profiles := &n.relayerProfiles
	profiles.mu.Lock()
	defer profiles.mu.Unlock()
	if profiles.byID == nil {
		profiles.byID = make(map[routing.NodeID]RelayerProfile)
	}
	p, observed := profiles.byID[c.NodeID]
	if !observed {
		p.SuccessEMA = 0.5
	}
	const weight = 0.25
	p.SuccessEMA *= 1 - weight
	if ok {
		rtt := float64(elapsed) / float64(time.Millisecond)
		if p.Successes == 0 {
			p.RTTMillis = rtt
		} else {
			p.RTTMillis = (1-weight)*p.RTTMillis + weight*rtt
		}
		p.Successes++
		p.SuccessEMA += weight
		p.Streak = 0
	} else {
		p.Failures++
		p.Streak++
	}
	p.ObservedAt = time.Now()
	p.Subnet = relaySubnet(c.Host)
	profiles.byID[c.NodeID] = p
	return ok
}

func relaySubnet(host string) string {
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return ""
	}
	addr = addr.Unmap()
	bits := 64
	if addr.Is4() {
		bits = 24
	}
	return netip.PrefixFrom(addr, bits).Masked().String()
}

func (n *Node) orderRelayers(contacts []*routing.Contact) {
	if n.cfg.RelaySelection == "random" {
		rand.Shuffle(len(contacts), func(i, j int) { contacts[i], contacts[j] = contacts[j], contacts[i] })
		return
	}
	profiles := n.RelayerProfiles()
	score := func(c *routing.Contact) float64 {
		p, ok := profiles[fmt.Sprintf("%x", c.NodeID)]
		if !ok {
			return 0.5
		}
		return p.SuccessEMA / (1 + p.RTTMillis/100 + float64(p.Streak))
	}
	sort.SliceStable(contacts, func(i, j int) bool {
		return score(contacts[i]) > score(contacts[j])
	})
}

func (n *Node) RelayerProfiles() map[string]RelayerProfile {
	profiles := &n.relayerProfiles
	profiles.mu.Lock()
	defer profiles.mu.Unlock()
	out := make(map[string]RelayerProfile, len(profiles.byID))
	for id, p := range profiles.byID {
		out[fmt.Sprintf("%x", id)] = p
	}
	return out
}

func (n *Node) relayFailureStreak(id routing.NodeID) int {
	n.relayerProfiles.mu.Lock()
	defer n.relayerProfiles.mu.Unlock()
	return n.relayerProfiles.byID[id].Streak
}
