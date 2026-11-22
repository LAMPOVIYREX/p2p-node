package tunnel

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/identity"
)

func mkID(t *testing.T) identity.NodeID {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return identity.DeriveNodeID(pub)
}

func mkTunnel(id string, src, dst identity.NodeID, relayers []identity.NodeID) *Tunnel {
	return &Tunnel{
		ID:        id,
		Source:    src,
		Dest:      dst,
		Relayers:  relayers,
		State:     StateBuilding,
		CreatedAt: time.Now(),
		TTL:       5 * time.Minute,
	}
}

// T5.1: корректный туннель (3 ретранслятора, нет петель).
func TestT5_1_ValidTunnel(t *testing.T) {
	m := NewManager(3, 5)
	src := mkID(t)
	dst := mkID(t)
	relayers := []identity.NodeID{mkID(t), mkID(t), mkID(t)}

	tun := mkTunnel("tid-1", src, dst, relayers)
	if err := m.Add(tun); err != nil {
		t.Fatalf("valid tunnel rejected: %v", err)
	}

	got, ok := m.Get("tid-1")
	if !ok {
		t.Fatal("tunnel not found")
	}
	if got.State != StateBuilding {
		t.Fatal("initial state must be StateBuilding")
	}
}

// T5.2: туннель с недостаточным числом ретрансляторов отклоняется.
func TestT5_2_TooFewRelayers(t *testing.T) {
	m := NewManager(3, 5)
	src := mkID(t)
	dst := mkID(t)
	relayers := []identity.NodeID{mkID(t), mkID(t)} // только 2

	tun := mkTunnel("tid-2", src, dst, relayers)
	if err := m.Add(tun); err != ErrTooFewRelayers {
		t.Fatalf("want ErrTooFewRelayers, got %v", err)
	}
}

// T5.3: туннель с петлёй (повторяющийся ретранслятор) отклоняется.
func TestT5_3_DuplicateRelayer(t *testing.T) {
	m := NewManager(3, 5)
	src := mkID(t)
	dst := mkID(t)
	dup := mkID(t)
	relayers := []identity.NodeID{dup, mkID(t), dup}

	tun := mkTunnel("tid-3", src, dst, relayers)
	if err := m.Add(tun); err == nil {
		t.Fatal("tunnel with duplicate relayer accepted")
	}
}

// T5.4: source или dest не может быть ретранслятором.
func TestT5_4_SrcOrDstInRelayers(t *testing.T) {
	m := NewManager(3, 5)
	src := mkID(t)
	dst := mkID(t)

	// src попал в ретрансляторы
	relayers := []identity.NodeID{src, mkID(t), mkID(t)}
	tun := mkTunnel("tid-4", src, dst, relayers)
	if err := m.Add(tun); err == nil {
		t.Fatal("src in relayers accepted")
	}

	// dst попал в ретрансляторы
	relayers = []identity.NodeID{mkID(t), dst, mkID(t)}
	tun = mkTunnel("tid-5", src, dst, relayers)
	if err := m.Add(tun); err == nil {
		t.Fatal("dst in relayers accepted")
	}
}

// T5.5: переходы состояний работают.
func TestT5_5_StateTransitions(t *testing.T) {
	m := NewManager(3, 5)
	src := mkID(t)
	dst := mkID(t)
	relayers := []identity.NodeID{mkID(t), mkID(t), mkID(t)}

	tun := mkTunnel("tid-6", src, dst, relayers)
	_ = m.Add(tun)

	m.SetState("tid-6", StateActive)
	got, _ := m.Get("tid-6")
	if got.State != StateActive {
		t.Fatal("state not updated to Active")
	}

	m.SetState("tid-6", StateDegraded)
	got, _ = m.Get("tid-6")
	if got.State != StateDegraded {
		t.Fatal("state not updated to Degraded")
	}

	m.SetState("tid-6", StateDead)
	got, _ = m.Get("tid-6")
	if got.State != StateDead {
		t.Fatal("state not updated to Dead")
	}

	// LastAckAt должен обновиться
	if got.LastAckAt.IsZero() {
		t.Fatal("LastAckAt was not updated on state change")
	}
}

// T5.6: CountByState корректно группирует.
func TestT5_6_CountByState(t *testing.T) {
	m := NewManager(3, 5)
	src := mkID(t)
	dst := mkID(t)

	for i, state := range []State{StateBuilding, StateActive, StateActive, StateDead} {
		relayers := []identity.NodeID{mkID(t), mkID(t), mkID(t)}
		tun := mkTunnel("tid-cnt-"+string(rune('a'+i)), src, dst, relayers)
		tun.State = state
		_ = m.Add(tun)
	}

	counts := m.CountByState()
	if counts[StateActive] != 2 {
		t.Fatalf("want 2 Active, got %d", counts[StateActive])
	}
	if counts[StateBuilding] != 1 {
		t.Fatalf("want 1 Building, got %d", counts[StateBuilding])
	}
	if counts[StateDead] != 1 {
		t.Fatalf("want 1 Dead, got %d", counts[StateDead])
	}
}
