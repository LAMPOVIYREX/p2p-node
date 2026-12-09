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

// T5.10: дедупликация прикладных сообщений по message_id (E5-5).
func TestT5_10_MessageIDDedup(t *testing.T) {
	src := mkID(t)
	dst := mkID(t)
	tun := mkTunnel("tid-dd", src, dst, []identity.NodeID{mkID(t), mkID(t), mkID(t)})

	if !tun.NoteMessageID("msg-1") {
		t.Fatal("first delivery of msg-1 must be accepted")
	}
	if tun.NoteMessageID("msg-1") {
		t.Fatal("replay of msg-1 must be detected as duplicate")
	}
	if !tun.NoteMessageID("msg-2") {
		t.Fatal("different message must be accepted")
	}
	// Пустой message_id (обратная совместимость) считается новым.
	if !tun.NoteMessageID("") || !tun.NoteMessageID("") {
		t.Fatal("empty message id must always be accepted")
	}
}

// T5.11: пул туннелей — индексация по dest, round-robin, очистка при Remove (E5-8).
func TestT5_11_PoolRoundRobin(t *testing.T) {
	m := NewManager(3, 5)
	src := mkID(t)
	dst := mkID(t)
	other := mkID(t)

	// Один туннель к другому получателю — не должен попадать в пул dst.
	otherTun := mkTunnel("tid-other", src, other, []identity.NodeID{mkID(t), mkID(t), mkID(t)})
	if err := m.Add(otherTun); err != nil {
		t.Fatal(err)
	}
	m.SetState("tid-other", StateActive)

	var allRelayers []identity.NodeID
	for i := 0; i < 3; i++ {
		relayers := []identity.NodeID{mkID(t), mkID(t), mkID(t)}
		allRelayers = append(allRelayers, relayers...)
		tun := mkTunnel("pool-"+string(rune('a'+i)), src, dst, relayers)
		if err := m.Add(tun); err != nil {
			t.Fatalf("add pool tunnel: %v", err)
		}
		m.SetState("pool-"+string(rune('a'+i)), StateActive)
	}

	active := m.ActiveTunnelsForDest(src, dst)
	if len(active) != 3 {
		t.Fatalf("pool size = %d, want 3", len(active))
	}
	// Туннели чужого источника в пул не входят.
	fake := mkID(t)
	if got := m.ActiveTunnelsForDest(fake, dst); len(got) != 0 {
		t.Fatalf("other source sees %d tunnels, want 0", len(got))
	}
	// Неактивные (DEGRADED) исключаются.
	m.SetState("pool-a", StateDegraded)
	if got := m.ActiveTunnelsForDest(src, dst); len(got) != 2 {
		t.Fatalf("active after degrade = %d, want 2", len(got))
	}
	m.SetState("pool-a", StateActive)

	// Round-robin: три последовательных вызова дают три разных туннеля,
	// затем цикл повторяется.
	seen := map[string]bool{}
	first := ""
	for i := 0; i < 3; i++ {
		id, ok := m.NextTunnelForDest(src, dst)
		if !ok {
			t.Fatal("NextTunnelForDest returned nothing")
		}
		if i == 0 {
			first = id
		}
		if seen[id] {
			t.Fatalf("round-robin repeated %s before cycling all tunnels", id)
		}
		seen[id] = true
	}
	if again, _ := m.NextTunnelForDest(src, dst); again != first {
		t.Fatalf("round-robin did not cycle: got %s, want %s", again, first)
	}

	// RelayersForDest — объединение всех ретрансляторов пула.
	rel := m.RelayersForDest(src, dst)
	if len(rel) != 9 {
		t.Fatalf("pool relayers = %d, want 9 (3 tunnels x 3)", len(rel))
	}
	for _, r := range allRelayers {
		if !containsID(rel, r) {
			t.Fatal("RelayersForDest missing a pool relayer")
		}
	}

	// Remove убирает туннель из пула.
	m.Remove("pool-a")
	if got := m.ActiveTunnelsForDest(src, dst); len(got) != 2 {
		t.Fatalf("pool after remove = %d, want 2", len(got))
	}
	if rel := m.RelayersForDest(src, dst); len(rel) != 6 {
		t.Fatalf("relayers after remove = %d, want 6", len(rel))
	}

	// Когда активных туннелей нет, выбор возвращает false (без прямого fallback).
	m.Remove("pool-b")
	m.Remove("pool-c")
	if _, ok := m.NextTunnelForDest(src, dst); ok {
		t.Fatal("empty pool must yield no tunnel (no direct fallback)")
	}
}

// T5.12: локальная история прикладной доставки (E5-5).
func TestT5_12_History(t *testing.T) {
	h := NewHistory()

	h.TrackOutgoing(&Delivery{MessageID: "m1", TunnelID: "t1", Seq: 1, State: DeliveryPending})
	d, ok := h.Get("m1")
	if !ok || d.State != DeliveryPending {
		t.Fatalf("m1 must be pending, got %+v (ok=%v)", d, ok)
	}

	h.Complete("m1", true, "")
	d, ok = h.Get("m1")
	if !ok || d.State != DeliveryAcked || d.DoneAt.IsZero() {
		t.Fatalf("m1 must be acked with DoneAt set, got %+v", d)
	}
	if len(h.Outgoing()) != 1 {
		t.Fatal("outgoing journal must contain the delivery")
	}

	h.TrackOutgoing(&Delivery{MessageID: "m2", TunnelID: "t1", Seq: 2, State: DeliveryPending})
	h.Complete("m2", false, "timeout")
	d, _ = h.Get("m2")
	if d.State != DeliveryFailed || d.Error != "timeout" {
		t.Fatalf("m2 must be failed, got %+v", d)
	}

	// Входящая история: обычное сообщение и дубль.
	h.TrackIncoming(&ReceivedRecord{MessageID: "m1", TunnelID: "t1", Seq: 1, PlainBytes: 42})
	h.TrackIncoming(&ReceivedRecord{MessageID: "m1", TunnelID: "t1", Seq: 2, Duplicate: true})
	in := h.Incoming()
	if len(in) != 2 || !in[1].Duplicate || in[0].PlainBytes != 42 {
		t.Fatalf("incoming journal wrong: %+v", in)
	}

	// Кольцевой буфер: не больше historyLimit записей.
	for i := 0; i < historyLimit+50; i++ {
		h.TrackIncoming(&ReceivedRecord{MessageID: "bulk", Seq: uint64(i)})
	}
	if got := len(h.Incoming()); got != historyLimit {
		t.Fatalf("incoming journal size = %d, want %d", got, historyLimit)
	}
}
