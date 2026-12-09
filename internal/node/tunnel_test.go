package node

import (
	"testing"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
	"github.com/LAMPOVIYREX/p2p-node/internal/tunnel"
)

// T5.7: успешное построение туннеля через 3 ретранслятора.
// Топология: A ← B ← C ← D ← E (стрелка = bootstrap).
// Инициатор A строит туннель до E через B, C, D.
func TestT5_7_BuildTunnel(t *testing.T) {
	nodes := startTestChain(t, 5)
	a, e := nodes[0], nodes[4]

	tun, err := a.BuildTunnel(e.self.NodeID)
	if err != nil {
		t.Fatalf("BuildTunnel: %v", err)
	}

	// Состояние читаем через менеджер: фоновый контур восстановления
	// пишет State под его блокировкой.
	if st, ok := a.tunnels.State(tun.ID); !ok || st != tunnel.StateActive {
		t.Fatalf("state = %d (ok=%v), want Active", st, ok)
	}
	if len(tun.Relayers) < 3 {
		t.Fatalf("relayers = %d, want >= 3", len(tun.Relayers))
	}
	if tun.Dest != e.self.NodeID {
		t.Fatal("wrong dest")
	}
}

// T5.8: сквозная E2E-доставка через туннель (E5-3, E5-4).
func TestT5_8_SendViaTunnel(t *testing.T) {
	nodes := startTestChain(t, 5)
	a, e := nodes[0], nodes[4]

	tun, err := a.BuildTunnel(e.self.NodeID)
	if err != nil {
		t.Fatalf("BuildTunnel: %v", err)
	}

	payload := []byte("hello through tunnel")
	if err := a.SendViaTunnel(tun.ID, payload); err != nil {
		t.Fatalf("SendViaTunnel: %v", err)
	}

	// Подтверждение сквозной доставки: получатель зарегистрировал туннель,
	// расшифровал payload и продвинул счётчик приёма.
	waitFor(t, func() bool {
		got, ok := e.tunnels.Get(tun.ID)
		return ok && got.RecvSeq >= 1
	})
}

// T5.9: туннель отклоняется, если нет 3 ретрансляторов в сети.
func TestT5_9_NotEnoughRelayers(t *testing.T) {
	a := startTestNode(t, mkCfg(t))

	// Всего 2 узла — недостаточно для 3 ретрансляторов.
	cfgB := mkCfg(t)
	cfgB.BootstrapPeers = []string{a.Addr().String()}
	b := startTestNode(t, cfgB)
	_ = b.BootstrapPeers()

	time.Sleep(300 * time.Millisecond)

	_, err := a.BuildTunnel(b.self.NodeID)
	if err == nil {
		t.Fatal("expected error for insufficient relayers")
	}
	t.Logf("correctly rejected: %v", err)
}

// T5.6 / E5-6: остановка активного ретранслятора переводит туннель в
// DEGRADED, после чего инициатор АВТОМАТИЧЕСКИ строит новый маршрут
// (фоновый контур проверки живости) и доставка продолжается.
// Ручная правка адресов запрещена блокирующими дефектами чек-листа.
func TestT5_6_RebuildTunnel(t *testing.T) {
	// Схема «звезда»: seed=A, остальные 6 узлов — его соседи.
	// Нужен запас кандидатов: после отказа одного ретранслятора должны
	// остаться живые узлы для нового маршрута.
	nodes := startTestStar(t, 7)
	a, dest := nodes[0], nodes[6]

	// 1. Строим туннель A → dest.
	tun, err := a.BuildTunnel(dest.self.NodeID)
	if err != nil {
		t.Fatalf("BuildTunnel: %v", err)
	}
	if st, ok := a.tunnels.State(tun.ID); !ok || st != tunnel.StateActive {
		t.Fatalf("initial state = %d (ok=%v), want Active", st, ok)
	}
	oldID := tun.ID
	oldRelayers := append([]routing.NodeID(nil), tun.Relayers...)

	// 2. Инъекция отказа: останавливаем один из активных ретрансляторов.
	victim := nodeByPtr(t, nodes, oldRelayers[0])
	victim.Stop()

	// 3. Фоновый контур сам замечает отказ: DEGRADED -> новый ACTIVE-туннель.
	var newID string
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for _, cand := range a.tunnels.List() {
			if cand.ID == oldID {
				continue
			}
			if cand.Source != a.self.NodeID || cand.Dest != dest.self.NodeID {
				continue
			}
			if st, ok := a.tunnels.State(cand.ID); ok && st == tunnel.StateActive {
				newID = cand.ID
				break
			}
		}
		if newID != "" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if newID == "" {
		t.Fatal("tunnel was not automatically rebuilt after relayer failure (E5-6)")
	}

	// Старый туннель должен быть удалён после перестроения.
	if st, ok := a.tunnels.State(oldID); ok && st != tunnel.StateClosing && st != tunnel.StateDegraded {
		t.Errorf("old tunnel still present with state %d, want Closing/removed", st)
	}

	// 4. Новый маршрут не использует мёртвый узел.
	fresh, ok := a.tunnels.Get(newID)
	if !ok {
		t.Fatal("rebuilt tunnel missing")
	}
	for _, r := range fresh.Relayers {
		if r == victim.self.NodeID {
			t.Fatal("rebuilt tunnel still contains the failed relayer")
		}
	}

	// 5. Доставка по восстановленному туннелю работает без ручного вмешательства.
	if err := a.SendViaTunnel(newID, []byte("after rebuild")); err != nil {
		t.Fatalf("SendViaTunnel after rebuild: %v", err)
	}
	waitFor(t, func() bool {
		got, ok := dest.tunnels.Get(newID)
		return ok && got.RecvSeq >= 1
	})
}

// countIncoming возвращает (всего записей, дублей) для message_id в
// входящей истории узла.
func countIncoming(h *tunnel.History, messageID string) (total, dup int) {
	for _, r := range h.Incoming() {
		if r.MessageID == messageID {
			total++
			if r.Duplicate {
				dup++
			}
		}
	}
	return total, dup
}

// T5.10 / E5-5: прикладное сообщение через пул туннелей — message_id,
// сквозное подтверждение, локальная история результата на обеих сторонах
// и дедупликация повтора (тот же message_id не обрабатывается повторно).
func TestT5_10_ApplicationMessage(t *testing.T) {
	nodes := startTestStar(t, 5)
	a, dest := nodes[0], nodes[4]

	payload := []byte("application message E5-5")
	messageID, err := a.SendApplicationMessage(dest.self.NodeID, payload)
	if err != nil {
		t.Fatalf("SendApplicationMessage: %v", err)
	}
	if messageID == "" {
		t.Fatal("empty message_id returned")
	}

	// 1. История отправителя: сообщение подтверждено (acked).
	d, ok := a.MessageHistory().Get(messageID)
	if !ok {
		t.Fatal("sender history missing the message")
	}
	if d.State != tunnel.DeliveryAcked {
		t.Fatalf("sender delivery state = %s, want acked", d.State)
	}

	// 2. История получателя: сообщение принято и расшифровано (не дубль).
	waitFor(t, func() bool {
		total, _ := countIncoming(dest.MessageHistory(), messageID)
		return total >= 1
	})
	for _, r := range dest.MessageHistory().Incoming() {
		if r.MessageID == messageID && !r.Duplicate {
			if r.PlainBytes != len(payload) {
				t.Fatalf("dest decrypted %d bytes, want %d", r.PlainBytes, len(payload))
			}
			break
		}
	}

	// 3. Повтор того же message_id (например, ACK потерялся и отправитель
	//    повторил) — получатель отмечает дубль и не обрабатывает повторно.
	tid, ok := a.tunnels.NextTunnelForDest(a.self.NodeID, dest.self.NodeID)
	if !ok {
		t.Fatal("no pool tunnel after send")
	}
	if err := a.SendViaTunnelWithID(tid, messageID, payload); err != nil {
		t.Fatalf("retransmit: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		total, dup := countIncoming(dest.MessageHistory(), messageID)
		if total >= 2 && dup >= 1 {
			// Ровно одна НЕ-дублирующая обработка.
			if total-dup != 1 {
				t.Fatalf("message processed %d times, want exactly 1", total-dup)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("retransmitted message was not recorded as duplicate at dest (E5-5)")
}

// T5.11 / E5-8: пул из >=3 туннелей с разнообразием маршрутов, переключением
// при отказе и пополнением фоном. Прямой fallback получателю запрещён.
func TestT5_11_TunnelPool(t *testing.T) {
	nodes := startTestStar(t, 7)
	a, dest := nodes[0], nodes[6]

	// 1. Первая отправка строит пул; ждём минимум 3 ACTIVE-туннеля.
	if _, err := a.SendApplicationMessage(dest.self.NodeID, []byte("pool warmup")); err != nil {
		t.Fatalf("SendApplicationMessage warmup: %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if len(a.tunnels.ActiveTunnelsForDest(a.self.NodeID, dest.self.NodeID)) >= 3 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	active := a.tunnels.ActiveTunnelsForDest(a.self.NodeID, dest.self.NodeID)
	if len(active) < 3 {
		t.Fatalf("pool size = %d, want >= 3 (E5-8)", len(active))
	}

	// 2. Разнообразие маршрутов: объединение ретрансляторов пула больше
	//    одного маршрута (разные туннели не идут одним и тем же составом).
	if len(a.tunnels.RelayersForDest(a.self.NodeID, dest.self.NodeID)) <= 3 {
		t.Fatal("pool relayers show no route diversity (E5-8/E5-7)")
	}

	// 3. Отказ: останавливаем ретранслятора, используемого частью пула.
	//    Доставка должна продолжиться без ручного вмешательства.
	var victim *Node
	for _, c := range a.tunnels.List() {
		if c.ID == active[0] && len(c.Relayers) > 0 {
			victim = nodeByPtr(t, nodes, c.Relayers[0])
			break
		}
	}
	if victim == nil {
		t.Fatal("no relayer to stop")
	}
	victim.Stop()

	// 4. Фоновый контур возвращает пул к 3 ACTIVE-туннелям без мёртвого узла.
	deadline = time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		act := a.tunnels.ActiveTunnelsForDest(a.self.NodeID, dest.self.NodeID)
		if len(act) >= 3 {
			bad := false
			for _, id := range act {
				if tr, ok := a.tunnels.Get(id); ok {
					for _, r := range tr.Relayers {
						if r == victim.self.NodeID {
							bad = true
						}
					}
				}
			}
			if !bad {
				break
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	act := a.tunnels.ActiveTunnelsForDest(a.self.NodeID, dest.self.NodeID)
	if len(act) < 3 {
		t.Fatalf("pool after failure = %d, want >= 3 (E5-8 recovery)", len(act))
	}

	// 5. Переключение без прямого fallback: доставка новым сообщением.
	mid, err := a.SendApplicationMessage(dest.self.NodeID, []byte("after pool failure"))
	if err != nil {
		t.Fatalf("SendApplicationMessage after failure: %v", err)
	}
	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		total, _ := countIncoming(dest.MessageHistory(), mid)
		if total >= 1 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("delivery over recovered pool failed (E5-8)")
}
