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
