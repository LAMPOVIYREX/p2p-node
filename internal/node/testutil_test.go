package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/dht"
	"github.com/LAMPOVIYREX/p2p-node/internal/identity"
	"github.com/LAMPOVIYREX/p2p-node/internal/logging"
	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
)

// mkCfg создаёт минимальный Config для тестов.
func mkCfg(t *testing.T) *Config {
	t.Helper()
	return &Config{
		NodeStateDir:     t.TempDir(),
		ListenHost:       "127.0.0.1",
		ListenPort:       0, // ОС выдаст свободный
		AdvertiseHost:    "127.0.0.1",
		NodeIDBits:       256,
		KBucketSize:      4,
		Alpha:            3,
		ConnectTimeoutMs: 500,
		ReadTimeoutMs:    1000,
		PingTimeoutMs:    1000,
		MaxFramePayload:  65536,
		ProtocolVersion:  1,
		LogLevel:         "WARN",
	}
}

// startTestNode поднимает Node в фоне и регистрирует t.Cleanup.
func startTestNode(t *testing.T, cfg *Config) *Node {
	t.Helper()
	n, err := New(cfg, logging.New("WARN"))
	if err != nil {
		t.Fatalf("node.New: %v", err)
	}
	if err := n.Start(); err != nil {
		t.Fatalf("node.Start: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		n.Wait(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Log("node.Wait did not return in 2s")
		}
	})
	return n
}

// waitFor опрашивает cond до 10 секунд, затем валит тест.
// Таймаут с запасом: под -race и при параллельных интеграционных тестах
// сходимость сети из 7+ узлов может занимать больше 3 секунд.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met within 10s")
}

// publishSelfRecord публикует собственную NodeRecord узла в DHT.
// Запись обязательно содержит E2EPubKey: на этапе 5 инициатор туннеля
// читает X25519-ключ получателя именно из DHT (BuildTunnel -> GetRecord).
func publishSelfRecord(t *testing.T, n *Node) {
	t.Helper()
	rec := dht.NewNodeRecord(n.Identity(), []string{n.SelfContact().Addr()}, 1, 5*time.Minute, "")
	rec.E2EPubKey = n.E2EPublicKey()
	if err := rec.Sign(n.Identity().Private); err != nil {
		t.Fatalf("sign self record: %v", err)
	}
	if err := n.PutRecord(rec); err != nil {
		t.Fatalf("publish self record: %v", err)
	}
}

// startTestChain поднимает count узлов, связанных bootstrap-цепочкой
// (node[0] <- node[1] <- ... <- node[count-1]), ждёт сходимости сети
// и публикует self-record каждого узла с его E2EPubKey.
// Используется в тестах этапа 5, где BuildTunnel обязан найти
// E2E-ключ получателя через DHT.
func startTestChain(t *testing.T, count int) []*Node {
	t.Helper()
	nodes := make([]*Node, 0, count)
	for i := 0; i < count; i++ {
		cfg := mkCfg(t)
		if i > 0 {
			cfg.BootstrapPeers = []string{nodes[i-1].Addr().String()}
		}
		n := startTestNode(t, cfg)
		if err := n.BootstrapPeers(); err != nil {
			t.Fatalf("bootstrap node %d: %v", i, err)
		}
		nodes = append(nodes, n)
	}

	// Ждём, пока таблицы маршрутизации сойдутся.
	waitFor(t, func() bool {
		return len(nodes[0].table.AllContacts()) >= min(count-1, 3)
	})

	// Публикуем записи после сходимости — PutRecord раскладывает запись
	// на ближайших к ключу узлах, поэтому таблица должна быть заполнена.
	for _, n := range nodes {
		publishSelfRecord(t, n)
	}
	return nodes
}

// startTestStar поднимает count узлов по схеме «звезда»: node[0] — seed,
// остальные присоединяются напрямую к нему. В отличие от цепочки у seed
// гарантированно много контактов, что нужно тестам перестроения туннеля:
// после отказа одного ретранслятора должны остаться кандидаты для нового
// маршрута. Self-записи публикуются так же, как в startTestChain.
func startTestStar(t *testing.T, count int) []*Node {
	t.Helper()
	seedConfig := mkCfg(t)
	// This fixture exercises tunnel diversity at a small N. Ensure the
	// contacts fit even when random test identities share one distance range.
	seedConfig.KBucketSize = max(seedConfig.KBucketSize, count-1)
	seed := startTestNode(t, seedConfig)
	nodes := []*Node{seed}

	for i := 1; i < count; i++ {
		cfg := mkCfg(t)
		cfg.KBucketSize = seedConfig.KBucketSize
		cfg.BootstrapPeers = []string{seed.Addr().String()}
		n := startTestNode(t, cfg)
		if err := n.BootstrapPeers(); err != nil {
			t.Fatalf("bootstrap leaf %d: %v", i, err)
		}
		nodes = append(nodes, n)
	}

	waitFor(t, func() bool {
		return len(seed.table.AllContacts()) >= count-1
	})

	for _, n := range nodes {
		publishSelfRecord(t, n)
	}
	return nodes
}

// nodeByPtr ищет узел с указанным NodeID среди nodes.
func nodeByPtr(t *testing.T, nodes []*Node, id routing.NodeID) *Node {
	t.Helper()
	for _, n := range nodes {
		if n.self.NodeID == id {
			return n
		}
	}
	t.Fatalf("node %x not found in test network", id[:4])
	return nil
}

// mkContact создаёт валидный Contact со случайной Ed25519-парой.
func mkContact(t *testing.T) *routing.Contact {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &routing.Contact{
		NodeID:            identity.DeriveNodeID(pub),
		IdentityAlgorithm: "ed25519",
		IdentityPublicKey: pub,
		Host:              "127.0.0.1",
		Port:              9999,
	}
}
