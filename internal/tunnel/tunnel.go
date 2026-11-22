// Package tunnel реализует управление оверлейными туннелями
// через промежуточные ретрансляторы.
package tunnel

import (
	"errors"
	"sync"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/identity"
)

type State int

const (
	StateBuilding State = iota
	StateActive
	StateDegraded
	StateClosing
	StateDead
)

var (
	ErrTunnelNotFound = errors.New("tunnel not found")
	ErrNoPath         = errors.New("no path available")
	ErrTooFewRelayers = errors.New("not enough relayers in path")
)

type Tunnel struct {
	ID        string
	Source    identity.NodeID
	Dest      identity.NodeID
	Relayers  []identity.NodeID
	State     State
	CreatedAt time.Time
	LastAckAt time.Time
	TTL       time.Duration

	// Счётчики последовательностей защищены seqMu: к ним обращаются
	// инициатор (SendViaTunnel) и хендлеры входящих данных конкурентно.
	seqMu   sync.Mutex
	SentSeq uint64
	RecvSeq uint64

	MyEphPriv  []byte // X25519 приватный ключ этой стороны для E2E (source — эфемерный, dest — долговременный)
	MyEphPub   []byte // соответствующий публичный ключ
	PeerEphPub []byte // X25519 публичный ключ дальней стороны (source — pubkey dest, dest — эфемерный pubkey source)
}

// NextSentSeq атомарно увеличивает счётчик отправки и возвращает новый seq.
func (t *Tunnel) NextSentSeq() uint64 {
	t.seqMu.Lock()
	defer t.seqMu.Unlock()
	t.SentSeq++
	return t.SentSeq
}

// NoteReceived обновляет счётчик приёма, если seq больше уже принятого
// (защита от повторной обработки дублей на стороне получателя).
// Возвращает true, если seq новый.
func (t *Tunnel) NoteReceived(seq uint64) bool {
	t.seqMu.Lock()
	defer t.seqMu.Unlock()
	if seq <= t.RecvSeq {
		return false
	}
	t.RecvSeq = seq
	return true
}

// Manager хранит туннели узла.
type Manager struct {
	mu      sync.RWMutex
	tunnels map[string]*Tunnel

	// MinRelayers — минимальное число промежуточных узлов.
	// Для продвинутого уровня = 3.
	MinRelayers int
	// MaxRelayers — верхняя граница (для TTL/max_hops).
	MaxRelayers int
}

func NewManager(minRelayers, maxRelayers int) *Manager {
	return &Manager{
		tunnels:     make(map[string]*Tunnel),
		MinRelayers: minRelayers,
		MaxRelayers: maxRelayers,
	}
}

// Add регистрирует новый туннель (используется инициатором).
func (m *Manager) Add(t *Tunnel) error {
	if len(t.Relayers) < m.MinRelayers {
		return ErrTooFewRelayers
	}
	if len(t.Relayers) > m.MaxRelayers {
		return ErrTooFewRelayers
	}
	if hasDuplicates(t.Relayers) {
		return errors.New("duplicate relayers in path")
	}
	if containsID(t.Relayers, t.Source) || containsID(t.Relayers, t.Dest) {
		return errors.New("source or dest cannot be a relayer")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.tunnels[t.ID]; exists {
		return errors.New("tunnel id already exists")
	}
	m.tunnels[t.ID] = t
	return nil
}

// Get возвращает туннель по id.
func (m *Manager) Get(id string) (*Tunnel, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tunnels[id]
	return t, ok
}

// SetState меняет состояние туннеля и обновляет LastAckAt.
func (m *Manager) SetState(id string, s State) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.tunnels[id]; ok {
		t.State = s
		t.LastAckAt = time.Now()
	}
}

// State возвращает текущее состояние туннеля. Чтение выполняется под
// блокировкой менеджера, поэтому безопасно параллельно с SetState
// и MarkDegraded из других горутин (фоновая проверка туннелей).
func (m *Manager) State(id string) (State, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tunnels[id]
	if !ok {
		return 0, false
	}
	return t.State, true
}

// MarkDegraded переводит активный туннель в деградированное состояние.
// Возвращает true, если переход состоялся (туннель существует и ACTIVE).
func (m *Manager) MarkDegraded(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tunnels[id]
	if !ok || t.State != StateActive {
		return false
	}
	t.State = StateDegraded
	t.LastAckAt = time.Now()
	return true
}

// Remove удаляет туннель.
func (m *Manager) Remove(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tunnels, id)
}

// List возвращает копию всех туннелей (для метрик).
func (m *Manager) List() []*Tunnel {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res := make([]*Tunnel, 0, len(m.tunnels))
	for _, t := range m.tunnels {
		res = append(res, t)
	}
	return res
}

// CountByState возвращает количество туннелей в каждом состоянии.
func (m *Manager) CountByState() map[State]int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res := make(map[State]int)
	for _, t := range m.tunnels {
		res[t.State]++
	}
	return res
}

func hasDuplicates(ids []identity.NodeID) bool {
	seen := make(map[identity.NodeID]bool)
	for _, id := range ids {
		if seen[id] {
			return true
		}
		seen[id] = true
	}
	return false
}

func containsID(ids []identity.NodeID, target identity.NodeID) bool {
	for _, id := range ids {
		if id == target {
			return true
		}
	}
	return false
}
