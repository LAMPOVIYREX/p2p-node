// Package tunnel реализует управление оверлейными туннелями
// через промежуточные ретрансляторы.
package tunnel

import (
	"bytes"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/identity"
	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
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
	ID            string
	Source        identity.NodeID
	Dest          identity.NodeID
	Relayers      []identity.NodeID
	RouteContacts []*routing.Contact
	DestContact   *routing.Contact
	State         State
	CreatedAt     time.Time
	LastAckAt     time.Time
	TTL           time.Duration

	// Счётчики последовательностей защищены seqMu: к ним обращаются
	// инициатор (SendViaTunnel) и хендлеры входящих данных конкурентно.
	seqMu   sync.Mutex
	SentSeq uint64
	RecvSeq uint64

	MyEphPriv  []byte // X25519 приватный ключ этой стороны для E2E (source — эфемерный, dest — долговременный)
	MyEphPub   []byte // соответствующий публичный ключ
	PeerEphPub []byte // X25519 публичный ключ дальней стороны (source — pubkey dest, dest — эфемерный pubkey source)

	// seenMsg — окно принятых message_id для дедупликации прикладных
	// сообщений (E5-5). Защищён seqMu.
	seenMsg map[string]bool
}

// maxSeenMessages — ёмкость окна message_id на один туннель. При
// переполнении окно очищается целиком: для учебного прототипа допустимо
// (вероятность коллизии «старый» id после 2048 новых сообщений ничтожна).
const maxSeenMessages = 2048

// NoteMessageID регистрирует приём message_id. Возвращает false, если
// такое сообщение уже обрабатывался (дубль). Пустой id считается новым
// (обратная совместимость с сообщениями без message_id).
func (t *Tunnel) NoteMessageID(messageID string) bool {
	t.seqMu.Lock()
	defer t.seqMu.Unlock()
	if messageID == "" {
		return true
	}
	if t.seenMsg[messageID] {
		return false
	}
	if t.seenMsg == nil {
		t.seenMsg = make(map[string]bool)
	}
	if len(t.seenMsg) >= maxSeenMessages {
		t.seenMsg = make(map[string]bool)
	}
	t.seenMsg[messageID] = true
	return true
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

	// byDest — индекс туннелей по получателю для пула туннелей (E5-8).
	byDest map[identity.NodeID]map[string]bool
	// poolDests — получатели, для которых явно запрошен пул туннелей
	// (SendApplicationMessage/EnsureTunnelPool). Фоновый контур пополняет
	// до настроенного размера только такие пулы (E5-8).
	poolDests map[identity.NodeID]bool
	// rr — указатели round-robin по dest для выбора туннеля из пула.
	rr map[identity.NodeID]int

	// deliveries/receivedLog — локальные истории прикладной доставки (E5-5).
	deliveries  map[string]*Delivery
	deliveryLog []*Delivery
	receivedLog []*ReceivedRecord

	// MinRelayers — минимальное число промежуточных узлов.
	// Для продвинутого уровня = 3.
	MinRelayers int
	// MaxRelayers — верхняя граница (для TTL/max_hops).
	MaxRelayers int
}

func NewManager(minRelayers, maxRelayers int) *Manager {
	return &Manager{
		tunnels:     make(map[string]*Tunnel),
		byDest:      make(map[identity.NodeID]map[string]bool),
		poolDests:   make(map[identity.NodeID]bool),
		rr:          make(map[identity.NodeID]int),
		deliveries:  make(map[string]*Delivery),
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

	// Индекс пула: туннель принадлежит получателю t.Dest (E5-8).
	if m.byDest[t.Dest] == nil {
		m.byDest[t.Dest] = make(map[string]bool)
	}
	m.byDest[t.Dest][t.ID] = true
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
	t, ok := m.tunnels[id]
	if !ok {
		return
	}
	delete(m.tunnels, id)
	if set := m.byDest[t.Dest]; set != nil {
		delete(set, id)
		if len(set) == 0 {
			delete(m.byDest, t.Dest)
			delete(m.rr, t.Dest)
		}
	}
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

// ---- Пул туннелей (E5-8) ----

// NextTunnelForDest возвращает id следующего ACTIVE-туннеля из пула к dest
// в порядке round-robin. Учитываются только туннели, инициатором которых
// является self (туннели, где узел стоит ретранслятором, в пул не входят).
// Возвращает false, если активных туннелей к dest нет.
func (m *Manager) NextTunnelForDest(self, dest identity.NodeID) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	candidates := m.activeIDsForDestLocked(self, dest)
	if len(candidates) == 0 {
		return "", false
	}
	idx := m.rr[dest] % len(candidates)
	m.rr[dest] = (idx + 1) % len(candidates)
	return candidates[idx], true
}

// ActiveTunnelsForDest — id активных туннелей к dest (отсортированы для
// детерминизма). Пустой срез, если их нет.
func (m *Manager) ActiveTunnelsForDest(self, dest identity.NodeID) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.activeIDsForDestLocked(self, dest)
}

func (m *Manager) activeIDsForDestLocked(self, dest identity.NodeID) []string {
	out := make([]string, 0, len(m.byDest[dest]))
	for id := range m.byDest[dest] {
		t, ok := m.tunnels[id]
		if !ok || t.Source != self || t.State != StateActive {
			continue
		}
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// MarkPoolDest отмечает получателя как целевой для пула туннелей (E5-8):
// фоновый контур живости будет пополнять такой пул до настроенного размера.
func (m *Manager) MarkPoolDest(dest identity.NodeID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.poolDests[dest] = true
}

// PoolDests — список получателей с явно запрошенным пулом туннелей.
func (m *Manager) PoolDests() []identity.NodeID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]identity.NodeID, 0, len(m.poolDests))
	for d := range m.poolDests {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i][:], out[j][:]) < 0
	})
	return out
}

// RelayersForDest — объединение множеств ретрансляторов всех живых туннелей
// к dest. Используется при построении пула для разнообразия маршрутов:
// новые туннели предпочитают ещё не задействованные узлы.
func (m *Manager) RelayersForDest(self, dest identity.NodeID) []identity.NodeID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seen := map[identity.NodeID]bool{}
	var out []identity.NodeID
	for id := range m.byDest[dest] {
		t, ok := m.tunnels[id]
		if !ok || t.Source != self {
			continue
		}
		if t.State != StateActive && t.State != StateDegraded {
			continue
		}
		for _, r := range t.Relayers {
			if !seen[r] {
				seen[r] = true
				out = append(out, r)
			}
		}
	}
	return out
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
