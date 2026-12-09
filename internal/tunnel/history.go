// Package tunnel — локальная история прикладной доставки (E5-5).
//
// History хранит два журнала:
//   - исходящие сообщения (инициатор): message_id, tunnel_id, seq,
//     состояние pending/acked/failed, временные метки;
//   - входящие сообщения (получатель): message_id, tunnel_id, seq,
//     флаг дубля (дедупликация), размер расшифрованного payload.
//
// Оба журнала — кольцевые буферы фиксированной ёмкости, чтобы узел не
// накапливал неограниченную историю. Доступ к ним защищён мьютексом.
package tunnel

import (
	"sync"
	"time"
)

// DeliveryState — состояние доставки прикладного сообщения (E5-5).
type DeliveryState int

const (
	// DeliveryPending — отправлено, ACK ещё не получен.
	DeliveryPending DeliveryState = iota
	// DeliveryAcked — получатель подтвердил сквозную доставку.
	DeliveryAcked
	// DeliveryFailed — доставка не удалась (тайм-аут, деградация туннеля).
	DeliveryFailed
)

func (s DeliveryState) String() string {
	switch s {
	case DeliveryPending:
		return "pending"
	case DeliveryAcked:
		return "acked"
	case DeliveryFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// Delivery — запись локальной истории об исходящем прикладном сообщении.
type Delivery struct {
	MessageID string        `json:"message_id"`
	TunnelID  string        `json:"tunnel_id"`
	Seq       uint64        `json:"seq"`
	State     DeliveryState `json:"state"`
	SentAt    time.Time     `json:"sent_at"`
	DoneAt    time.Time     `json:"done_at,omitempty"`
	Error     string        `json:"error,omitempty"`
}

// ReceivedRecord — запись истории о принятом прикладном сообщении.
// Duplicate=true означает, что message_id уже обрабатывался и вторичной
// доставки plaintext не было (дедупликация E5-5).
type ReceivedRecord struct {
	MessageID  string    `json:"message_id"`
	TunnelID   string    `json:"tunnel_id"`
	Seq        uint64    `json:"seq"`
	Duplicate  bool      `json:"duplicate"`
	PlainBytes int       `json:"plain_bytes"`
	ReceivedAt time.Time `json:"received_at"`
}

// historyLimit — ёмкость кольцевых журналов истории.
const historyLimit = 256

// History — потокобезопасная локальная история прикладных сообщений.
// Отделена от Manager, чтобы не смешивать жизненный цикл туннелей и
// учёт сообщений; доступна как поле Node.
type History struct {
	mu       sync.Mutex
	outbound map[string]*Delivery
	outLog   []*Delivery
	inLog    []*ReceivedRecord

	// received — узловой набор уже обработанных message_id (E5-5).
	// Дедупликация привязана к узлу-получателю, а не к туннелю:
	// при пуле (E5-8) повтор того же сообщения может прийти по другому
	// туннелю к тому жеdest и всё равно обязан быть отброшен.
	received map[string]bool
}

func NewHistory() *History {
	return &History{
		outbound: make(map[string]*Delivery),
		received: make(map[string]bool),
	}
}

// MarkReceived атомарно проверяет и регистрирует message_id на уровне
// узла. Возвращает true, если сообщение принято впервые, false — дубль.
// Пустой id всегда считается новым (обратная совместимость).
func (h *History) MarkReceived(messageID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if messageID == "" {
		return true
	}
	if h.received[messageID] {
		return false
	}
	if len(h.received) >= maxSeenMessages {
		h.received = make(map[string]bool)
	}
	h.received[messageID] = true
	return true
}

// TrackOutgoing фиксирует отправку прикладного сообщения (pending).
func (h *History) TrackOutgoing(d *Delivery) {
	h.mu.Lock()
	defer h.mu.Unlock()
	cp := *d
	h.outbound[cp.MessageID] = &cp
	h.outLog = append(h.outLog, &cp)
	if len(h.outLog) > historyLimit {
		h.outLog = h.outLog[1:]
	}
}

// Complete завершает доставку: переводит pending-запись в acked/failed.
func (h *History) Complete(messageID string, ok bool, errMsg string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	d, exists := h.outbound[messageID]
	if !exists {
		return
	}
	if ok {
		d.State = DeliveryAcked
	} else {
		d.State = DeliveryFailed
		d.Error = errMsg
	}
	d.DoneAt = time.Now()
	delete(h.outbound, messageID)
}

// TrackIncoming фиксирует приём прикладного сообщения получателем.
func (h *History) TrackIncoming(r *ReceivedRecord) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inLog = append(h.inLog, r)
	if len(h.inLog) > historyLimit {
		h.inLog = h.inLog[1:]
	}
}

// Outgoing возвращает копию журнала исходящих сообщений.
func (h *History) Outgoing() []Delivery {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]Delivery, 0, len(h.outLog))
	for _, d := range h.outLog {
		out = append(out, *d)
	}
	return out
}

// Incoming возвращает копию журнала входящих сообщений.
func (h *History) Incoming() []ReceivedRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]ReceivedRecord, 0, len(h.inLog))
	for _, r := range h.inLog {
		out = append(out, *r)
	}
	return out
}

// Get возвращает запись исходящей доставки по message_id.
// Возвращает последнее состояние: запись обновляется на месте при
// завершении доставки, а журнал может содержать несколько попыток отправки.
func (h *History) Get(messageID string) (Delivery, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if d, ok := h.outbound[messageID]; ok {
		return *d, true
	}
	var last *Delivery
	for _, d := range h.outLog {
		if d.MessageID == messageID {
			last = d
		}
	}
	if last == nil {
		return Delivery{}, false
	}
	return *last, true
}
