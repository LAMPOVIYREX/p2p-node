package protocol

// TunnelBuildRequest — инициатор просит ретранслятор включиться в туннель.
// Цепочка передаётся полными контактами, чтобы каждый ретранслятор знал
// адрес следующего хопа даже без прямого соседства в таблице маршрутизации.
type TunnelBuildRequest struct {
	Sender   ContactWire   `json:"sender"`
	Dest     ContactWire   `json:"dest"`
	TunnelID string        `json:"tunnel_id"`
	Relayers []ContactWire `json:"relayers"` // полная цепочка от source к dest
	TTLMs    uint64        `json:"ttl_ms"`
}

// TunnelBuildResponse — ретранслятор подтверждает готовность.
type TunnelBuildResponse struct {
	TunnelID string `json:"tunnel_id"`
	Accepted bool   `json:"accepted"`
	Error    string `json:"error,omitempty"`
}

// TunnelRegister — инициатор через цепочку ретрансляторов доставляет
// получателю свой эфемерный X25519-ключ, чтобы dest мог зарегистрировать
// туннель и расшифровывать E2E-payload. Сообщение идёт строго по цепочке,
// минуя прямое соединение source->dest.
type TunnelRegister struct {
	Sender       ContactWire   `json:"sender"`
	Dest         ContactWire   `json:"dest"`
	TunnelID     string        `json:"tunnel_id"`
	Relayers     []ContactWire `json:"relayers"`
	Signature    []byte        `json:"signature"`
	SourceEphPub string        `json:"source_eph_pub"` // base64 X25519 pubkey инициатора
	TTL          uint32        `json:"ttl"`
}

// TunnelRegisterResponse — получатель подтвердил регистрацию туннеля.
type TunnelRegisterResponse struct {
	TunnelID string `json:"tunnel_id"`
	Accepted bool   `json:"accepted"`
	Error    string `json:"error,omitempty"`
}

// TunnelData — ретранслятор пересылает зашифрованный payload дальше.
// Payload уже E2E-зашифрован инициатором, поэтому ретранслятор его не читает.
// MessageID — уникальный идентификатор прикладного сообщения (E5-5):
// он не зависит от seq и позволяет получателю идемпотентно отбрасывать
// повторы, даже если сообщение отправлено повторно по новому seq.
type TunnelData struct {
	TunnelID  string `json:"tunnel_id"`
	MessageID string `json:"message_id"` // UUID прикладного сообщения (E5-5)
	Seq       uint64 `json:"seq"`        // монотонный счётчик для дедупликации
	Kind      string `json:"kind,omitempty"`
	Payload   string `json:"payload"` // base64 (E2E-шифротекст)
	TTL       uint32 `json:"ttl"`     // уменьшается на каждом hop
}

// TunnelAck — подтверждение сквозной доставки данных (E5-5).
// Возвращается получателем и кореллируется инициатором по MessageID;
// DeliveredAtMs — unix-millis момента приёма у получателя.
type TunnelAck struct {
	TunnelID      string `json:"tunnel_id"`
	MessageID     string `json:"message_id"`
	Seq           uint64 `json:"seq"`
	Received      bool   `json:"received"`
	DeliveredAtMs uint64 `json:"delivered_at_ms,omitempty"`
}

// TunnelClose — инициатор или ретранслятор закрывает туннель.
type TunnelClose struct {
	TunnelID string `json:"tunnel_id"`
	Reason   string `json:"reason"`
}
