package node

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/LAMPOVIYREX/p2p-node/internal/crypto"
	"github.com/LAMPOVIYREX/p2p-node/internal/dht"
	"github.com/LAMPOVIYREX/p2p-node/internal/logging"
	"github.com/LAMPOVIYREX/p2p-node/internal/protocol"
	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
	"github.com/LAMPOVIYREX/p2p-node/internal/rpc"
	"github.com/LAMPOVIYREX/p2p-node/internal/transport"
	"github.com/LAMPOVIYREX/p2p-node/internal/tunnel"
)

var (
	ErrNoRelayersAvailable = errors.New("no relayers available")
	ErrTunnelBuildFailed   = errors.New("tunnel build failed: not enough confirmations")
	ErrDestUnreachable     = errors.New("dest node is not reachable")
)

// nodeRecordDHTKey возвращает DHT-ключ self-записи узла с заданным NodeID.
// Совпадает со схемой dht.NodeRecord.DHTKey для записи без псевдонима.
func nodeRecordDHTKey(id routing.NodeID) [32]byte {
	return sha256.Sum256(append([]byte("node:"), id[:]...))
}

// BuildTunnel выбирает живые ретрансляторы, согласует их и возвращает
// туннель в состоянии ACTIVE.
func (n *Node) BuildTunnel(dest routing.NodeID) (*tunnel.Tunnel, error) {
	return n.buildTunnel(dest, nil, nil)
}

// BuildTunnelExcluding строит туннель, не используя узлы из exclude.
// Применяется при автоматическом перестроении после отказа ретранслятора (E5-6).
func (n *Node) BuildTunnelExcluding(dest routing.NodeID, exclude []routing.NodeID) (*tunnel.Tunnel, error) {
	return n.buildTunnel(dest, exclude, nil)
}

// buildTunnel строит один туннель к dest.
// exclude — жёсткое исключение (мёртвые узлы);
// avoid — мягкое исключение: кандидаты уже занятые пулом туннелей (E5-8,
// разнообразие маршрутов). При нехватке свободных узлов avoid нарушается.
func (n *Node) buildTunnel(dest routing.NodeID, exclude, avoid []routing.NodeID) (*tunnel.Tunnel, error) {
	// 1. Ищем dest через DHT: обновляет таблицу и подтверждает достижимость.
	res := n.LookupNode(dest)
	if !res.Success && n.findContact(dest) == nil {
		return nil, fmt.Errorf("%w: dest not found by lookup", ErrDestUnreachable)
	}

	// 2. E2E-ключ и адреса получателя берём из его self-записи в DHT (E5-4).
	destRecord, err := n.GetRecord(nodeRecordDHTKey(dest))
	if err != nil {
		return nil, fmt.Errorf("get dest record: %w", err)
	}
	if len(destRecord.E2EPubKey) != 32 {
		return nil, errors.New("dest has no E2E pubkey in DHT")
	}

	destContact := n.findContact(dest)
	if destContact == nil {
		destContact = contactFromRecord(destRecord)
	}
	if destContact == nil {
		return nil, fmt.Errorf("%w: no address for dest", ErrDestUnreachable)
	}

	// 3. Выбираем живых ретрансляторов (E5-7: причины отклонения логируются).
	relayers, err := n.pickRelayers(dest, exclude, avoid, n.tunnels.MinRelayers)
	if err != nil {
		return nil, err
	}

	// 4. Эфемерная X25519-пара инициатора для E2E.
	sourceEphPub, sourceEphPriv, err := crypto.GenerateX25519Keypair()
	if err != nil {
		return nil, err
	}

	tid := uuid.New().String()
	relayerIDs := make([]routing.NodeID, len(relayers))
	relayerWires := make([]protocol.ContactWire, len(relayers))
	relayerLog := make([]string, len(relayers))
	for i, c := range relayers {
		relayerIDs[i] = c.NodeID
		relayerWires[i] = contactToWire(c)
		relayerLog[i] = logging.ShortBytes(c.NodeID[:])
	}

	tun := &tunnel.Tunnel{
		ID:            tid,
		Source:        n.self.NodeID,
		Dest:          dest,
		Relayers:      relayerIDs,
		RouteContacts: relayers,
		DestContact:   destContact,
		State:         tunnel.StateBuilding,
		CreatedAt:     time.Now(),
		TTL:           n.cfg.TunnelTTL(),
		MyEphPriv:     sourceEphPriv,
		MyEphPub:      sourceEphPub,
		PeerEphPub:    destRecord.E2EPubKey,
	}

	if err := n.tunnels.Add(tun); err != nil {
		return nil, err
	}

	n.logger.Info("building tunnel",
		"tunnel_id", tid,
		"dest", logging.ShortBytes(dest[:]),
		"relayers", relayerLog,
	)

	req := protocol.TunnelBuildRequest{
		Sender:   n.SelfContactWire(),
		Dest:     contactToWire(destContact),
		TunnelID: tid,
		Relayers: relayerWires,
		TTLMs:    uint64(n.cfg.TunnelTTL().Milliseconds()),
	}

	// 5. Каждый ретранслятор подтверждает включение (E5-2).
	confirmed := 0
	for _, c := range relayers {
		ok, err := n.sendTunnelBuild(c, req)
		if err != nil || !ok {
			n.logger.Warn("relayer rejected tunnel",
				"peer", logging.ShortBytes(c.NodeID[:]),
				"err", err,
			)
			continue
		}
		confirmed++
	}

	if confirmed < len(relayers) {
		n.tunnels.SetState(tid, tunnel.StateDead)
		n.tunnels.Remove(tid)
		return nil, fmt.Errorf("%w: confirmed %d/%d", ErrTunnelBuildFailed, confirmed, len(relayers))
	}

	// 6. Регистрируем туннель у получателя СООБЩЕНИЕМ ПО ЦЕПОЧКЕ (не напрямую,
	//    иначе доставка обходила бы туннель). Register доставляет эфемерный
	//    публичный ключ инициатора: dest вычислит общий секрет своим
	//    долговременным X25519-ключом.
	reg := protocol.TunnelRegister{
		Sender:       n.SelfContactWire(),
		Dest:         contactToWire(destContact),
		TunnelID:     tid,
		Relayers:     relayerWires,
		SourceEphPub: base64.StdEncoding.EncodeToString(sourceEphPub),
		TTL:          uint32(n.cfg.TunnelHopLimit),
	}
	signed, err := registerTranscript(reg)
	if err != nil {
		n.tunnels.Remove(tid)
		return nil, err
	}
	reg.Signature = ed25519.Sign(n.self.Private, signed)
	accepted, err := n.sendTunnelRegister(relayers[0], reg)
	if err != nil || !accepted {
		n.tunnels.SetState(tid, tunnel.StateDead)
		n.tunnels.Remove(tid)
		return nil, fmt.Errorf("dest tunnel registration failed: %v", err)
	}

	n.tunnels.SetState(tid, tunnel.StateActive)
	n.logger.Info("tunnel active", "tunnel_id", tid)
	return tun, nil
}

// pickRelayers отбирает need живых ретрансляторов из таблицы маршрутизации.
// Исключает self, dest и узлы из exclude (жёсткое исключение); кандидатов
// из avoid (мягкое исключение — узлы уже занятые пулом, E5-8) сначала
// пропускает и добирает только при нехватке свободных. Каждый кандидат
// проверяется PING-ом, отказ логируется (E5-7).
func (n *Node) pickRelayers(dest routing.NodeID, exclude, avoid []routing.NodeID, need int) ([]*routing.Contact, error) {
	isExcluded := func(id routing.NodeID) bool {
		if id == dest || id == n.self.NodeID {
			return true
		}
		for _, e := range exclude {
			if e == id {
				return true
			}
		}
		return false
	}
	isAvoided := func(id routing.NodeID) bool {
		for _, a := range avoid {
			if a == id {
				return true
			}
		}
		return false
	}

	// PING-кэш: кандидаты могут перебираться дважды (свободные + добор).
	pingOK := map[routing.NodeID]bool{}
	ping := func(c *routing.Contact) bool {
		if ok, seen := pingOK[c.NodeID]; seen {
			return ok
		}
		ok := n.probeRelayer(c)
		pingOK[c.NodeID] = ok
		if !ok {
			n.logger.Warn("relayer candidate rejected: ping failed",
				"peer", logging.ShortBytes(c.NodeID[:]),
			)
		}
		return ok
	}

	contacts := n.table.AllContacts()
	n.orderRelayers(contacts)
	var chosen []*routing.Contact
	chosenSet := map[routing.NodeID]bool{}

	// Проход 1: свободные кандидаты (не занятые пулом).
	for _, c := range contacts {
		if len(chosen) == need {
			break
		}
		if isExcluded(c.NodeID) || isAvoided(c.NodeID) || chosenSet[c.NodeID] {
			continue
		}
		if !ping(c) {
			continue
		}
		chosen = append(chosen, c)
		chosenSet[c.NodeID] = true
	}

	// Проход 2: не хватает — допускаем повторное использование узлов пула.
	for _, c := range contacts {
		if len(chosen) == need {
			break
		}
		if isExcluded(c.NodeID) || chosenSet[c.NodeID] {
			continue
		}
		if !ping(c) {
			continue
		}
		chosen = append(chosen, c)
		chosenSet[c.NodeID] = true
	}

	if len(chosen) < need {
		return nil, fmt.Errorf("%w: only %d live relayers found, need %d",
			ErrNoRelayersAvailable, len(chosen), need)
	}
	return chosen, nil
}

// contactFromRecord собирает Contact из self-записи узла в DHT,
// если получателя ещё нет в таблице маршрутизации.
func contactFromRecord(rec *dht.NodeRecord) *routing.Contact {
	if rec == nil || len(rec.Addresses) == 0 {
		return nil
	}
	host, portStr, err := net.SplitHostPort(rec.Addresses[0])
	if err != nil {
		return nil
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return nil
	}
	c := &routing.Contact{
		NodeID:            rec.NodeID,
		IdentityAlgorithm: "ed25519",
		IdentityPublicKey: rec.IdentityPublicKey,
		Host:              host,
		Port:              uint16(port),
	}
	if err := c.Validate(); err != nil {
		return nil
	}
	return c
}

// SendViaTunnel отправляет E2E-зашифрованные данные через существующий туннель.
// При недоступности маршрута туннель переводится в DEGRADED, восстановление
// выполнит фоновая проверка живости (E5-6).
//
// Генерирует message_id и записывает доставку в историю (E5-5).
func (n *Node) SendViaTunnel(tunnelID string, plaintext []byte) error {
	messageID := uuid.New().String()
	seq, err := n.sendAppMessage(tunnelID, messageID, "", plaintext)
	n.msgHistory.TrackOutgoing(&tunnel.Delivery{
		MessageID: messageID,
		TunnelID:  tunnelID,
		Seq:       seq,
		State:     tunnel.DeliveryPending,
		SentAt:    time.Now(),
	})
	n.msgHistory.Complete(messageID, err == nil, errString(err))
	return err
}

// errString — текстовое представление ошибки для истории (пусто при nil).
func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// SendViaTunnelWithID отправляет сообщение с указанным message_id через
// конкретный туннель (без пула). Повторная отправка того же message_id
// детектируется получателем как дубль и не обрабатывается вторично (E5-5).
// Используется для идемпотентного повтора, когда ACK не был получен.
func (n *Node) SendViaTunnelWithID(tunnelID, messageID string, plaintext []byte) error {
	seq, err := n.sendAppMessage(tunnelID, messageID, "", plaintext)
	n.msgHistory.TrackOutgoing(&tunnel.Delivery{
		MessageID: messageID,
		TunnelID:  tunnelID,
		Seq:       seq,
		State:     tunnel.DeliveryPending,
		SentAt:    time.Now(),
	})
	n.msgHistory.Complete(messageID, err == nil, errString(err))
	return err
}

// sendAppMessage отправляет прикладное сообщение по заданному туннелю.
// message_id — уникальный идентификатор (E5-5); при повторной отправке
// того же message_id получатель отбрасывает дубль. Запись истории
// создаётся здесь, завершается — у вызывающего (пул может повторить
// попытку по другому туннелю с тем же message_id).
// sendAppMessage отправляет прикладное сообщение по заданному туннелю.
// message_id — уникальный идентификатор (E5-5); при повторной отправке
// того же message_id получатель отбрасывает дубль. Возвращает seq,
// под которым сообщение ушло. Историю доставки ведёт вызывающий:
// пул может повторить попытку по другому туннелю с тем же message_id,
// поэтому запись создаётся и закрывается ровно один раз на операцию.
func (n *Node) sendAppMessage(tunnelID, messageID, kind string, plaintext []byte) (uint64, error) {
	tun, ok := n.tunnels.Get(tunnelID)
	if !ok {
		return 0, tunnel.ErrTunnelNotFound
	}
	state, _ := n.tunnels.State(tunnelID)
	if state != tunnel.StateActive {
		return 0, fmt.Errorf("tunnel not active: state=%d", state)
	}

	if len(tun.Relayers) == 0 {
		return 0, errors.New("no relayers in tunnel")
	}

	contact := n.findContact(tun.Relayers[0])
	if contact == nil && len(tun.RouteContacts) > 0 {
		contact = tun.RouteContacts[0]
	}
	if contact == nil {
		n.markTunnelDegraded(tunnelID, "delivery")
		return 0, errors.New("first relayer not in table")
	}

	seq := tun.NextSentSeq()
	dataMsg := protocol.TunnelData{
		TunnelID:  tunnelID,
		MessageID: messageID,
		Seq:       seq,
		Kind:      kind,
		TTL:       uint32(n.cfg.TunnelHopLimit),
	}

	payload, err := encryptTunnelPayloadE2E(tun.MyEphPriv, tun.PeerEphPub, plaintext, tunnelDataAAD(dataMsg))
	if err != nil {
		return seq, err
	}
	dataMsg.Payload = base64.StdEncoding.EncodeToString(payload)

	resp, err := n.rpc.SendRequest(contact.Addr(), protocol.MsgTunnelData, dataMsg, n.cfg.TunnelDataTimeout(), contact.NodeID)
	if err != nil {
		n.markTunnelDegraded(tunnelID, "delivery")
		return seq, err
	}
	if resp.Type != protocol.MsgTunnelAck {
		n.markTunnelDegraded(tunnelID, "delivery")
		return seq, errors.New("unexpected response to TunnelData")
	}

	var ack protocol.TunnelAck
	if err := protocol.DecodePayload(resp.Payload, &ack); err != nil {
		return seq, err
	}
	if !validTunnelAck(ack, dataMsg) {
		n.markTunnelDegraded(tunnelID, "delivery")
		return seq, errors.New("tunnel data not received by dest")
	}

	n.logger.Debug("sent via tunnel",
		"tunnel_id", tunnelID,
		"message_id", messageID,
		"seq", seq,
		"bytes", len(payload),
	)
	return seq, nil
}

// SendApplicationMessage — E5-5 + E5-8: отправляет прикладное сообщение
// через пул туннелей к dest. Убеждается, что пул содержит как минимум
// TunnelPool() активных туннелей; если один из них деградирует —
// переключается на следующий туннель пула. Прямая отправка к dest
// без туннеля не выполняется (E5-8).
func (n *Node) SendApplicationMessage(dest routing.NodeID, plaintext []byte) (string, error) {
	return n.sendApplication(dest, "", plaintext)
}

func (n *Node) sendApplication(dest routing.NodeID, kind string, plaintext []byte) (string, error) {
	if err := n.EnsureTunnelPool(dest); err != nil {
		return "", err
	}

	messageID := uuid.New().String()
	tried := map[string]bool{}
	var lastErr error
	var usedTunnel string
	var usedSeq uint64

	for {
		tid, ok := n.tunnels.NextTunnelForDest(n.self.NodeID, dest)
		if !ok || tried[tid] {
			break
		}
		tried[tid] = true
		n.logger.Info("automatic route selected", "tunnel_id", tid, "message_id", messageID)

		seq, err := n.sendAppMessage(tid, messageID, kind, plaintext)
		if err != nil {
			lastErr = err
			n.logger.Warn("tunnel send failed, switching within pool",
				"tunnel_id", tid, "message_id", messageID, "err", err)
			continue
		}
		usedTunnel, usedSeq = tid, seq
		n.msgHistory.TrackOutgoing(&tunnel.Delivery{
			MessageID: messageID,
			TunnelID:  tid,
			Seq:       seq,
			State:     tunnel.DeliveryPending,
			SentAt:    time.Now(),
		})
		n.msgHistory.Complete(messageID, true, "")
		n.logger.Info("automatic route acknowledged", "tunnel_id", tid, "message_id", messageID)
		return messageID, nil
	}

	if lastErr == nil {
		lastErr = errors.New("no active tunnels in pool")
	}
	n.msgHistory.TrackOutgoing(&tunnel.Delivery{
		MessageID: messageID,
		TunnelID:  usedTunnel,
		Seq:       usedSeq,
		State:     tunnel.DeliveryPending,
		SentAt:    time.Now(),
	})
	n.msgHistory.Complete(messageID, false, lastErr.Error())
	return "", fmt.Errorf("all pool tunnels failed: %w", lastErr)
}

// EnsureTunnelPool — E5-8: гарантирует, что у инициатора существует
// как минимум TunnelPool() активных туннелей к dest. Получатель помечается
// как пулевой: фоновый контур живости поддерживает этот размер.
// Новые туннели предпочитают ещё не задействованные узлы (path diversity),
// но при нехватке свободных кандидатов используют уже занятые.
func (n *Node) EnsureTunnelPool(dest routing.NodeID) error {
	n.tunnels.MarkPoolDest(dest)
	target := n.cfg.TunnelPool()
	active := n.tunnels.ActiveTunnelsForDest(n.self.NodeID, dest)
	var firstErr error

	for len(active) < target {
		avoid := n.tunnels.RelayersForDest(n.self.NodeID, dest)
		tun, err := n.buildTunnel(dest, nil, avoid)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			n.logger.Warn("pool tunnel build failed",
				"dest", logging.ShortBytes(dest[:]),
				"active", len(active), "target", target,
				"err", err.Error())
			break
		}
		active = append(active, tun.ID)
	}

	// Частичный успех допустим: если есть хотя бы один ACTIVE-туннель,
	// отправка возможна; недостающие попробуем достроить в фоновом контуре.
	if len(active) == 0 {
		if firstErr != nil {
			return firstErr
		}
		return errors.New("ensure tunnel pool: no active tunnels and no error")
	}
	return nil
}

// findContact ищет контакт в локальной таблице.
func (n *Node) findContact(id routing.NodeID) *routing.Contact {
	for _, c := range n.table.AllContacts() {
		if c.NodeID == id {
			return c
		}
	}
	return nil
}

// ---- Контур восстановления (E5-6) ----

// tunnelHealthLoop периодически проверяет живость ретрансляторов активных
// туннелей, где этот узел — инициатор. Отказ ретранслятора переводит туннель
// в DEGRADED и запускает автоматическое построение нового маршрута.
func (n *Node) tunnelHealthLoop() {
	interval := n.cfg.TunnelHealthInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopTunnelHealth:
			return
		case <-ticker.C:
			n.files.expire(time.Now())
			n.checkOwnedTunnels()
			n.replenishPools()
		}
	}
}

// checkOwnedTunnels проверяет все туннели, инициатором которых является узел.
func (n *Node) checkOwnedTunnels() {
	for _, tun := range n.tunnels.List() {
		if tun.Source != n.self.NodeID {
			continue
		}
		state, ok := n.tunnels.State(tun.ID)
		if !ok || (state != tunnel.StateActive && state != tunnel.StateDegraded) {
			continue
		}
		dead := n.deadRelayers(tun)
		if len(dead) == 0 {
			if state == tunnel.StateDegraded {
				// Маршрут снова жив (ретранслятор вернулся) — поднимамем статус.
				n.tunnels.SetState(tun.ID, tunnel.StateActive)
			}
			continue
		}
		n.logger.Warn("relayer down, tunnel degraded",
			"tunnel_id", tun.ID,
			"dead_relayers", len(dead),
		)
		n.markTunnelDegraded(tun.ID, "health")
		n.rebuildDegradedTunnel(tun, dead)
	}
}

// deadRelayers возвращает NodeID ретрансляторов, не ответивших на PING.
func (n *Node) deadRelayers(tun *tunnel.Tunnel) []routing.NodeID {
	var dead []routing.NodeID
	for i, id := range tun.Relayers {
		c := n.findContact(id)
		if c == nil && i < len(tun.RouteContacts) {
			c = tun.RouteContacts[i]
		}
		if c == nil {
			dead = append(dead, id)
			continue
		}
		if !n.probeRelayer(c) && n.relayFailureStreak(id) >= n.cfg.RelayFailureThreshold {
			dead = append(dead, id)
		}
	}
	return dead
}

// rebuildDegradedTunnel строит новый маршрут без мёртвых узлов, затем
// закрывает деградированный туннель (E5-6: автоматическое восстановление
// без ручной правки адресов).
func (n *Node) rebuildDegradedTunnel(tun *tunnel.Tunnel, dead []routing.NodeID) {
	fresh, err := n.BuildTunnelExcluding(tun.Dest, dead)
	if err != nil {
		n.logger.Warn("tunnel rebuild failed",
			"tunnel_id", tun.ID,
			"err", err.Error(),
		)
		return
	}

	n.logger.Info("tunnel rebuilt",
		"old_tunnel_id", tun.ID,
		"new_tunnel_id", fresh.ID,
	)
	n.tunnels.SetState(tun.ID, tunnel.StateClosing)
	n.tunnels.Remove(tun.ID)
}

// replenishPools — E5-8: пополняет до настроенного размера только те пулы
// туннелей, которые были явно запрошены (SendApplicationMessage или
// EnsureTunnelPool помечают dest через MarkPoolDest). Одиночные туннели,
// построенные через BuildTunnel, не трогаются.
func (n *Node) replenishPools() {
	for _, dest := range n.tunnels.PoolDests() {
		if err := n.EnsureTunnelPool(dest); err != nil {
			n.logger.Warn("pool replenish failed",
				"dest", logging.ShortBytes(dest[:]),
				"err", err.Error(),
			)
		}
	}
}

// ---- Хендлеры входящих туннельных сообщений ----

// HandleTunnelBuild — узел принят в цепочку как ретранслятор.
// Ретранслятор запоминает маршрут и изучает адреса всех участников
// цепочки, чтобы уметь пересылать данные и служебные сообщения.
func (n *Node) HandleTunnelBuild(ctx *rpc.ConnContext, f *transport.Frame) *transport.Frame {
	var req protocol.TunnelBuildRequest
	if err := protocol.DecodePayload(f.Payload, &req); err != nil {
		return n.buildFrame(protocol.MsgTunnelBuildResponse, f.RequestID, protocol.TunnelBuildResponse{
			Error: "bad_payload",
		})
	}

	sender, err := authenticatedContact(ctx, req.Sender)
	if err != nil {
		return n.buildFrame(protocol.MsgTunnelBuildResponse, f.RequestID, protocol.TunnelBuildResponse{
			TunnelID: req.TunnelID,
			Error:    "bad_sender",
		})
	}
	destContact, err := contactFromWire(req.Dest)
	if err != nil {
		return n.buildFrame(protocol.MsgTunnelBuildResponse, f.RequestID, protocol.TunnelBuildResponse{
			TunnelID: req.TunnelID,
			Error:    "bad_dest",
		})
	}

	chain, chainIDs, err := parseContactChain(req.Relayers)
	if err != nil {
		return n.buildFrame(protocol.MsgTunnelBuildResponse, f.RequestID, protocol.TunnelBuildResponse{
			TunnelID: req.TunnelID,
			Error:    "bad_relayers",
		})
	}

	if !containsNodeID(chainIDs, n.self.NodeID) {
		return n.buildFrame(protocol.MsgTunnelBuildResponse, f.RequestID, protocol.TunnelBuildResponse{
			TunnelID: req.TunnelID,
			Error:    "not_a_relayer",
		})
	}

	// Изучаем адреса участников цепочки — next hop должен быть достижим.
	n.table.AddOrUpdate(sender)
	n.table.AddOrUpdate(destContact)
	for _, c := range chain {
		n.table.AddOrUpdate(c)
	}

	ttl := time.Duration(req.TTLMs) * time.Millisecond
	if ttl <= 0 || ttl > n.cfg.TunnelTTL() {
		ttl = n.cfg.TunnelTTL()
	}

	tun := &tunnel.Tunnel{
		ID:            req.TunnelID,
		Source:        sender.NodeID,
		Dest:          destContact.NodeID,
		Relayers:      chainIDs,
		RouteContacts: chain,
		DestContact:   destContact,
		State:         tunnel.StateActive,
		CreatedAt:     time.Now(),
		TTL:           ttl,
	}

	if _, exists := n.tunnels.Get(req.TunnelID); exists {
		n.tunnels.SetState(req.TunnelID, tunnel.StateActive)
	} else if err := n.tunnels.Add(tun); err != nil {
		n.logger.Warn("tunnel registration rejected",
			"tunnel_id", req.TunnelID,
			"err", err.Error(),
		)
		return n.buildFrame(protocol.MsgTunnelBuildResponse, f.RequestID, protocol.TunnelBuildResponse{
			TunnelID: req.TunnelID,
			Error:    "registration_failed",
		})
	}

	n.logger.Debug("tunnel build accepted (relayer)",
		"tunnel_id", req.TunnelID,
		"from", logging.ShortBytes(sender.NodeID[:]),
	)

	return n.buildFrame(protocol.MsgTunnelBuildResponse, f.RequestID, protocol.TunnelBuildResponse{
		TunnelID: req.TunnelID,
		Accepted: true,
	})
}

// HandleTunnelRegister — служебное сообщение, идущее строго по цепочке
// ретрансляторов. Ретранслятор пересылает его следующему хопу, получатель
// регистрирует туннель со своими E2E-ключами.
func (n *Node) HandleTunnelRegister(ctx *rpc.ConnContext, f *transport.Frame) *transport.Frame {
	var msg protocol.TunnelRegister
	if err := protocol.DecodePayload(f.Payload, &msg); err != nil {
		return n.errorFrame(f.RequestID, "bad_payload", err.Error())
	}

	if msg.TTL == 0 {
		return n.errorFrame(f.RequestID, "ttl_exhausted", "ttl=0")
	}

	sender, err := contactFromWire(msg.Sender)
	if err != nil {
		return n.errorFrame(f.RequestID, "bad_sender", err.Error())
	}
	destContact, err := contactFromWire(msg.Dest)
	if err != nil {
		return n.errorFrame(f.RequestID, "bad_dest", err.Error())
	}
	chain, chainIDs, err := parseContactChain(msg.Relayers)
	if err != nil {
		return n.errorFrame(f.RequestID, "bad_relayers", err.Error())
	}

	signed, err := registerTranscript(msg)
	if err != nil || !ed25519.Verify(sender.IdentityPublicKey, signed, msg.Signature) {
		return n.errorFrame(f.RequestID, "bad_signature", "invalid tunnel registration signature")
	}
	if !n.validTunnelPredecessor(ctx, sender.NodeID, destContact.NodeID, chainIDs) {
		return n.errorFrame(f.RequestID, "bad_hop", "registration arrived from unexpected hop")
	}
	if destContact.NodeID != n.self.NodeID {
		known, ok := n.tunnels.Get(msg.TunnelID)
		if !ok || known.Source != sender.NodeID || known.Dest != destContact.NodeID || !slices.Equal(known.Relayers, chainIDs) {
			return n.errorFrame(f.RequestID, "bad_route", "unknown or mismatched route")
		}
	}

	// Мы — получатель: создаём туннель со своими ключами.
	if destContact.NodeID == n.self.NodeID {
		ephPub, err := base64.StdEncoding.DecodeString(msg.SourceEphPub)
		if err != nil || len(ephPub) != 32 {
			return n.errorFrame(f.RequestID, "bad_source_eph_pub", "invalid X25519 public key")
		}
		ttl := n.cfg.TunnelTTL()
		tun := &tunnel.Tunnel{
			ID:         msg.TunnelID,
			Source:     sender.NodeID,
			Dest:       n.self.NodeID,
			Relayers:   chainIDs,
			State:      tunnel.StateActive,
			CreatedAt:  time.Now(),
			TTL:        ttl,
			MyEphPriv:  n.e2ePriv,
			MyEphPub:   n.e2ePub,
			PeerEphPub: ephPub,
		}
		if _, exists := n.tunnels.Get(msg.TunnelID); exists {
			n.tunnels.SetState(msg.TunnelID, tunnel.StateActive)
		} else if err := n.tunnels.Add(tun); err != nil {
			return n.buildFrame(protocol.MsgTunnelRegisterResponse, f.RequestID, protocol.TunnelRegisterResponse{
				TunnelID: msg.TunnelID,
				Error:    err.Error(),
			})
		}
		n.logger.Info("tunnel registered at dest",
			"tunnel_id", msg.TunnelID,
			"from", logging.ShortBytes(sender.NodeID[:]),
		)
		return n.buildFrame(protocol.MsgTunnelRegisterResponse, f.RequestID, protocol.TunnelRegisterResponse{
			TunnelID: msg.TunnelID,
			Accepted: true,
		})
	}

	// Мы — ретранслятор: пересылаем по цепочке.
	nextContact, err := n.nextHop(msg.TunnelID, chainIDs, chain, destContact)
	if err != nil {
		return n.errorFrame(f.RequestID, "next_not_found", err.Error())
	}

	msg.TTL--
	resp, err := n.rpc.SendRequest(nextContact.Addr(), protocol.MsgTunnelRegister, msg, n.cfg.TunnelDataTimeout(), nextContact.NodeID)
	if err != nil {
		return n.errorFrame(f.RequestID, "relay_failed", err.Error())
	}
	if resp.Type != protocol.MsgTunnelRegisterResponse {
		return n.errorFrame(f.RequestID, "bad_register_ack", "expected register response")
	}
	var p protocol.TunnelRegisterResponse
	if err := protocol.DecodePayload(resp.Payload, &p); err != nil {
		return n.errorFrame(f.RequestID, "bad_register_payload", err.Error())
	}
	return n.buildFrame(protocol.MsgTunnelRegisterResponse, f.RequestID, p)
}

// HandleTunnelData — ретранслятор пересылает данные по цепочке,
// получатель расшифровывает E2E-payload и подтверждает доставку.
func (n *Node) HandleTunnelData(ctx *rpc.ConnContext, f *transport.Frame) *transport.Frame {
	var msg protocol.TunnelData
	if err := protocol.DecodePayload(f.Payload, &msg); err != nil {
		return n.errorFrame(f.RequestID, "bad_payload", err.Error())
	}

	if msg.TTL == 0 {
		return n.errorFrame(f.RequestID, "ttl_exhausted", "ttl=0")
	}

	tun, ok := n.tunnels.Get(msg.TunnelID)
	if !ok {
		return n.errorFrame(f.RequestID, "tunnel_not_found", "unknown tunnel id")
	}

	if !n.validTunnelPredecessor(ctx, tun.Source, tun.Dest, tun.Relayers) {
		return n.errorFrame(f.RequestID, "bad_hop", "data arrived from unexpected hop")
	}

	// Мы получатель — расшифровываем E2E-payload.
	if tun.Dest == n.self.NodeID {
		payload, err := base64.StdEncoding.DecodeString(msg.Payload)
		if err != nil {
			return n.errorFrame(f.RequestID, "bad_payload", err.Error())
		}

		plaintext, err := decryptTunnelPayloadE2E(tun.MyEphPriv, tun.PeerEphPub, payload, tunnelDataAAD(msg))
		if err != nil {
			return n.errorFrame(f.RequestID, "decrypt_failed", err.Error())
		}

		switch msg.Kind {
		case "":
		case fileBlockKind:
			if err := n.files.receive(n.cfg.NodeStateDir, tun.Source, plaintext); err != nil {
				return n.errorFrame(f.RequestID, "file_block_rejected", err.Error())
			}
		default:
			return n.errorFrame(f.RequestID, "unknown_application_kind", "unsupported application kind")
		}

		// Дедупликация прикладного сообщения (E5-5): основной ключ —
		// message_id на уровне узла-получателя (повтор может прийти по
		// любому туннелю пула). seq остаётся резервным механизмом для
		// сообщений без message_id.
		duplicate := false
		if msg.MessageID != "" {
			duplicate = !n.msgHistory.MarkReceived(msg.MessageID)
			tun.NoteReceived(msg.Seq)
		} else {
			duplicate = !tun.NoteReceived(msg.Seq)
		}
		if duplicate {
			n.msgHistory.TrackIncoming(&tunnel.ReceivedRecord{
				MessageID:  msg.MessageID,
				TunnelID:   msg.TunnelID,
				Seq:        msg.Seq,
				Duplicate:  true,
				ReceivedAt: time.Now(),
			})
			n.logger.Debug("duplicate tunnel data ignored",
				"tunnel_id", msg.TunnelID,
				"message_id", msg.MessageID,
				"seq", msg.Seq,
			)
			return n.buildFrame(protocol.MsgTunnelAck, f.RequestID, protocol.TunnelAck{
				TunnelID:      msg.TunnelID,
				MessageID:     msg.MessageID,
				Seq:           msg.Seq,
				Received:      true,
				DeliveredAtMs: uint64(time.Now().UnixMilli()),
			})
		}
		n.msgHistory.TrackIncoming(&tunnel.ReceivedRecord{
			MessageID:  msg.MessageID,
			TunnelID:   msg.TunnelID,
			Seq:        msg.Seq,
			PlainBytes: len(plaintext),
			ReceivedAt: time.Now(),
		})
		n.logger.Info("tunnel data received (we are dest)",
			"tunnel_id", msg.TunnelID,
			"message_id", msg.MessageID,
			"seq", msg.Seq,
			"bytes", len(plaintext),
		)
		return n.buildFrame(protocol.MsgTunnelAck, f.RequestID, protocol.TunnelAck{
			TunnelID:      msg.TunnelID,
			MessageID:     msg.MessageID,
			Seq:           msg.Seq,
			Received:      true,
			DeliveredAtMs: uint64(time.Now().UnixMilli()),
		})
	}

	// Мы ретранслятор — пересылаем следующему хопу цепочки.
	chainIDs := tun.Relayers
	nextContact, err := n.nextHop(msg.TunnelID, chainIDs, tun.RouteContacts, tun.DestContact)
	if err != nil {
		return n.errorFrame(f.RequestID, "next_not_found", err.Error())
	}

	msg.TTL--
	resp, err := n.rpc.SendRequest(nextContact.Addr(), protocol.MsgTunnelData, msg, n.cfg.TunnelDataTimeout(), nextContact.NodeID)
	if err != nil {
		return n.errorFrame(f.RequestID, "relay_failed", err.Error())
	}
	if resp.Type != protocol.MsgTunnelAck {
		return n.errorFrame(f.RequestID, "bad_relay_ack", "expected ack")
	}

	var ack protocol.TunnelAck
	if err := protocol.DecodePayload(resp.Payload, &ack); err != nil || !validTunnelAck(ack, msg) {
		return n.errorFrame(f.RequestID, "bad_relay_ack", "acknowledgement does not match data")
	}

	n.logger.Debug("tunnel data relayed",
		"tunnel_id", msg.TunnelID,
		"message_id", msg.MessageID,
		"seq", msg.Seq,
		"next", logging.ShortBytes(nextContact.NodeID[:]),
	)

	return n.buildFrame(protocol.MsgTunnelAck, f.RequestID, ack)
}

// nextHop определяет, кому пересылать сообщение дальше: следующий по цепочке
// ретранслятор или получатель. fallbackContacts используются, когда своего
// туннеля ещё нет (служебные сообщения до регистрации).
func (n *Node) nextHop(tunnelID string, chainIDs []routing.NodeID, fallbackContacts []*routing.Contact, fallbackDest *routing.Contact) (*routing.Contact, error) {
	nextIdx := -1
	for i, r := range chainIDs {
		if r == n.self.NodeID {
			nextIdx = i + 1
			break
		}
	}
	if nextIdx < 0 {
		return nil, errors.New("this node is not in the path")
	}

	var nextNode routing.NodeID
	var nextContact *routing.Contact
	if nextIdx < len(chainIDs) {
		nextNode = chainIDs[nextIdx]
		nextContact = n.findContact(nextNode)
		if nextContact == nil && fallbackContacts != nil {
			for _, c := range fallbackContacts {
				if c.NodeID == nextNode {
					nextContact = c
					break
				}
			}
		}
	} else {
		// Следующий — получатель.
		if fallbackDest != nil {
			nextNode = fallbackDest.NodeID
			nextContact = fallbackDest
		} else if tun, ok := n.tunnels.Get(tunnelID); ok {
			nextNode = tun.Dest
			nextContact = n.findContact(nextNode)
		}
	}

	if nextContact == nil {
		return nil, fmt.Errorf("next hop %s not reachable", logging.ShortBytes(nextNode[:]))
	}
	return nextContact, nil
}

// sendTunnelBuild отправляет BuildRequest одному ретранслятору.
func (n *Node) sendTunnelBuild(c *routing.Contact, req protocol.TunnelBuildRequest) (bool, error) {
	resp, err := n.rpc.SendRequest(c.Addr(), protocol.MsgTunnelBuildRequest, req, n.cfg.TunnelDataTimeout(), c.NodeID)
	if err != nil {
		return false, err
	}
	if resp.Type != protocol.MsgTunnelBuildResponse {
		return false, errors.New("unexpected response type")
	}
	var p protocol.TunnelBuildResponse
	if err := protocol.DecodePayload(resp.Payload, &p); err != nil {
		return false, err
	}
	return p.Accepted, nil
}

// sendTunnelRegister отправляет Register первому ретранслятору цепочки.
func (n *Node) sendTunnelRegister(firstRelayer *routing.Contact, reg protocol.TunnelRegister) (bool, error) {
	resp, err := n.rpc.SendRequest(firstRelayer.Addr(), protocol.MsgTunnelRegister, reg, n.cfg.TunnelDataTimeout(), firstRelayer.NodeID)
	if err != nil {
		return false, err
	}
	if resp.Type != protocol.MsgTunnelRegisterResponse {
		return false, fmt.Errorf("unexpected response type 0x%02x", resp.Type)
	}
	var p protocol.TunnelRegisterResponse
	if err := protocol.DecodePayload(resp.Payload, &p); err != nil {
		return false, err
	}
	return p.Accepted, nil
}

// parseContactChain декодирует цепочку ретрансляторов из wire-контактов.
func parseContactChain(wires []protocol.ContactWire) ([]*routing.Contact, []routing.NodeID, error) {
	contacts := make([]*routing.Contact, 0, len(wires))
	ids := make([]routing.NodeID, 0, len(wires))
	for _, w := range wires {
		c, err := contactFromWire(w)
		if err != nil {
			return nil, nil, err
		}
		contacts = append(contacts, c)
		ids = append(ids, c.NodeID)
	}
	return contacts, ids, nil
}

// containsNodeID проверяет наличие NodeID в цепочке.
func containsNodeID(ids []routing.NodeID, target routing.NodeID) bool {
	for _, id := range ids {
		if id == target {
			return true
		}
	}
	return false
}

// ---- E2E-шифрование payload через X25519 ----
//
// Инициатор генерирует эфемерную X25519-пару, получатель использует свой
// долговременный ключ (опубликован в DHT self-записью). Ретрансляторы видят
// только эфемерный публичный ключ и шифротекст (E5-4).

// encryptTunnelPayloadE2E шифрует payload для dest через ECDH X25519.
func encryptTunnelPayloadE2E(sourceEphPriv, destEphPub, plaintext, aad []byte) ([]byte, error) {
	shared, err := crypto.ComputeSharedSecret(sourceEphPriv, destEphPub)
	if err != nil {
		return nil, err
	}
	sendKey, _, err := crypto.DeriveKeys(shared, []byte("tunnel-e2e"), []byte("p2p-tunnel-v1"), true)
	if err != nil {
		return nil, err
	}

	nonce := make([]byte, crypto.NonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	ct, err := crypto.Encrypt(sendKey, nonce, plaintext, aad)
	if err != nil {
		return nil, err
	}
	return append(nonce, ct...), nil
}

// decryptTunnelPayloadE2E расшифровывает payload на стороне получателя.
func decryptTunnelPayloadE2E(destEphPriv, sourceEphPub, payload, aad []byte) ([]byte, error) {
	shared, err := crypto.ComputeSharedSecret(destEphPriv, sourceEphPub)
	if err != nil {
		return nil, err
	}
	_, recvKey, err := crypto.DeriveKeys(shared, []byte("tunnel-e2e"), []byte("p2p-tunnel-v1"), false)
	if err != nil {
		return nil, err
	}

	if len(payload) < crypto.NonceSize {
		return nil, errors.New("payload too short")
	}
	nonce := payload[:crypto.NonceSize]
	ct := payload[crypto.NonceSize:]
	return crypto.Decrypt(recvKey, nonce, ct, aad)
}

func (n *Node) markTunnelDegraded(id, source string) {
	if n.tunnels.MarkDegraded(id) {
		n.logger.Info("tunnel failure detected", "tunnel_id", id, "source", source)
	}
}

func registerTranscript(reg protocol.TunnelRegister) ([]byte, error) {
	reg.Signature = nil
	reg.TTL = 0 // decremented at each hop
	data, err := protocol.EncodePayload(reg)
	return append([]byte("p2p-tunnel-register-v1\x00"), data...), err
}

func (n *Node) validTunnelPredecessor(ctx *rpc.ConnContext, source, dest routing.NodeID, relays []routing.NodeID) bool {
	previous := source
	for _, relay := range relays {
		if relay == n.self.NodeID {
			return matchesSession(ctx, previous)
		}
		previous = relay
	}
	return n.self.NodeID == dest && matchesSession(ctx, previous)
}

func tunnelDataAAD(data protocol.TunnelData) []byte {
	// Encoding a struct of fixed JSON fields is unambiguous. TTL is mutable.
	metadata := struct {
		TunnelID, MessageID, Kind string
		Seq                       uint64
	}{data.TunnelID, data.MessageID, data.Kind, data.Seq}
	bytes, _ := protocol.EncodePayload(metadata)
	return append([]byte("p2p-tunnel-data-v1\x00"), bytes...)
}

func validTunnelAck(ack protocol.TunnelAck, data protocol.TunnelData) bool {
	return ack.Received && ack.TunnelID == data.TunnelID &&
		ack.MessageID == data.MessageID && ack.Seq == data.Seq
}
