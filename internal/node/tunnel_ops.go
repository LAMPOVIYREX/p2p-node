package node

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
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

// tunnelTTL — время жизни туннеля по умолчанию.
const tunnelTTL = 5 * time.Minute

// tunnelDataTTL — стартовое значение hop-limit для туннельных сообщений.
const tunnelDataTTL = 32

// nodeRecordDHTKey возвращает DHT-ключ self-записи узла с заданным NodeID.
// Совпадает со схемой dht.NodeRecord.DHTKey для записи без псевдонима.
func nodeRecordDHTKey(id routing.NodeID) [32]byte {
	return sha256.Sum256(append([]byte("node:"), id[:]...))
}

// BuildTunnel выбирает живые ретрансляторы, согласует их и возвращает
// туннель в состоянии ACTIVE.
func (n *Node) BuildTunnel(dest routing.NodeID) (*tunnel.Tunnel, error) {
	return n.buildTunnel(dest, nil)
}

// BuildTunnelExcluding строит туннель, не используя узлы из exclude.
// Применяется при автоматическом перестроении после отказа ретранслятора (E5-6).
func (n *Node) BuildTunnelExcluding(dest routing.NodeID, exclude []routing.NodeID) (*tunnel.Tunnel, error) {
	return n.buildTunnel(dest, exclude)
}

func (n *Node) buildTunnel(dest routing.NodeID, exclude []routing.NodeID) (*tunnel.Tunnel, error) {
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
	relayers, err := n.pickRelayers(dest, exclude, n.tunnels.MinRelayers)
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
		ID:         tid,
		Source:     n.self.NodeID,
		Dest:       dest,
		Relayers:   relayerIDs,
		State:      tunnel.StateBuilding,
		CreatedAt:  time.Now(),
		TTL:        tunnelTTL,
		MyEphPriv:  sourceEphPriv,
		MyEphPub:   sourceEphPub,
		PeerEphPub: destRecord.E2EPubKey,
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
		TTLMs:    uint64(tunnelTTL.Milliseconds()),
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
		TTL:          tunnelDataTTL,
	}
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
// Исключает self, dest и узлы из exclude; кандидат проверяется PING-ом,
// отказ логируется (E5-7).
func (n *Node) pickRelayers(dest routing.NodeID, exclude []routing.NodeID, need int) ([]*routing.Contact, error) {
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

	var chosen []*routing.Contact
	for _, c := range n.table.AllContacts() {
		if len(chosen) == need {
			break
		}
		if isExcluded(c.NodeID) {
			continue
		}
		if !n.pingContact(c) {
			n.logger.Warn("relayer candidate rejected: ping failed",
				"peer", logging.ShortBytes(c.NodeID[:]),
			)
			continue
		}
		chosen = append(chosen, c)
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
func (n *Node) SendViaTunnel(tunnelID string, plaintext []byte) error {
	tun, ok := n.tunnels.Get(tunnelID)
	if !ok {
		return tunnel.ErrTunnelNotFound
	}
	state, _ := n.tunnels.State(tunnelID)
	if state != tunnel.StateActive {
		return fmt.Errorf("tunnel not active: state=%d", state)
	}

	if len(tun.Relayers) == 0 {
		return errors.New("no relayers in tunnel")
	}

	payload, err := encryptTunnelPayloadE2E(tun.MyEphPriv, tun.PeerEphPub, plaintext)
	if err != nil {
		return err
	}

	contact := n.findContact(tun.Relayers[0])
	if contact == nil {
		n.tunnels.MarkDegraded(tunnelID)
		return errors.New("first relayer not in table")
	}

	seq := tun.NextSentSeq()
	dataMsg := protocol.TunnelData{
		TunnelID: tunnelID,
		Seq:      seq,
		Payload:  base64.StdEncoding.EncodeToString(payload),
		TTL:      tunnelDataTTL,
	}

	resp, err := n.rpc.SendRequest(contact.Addr(), protocol.MsgTunnelData, dataMsg, n.cfg.TunnelDataTimeout())
	if err != nil {
		// Ретранслятор не ответил — маршрут деградирован.
		n.tunnels.MarkDegraded(tunnelID)
		return err
	}
	if resp.Type != protocol.MsgTunnelAck {
		n.tunnels.MarkDegraded(tunnelID)
		return errors.New("unexpected response to TunnelData")
	}

	var ack protocol.TunnelAck
	if err := protocol.DecodePayload(resp.Payload, &ack); err != nil {
		return err
	}
	if !ack.Received {
		n.tunnels.MarkDegraded(tunnelID)
		return errors.New("tunnel data not received by dest")
	}

	n.logger.Debug("sent via tunnel",
		"tunnel_id", tunnelID,
		"seq", seq,
		"bytes", len(payload),
	)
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
			n.checkOwnedTunnels()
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
		n.tunnels.MarkDegraded(tun.ID)
		n.rebuildDegradedTunnel(tun, dead)
	}
}

// deadRelayers возвращает NodeID ретрансляторов, не ответивших на PING.
func (n *Node) deadRelayers(tun *tunnel.Tunnel) []routing.NodeID {
	var dead []routing.NodeID
	for _, id := range tun.Relayers {
		c := n.findContact(id)
		if c == nil || !n.pingContact(c) {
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

	sender, err := contactFromWire(req.Sender)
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
	if ttl <= 0 {
		ttl = tunnelTTL
	}

	tun := &tunnel.Tunnel{
		ID:        req.TunnelID,
		Source:    sender.NodeID,
		Dest:      destContact.NodeID,
		Relayers:  chainIDs,
		State:     tunnel.StateActive,
		CreatedAt: time.Now(),
		TTL:       ttl,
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

	n.table.AddOrUpdate(sender)
	n.table.AddOrUpdate(destContact)
	for _, c := range chain {
		n.table.AddOrUpdate(c)
	}

	// Мы — получатель: создаём туннель со своими ключами.
	if destContact.NodeID == n.self.NodeID {
		ephPub, err := base64.StdEncoding.DecodeString(msg.SourceEphPub)
		if err != nil || len(ephPub) != 32 {
			return n.errorFrame(f.RequestID, "bad_source_eph_pub", err.Error())
		}
		ttl := time.Duration(msg.TTL) * time.Second
		if ttl <= 0 {
			ttl = tunnelTTL
		}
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
	resp, err := n.rpc.SendRequest(nextContact.Addr(), protocol.MsgTunnelRegister, msg, n.cfg.TunnelDataTimeout())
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

	// Мы получатель — расшифровываем E2E-payload.
	if tun.Dest == n.self.NodeID {
		payload, err := base64.StdEncoding.DecodeString(msg.Payload)
		if err != nil {
			return n.errorFrame(f.RequestID, "bad_payload", err.Error())
		}
		if !tun.NoteReceived(msg.Seq) {
			// Дедупликация: повтор того же seq не обрабатывается вторично,
			// но подтверждение отдаётся.
			n.logger.Debug("duplicate tunnel data ignored",
				"tunnel_id", msg.TunnelID,
				"seq", msg.Seq,
			)
			return n.buildFrame(protocol.MsgTunnelAck, f.RequestID, protocol.TunnelAck{
				TunnelID: msg.TunnelID,
				Seq:      msg.Seq,
				Received: true,
			})
		}
		plaintext, err := decryptTunnelPayloadE2E(tun.MyEphPriv, tun.PeerEphPub, payload)
		if err != nil {
			return n.errorFrame(f.RequestID, "decrypt_failed", err.Error())
		}
		n.logger.Info("tunnel data received (we are dest)",
			"tunnel_id", msg.TunnelID,
			"seq", msg.Seq,
			"bytes", len(plaintext),
		)
		return n.buildFrame(protocol.MsgTunnelAck, f.RequestID, protocol.TunnelAck{
			TunnelID: msg.TunnelID,
			Seq:      msg.Seq,
			Received: true,
		})
	}

	// Мы ретранслятор — пересылаем следующему хопу цепочки.
	chainIDs := tun.Relayers
	nextContact, err := n.nextHop(msg.TunnelID, chainIDs, nil, nil)
	if err != nil {
		return n.errorFrame(f.RequestID, "next_not_found", err.Error())
	}

	msg.TTL--
	resp, err := n.rpc.SendRequest(nextContact.Addr(), protocol.MsgTunnelData, msg, n.cfg.TunnelDataTimeout())
	if err != nil {
		return n.errorFrame(f.RequestID, "relay_failed", err.Error())
	}
	if resp.Type != protocol.MsgTunnelAck {
		return n.errorFrame(f.RequestID, "bad_relay_ack", "expected ack")
	}

	n.logger.Debug("tunnel data relayed",
		"tunnel_id", msg.TunnelID,
		"seq", msg.Seq,
		"next", logging.ShortBytes(nextContact.NodeID[:]),
	)

	return n.buildFrame(protocol.MsgTunnelAck, f.RequestID, protocol.TunnelAck{
		TunnelID: msg.TunnelID,
		Seq:      msg.Seq,
		Received: true,
	})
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
	resp, err := n.rpc.SendRequest(c.Addr(), protocol.MsgTunnelBuildRequest, req, n.cfg.TunnelDataTimeout())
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
	resp, err := n.rpc.SendRequest(firstRelayer.Addr(), protocol.MsgTunnelRegister, reg, n.cfg.TunnelDataTimeout())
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
func encryptTunnelPayloadE2E(sourceEphPriv, destEphPub, plaintext []byte) ([]byte, error) {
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
	ct, err := crypto.Encrypt(sendKey, nonce, plaintext, nil)
	if err != nil {
		return nil, err
	}
	return append(nonce, ct...), nil
}

// decryptTunnelPayloadE2E расшифровывает payload на стороне получателя.
func decryptTunnelPayloadE2E(destEphPriv, sourceEphPub, payload []byte) ([]byte, error) {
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
	return crypto.Decrypt(recvKey, nonce, ct, nil)
}
