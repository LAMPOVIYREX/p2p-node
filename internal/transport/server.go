package transport

import (
	"fmt"
	"log/slog"
	"net"
	"sync"

	"github.com/LAMPOVIYREX/p2p-node/internal/identity"
	"github.com/LAMPOVIYREX/p2p-node/internal/logging"
	"github.com/LAMPOVIYREX/p2p-node/internal/session"
)

type ConnHandler func(*Conn)

type Server struct {
	listener        net.Listener
	handler         ConnHandler
	logger          *slog.Logger
	maxPayload      uint32
	expectedVersion uint8
	identity        *identity.Identity

	// Активные входящие соединения. Stop/Close обязан закрыть их, иначе
	// «остановленный» узел продолжит отвечать по уже установленным
	// соединениям и инъекция отказа (E5-6, E6-6) не будет корректной.
	mu      sync.Mutex
	conns   map[net.Conn]struct{}
	stopped bool
}

func NewServer(
	host string,
	port int,
	logger *slog.Logger,
	maxPayload uint32,
	expectedVersion uint8,
	id *identity.Identity,
	onConn ConnHandler,
) (*Server, error) {
	ln, err := net.Listen("tcp", fmt.Sprintf("%s:%d", host, port))
	if err != nil {
		return nil, err
	}
	if logger == nil {
		logger = logging.Discard()
	}
	return &Server{
		listener:        ln,
		handler:         onConn,
		logger:          logger,
		maxPayload:      maxPayload,
		expectedVersion: expectedVersion,
		identity:        id,
		conns:           make(map[net.Conn]struct{}),
	}, nil
}

func (s *Server) Addr() net.Addr { return s.listener.Addr() }

func (s *Server) Serve() {
	for {
		nc, err := s.listener.Accept()
		if err != nil {
			s.logger.Info("accept loop stopped", "err", err.Error())
			return
		}
		peer := nc.RemoteAddr().String()
		s.logger.Debug("incoming connection, starting handshake", "peer", peer)

		if !s.track(nc) {
			// Сервер уже остановлен — не принимаем соединение.
			_ = nc.Close()
			return
		}

		go func(nc net.Conn) {
			defer s.untrack(nc)

			measured := &handshakeWrites{Conn: nc}
			sess, peerID, err := session.ServerHandshake(measured, s.identity)
			s.logger.Debug("handshake bytes sent", "size", measured.sent, "completed", err == nil)
			if err != nil {
				s.logger.Warn("handshake failed", "peer", peer, "err", err.Error())
				_ = nc.Close()
				return
			}
			s.logger.Debug("handshake ok (server)",
				"peer", peer,
				"peer_id", logging.ShortBytes(peerID[:]),
				"session_id", sess.ID,
			)
			secureConn := session.NewSecureConn(nc, sess)
			s.handler(NewConn(secureConn, s.logger, s.maxPayload, s.expectedVersion))
			// Обработчик завершился — закрываем raw-соединение.
			_ = nc.Close()
		}(nc)
	}
}

// track добавляет соединение в активные. Возвращает false, если сервер
// уже остановлен — новое соединение принимать нельзя.
func (s *Server) track(nc net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return false
	}
	s.conns[nc] = struct{}{}
	return true
}

// untrack убирает соединение из активных.
func (s *Server) untrack(nc net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.conns, nc)
}

// Close останавливает accept-loop и рвёт все активные входящие соединения.
// Это имитация гибели процесса: узел перестаёт отвечать и по существующим
// соединениям, что корректно для сценариев инъекции отказа (E5-6, E6-6).
func (s *Server) Close() error {
	s.mu.Lock()
	s.stopped = true
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.conns = make(map[net.Conn]struct{})
	s.mu.Unlock()

	err := s.listener.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	return err
}
