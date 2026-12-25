package vmagent

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
)

type envSlot struct {
	ready   chan struct{}
	once    sync.Once
	session *yamux.Session
}

// Hub accepts reverse mTLS connections from per-job EC2 agents and multiplexes
// controller-initiated HTTP requests over each agent's yamux session.
type Hub struct {
	ca     *CA
	ln     net.Listener
	logger *slog.Logger

	mu    sync.Mutex
	slots map[string]*envSlot

	closed chan struct{}
	wg     sync.WaitGroup
}

// NewHub binds a TLS listener on listenAddr authenticated by ca.
func NewHub(listenAddr string, ca *CA, advertiseHosts []string, logger *slog.Logger) (*Hub, error) {
	if logger == nil {
		logger = slog.Default()
	}
	serverCert, err := ca.IssueServerCert(advertiseHosts)
	if err != nil {
		return nil, fmt.Errorf("issue server cert: %w", err)
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    ca.Pool(),
	}
	ln, err := tls.Listen("tcp", listenAddr, tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", listenAddr, err)
	}
	h := &Hub{
		ca:     ca,
		ln:     ln,
		logger: logger,
		slots:  make(map[string]*envSlot),
		closed: make(chan struct{}),
	}
	h.wg.Add(1)
	go h.acceptLoop()
	return h, nil
}

// Addr returns the listener's bound network address.
func (h *Hub) Addr() net.Addr {
	return h.ln.Addr()
}

// Close stops accepting connections and tears down all active agent sessions.
func (h *Hub) Close() error {
	select {
	case <-h.closed:
		return nil
	default:
		close(h.closed)
	}
	err := h.ln.Close()

	h.mu.Lock()
	for id, slot := range h.slots {
		if slot.session != nil {
			_ = slot.session.Close()
		}
		delete(h.slots, id)
	}
	h.mu.Unlock()

	h.wg.Wait()
	return err
}

// Register creates an expected slot for envID before the EC2 instance boots.
func (h *Hub) Register(envID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.slots[envID]; !exists {
		h.slots[envID] = &envSlot{ready: make(chan struct{})}
	}
}

// Wait blocks until the agent for envID dials in and establishes a yamux session.
func (h *Hub) Wait(ctx context.Context, envID string) (*Client, error) {
	h.mu.Lock()
	slot, ok := h.slots[envID]
	h.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("environment %q is not registered on hub", envID)
	}

	select {
	case <-slot.ready:
		h.mu.Lock()
		sess := slot.session
		h.mu.Unlock()
		if sess == nil {
			return nil, fmt.Errorf("environment %q session closed before ready", envID)
		}
		return NewClient(sess), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-h.closed:
		return nil, errors.New("agent hub closed")
	}
}

// Unregister removes envID and closes any active session for it.
func (h *Hub) Unregister(envID string) {
	h.mu.Lock()
	slot, ok := h.slots[envID]
	if ok {
		delete(h.slots, envID)
	}
	h.mu.Unlock()

	if ok && slot.session != nil {
		_ = slot.session.Close()
	}
}

func (h *Hub) acceptLoop() {
	defer h.wg.Done()
	for {
		conn, err := h.ln.Accept()
		if err != nil {
			select {
			case <-h.closed:
				return
			default:
			}
			h.logger.Warn("hub accept error", "err", err)
			continue
		}
		h.wg.Add(1)
		go func(c net.Conn) {
			defer h.wg.Done()
			h.handleConn(c)
		}(conn)
	}
}

func (h *Hub) handleConn(conn net.Conn) {
	tlsConn, ok := conn.(*tls.Conn)
	if !ok {
		_ = conn.Close()
		return
	}
	_ = tlsConn.SetDeadline(time.Now().Add(15 * time.Second))
	if err := tlsConn.Handshake(); err != nil {
		h.logger.Warn("agent mTLS handshake failed", "remote", conn.RemoteAddr().String(), "err", err)
		_ = tlsConn.Close()
		return
	}
	_ = tlsConn.SetDeadline(time.Time{})

	state := tlsConn.ConnectionState()
	if len(state.PeerCertificates) == 0 {
		_ = tlsConn.Close()
		return
	}
	envID := state.PeerCertificates[0].Subject.CommonName

	ycfg := yamuxConfig()
	// Reverse tunnel: controller opens HTTP request streams, so controller is yamux.Client.
	sess, err := yamux.Client(tlsConn, ycfg)
	if err != nil {
		h.logger.Warn("init yamux client session failed", "env_id", envID, "err", err)
		_ = tlsConn.Close()
		return
	}

	h.mu.Lock()
	slot, expected := h.slots[envID]
	if !expected {
		h.mu.Unlock()
		h.logger.Warn("rejected unexpected agent connection", "env_id", envID, "remote", conn.RemoteAddr().String())
		_ = sess.Close()
		return
	}
	if slot.session != nil && !slot.session.IsClosed() {
		// Replace stale session if agent reconnected.
		_ = slot.session.Close()
	}
	slot.session = sess
	slot.once.Do(func() { close(slot.ready) })
	h.mu.Unlock()

	h.logger.Info("agent connected", "env_id", envID, "remote", conn.RemoteAddr().String())
}

// DialAndServe dials the controller over mTLS, wraps the connection in a yamux server
// (reverse tunnel), and serves httpHandler until the connection closes or ctx is canceled.
func DialAndServe(ctx context.Context, addr string, tlsCfg *tls.Config, handler http.Handler) error {
	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 15 * time.Second,
		},
		Config: tlsCfg,
	}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("dial controller %s: %w", addr, err)
	}

	// Reverse tunnel: agent accepts incoming HTTP request streams, so agent is yamux.Server.
	sess, err := yamux.Server(conn, yamuxConfig())
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("init yamux server: %w", err)
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 30 * time.Second,
	}

	go func() {
		<-ctx.Done()
		_ = sess.Close()
		_ = srv.Close()
	}()

	err = srv.Serve(sess)
	if err == nil || errors.Is(err, http.ErrServerClosed) || errors.Is(err, yamux.ErrSessionShutdown) || errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func yamuxConfig() *yamux.Config {
	cfg := yamux.DefaultConfig()
	cfg.EnableKeepAlive = true
	cfg.KeepAliveInterval = 15 * time.Second
	cfg.ConnectionWriteTimeout = 30 * time.Second
	cfg.LogOutput = io.Discard
	return cfg
}
