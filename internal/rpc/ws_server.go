package rpc

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/gorilla/websocket"
)

// WebSocket server defaults matching upstream ws-transport.ts.
const (
	DefaultWSMaxConnections    = 256
	DefaultWSPreAuthTimeout    = 10 * time.Second
	DefaultWSHeartbeatInterval = 15 * time.Second
	DefaultWSOutboundQueueSize = 256
)

// DeviceIdentity describes an authenticated paired device bound to a WebSocket.
type DeviceIdentity struct {
	DeviceID        string
	Scope           CallerScope
	Token           string
	DelegatedMobile bool
}

// DeviceResolver maps an auth token presented in e2ee_auth to a DeviceIdentity.
type DeviceResolver func(token string) (DeviceIdentity, bool)

// DeviceKeyVerifier validates an E2EE v2 device-key authentication proof
// (deviceId + deviceProofB64) bound to the session transcriptHashB64.
type DeviceKeyVerifier func(deviceID, proofB64, transcriptHashB64 string) (DeviceIdentity, bool)

type revokeHookRegistrar interface {
	OnDeviceRevoke(deviceID string, fn func())
}

type rxPeerRemover interface {
	RemoveRxPeer(peerKey string)
}

// WSServerOptions configures WSServer.
type WSServerOptions struct {
	Host              string
	Port              int
	FallbackPort      int
	PreferPinnedPort  bool
	RequirePinnedPort bool
	FallbackLadder    []int

	ServerKeyPair    KeyPair
	TransportContext E2EEV2Context
	HostLatch        contracts.E2EEHostLatch
	AuthManager      contracts.AuthManager
	ResolveDevice    DeviceResolver
	VerifyDeviceKey  DeviceKeyVerifier

	Router       *Router
	BinaryRouter *BinaryMuxRouter

	StaticRoot string
	StaticFS   fs.FS

	MaxConnections    int
	MaxFrameBytes     int
	PreAuthTimeout    time.Duration
	HeartbeatInterval time.Duration
	OutboundQueueSize int
	CheckOrigin       func(r *http.Request) bool
	OnConnectionReady func(connID string, dev DeviceIdentity)
	OnConnectionClose func(connID string, dev DeviceIdentity, hasOther bool)
}

type wsOutboundKind uint8

const (
	wsOutboundPlainText wsOutboundKind = iota
	wsOutboundSealedText
	wsOutboundSealedBinary
	wsOutboundClose
)

type wsOutboundItem struct {
	kind      wsOutboundKind
	text      string
	binary    []byte
	closeCode int
	reason    string
	flushed   chan struct{}
}

type wsClientConn struct {
	id             string
	conn           *websocket.Conn
	clientEndpoint string
	outCh          chan wsOutboundItem
	done       chan struct{}
	closeOnce  sync.Once
	connCtx    context.Context
	cancelConn context.CancelFunc
	dispSem    chan struct{}
	dispWG     sync.WaitGroup

	mu              sync.Mutex
	state           uint8 // 0=awaiting_hello, 1=awaiting_auth, 2=ready
	session         *V2Session
	device          DeviceIdentity
	caps            []string
	decryptFailures int
	closed          bool
}

const (
	wsStateAwaitingHello uint8 = 0
	wsStateAwaitingAuth  uint8 = 1
	wsStateReady         uint8 = 2
)

func (c *wsClientConn) enqueue(item wsOutboundItem) bool {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return false
	}
	select {
	case c.outCh <- item:
		return true
	case <-c.done:
		return false
	default:
		// Outbound queue overflow fails closed with 1013 (matching e2ee-channel.ts).
		c.closeWithCode(E2EEV2OutboundBudgetCloseCode, "Outbound reply buffer overflow")
		return false
	}
}

func (c *wsClientConn) closeWithCode(code int, reason string) {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		c.cancelConn()
		closeMsg := websocket.FormatCloseMessage(code, reason)
		_ = c.conn.WriteControl(websocket.CloseMessage, closeMsg, time.Now().Add(time.Second))
		_ = c.conn.Close()
		close(c.done)
	})
}

func (c *wsClientConn) terminate() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		c.cancelConn()
		_ = c.conn.Close()
		close(c.done)
	})
}

// WSServer hosts the Protocol v3 WebSocket RPC transport (with mandatory E2EE v2
// framing and binary multiplexing) alongside static web-client HTTP asset serving.
type WSServer struct {
	opts     WSServerOptions
	upgrader websocket.Upgrader
	static   http.Handler

	mu               sync.Mutex
	listener         net.Listener
	httpSrv          *http.Server
	port             int
	conns            map[string]*wsClientConn
	byDevice         map[string]map[string]*wsClientConn
	revocationHooked map[string]bool
	closed           bool
	connSeq          atomic.Uint64
	wg               sync.WaitGroup
}

// NewWSServer builds a WSServer applying upstream defaults.
func NewWSServer(opts WSServerOptions) *WSServer {
	if opts.Host == "" {
		opts.Host = "127.0.0.1"
	}
	if opts.TransportContext.Protocol == "" {
		opts.TransportContext = DirectE2EEV2Context()
	}
	if opts.MaxConnections <= 0 {
		opts.MaxConnections = DefaultWSMaxConnections
	}
	if opts.MaxFrameBytes <= 0 {
		opts.MaxFrameBytes = MaxLocalRuntimeRPCBytes
	}
	if opts.PreAuthTimeout <= 0 {
		opts.PreAuthTimeout = DefaultWSPreAuthTimeout
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = DefaultWSHeartbeatInterval
	}
	if opts.OutboundQueueSize <= 0 {
		opts.OutboundQueueSize = DefaultWSOutboundQueueSize
	}
	if opts.Router == nil {
		opts.Router = NewRouter(RouterOptions{})
	}
	if opts.BinaryRouter == nil {
		opts.BinaryRouter = NewBinaryMuxRouter()
	}
	checkOrigin := opts.CheckOrigin
	if checkOrigin == nil {
		checkOrigin = func(_ *http.Request) bool { return true }
	}
	return &WSServer{
		opts: opts,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  32 * 1024,
			WriteBufferSize: 32 * 1024,
			CheckOrigin:     checkOrigin,
		},
		static:           NewStaticAssetsHandler(StaticAssetsOptions{RootDir: opts.StaticRoot, FS: opts.StaticFS}),
		conns:            make(map[string]*wsClientConn),
		byDevice:         make(map[string]map[string]*wsClientConn),
		revocationHooked: make(map[string]bool),
	}
}

// Port returns the actual bound TCP port.
func (s *WSServer) Port() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.port
}

// AddrPort returns the bound TCP port formatted as a decimal string.
func (s *WSServer) AddrPort() string {
	return strconv.Itoa(s.Port())
}

// Start binds the HTTP/WebSocket listener using the configured port ladder
// (skipping DevPinnedWebSocketPort 6769 unless explicitly pinned) and begins serving.
func (s *WSServer) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return fmt.Errorf("%w: ws server already started", contracts.ErrInvalidState)
	}
	ladder := s.opts.FallbackLadder
	if ladder == nil && s.opts.Port > 0 && !s.opts.RequirePinnedPort {
		ladder = WSFallbackPortLadder(s.opts.Port)
	}
	candidates := ResolveCandidatePorts(s.opts.Port, s.opts.FallbackPort, s.opts.PreferPinnedPort, s.opts.RequirePinnedPort, ladder)
	var (
		ln      net.Listener
		lastErr error
	)
	for _, p := range candidates {
		addr := net.JoinHostPort(s.opts.Host, strconv.Itoa(p))
		l, err := net.Listen("tcp", addr)
		if err == nil {
			ln = l
			break
		}
		lastErr = err
	}
	if ln == nil && !s.opts.RequirePinnedPort {
		l, err := net.Listen("tcp", net.JoinHostPort(s.opts.Host, "0"))
		if err == nil {
			ln = l
		} else {
			lastErr = err
		}
	}
	if ln == nil {
		return fmt.Errorf("ws listen failed: %w", lastErr)
	}
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
		s.port = tcpAddr.Port
	}

	httpSrv := &http.Server{
		Handler: http.HandlerFunc(s.serveHTTP),
	}
	s.listener = ln
	s.httpSrv = httpSrv
	s.closed = false

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		_ = httpSrv.Serve(ln)
	}()
	return nil
}

// Stop gracefully closes the listener, terminates active WebSockets, and waits for goroutines.
func (s *WSServer) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.listener == nil {
		s.mu.Unlock()
		return nil
	}
	httpSrv := s.httpSrv
	s.listener = nil
	s.httpSrv = nil
	s.closed = true
	active := make([]*wsClientConn, 0, len(s.conns))
	for _, c := range s.conns {
		active = append(active, c)
	}
	s.mu.Unlock()

	err := httpSrv.Shutdown(ctx)
	for _, c := range active {
		c.terminate()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		if err == nil {
			err = ctx.Err()
		}
	}
	return err
}

// RevokeDevice immediately terminates every live WebSocket belonging to deviceID.
func (s *WSServer) RevokeDevice(deviceID string) int {
	s.mu.Lock()
	group := s.byDevice[deviceID]
	targets := make([]*wsClientConn, 0, len(group))
	for _, c := range group {
		targets = append(targets, c)
	}
	s.mu.Unlock()
	for _, c := range targets {
		c.closeWithCode(E2EEV2DowngradeCloseCode, "Pairing revoked")
	}
	return len(targets)
}

// PushEvent enqueues an encrypted push event for every active connection of deviceID.
func (s *WSServer) PushEvent(deviceID string, ev contracts.RPCEvent) int {
	if ev.RuntimeID == "" {
		ev.RuntimeID = s.opts.Router.RuntimeID()
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		return 0
	}
	text := string(raw)
	s.mu.Lock()
	group := s.byDevice[deviceID]
	targets := make([]*wsClientConn, 0, len(group))
	for _, c := range group {
		targets = append(targets, c)
	}
	s.mu.Unlock()
	sent := 0
	for _, c := range targets {
		if c.enqueue(wsOutboundItem{kind: wsOutboundSealedText, text: text}) {
			sent++
		}
	}
	return sent
}

// BroadcastBinary encrypts and enqueues a binary multiplex frame (such as 0x74
// PTY or 0x62 screencast data) to every authenticated WebSocket client.
// If payload does not already begin with tag (and tag != 0), tag is prepended
// as the leading multiplex prefix byte. Returns the number of clients queued.
func (s *WSServer) BroadcastBinary(tag byte, payload []byte) int {
	var frame []byte
	if tag != 0 && (len(payload) == 0 || payload[0] != tag) {
		frame = make([]byte, 1+len(payload))
		frame[0] = tag
		copy(frame[1:], payload)
	} else {
		frame = bytes.Clone(payload)
	}

	s.mu.Lock()
	targets := make([]*wsClientConn, 0, len(s.conns))
	for _, c := range s.conns {
		targets = append(targets, c)
	}
	s.mu.Unlock()

	sent := 0
	for _, c := range targets {
		c.mu.Lock()
		ready := c.state == wsStateReady && !c.closed
		c.mu.Unlock()
		if !ready {
			continue
		}
		if c.enqueue(wsOutboundItem{kind: wsOutboundSealedBinary, binary: frame}) {
			sent++
		}
	}
	return sent
}

func (s *WSServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		s.handleUpgrade(w, r)
		return
	}
	s.static.ServeHTTP(w, r)
}

func (s *WSServer) handleUpgrade(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	overCap := s.closed || len(s.conns) >= s.opts.MaxConnections
	s.mu.Unlock()
	if overCap {
		http.Error(w, "too many connections", http.StatusServiceUnavailable)
		return
	}

	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		slog.Warn("ws upgrade failed", "remote", r.RemoteAddr, "error", err)
		return
	}
	slog.Info("ws connected", "remote", r.RemoteAddr, "path", r.URL.RequestURI())
	conn.SetReadLimit(int64(s.opts.MaxFrameBytes))

	connCtx, cancelConn := context.WithCancel(context.Background())
	id := fmt.Sprintf("ws-%d", s.connSeq.Add(1))
	client := &wsClientConn{
		id:             id,
		conn:           conn,
		clientEndpoint: deriveWSClientEndpoint(r),
		outCh:          make(chan wsOutboundItem, s.opts.OutboundQueueSize),
		done:       make(chan struct{}),
		connCtx:    connCtx,
		cancelConn: cancelConn,
		dispSem:    make(chan struct{}, s.opts.OutboundQueueSize),
		state:      wsStateAwaitingHello,
	}

	s.mu.Lock()
	if s.closed || len(s.conns) >= s.opts.MaxConnections {
		s.mu.Unlock()
		client.closeWithCode(websocket.CloseTryAgainLater, "Server busy")
		return
	}
	s.conns[id] = client
	s.mu.Unlock()

	s.wg.Add(2)
	go s.writeLoop(client)
	go s.readLoop(connCtx, client)
}

func deriveWSClientEndpoint(r *http.Request) string {
	if r == nil {
		return ""
	}
	if orig := strings.TrimSpace(r.Header.Get("Origin")); orig != "" {
		if strings.HasPrefix(orig, "https://") {
			return "wss://" + strings.TrimRight(strings.TrimPrefix(orig, "https://"), "/")
		}
		if strings.HasPrefix(orig, "http://") {
			return "ws://" + strings.TrimRight(strings.TrimPrefix(orig, "http://"), "/")
		}
	}
	host := strings.TrimSpace(r.Header.Get("X-Forwarded-Host"))
	if host == "" {
		host = strings.TrimSpace(r.Host)
	}
	if host == "" {
		return ""
	}
	scheme := "ws"
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https") || r.TLS != nil {
		scheme = "wss"
	}
	return scheme + "://" + host
}

func (s *WSServer) writeLoop(c *wsClientConn) {
	defer s.wg.Done()
	ticker := time.NewTicker(s.opts.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			deadline := time.Now().Add(s.opts.HeartbeatInterval)
			if err := c.conn.WriteControl(websocket.PingMessage, nil, deadline); err != nil {
				c.terminate()
				return
			}
		case item := <-c.outCh:
			s.writeOutboundItem(c, item)
			if item.flushed != nil {
				close(item.flushed)
			}
			if item.kind == wsOutboundClose {
				return
			}
		}
	}
}

func (s *WSServer) writeOutboundItem(c *wsClientConn, item wsOutboundItem) {
	switch item.kind {
	case wsOutboundPlainText:
		_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := c.conn.WriteMessage(websocket.TextMessage, []byte(item.text)); err != nil {
			c.terminate()
		}
	case wsOutboundSealedText:
		c.mu.Lock()
		sess := c.session
		caps := slices.Clone(c.caps)
		c.mu.Unlock()
		if sess == nil {
			return
		}
		// Compress outbound JSON >= 1024 B as 0x7a binary frame when negotiated.
		if slices.Contains(caps, CompressedFramesCapability) && len(item.text) >= CompressedFrameMinBytes {
			if gzFrame, err := EncodeCompressedFrame(CompressedKindText, []byte(item.text)); err == nil && len(gzFrame) < len(item.text) {
				sealed, sErr := sess.SealBinary(gzFrame)
				if sErr != nil {
					c.closeWithCode(E2EEV2DecryptErrorCloseCode, "Seal failed")
					return
				}
				_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if err := c.conn.WriteMessage(websocket.BinaryMessage, sealed); err != nil {
					c.terminate()
				}
				return
			}
		}
		sealed, err := sess.SealText(item.text)
		if err != nil {
			c.closeWithCode(E2EEV2DecryptErrorCloseCode, "Seal failed")
			return
		}
		_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := c.conn.WriteMessage(websocket.TextMessage, []byte(sealed)); err != nil {
			c.terminate()
		}
	case wsOutboundSealedBinary:
		c.mu.Lock()
		sess := c.session
		c.mu.Unlock()
		if sess == nil {
			return
		}
		sealed, err := sess.SealBinary(item.binary)
		if err != nil {
			c.closeWithCode(E2EEV2DecryptErrorCloseCode, "Seal failed")
			return
		}
		_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := c.conn.WriteMessage(websocket.BinaryMessage, sealed); err != nil {
			c.terminate()
		}
	case wsOutboundClose:
		c.closeWithCode(item.closeCode, item.reason)
	}
}

func (s *WSServer) readLoop(_ context.Context, c *wsClientConn) {
	defer func() {
		c.terminate()
		c.dispWG.Wait()
		s.cleanupConn(c)
		s.wg.Done()
	}()

	_ = c.conn.SetReadDeadline(time.Now().Add(s.opts.PreAuthTimeout))
	c.conn.SetPongHandler(func(string) error {
		c.mu.Lock()
		ready := c.state == wsStateReady
		c.mu.Unlock()
		if ready {
			_ = c.conn.SetReadDeadline(time.Now().Add(s.opts.HeartbeatInterval * 4))
		}
		return nil
	})

	for {
		msgType, raw, err := c.conn.ReadMessage()
		if err != nil {
			c.terminate()
			return
		}
		c.mu.Lock()
		state := c.state
		sess := c.session
		c.mu.Unlock()

		if state == wsStateReady {
			_ = c.conn.SetReadDeadline(time.Now().Add(s.opts.HeartbeatInterval * 4))
		}

		switch state {
		case wsStateAwaitingHello:
			if msgType != websocket.TextMessage {
				c.closeWithCode(E2EEV2DowngradeCloseCode, "Invalid handshake message")
				return
			}
			newSess, ready, closeCode, hErr := AcceptV2Hello(
				"default",
				raw,
				s.opts.TransportContext,
				s.opts.ServerKeyPair.SecretKey,
				s.opts.HostLatch,
				s.opts.AuthManager,
			)
			if hErr != nil {
				if closeCode == 0 {
					closeCode = E2EEV2DowngradeCloseCode
				}
				slog.Warn("ws hello rejected", "connId", c.id, "closeCode", closeCode, "error", hErr, "helloPrefix", string(raw[:min(len(raw), 180)]))
				c.closeWithCode(closeCode, hErr.Error())
				return
			}
			slog.Info("ws hello accepted", "connId", c.id, "cipher", ready.Selection.Cipher)
			readyJSON, mErr := json.Marshal(ready)
			if mErr != nil {
				c.closeWithCode(E2EEV2DowngradeCloseCode, "Marshal ready failed")
				return
			}
			c.mu.Lock()
			c.session = newSess
			c.state = wsStateAwaitingAuth
			c.mu.Unlock()
			c.enqueue(wsOutboundItem{kind: wsOutboundPlainText, text: string(readyJSON)})

		case wsStateAwaitingAuth:
			if msgType != websocket.TextMessage {
				c.closeWithCode(E2EEV2DowngradeCloseCode, "Invalid binary message before authentication")
				return
			}
			plain, decErr := sess.OpenText(string(raw))
			if decErr != nil {
				c.closeWithCode(E2EEV2DecryptErrorCloseCode, "Decryption failed before authentication")
				return
			}
			if !s.handleAuthFrame(c, sess, plain) {
				return
			}

		case wsStateReady:
			if msgType == websocket.TextMessage {
				plain, decErr := sess.OpenText(string(raw))
				if decErr != nil {
					if errors.Is(decErr, contracts.ErrReplayDetected) || errors.Is(decErr, ErrE2EEUnexpectedCounter) {
						c.closeWithCode(E2EEV2DecryptErrorCloseCode, "Replay detected")
						return
					}
					c.mu.Lock()
					c.decryptFailures++
					fails := c.decryptFailures
					c.mu.Unlock()
					if fails >= MaxConsecutiveDecryptFailures {
						c.closeWithCode(E2EEV2DecryptErrorCloseCode, "Too many decryption failures")
						return
					}
					continue
				}
				c.mu.Lock()
				c.decryptFailures = 0
				dev := c.device
				caps := slices.Clone(c.caps)
				c.mu.Unlock()
				s.enqueueDispatchRPC(c, dev, caps, plain)
			} else if msgType == websocket.BinaryMessage {
				plain, decErr := sess.OpenBinary(raw)
				if decErr != nil {
					if errors.Is(decErr, contracts.ErrReplayDetected) || errors.Is(decErr, ErrE2EEUnexpectedCounter) {
						c.closeWithCode(E2EEV2DecryptErrorCloseCode, "Replay detected")
						return
					}
					c.mu.Lock()
					c.decryptFailures++
					fails := c.decryptFailures
					c.mu.Unlock()
					if fails >= MaxConsecutiveDecryptFailures {
						c.closeWithCode(E2EEV2DecryptErrorCloseCode, "Too many decryption failures")
						return
					}
					continue
				}
				c.mu.Lock()
				c.decryptFailures = 0
				c.mu.Unlock()
				_ = s.opts.BinaryRouter.Dispatch(c.id, plain)
			}
		}
	}
}

func (s *WSServer) enqueueDispatchRPC(c *wsClientConn, dev DeviceIdentity, caps []string, plaintext string) {
	select {
	case c.dispSem <- struct{}{}:
		c.mu.Lock()
		if c.closed || c.state != wsStateReady {
			c.mu.Unlock()
			<-c.dispSem
			return
		}
		c.dispWG.Add(1)
		c.mu.Unlock()
		go func(payload string) {
			defer func() {
				<-c.dispSem
				c.dispWG.Done()
			}()
			s.dispatchRPC(c.connCtx, c, dev, caps, payload)
		}(plaintext)
	default:
		s.sendRPCResponse(c, contracts.NewRPCFailure("unknown", s.opts.Router.RuntimeID(),
			contracts.NewCodedError("runtime_busy", "too many concurrent requests", nil, contracts.ErrUnavailable)))
	}
}

func (s *WSServer) sendAuthErrorAndClose(c *wsClientConn, code, message string, closeCode int) {
	slog.Warn("ws auth error", "connId", c.id, "code", code, "message", message, "closeCode", closeCode)
	errJSON, _ := json.Marshal(map[string]any{
		"type":    "e2ee_error",
		"code":    code,
		"message": message,
	})
	flushed := make(chan struct{})
	if c.enqueue(wsOutboundItem{kind: wsOutboundSealedText, text: string(errJSON), flushed: flushed}) {
		select {
		case <-flushed:
		case <-c.done:
		case <-time.After(time.Second):
		}
	}
	c.closeWithCode(closeCode, message)
}

func (s *WSServer) handleAuthFrame(c *wsClientConn, sess *V2Session, plaintext string) bool {
	var authFrame struct {
		Type               string   `json:"type"`
		V                  int      `json:"v"`
		TranscriptHashB64  string   `json:"transcriptHashB64"`
		DeviceToken        string   `json:"deviceToken"`
		Token              string   `json:"token"`
		DeviceID           string   `json:"deviceId"`
		DeviceProofB64     string   `json:"deviceProofB64"`
		Capabilities       []string `json:"capabilities"`
		ClientCapabilities []string `json:"clientCapabilities"`
	}
	if err := json.Unmarshal([]byte(plaintext), &authFrame); err != nil {
		s.sendAuthErrorAndClose(c, "invalid_auth_frame", "Invalid auth frame", E2EEV2DowngradeCloseCode)
		return false
	}
	if authFrame.Type != "e2ee_auth" {
		s.sendAuthErrorAndClose(c, "invalid_auth_type", "Expected e2ee_auth frame", E2EEV2DowngradeCloseCode)
		return false
	}
	if authFrame.V != 0 && authFrame.V != 2 {
		s.sendAuthErrorAndClose(c, "unsupported_e2ee_version", "Expected E2EE protocol version 2", E2EEV2DowngradeCloseCode)
		return false
	}
	if authFrame.TranscriptHashB64 != "" && subtle.ConstantTimeCompare([]byte(authFrame.TranscriptHashB64), []byte(sess.TranscriptHashB64())) != 1 {
		s.sendAuthErrorAndClose(c, "transcript_mismatch", "E2EE transcript hash mismatch", E2EEV2DowngradeCloseCode)
		return false
	}

	tok := authFrame.DeviceToken
	if tok == "" {
		tok = authFrame.Token
	}
	var (
		dev DeviceIdentity
		ok  bool
	)
	switch {
	case authFrame.DeviceProofB64 != "":
		if authFrame.DeviceID == "" || s.opts.VerifyDeviceKey == nil {
			s.sendAuthErrorAndClose(c, "invalid_device_proof", "Device key authentication unavailable", E2EEV2DowngradeCloseCode)
			return false
		}
		dev, ok = s.opts.VerifyDeviceKey(authFrame.DeviceID, authFrame.DeviceProofB64, sess.TranscriptHashB64())
		if !ok || dev.DeviceID == "" {
			s.sendAuthErrorAndClose(c, "invalid_device_proof", "Invalid device key proof", E2EEV2DowngradeCloseCode)
			return false
		}
	case tok != "":
		if s.opts.ResolveDevice == nil {
			s.sendAuthErrorAndClose(c, "unauthorized", "Unauthorized", E2EEV2DowngradeCloseCode)
			return false
		}
		dev, ok = s.opts.ResolveDevice(tok)
		if !ok || dev.DeviceID == "" {
			s.sendAuthErrorAndClose(c, "unauthorized", "Invalid device token", E2EEV2DowngradeCloseCode)
			return false
		}
	default:
		s.sendAuthErrorAndClose(c, "unauthorized", "Unauthorized", E2EEV2DowngradeCloseCode)
		return false
	}
	if authFrame.DeviceID != "" && dev.DeviceID != authFrame.DeviceID {
		s.sendAuthErrorAndClose(c, "unauthorized", "Device ID mismatch", E2EEV2DowngradeCloseCode)
		return false
	}
	if s.opts.AuthManager != nil && s.opts.AuthManager.IsPairingRevoked(dev.DeviceID) {
		s.sendAuthErrorAndClose(c, contracts.ErrPairingRevoked.Error(), "Pairing revoked", E2EEV2DowngradeCloseCode)
		return false
	}

	if sess.IsLegacy() {
		// Reject legacy v1 auth if this specific device has already latched v2.
		if dev.DeviceID != "" && s.opts.HostLatch != nil && s.opts.HostLatch.AllowV1Handshake(dev.DeviceID) != nil {
			s.sendAuthErrorAndClose(c, "e2ee_v2_downgrade_refused", "E2EE v2 downgrade refused", E2EEV2DowngradeCloseCode)
			return false
		}
	} else if dev.DeviceID != "" {
		// Permanently latch v2 only on the authenticated device's own DeviceID
		// so fresh incognito browsers can still complete initial legacy v1 WebConnect.
		if err := sess.MarkAuthenticated(dev.DeviceID); err != nil {
			s.sendAuthErrorAndClose(c, "latch_failed", "Failed to latch E2EE v2", E2EEV2DowngradeCloseCode)
			return false
		}
	}

	caps := authFrame.Capabilities
	if len(caps) == 0 {
		caps = authFrame.ClientCapabilities
	}

	c.mu.Lock()
	c.device = dev
	c.caps = slices.Clone(caps)
	c.mu.Unlock()

	s.mu.Lock()
	group := s.byDevice[dev.DeviceID]
	if group == nil {
		group = make(map[string]*wsClientConn)
		s.byDevice[dev.DeviceID] = group
	}
	group[c.id] = c
	needHook := !s.revocationHooked[dev.DeviceID]
	if needHook {
		s.revocationHooked[dev.DeviceID] = true
	}
	s.mu.Unlock()

	// Bind at most one immediate socket-teardown hook per device on internal/auth Manager
	// and recheck revocation afterward to close the registration TOCTOU window.
	if needHook {
		if reg, ok := s.opts.AuthManager.(revokeHookRegistrar); ok {
			deviceID := dev.DeviceID
			reg.OnDeviceRevoke(deviceID, func() {
				s.RevokeDevice(deviceID)
			})
		}
	}
	if s.opts.AuthManager != nil && s.opts.AuthManager.IsPairingRevoked(dev.DeviceID) {
		s.sendAuthErrorAndClose(c, contracts.ErrPairingRevoked.Error(), "Pairing revoked", E2EEV2DowngradeCloseCode)
		return false
	}

	c.mu.Lock()
	c.state = wsStateReady
	c.mu.Unlock()

	// Route inflated 0x7a CompressedKindText RPC requests through the JSON-RPC dispatcher.
	_, _ = s.opts.BinaryRouter.RegisterText(c.id, func(inflated []byte) {
		c.mu.Lock()
		curDev := c.device
		curCaps := slices.Clone(c.caps)
		ready := c.state == wsStateReady && !c.closed
		c.mu.Unlock()
		if !ready {
			return
		}
		s.enqueueDispatchRPC(c, curDev, curCaps, string(inflated))
	})

	_ = c.conn.SetReadDeadline(time.Now().Add(s.opts.HeartbeatInterval * 4))
	if s.opts.OnConnectionReady != nil {
		s.opts.OnConnectionReady(c.id, dev)
	}

	ack, _ := json.Marshal(map[string]any{
		"type":              "e2ee_authenticated",
		"v":                 2,
		"transcriptHashB64": sess.TranscriptHashB64(),
	})
	slog.Info("ws authenticated", "connId", c.id, "deviceId", dev.DeviceID, "scope", dev.Scope)
	c.enqueue(wsOutboundItem{kind: wsOutboundSealedText, text: string(ack)})
	return true
}

func (s *WSServer) dispatchRPC(connCtx context.Context, c *wsClientConn, dev DeviceIdentity, caps []string, plaintext string) {
	var req WireRPCRequest
	if err := json.Unmarshal([]byte(plaintext), &req); err != nil {
		s.sendRPCResponse(c, contracts.NewRPCFailure("unknown", s.opts.Router.RuntimeID(),
			contracts.NewCodedError("bad_request", "Invalid JSON request", nil, contracts.ErrInvalidParams)))
		return
	}
	if req.ID == "" {
		s.sendRPCResponse(c, contracts.NewRPCFailure("unknown", s.opts.Router.RuntimeID(),
			contracts.NewCodedError("bad_request", "Missing request id", nil, contracts.ErrInvalidParams)))
		return
	}
	if req.Method == "" {
		s.sendRPCResponse(c, contracts.NewRPCFailure(req.ID, s.opts.Router.RuntimeID(),
			contracts.NewCodedError("bad_request", "Missing RPC method", nil, contracts.ErrInvalidParams)))
		return
	}
	if req.DeviceToken != "" && dev.Token != "" && req.DeviceToken != dev.Token {
		s.sendRPCResponse(c, contracts.NewRPCFailure(req.ID, s.opts.Router.RuntimeID(),
			contracts.NewCodedError(contracts.ErrUnauthorized.Error(), "Device token mismatch", nil, contracts.ErrUnauthorized)))
		return
	}
	// Recheck revocation per request so revoked devices fail immediately before socket close completes.
	if s.opts.AuthManager != nil && s.opts.AuthManager.IsPairingRevoked(dev.DeviceID) {
		s.sendRPCResponse(c, contracts.NewRPCFailure(req.ID, s.opts.Router.RuntimeID(), contracts.ErrPairingRevoked))
		c.closeWithCode(E2EEV2DowngradeCloseCode, "Pairing revoked")
		return
	}

	reqID := req.ID
	var binChan uint32
	if req.BinaryChannel != nil {
		binChan = *req.BinaryChannel
	}
	rawSendBinary := func(payload []byte) bool {
		return c.enqueue(wsOutboundItem{kind: wsOutboundSealedBinary, binary: payload})
	}
	callCtx := CallContext{
		RequestID:       reqID,
		Scope:           dev.Scope,
		DeviceID:        dev.DeviceID,
		SocketID:        c.id,
		Capabilities:    caps,
		DelegatedMobile: dev.DelegatedMobile,
		BinaryChannel:   binChan,
		ClientEndpoint:  c.clientEndpoint,
		SendBinary:      rawSendBinary,
		Emit: func(result any) bool {
			evResp, err := contracts.NewRPCSuccess(reqID, s.opts.Router.RuntimeID(), result)
			if err != nil {
				return false
			}
			raw, err := json.Marshal(evResp)
			if err != nil {
				return false
			}
			return c.enqueue(wsOutboundItem{kind: wsOutboundSealedText, text: string(raw)})
		},
		OpenScreencastChannel: func(onClose func()) (ScreencastChannelBinding, error) {
			if binChan > 0 {
				opened, err := s.opts.BinaryRouter.Channels().Open(c.id, binChan, rawSendBinary, func(_ string) {
					if onClose != nil {
						onClose()
					}
				})
				if err != nil {
					return ScreencastChannelBinding{}, err
				}
				return ScreencastChannelBinding{
					SendBinary: opened.SendBinary,
					RegisterScreencast: func(fn func(ScreencastFrame)) (func(), error) {
						return s.opts.BinaryRouter.RegisterScreencast(opened.ConnectionID, fn)
					},
					Release: opened.Release,
				}, nil
			}
			return ScreencastChannelBinding{
				SendBinary: rawSendBinary,
				RegisterScreencast: func(fn func(ScreencastFrame)) (func(), error) {
					return s.opts.BinaryRouter.RegisterScreencast(c.id, fn)
				},
				Release: func() {},
			}, nil
		},
	}

	resp := s.opts.Router.Dispatch(connCtx, callCtx, req.ToRPCRequest())
	s.sendRPCResponse(c, resp)
}

func (s *WSServer) sendRPCResponse(c *wsClientConn, resp contracts.RPCResponse) {
	raw, err := json.Marshal(resp)
	if err != nil {
		return
	}
	c.enqueue(wsOutboundItem{kind: wsOutboundSealedText, text: string(raw)})
}

func (s *WSServer) cleanupConn(c *wsClientConn) {
	c.terminate()
	c.mu.Lock()
	dev := c.device
	sess := c.session
	c.mu.Unlock()

	hasOther := false
	s.mu.Lock()
	delete(s.conns, c.id)
	if dev.DeviceID != "" {
		if group := s.byDevice[dev.DeviceID]; group != nil {
			delete(group, c.id)
			if len(group) == 0 {
				delete(s.byDevice, dev.DeviceID)
			} else {
				hasOther = true
			}
		}
	}
	s.mu.Unlock()

	if sess != nil && sess.RxLatchKey() != "" && s.opts.HostLatch != nil {
		if rem, ok := s.opts.HostLatch.(rxPeerRemover); ok {
			rem.RemoveRxPeer(sess.RxLatchKey())
		}
	}
	s.opts.BinaryRouter.DeleteConnection(c.id)
	s.opts.Router.StagedReplies().DropSocket(c.id)
	if s.opts.OnConnectionClose != nil && dev.DeviceID != "" {
		s.opts.OnConnectionClose(c.id, dev, hasOther)
	}
}
