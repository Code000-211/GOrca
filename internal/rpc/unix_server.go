package rpc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Unix socket transport limits matching upstream unix-socket-transport.ts
// and local-runtime-rpc-limits.ts.
const (
	MaxLocalRuntimeRPCBytes  = contracts.MaxLocalRuntimeRPCBytes // 1 MiB
	MaxUnixRPCConnections    = 32 + 16                           // 32 baseline + 16 agent-wait
	DefaultUnixIdleTimeout   = 30 * time.Second
	DefaultKeepaliveInterval = 10 * time.Second
	DefaultUnixSubQueueSize  = 256
	MaxUnixStreamFrameBytes  = 16 * 1024 * 1024 // accommodates base64-encoded binary frames

	// MethodUnixSubscribe upgrades an authenticated Unix NDJSON connection into a
	// persistent bidirectional RPC + push-event/binary stream.
	MethodUnixSubscribe = "__orca.subscribe"

	codeRequestTooLarge = "request_too_large"
)

// StreamFrame is a server-pushed event or binary frame delivered over a
// persistent Unix NDJSON streaming connection.
type StreamFrame struct {
	Type    string          `json:"type"` // "event" or "binary"
	Event   string          `json:"event,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Seq     uint64          `json:"seq,omitempty"`
	Tag     byte            `json:"tag,omitempty"`
	DataB64 string          `json:"dataB64,omitempty"`
}

// WireRPCRequest extends contracts.RPCRequest with transport-level auth and
// streaming/channel routing fields used on NDJSON Unix-socket and WebSocket frames.
type WireRPCRequest struct {
	ID                    string                           `json:"id"`
	Method                string                           `json:"method"`
	Params                json.RawMessage                  `json:"params,omitempty"`
	AuthToken             string                           `json:"authToken,omitempty"`
	DeviceToken           string                           `json:"deviceToken,omitempty"`
	ExpectedRuntimeSource *contracts.ExpectedRuntimeSource `json:"expectedRuntimeSource,omitempty"`
	ExecutionHost         string                           `json:"executionHost,omitempty"`
	IdlePassive           bool                             `json:"idlePassive,omitempty"`
	OrchestrationID       string                           `json:"orchestrationRequestId,omitempty"`
	Stream                bool                             `json:"stream,omitempty"`
	BinaryChannel         *uint32                          `json:"binaryChannel,omitempty"`
}

// ToRPCRequest projects WireRPCRequest into a contracts.RPCRequest.
func (w WireRPCRequest) ToRPCRequest() contracts.RPCRequest {
	return contracts.RPCRequest{
		ID:                    w.ID,
		Method:                w.Method,
		Params:                w.Params,
		ExpectedRuntimeSource: w.ExpectedRuntimeSource,
		ExecutionHost:         w.ExecutionHost,
		IdlePassive:           w.IdlePassive,
		OrchestrationID:       w.OrchestrationID,
	}
}

// UnixRequestControl exposes opt-in keepalive framing for long-poll dispatches.
type UnixRequestControl struct {
	ConnectionID   string
	StartKeepalive func()
}

// UnixRawHandler handles a decoded request directly with keepalive control.
type UnixRawHandler func(ctx context.Context, req WireRPCRequest, ctrl UnixRequestControl) contracts.RPCResponse

// UnixServerOptions configures UnixServer.
type UnixServerOptions struct {
	SocketPath        string
	RuntimeID         string
	SourceID          string
	AuthToken         string
	MaxFrameBytes     int
	MaxConnections    int
	StreamQueueSize   int
	IdleTimeout       time.Duration
	KeepaliveInterval time.Duration
	Handler           contracts.RPCHandler
	RawHandler        UnixRawHandler
}

type unixSub struct {
	id         string
	conn       net.Conn
	queue      chan []byte
	done       chan struct{}
	cancelConn context.CancelFunc
	closeOnce  sync.Once
	writeLine  func([]byte) error
}

func (sub *unixSub) close() {
	sub.closeOnce.Do(func() {
		sub.cancelConn()
		close(sub.done)
		_ = sub.conn.Close()
	})
}

func (sub *unixSub) writeLoop() {
	for {
		select {
		case <-sub.done:
			return
		case line := <-sub.queue:
			if err := sub.writeLine(line); err != nil {
				sub.close()
				return
			}
		}
	}
}

// UnixServer serves Protocol v3 NDJSON RPC over a mode-0600 Unix domain socket,
// with optional persistent streaming subscriptions for pushed events and binary frames.
type UnixServer struct {
	opts UnixServerOptions

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	subs     map[string]*unixSub
	closed   bool
	sem      chan struct{}
	connSeq  atomic.Uint64
	eventSeq atomic.Uint64
	wg       sync.WaitGroup
}

// NewUnixServer builds a UnixServer with upstream default limits applied.
func NewUnixServer(opts UnixServerOptions) *UnixServer {
	if opts.MaxFrameBytes <= 0 {
		opts.MaxFrameBytes = MaxLocalRuntimeRPCBytes
	}
	if opts.MaxConnections <= 0 {
		opts.MaxConnections = MaxUnixRPCConnections
	}
	if opts.StreamQueueSize <= 0 {
		opts.StreamQueueSize = DefaultUnixSubQueueSize
	}
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = DefaultUnixIdleTimeout
	}
	if opts.KeepaliveInterval <= 0 {
		opts.KeepaliveInterval = DefaultKeepaliveInterval
	}
	return &UnixServer{
		opts:  opts,
		conns: make(map[net.Conn]struct{}),
		subs:  make(map[string]*unixSub),
		sem:   make(chan struct{}, opts.MaxConnections),
	}
}

// SocketPath returns the configured Unix socket path.
func (s *UnixServer) SocketPath() string {
	return s.opts.SocketPath
}

// Start creates the Unix domain socket, sets mode 0600 before accepting clients,
// and begins serving NDJSON connections. Refuses to delete non-socket files.
func (s *UnixServer) Start() error {
	if s.opts.SocketPath == "" {
		return fmt.Errorf("%w: empty unix socket path", contracts.ErrInvalidParams)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return fmt.Errorf("%w: unix server already started", contracts.ErrInvalidState)
	}

	if err := os.MkdirAll(filepath.Dir(s.opts.SocketPath), 0o700); err != nil {
		return fmt.Errorf("mkdir socket dir: %w", err)
	}
	if info, err := os.Lstat(s.opts.SocketPath); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("%w: path %q exists and is not a unix socket", contracts.ErrInvalidState, s.opts.SocketPath)
		}
		if err := os.Remove(s.opts.SocketPath); err != nil {
			return fmt.Errorf("remove stale socket: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat socket path: %w", err)
	}

	ln, err := net.Listen("unix", s.opts.SocketPath)
	if err != nil {
		return fmt.Errorf("listen unix %s: %w", s.opts.SocketPath, err)
	}
	if err := os.Chmod(s.opts.SocketPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(s.opts.SocketPath)
		return fmt.Errorf("chmod unix socket 0600: %w", err)
	}

	s.listener = ln
	s.closed = false
	s.wg.Add(1)
	go s.acceptLoop(ln)
	return nil
}

// Stop closes the listener, terminates active sockets, waits for handlers (up to ctx),
// and removes the socket file.
func (s *UnixServer) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.listener == nil {
		s.mu.Unlock()
		return nil
	}
	ln := s.listener
	s.listener = nil
	s.closed = true
	active := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		active = append(active, c)
	}
	subs := make([]*unixSub, 0, len(s.subs))
	for id, sub := range s.subs {
		subs = append(subs, sub)
		delete(s.subs, id)
	}
	s.mu.Unlock()

	err := ln.Close()
	for _, sub := range subs {
		sub.close()
	}
	for _, c := range active {
		_ = c.Close()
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
	if rmErr := os.Remove(s.opts.SocketPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) && err == nil {
		err = rmErr
	}
	return err
}

func (s *UnixServer) acceptLoop(ln net.Listener) {
	defer s.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		select {
		case s.sem <- struct{}{}:
		default:
			_ = conn.Close()
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			<-s.sem
			_ = conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func(c net.Conn) {
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
				_ = c.Close()
				<-s.sem
				s.wg.Done()
			}()
			s.serveConn(c)
		}(conn)
	}
}

// PushEvent non-blockingly broadcasts a JSON event frame to all connected
// streaming Unix clients, dropping slow clients safely rather than blocking.
func (s *UnixServer) PushEvent(event string, payload any) {
	var rawPayload json.RawMessage
	if payload != nil {
		if raw, ok := payload.(json.RawMessage); ok {
			rawPayload = bytes.Clone(raw)
		} else {
			encoded, err := json.Marshal(payload)
			if err != nil {
				return
			}
			rawPayload = encoded
		}
	}
	frame := StreamFrame{
		Type:    "event",
		Event:   event,
		Payload: rawPayload,
		Seq:     s.eventSeq.Add(1),
	}
	line, err := json.Marshal(frame)
	if err != nil {
		return
	}
	line = append(line, '\n')
	s.broadcastSubLine(line)
}

// PushBinary non-blockingly broadcasts a base64-wrapped binary frame (e.g. 0x74
// PTY or 0x62 screencast data) to all connected streaming Unix clients,
// dropping slow clients safely rather than blocking.
func (s *UnixServer) PushBinary(tag byte, payload []byte) {
	frame := StreamFrame{
		Type:    "binary",
		Tag:     tag,
		DataB64: base64.StdEncoding.EncodeToString(payload),
	}
	line, err := json.Marshal(frame)
	if err != nil {
		return
	}
	line = append(line, '\n')
	s.broadcastSubLine(line)
}

func (s *UnixServer) broadcastSubLine(line []byte) {
	s.mu.Lock()
	targets := make([]*unixSub, 0, len(s.subs))
	for _, sub := range s.subs {
		targets = append(targets, sub)
	}
	s.mu.Unlock()

	for _, sub := range targets {
		select {
		case sub.queue <- line:
		case <-sub.done:
		default:
			// Slow subscriber: drop safely instead of blocking broadcaster.
			s.dropSub(sub)
		}
	}
}

func (s *UnixServer) dropSub(sub *unixSub) {
	if sub == nil {
		return
	}
	s.mu.Lock()
	if cur, ok := s.subs[sub.id]; ok && cur == sub {
		delete(s.subs, sub.id)
	}
	s.mu.Unlock()
	sub.close()
}

func (s *UnixServer) serveConn(conn net.Conn) {
	connID := fmt.Sprintf("unix-%d", s.connSeq.Add(1))
	connCtx, cancelConn := context.WithCancel(context.Background())
	defer cancelConn()

	var (
		writeMu    sync.Mutex
		stateMu    sync.Mutex
		inflight   int
		streaming  bool
		connClosed bool
		curSub     *unixSub
		dispWG     sync.WaitGroup
		subWG      sync.WaitGroup
	)
	updateDeadline := func() {
		stateMu.Lock()
		n := inflight
		isStream := streaming
		stateMu.Unlock()
		if n > 0 || isStream {
			_ = conn.SetReadDeadline(time.Time{})
		} else {
			_ = conn.SetReadDeadline(time.Now().Add(s.opts.IdleTimeout))
		}
	}
	writeRaw := func(raw []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_, err := conn.Write(raw)
		return err
	}
	writeFrame := func(resp contracts.RPCResponse) error {
		raw, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		raw = append(raw, '\n')
		return writeRaw(raw)
	}
	ensureSub := func() (*unixSub, bool) {
		stateMu.Lock()
		if connClosed {
			stateMu.Unlock()
			return nil, false
		}
		if curSub != nil {
			existing := curSub
			stateMu.Unlock()
			return existing, false
		}
		sub := &unixSub{
			id:         connID,
			conn:       conn,
			queue:      make(chan []byte, s.opts.StreamQueueSize),
			done:       make(chan struct{}),
			cancelConn: cancelConn,
			writeLine:  writeRaw,
		}
		curSub = sub
		streaming = true
		stateMu.Unlock()
		updateDeadline()

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			sub.close()
			return nil, false
		}
		s.subs[connID] = sub
		s.mu.Unlock()
		return sub, true
	}
	startSub := func(sub *unixSub) {
		if sub == nil {
			return
		}
		subWG.Add(1)
		go func() {
			defer subWG.Done()
			sub.writeLoop()
		}()
	}

	cleanupConn := func() {
		stateMu.Lock()
		connClosed = true
		sub := curSub
		stateMu.Unlock()
		cancelConn()
		if sub != nil {
			s.dropSub(sub)
		}
		dispWG.Wait()
		stateMu.Lock()
		subAfter := curSub
		stateMu.Unlock()
		if subAfter != nil && subAfter != sub {
			s.dropSub(subAfter)
		}
		subWG.Wait()
	}

	updateDeadline()
	reader := bufio.NewReaderSize(conn, 32*1024)
	var lineBuf []byte
	tmp := make([]byte, 32*1024)

	for {
		n, readErr := reader.Read(tmp)
		if n > 0 {
			chunk := tmp[:n]
			for len(chunk) > 0 {
				nl := bytes.IndexByte(chunk, '\n')
				if nl == -1 {
					if len(lineBuf)+len(chunk) > s.opts.MaxFrameBytes {
						_ = writeFrame(contracts.NewRPCFailure("unknown", s.opts.RuntimeID,
							contracts.NewCodedError(codeRequestTooLarge, "RPC request exceeds the maximum size", nil, contracts.ErrMessageTooLarge)))
						cleanupConn()
						return
					}
					lineBuf = append(lineBuf, chunk...)
					break
				}
				part := chunk[:nl]
				chunk = chunk[nl+1:]
				if len(lineBuf)+len(part) > s.opts.MaxFrameBytes {
					_ = writeFrame(contracts.NewRPCFailure("unknown", s.opts.RuntimeID,
						contracts.NewCodedError(codeRequestTooLarge, "RPC request exceeds the maximum size", nil, contracts.ErrMessageTooLarge)))
					cleanupConn()
					return
				}
				var rawLine []byte
				if len(lineBuf) > 0 {
					rawLine = make([]byte, len(lineBuf)+len(part))
					copy(rawLine, lineBuf)
					copy(rawLine[len(lineBuf):], part)
					lineBuf = lineBuf[:0]
				} else {
					rawLine = bytes.Clone(part)
				}
				trimmed := bytes.TrimSpace(rawLine)
				if len(trimmed) == 0 {
					continue
				}

				stateMu.Lock()
				inflight++
				stateMu.Unlock()
				updateDeadline()

				dispWG.Add(1)
				go func(line []byte) {
					defer func() {
						stateMu.Lock()
						inflight--
						stateMu.Unlock()
						updateDeadline()
						dispWG.Done()
					}()
					s.dispatchLine(connCtx, connID, line, writeFrame, ensureSub, startSub)
				}(trimmed)
			}
		}
		if readErr != nil {
			cleanupConn()
			return
		}
	}
}

func (s *UnixServer) dispatchLine(
	connCtx context.Context,
	connID string,
	line []byte,
	writeFrame func(contracts.RPCResponse) error,
	ensureSub func() (*unixSub, bool),
	startSub func(*unixSub),
) {
	var req WireRPCRequest
	if err := json.Unmarshal(line, &req); err != nil {
		_ = writeFrame(contracts.NewRPCFailure("unknown", s.opts.RuntimeID,
			contracts.NewCodedError("bad_request", "Invalid JSON request", nil, contracts.ErrInvalidParams)))
		return
	}
	if req.ID == "" {
		_ = writeFrame(contracts.NewRPCFailure("unknown", s.opts.RuntimeID,
			contracts.NewCodedError("bad_request", "Missing request id", nil, contracts.ErrInvalidParams)))
		return
	}
	if req.Method == "" {
		_ = writeFrame(contracts.NewRPCFailure(req.ID, s.opts.RuntimeID,
			contracts.NewCodedError("bad_request", "Missing RPC method", nil, contracts.ErrInvalidParams)))
		return
	}
	if s.opts.AuthToken != "" {
		if req.AuthToken == "" || subtle.ConstantTimeCompare([]byte(req.AuthToken), []byte(s.opts.AuthToken)) != 1 {
			_ = writeFrame(contracts.NewRPCFailure(req.ID, s.opts.RuntimeID,
				contracts.NewCodedError(contracts.ErrUnauthorized.Error(), "Invalid auth token", nil, contracts.ErrUnauthorized)))
			return
		}
	}
	if err := checkExpectedRuntimeSource(req.ExpectedRuntimeSource, s.opts.SourceID, s.opts.RuntimeID); err != nil {
		_ = writeFrame(contracts.NewRPCFailure(req.ID, s.opts.RuntimeID, err))
		return
	}

	if req.Method == MethodUnixSubscribe {
		sub, isNew := ensureSub()
		if sub == nil {
			_ = writeFrame(contracts.NewRPCFailure(req.ID, s.opts.RuntimeID, contracts.ErrUnavailable))
			return
		}
		resp, _ := contracts.NewRPCSuccess(req.ID, s.opts.RuntimeID, map[string]any{
			"subscribed":   true,
			"connectionId": connID,
		})
		resp.Streaming = true
		if err := writeFrame(resp); err != nil {
			s.dropSub(sub)
			return
		}
		if isNew {
			startSub(sub)
		}
		return
	}

	var (
		sub   *unixSub
		isNew bool
	)
	if req.Stream {
		sub, isNew = ensureSub()
		if sub == nil {
			_ = writeFrame(contracts.NewRPCFailure(req.ID, s.opts.RuntimeID, contracts.ErrUnavailable))
			return
		}
	}

	reqCtx, cancelReq := context.WithCancel(connCtx)
	defer cancelReq()

	var (
		kaMu    sync.Mutex
		kaStop  chan struct{}
		kaDone  chan struct{}
		replied bool
	)
	stopKeepalive := func() {
		kaMu.Lock()
		replied = true
		stopCh := kaStop
		doneCh := kaDone
		kaStop = nil
		kaDone = nil
		kaMu.Unlock()
		if stopCh != nil {
			close(stopCh)
			<-doneCh
		}
	}
	startKeepalive := func() {
		kaMu.Lock()
		if replied || kaStop != nil {
			kaMu.Unlock()
			return
		}
		stopCh := make(chan struct{})
		doneCh := make(chan struct{})
		kaStop = stopCh
		kaDone = doneCh
		interval := s.opts.KeepaliveInterval
		kaMu.Unlock()

		go func() {
			defer close(doneCh)
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-stopCh:
					return
				case <-reqCtx.Done():
					return
				case <-ticker.C:
					if err := writeFrame(contracts.NewRPCKeepalive()); err != nil {
						return
					}
				}
			}
		}()
	}

	ctrl := UnixRequestControl{
		ConnectionID:   connID,
		StartKeepalive: startKeepalive,
	}
	var resp contracts.RPCResponse
	switch {
	case s.opts.RawHandler != nil:
		resp = s.opts.RawHandler(reqCtx, req, ctrl)
	case s.opts.Handler != nil:
		resp = s.opts.Handler.HandleRPC(reqCtx, req.ToRPCRequest())
	default:
		resp = contracts.NewRPCFailure(req.ID, s.opts.RuntimeID, contracts.ErrMethodNotFound)
	}
	if req.Stream && resp.OK != nil && *resp.OK {
		resp.Streaming = true
	}
	stopKeepalive()
	err := writeFrame(resp)
	if isNew {
		if err != nil {
			s.dropSub(sub)
		} else {
			startSub(sub)
		}
	}
}

func checkExpectedRuntimeSource(expected *contracts.ExpectedRuntimeSource, sourceID, runtimeID string) error {
	if expected == nil {
		return nil
	}
	if expected.RuntimeID == "" || expected.SourceID == "" {
		return contracts.NewCodedError(contracts.ErrInvalidParams.Error(), "incomplete expectedRuntimeSource", nil, contracts.ErrInvalidParams)
	}
	if runtimeID != "" && expected.RuntimeID != runtimeID {
		return contracts.NewCodedError(contracts.ErrExpectedRuntimeMismatch.Error(), "runtimeId mismatch", nil, contracts.ErrExpectedRuntimeMismatch)
	}
	if sourceID != "" && expected.SourceID != sourceID {
		return contracts.NewCodedError(contracts.ErrExpectedRuntimeMismatch.Error(), "sourceId mismatch", nil, contracts.ErrExpectedRuntimeMismatch)
	}
	return nil
}

// CallUnix sends a single NDJSON request over socketPath, skipping any _keepalive
// frames until the correlated RPCResponse arrives.
func CallUnix(ctx context.Context, socketPath string, req WireRPCRequest) (contracts.RPCResponse, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return contracts.RPCResponse{}, err
	}
	defer conn.Close()

	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return contracts.RPCResponse{}, err
	}
	if len(raw) > MaxLocalRuntimeRPCBytes {
		return contracts.RPCResponse{}, contracts.NewCodedError(codeRequestTooLarge, "RPC request exceeds the maximum size", nil, contracts.ErrMessageTooLarge)
	}
	raw = append(raw, '\n')
	if _, err := conn.Write(raw); err != nil {
		return contracts.RPCResponse{}, err
	}

	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			if errors.Is(err, io.EOF) && len(line) > 0 {
				var resp contracts.RPCResponse
				if jErr := json.Unmarshal(line, &resp); jErr == nil {
					return resp, nil
				}
			}
			return contracts.RPCResponse{}, err
		}
		var resp contracts.RPCResponse
		if err := json.Unmarshal(line, &resp); err != nil {
			return contracts.RPCResponse{}, err
		}
		if resp.Keepalive {
			continue
		}
		return resp, nil
	}
}

// UnixStreamClient keeps a single persistent Unix NDJSON connection open to
// orcad for multiplexed RPC calls and server-pushed event/binary frames.
type UnixStreamClient struct {
	conn      net.Conn
	authToken string

	writeMu   sync.Mutex
	mu        sync.Mutex
	pending   map[string]chan contracts.RPCResponse
	closed    bool
	closeErr  error
	events    chan StreamFrame
	done      chan struct{}
	readDone  chan struct{}
	closeOnce sync.Once
	reqSeq    atomic.Uint64
}

type unixStreamWireFrame struct {
	Type      string                    `json:"type,omitempty"`
	Event     string                    `json:"event,omitempty"`
	Payload   json.RawMessage           `json:"payload,omitempty"`
	Seq       uint64                    `json:"seq,omitempty"`
	Tag       byte                      `json:"tag,omitempty"`
	DataB64   string                    `json:"dataB64,omitempty"`
	ID        string                    `json:"id,omitempty"`
	OK        *bool                     `json:"ok,omitempty"`
	Result    json.RawMessage           `json:"result,omitempty"`
	Streaming bool                      `json:"streaming,omitempty"`
	Error     *contracts.RPCError       `json:"error,omitempty"`
	Meta      *contracts.RPCFailureMeta `json:"_meta,omitempty"`
	Keepalive bool                      `json:"_keepalive,omitempty"`
}

// DialUnixStream opens a persistent Unix NDJSON connection, completes the
// __orca.subscribe handshake, and begins delivering pushed event/binary frames
// on Events(). Call Close() when done.
func DialUnixStream(ctx context.Context, socketPath, authToken string) (*UnixStreamClient, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return nil, err
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopCancel()

	c := &UnixStreamClient{
		conn:      conn,
		authToken: authToken,
		pending:   make(map[string]chan contracts.RPCResponse),
		events:    make(chan StreamFrame, DefaultUnixSubQueueSize*2),
		done:      make(chan struct{}),
		readDone:  make(chan struct{}),
	}

	subReq := WireRPCRequest{
		ID:        fmt.Sprintf("sub-%d", c.reqSeq.Add(1)),
		Method:    MethodUnixSubscribe,
		AuthToken: authToken,
		Stream:    true,
	}
	raw, err := json.Marshal(subReq)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	raw = append(raw, '\n')
	if _, err := conn.Write(raw); err != nil {
		_ = conn.Close()
		return nil, err
	}

	r := bufio.NewReaderSize(conn, 32*1024)
	for {
		line, err := readLineBounded(r, MaxUnixStreamFrameBytes)
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var wf unixStreamWireFrame
		if err := json.Unmarshal(trimmed, &wf); err != nil {
			_ = conn.Close()
			return nil, err
		}
		if wf.Keepalive {
			continue
		}
		if wf.Type == "event" || wf.Type == "binary" {
			c.trySendEvent(StreamFrame{
				Type:    wf.Type,
				Event:   wf.Event,
				Payload: wf.Payload,
				Seq:     wf.Seq,
				Tag:     wf.Tag,
				DataB64: wf.DataB64,
			})
			continue
		}
		if wf.OK == nil || !*wf.OK {
			_ = conn.Close()
			code := "subscribe_failed"
			msg := "unix stream subscribe failed"
			if wf.Error != nil {
				code = wf.Error.Code
				msg = wf.Error.Message
			}
			var cause error = contracts.ErrInvalidState
			if code == contracts.ErrUnauthorized.Error() {
				cause = contracts.ErrUnauthorized
			}
			return nil, contracts.NewCodedError(code, msg, nil, cause)
		}
		break
	}

	// Clear dial deadline so the persistent stream stays open until Close.
	_ = conn.SetDeadline(time.Time{})
	go c.readLoop(r)
	return c, nil
}

// Events returns the channel receiving server-pushed event and binary frames.
// The channel is closed when the stream terminates. Slow consumers drop frames
// so concurrent Call responses never deadlock.
func (c *UnixStreamClient) Events() <-chan StreamFrame {
	return c.events
}

// Call sends an RPC request over the persistent Unix stream and waits for its
// correlated response while event/binary frames continue flowing on Events().
func (c *UnixStreamClient) Call(ctx context.Context, req WireRPCRequest) (contracts.RPCResponse, error) {
	if req.ID == "" {
		req.ID = fmt.Sprintf("rpc-%d", c.reqSeq.Add(1))
	}
	if req.AuthToken == "" {
		req.AuthToken = c.authToken
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return contracts.RPCResponse{}, err
	}
	if len(raw) > MaxLocalRuntimeRPCBytes {
		return contracts.RPCResponse{}, contracts.NewCodedError(codeRequestTooLarge, "RPC request exceeds the maximum size", nil, contracts.ErrMessageTooLarge)
	}
	raw = append(raw, '\n')

	ch := make(chan contracts.RPCResponse, 1)
	c.mu.Lock()
	if c.closed {
		closeErr := c.closeErr
		c.mu.Unlock()
		if closeErr == nil {
			closeErr = net.ErrClosed
		}
		return contracts.RPCResponse{}, closeErr
	}
	if _, dup := c.pending[req.ID]; dup {
		c.mu.Unlock()
		return contracts.RPCResponse{}, fmt.Errorf("%w: duplicate request id %q", contracts.ErrInvalidParams, req.ID)
	}
	c.pending[req.ID] = ch
	c.mu.Unlock()

	cleanup := func() {
		c.mu.Lock()
		delete(c.pending, req.ID)
		c.mu.Unlock()
	}

	c.writeMu.Lock()
	_, err = c.conn.Write(raw)
	c.writeMu.Unlock()
	if err != nil {
		cleanup()
		return contracts.RPCResponse{}, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			c.mu.Lock()
			closeErr := c.closeErr
			c.mu.Unlock()
			if closeErr == nil {
				closeErr = io.EOF
			}
			return contracts.RPCResponse{}, closeErr
		}
		return resp, nil
	case <-ctx.Done():
		cleanup()
		return contracts.RPCResponse{}, ctx.Err()
	case <-c.done:
		cleanup()
		c.mu.Lock()
		closeErr := c.closeErr
		c.mu.Unlock()
		if closeErr == nil {
			closeErr = io.EOF
		}
		return contracts.RPCResponse{}, closeErr
	}
}

// Close terminates the persistent stream and waits for its reader goroutine.
func (c *UnixStreamClient) Close() error {
	c.shutdown(net.ErrClosed)
	<-c.readDone
	return nil
}

func (c *UnixStreamClient) shutdown(err error) {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.closeErr = err
		pending := c.pending
		c.pending = make(map[string]chan contracts.RPCResponse)
		c.mu.Unlock()
		close(c.done)
		_ = c.conn.Close()
		for _, ch := range pending {
			close(ch)
		}
	})
}

func (c *UnixStreamClient) trySendEvent(sf StreamFrame) {
	select {
	case c.events <- sf:
	case <-c.done:
	default:
		// Drop pushed frame if consumer falls behind so RPC replies stay live.
	}
}

func (c *UnixStreamClient) readLoop(r *bufio.Reader) {
	defer func() {
		close(c.events)
		close(c.readDone)
	}()
	for {
		line, err := readLineBounded(r, MaxUnixStreamFrameBytes)
		if err != nil {
			c.shutdown(err)
			return
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var wf unixStreamWireFrame
		if err := json.Unmarshal(trimmed, &wf); err != nil {
			continue
		}
		if wf.Keepalive {
			continue
		}
		if wf.Type == "event" || wf.Type == "binary" {
			c.trySendEvent(StreamFrame{
				Type:    wf.Type,
				Event:   wf.Event,
				Payload: wf.Payload,
				Seq:     wf.Seq,
				Tag:     wf.Tag,
				DataB64: wf.DataB64,
			})
			continue
		}
		if wf.ID == "" {
			continue
		}
		c.mu.Lock()
		ch, ok := c.pending[wf.ID]
		if ok {
			delete(c.pending, wf.ID)
		}
		c.mu.Unlock()
		if ok {
			ch <- contracts.RPCResponse{
				ID:        wf.ID,
				OK:        wf.OK,
				Result:    wf.Result,
				Streaming: wf.Streaming,
				Error:     wf.Error,
				Meta:      wf.Meta,
			}
			close(ch)
		}
	}
}

func readLineBounded(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(buf)+len(frag) > maxBytes {
			return nil, contracts.NewCodedError(codeRequestTooLarge, "stream frame exceeds maximum size", nil, contracts.ErrMessageTooLarge)
		}
		if err == nil {
			if len(buf) == 0 {
				return bytes.Clone(frag), nil
			}
			buf = append(buf, frag...)
			return buf, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			buf = append(buf, frag...)
			continue
		}
		if errors.Is(err, io.EOF) && len(buf)+len(frag) > 0 {
			buf = append(buf, frag...)
			return buf, nil
		}
		return nil, err
	}
}
