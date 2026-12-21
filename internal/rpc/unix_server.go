package rpc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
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
)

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
	IdleTimeout       time.Duration
	KeepaliveInterval time.Duration
	Handler           contracts.RPCHandler
	RawHandler        UnixRawHandler
}

// UnixServer serves Protocol v3 NDJSON RPC over a mode-0600 Unix domain socket.
type UnixServer struct {
	opts UnixServerOptions

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	closed   bool
	sem      chan struct{}
	connSeq  atomic.Uint64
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
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = DefaultUnixIdleTimeout
	}
	if opts.KeepaliveInterval <= 0 {
		opts.KeepaliveInterval = DefaultKeepaliveInterval
	}
	return &UnixServer{
		opts:  opts,
		conns: make(map[net.Conn]struct{}),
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
	s.mu.Unlock()

	err := ln.Close()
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

func (s *UnixServer) serveConn(conn net.Conn) {
	connID := fmt.Sprintf("unix-%d", s.connSeq.Add(1))
	connCtx, cancelConn := context.WithCancel(context.Background())
	defer cancelConn()

	var (
		writeMu  sync.Mutex
		stateMu  sync.Mutex
		inflight int
		dispWG   sync.WaitGroup
	)
	updateDeadline := func() {
		stateMu.Lock()
		n := inflight
		stateMu.Unlock()
		if n > 0 {
			_ = conn.SetReadDeadline(time.Time{})
		} else {
			_ = conn.SetReadDeadline(time.Now().Add(s.opts.IdleTimeout))
		}
	}
	writeFrame := func(resp contracts.RPCResponse) error {
		raw, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		raw = append(raw, '\n')
		writeMu.Lock()
		defer writeMu.Unlock()
		_, err = conn.Write(raw)
		return err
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
							contracts.NewCodedError(contracts.ErrMessageTooLarge.Error(), "RPC request exceeds the maximum size", nil, contracts.ErrMessageTooLarge)))
						dispWG.Wait()
						return
					}
					lineBuf = append(lineBuf, chunk...)
					break
				}
				part := chunk[:nl]
				chunk = chunk[nl+1:]
				if len(lineBuf)+len(part) > s.opts.MaxFrameBytes {
					_ = writeFrame(contracts.NewRPCFailure("unknown", s.opts.RuntimeID,
						contracts.NewCodedError(contracts.ErrMessageTooLarge.Error(), "RPC request exceeds the maximum size", nil, contracts.ErrMessageTooLarge)))
					dispWG.Wait()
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
					s.dispatchLine(connCtx, connID, line, writeFrame)
				}(trimmed)
			}
		}
		if readErr != nil {
			cancelConn()
			dispWG.Wait()
			return
		}
	}
}

func (s *UnixServer) dispatchLine(connCtx context.Context, connID string, line []byte, writeFrame func(contracts.RPCResponse) error) {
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
	stopKeepalive()
	_ = writeFrame(resp)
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
		return contracts.RPCResponse{}, contracts.ErrMessageTooLarge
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
