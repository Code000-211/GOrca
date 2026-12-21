package jsonrpc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// ProtocolVersion is the JSON-RPC protocol version emitted on every envelope.
	ProtocolVersion = "2.0"

	// DefaultMaxMessageSize caps a single inbound or outbound JSON-RPC frame at 4 MiB.
	DefaultMaxMessageSize = 4 * 1024 * 1024

	// Standard JSON-RPC 2.0 error codes.
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternalError  = -32603

	// CancelledNotificationMethod is forwarded when a caller's context is canceled.
	CancelledNotificationMethod = "notifications/cancelled"
)

// Framing selects the wire framing for a JSON-RPC 2.0 stream.
type Framing string

const (
	// FramingNewline uses newline-delimited JSON (NDJSON).
	FramingNewline Framing = "ndjson"
	// FramingContentLength uses LSP/MCP-style Content-Length headers.
	FramingContentLength Framing = "content-length"
)

// Error represents a JSON-RPC 2.0 error object.
type Error struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return fmt.Sprintf("jsonrpc error %d: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("jsonrpc error %d", e.Code)
}

// Envelope is a raw JSON-RPC 2.0 message (request, notification, or response).
type Envelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *Error          `json:"error,omitempty"`
}

// Request represents an inbound JSON-RPC 2.0 request or notification.
type Request struct {
	ID     json.RawMessage
	Method string
	Params json.RawMessage
}

// IsNotification reports whether the request omits an id.
func (r Request) IsNotification() bool {
	return len(bytes.TrimSpace(r.ID)) == 0
}

// Handler processes an inbound JSON-RPC 2.0 request or notification.
type Handler func(ctx context.Context, req Request) (any, error)

// PeerOptions configures a Peer.
type PeerOptions struct {
	Framing        Framing
	MaxMessageSize int
	Handler        Handler
	OnClose        func(err error)
}

type pendingCall struct {
	ch chan Envelope
}

// Peer is a bidirectional JSON-RPC 2.0 endpoint over an io.ReadWriteCloser.
//
// Lock discipline:
//   - writeMu serializes writes to the underlying stream (leaf lock; never invokes callbacks).
//   - mu guards pending map, inflight cancellation funcs, closed state, and closeErr (leaf lock).
//   - Handler callbacks and OnClose are never invoked while holding mu or writeMu.
type Peer struct {
	rwc     io.ReadWriteCloser
	framing Framing
	maxSize int
	handler Handler
	onClose func(err error)

	writeMu sync.Mutex

	mu        sync.Mutex
	nextID    atomic.Uint64
	pending   map[string]*pendingCall
	inflight  map[string]context.CancelFunc
	closed    bool
	closeErr  error
	doneCh    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// NewPeer constructs and starts the read loop for a bidirectional JSON-RPC 2.0 Peer.
func NewPeer(rwc io.ReadWriteCloser, opts PeerOptions) *Peer {
	framing := opts.Framing
	if framing == "" {
		framing = FramingNewline
	}
	maxSize := opts.MaxMessageSize
	if maxSize <= 0 {
		maxSize = DefaultMaxMessageSize
	}
	p := &Peer{
		rwc:      rwc,
		framing:  framing,
		maxSize:  maxSize,
		handler:  opts.Handler,
		onClose:  opts.OnClose,
		pending:  make(map[string]*pendingCall),
		inflight: make(map[string]context.CancelFunc),
		doneCh:   make(chan struct{}),
	}
	p.wg.Add(1)
	go p.readLoop()
	return p
}

// Done is closed once the peer's read loop exits.
func (p *Peer) Done() <-chan struct{} {
	return p.doneCh
}

// Call sends a JSON-RPC 2.0 request and waits for the matching response or ctx cancellation.
// If ctx is canceled before the response arrives, a notifications/cancelled notification is
// forwarded asynchronously on a best-effort basis.
func (p *Peer) Call(ctx context.Context, method string, params any, result any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var rawParams json.RawMessage
	if params != nil {
		encoded, err := json.Marshal(params)
		if err != nil {
			return fmt.Errorf("jsonrpc marshal params for %s: %w", method, err)
		}
		rawParams = encoded
	}

	idNum := p.nextID.Add(1)
	idRaw := json.RawMessage(strconv.FormatUint(idNum, 10))
	idKey := normalizeID(idRaw)

	pc := &pendingCall{ch: make(chan Envelope, 1)}
	p.mu.Lock()
	if p.closed {
		err := p.closeErr
		p.mu.Unlock()
		if err == nil {
			err = io.EOF
		}
		return err
	}
	p.pending[idKey] = pc
	p.mu.Unlock()

	env := Envelope{
		JSONRPC: ProtocolVersion,
		ID:      idRaw,
		Method:  method,
		Params:  rawParams,
	}
	if err := p.writeEnvelope(env); err != nil {
		p.mu.Lock()
		delete(p.pending, idKey)
		p.mu.Unlock()
		return err
	}

	select {
	case resp, ok := <-pc.ch:
		if !ok {
			return p.closedError()
		}
		if resp.Error != nil {
			return resp.Error
		}
		if result != nil && len(bytes.TrimSpace(resp.Result)) > 0 && !bytes.Equal(bytes.TrimSpace(resp.Result), []byte("null")) {
			if err := json.Unmarshal(resp.Result, result); err != nil {
				return fmt.Errorf("jsonrpc unmarshal result for %s: %w", method, err)
			}
		}
		return nil
	case <-ctx.Done():
		p.mu.Lock()
		delete(p.pending, idKey)
		p.mu.Unlock()
		// Forward cancellation notification best-effort without blocking caller return.
		_ = p.Notify(CancelledNotificationMethod, map[string]any{
			"requestId": idNum,
			"reason":    ctx.Err().Error(),
		})
		return ctx.Err()
	}
}

// Notify sends a JSON-RPC 2.0 notification (no id, no response expected).
func (p *Peer) Notify(method string, params any) error {
	var rawParams json.RawMessage
	if params != nil {
		encoded, err := json.Marshal(params)
		if err != nil {
			return fmt.Errorf("jsonrpc marshal notification %s: %w", method, err)
		}
		rawParams = encoded
	}
	return p.writeEnvelope(Envelope{
		JSONRPC: ProtocolVersion,
		Method:  method,
		Params:  rawParams,
	})
}

// Close closes the underlying transport and fails all pending calls.
func (p *Peer) Close() error {
	return p.shutdown(errors.New("jsonrpc peer closed"))
}

// Err returns the error that terminated the peer, if closed.
func (p *Peer) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closeErr
}

func (p *Peer) closedError() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closeErr != nil {
		return p.closeErr
	}
	return io.EOF
}

func (p *Peer) shutdown(cause error) error {
	var closeErr error
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		if p.closeErr == nil {
			p.closeErr = cause
		}
		pending := p.pending
		p.pending = make(map[string]*pendingCall)
		inflight := p.inflight
		p.inflight = make(map[string]context.CancelFunc)
		p.mu.Unlock()

		for _, pc := range pending {
			close(pc.ch)
		}
		for _, cancel := range inflight {
			cancel()
		}
		closeErr = p.rwc.Close()
		if p.onClose != nil {
			p.onClose(cause)
		}
	})
	return closeErr
}

func (p *Peer) writeEnvelope(env Envelope) error {
	data, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("jsonrpc marshal envelope: %w", err)
	}
	if len(data) > p.maxSize {
		return fmt.Errorf("%w: %d > %d", contracts.ErrMessageTooBig, len(data), p.maxSize)
	}

	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	var errWrite error
	switch p.framing {
	case FramingContentLength:
		header := fmt.Sprintf("Content-Length: %d\r\n\r\n", len(data))
		if _, errWrite = io.WriteString(p.rwc, header); errWrite == nil {
			_, errWrite = p.rwc.Write(data)
		}
	default:
		buf := make([]byte, len(data)+1)
		copy(buf, data)
		buf[len(data)] = '\n'
		_, errWrite = p.rwc.Write(buf)
	}
	return errWrite
}

func (p *Peer) readLoop() {
	defer p.wg.Done()
	defer close(p.doneCh)

	reader := bufio.NewReaderSize(p.rwc, 64*1024)
	for {
		payload, err := p.readFrame(reader)
		if err != nil {
			_ = p.shutdown(err)
			return
		}
		if len(bytes.TrimSpace(payload)) == 0 {
			continue
		}
		var env Envelope
		if err := json.Unmarshal(payload, &env); err != nil {
			_ = p.writeEnvelope(Envelope{
				JSONRPC: ProtocolVersion,
				Error: &Error{
					Code:    CodeParseError,
					Message: "invalid JSON payload",
				},
			})
			continue
		}
		if env.Method != "" {
			p.dispatchIncoming(env)
			continue
		}
		// Response message.
		idKey := normalizeID(env.ID)
		if idKey == "" {
			continue
		}
		p.mu.Lock()
		pc, ok := p.pending[idKey]
		if ok {
			delete(p.pending, idKey)
		}
		p.mu.Unlock()
		if ok {
			pc.ch <- env
			close(pc.ch)
		}
	}
}

func (p *Peer) dispatchIncoming(env Envelope) {
	req := Request{
		ID:     env.ID,
		Method: env.Method,
		Params: env.Params,
	}

	if env.Method == CancelledNotificationMethod {
		var cancelParams struct {
			RequestID json.RawMessage `json:"requestId"`
		}
		if err := json.Unmarshal(env.Params, &cancelParams); err == nil {
			idKey := normalizeID(cancelParams.RequestID)
			if idKey != "" {
				p.mu.Lock()
				cancel, ok := p.inflight[idKey]
				if ok {
					delete(p.inflight, idKey)
				}
				p.mu.Unlock()
				if ok {
					cancel()
				}
			}
		}
		return
	}

	isNotif := req.IsNotification()
	idKey := normalizeID(req.ID)
	ctx, cancel := context.WithCancel(context.Background())
	if !isNotif && idKey != "" {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			cancel()
			return
		}
		p.inflight[idKey] = cancel
		p.mu.Unlock()
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer func() {
			cancel()
			if !isNotif && idKey != "" {
				p.mu.Lock()
				delete(p.inflight, idKey)
				p.mu.Unlock()
			}
		}()

		if p.handler == nil {
			if !isNotif {
				_ = p.writeEnvelope(Envelope{
					JSONRPC: ProtocolVersion,
					ID:      req.ID,
					Error: &Error{
						Code:    CodeMethodNotFound,
						Message: fmt.Sprintf("method not found: %s", req.Method),
					},
				})
			}
			return
		}

		res, err := p.handler(ctx, req)
		if isNotif {
			return
		}
		resp := Envelope{
			JSONRPC: ProtocolVersion,
			ID:      req.ID,
		}
		if err != nil {
			var rpcErr *Error
			if errors.As(err, &rpcErr) {
				resp.Error = rpcErr
			} else {
				resp.Error = &Error{
					Code:    CodeInternalError,
					Message: err.Error(),
				}
			}
		} else {
			if res == nil {
				resp.Result = json.RawMessage("null")
			} else {
				encoded, mErr := json.Marshal(res)
				if mErr != nil {
					resp.Error = &Error{
						Code:    CodeInternalError,
						Message: fmt.Sprintf("marshal response: %v", mErr),
					}
				} else {
					resp.Result = encoded
				}
			}
		}
		_ = p.writeEnvelope(resp)
	}()
}

func (p *Peer) readFrame(r *bufio.Reader) ([]byte, error) {
	switch p.framing {
	case FramingContentLength:
		return readContentLengthFrame(r, p.maxSize)
	default:
		return readLineFrame(r, p.maxSize)
	}
}

func readLineFrame(r *bufio.Reader, maxSize int) ([]byte, error) {
	var buf bytes.Buffer
	for {
		frag, isPrefix, err := r.ReadLine()
		if err != nil {
			if buf.Len() > 0 && errors.Is(err, io.EOF) {
				return buf.Bytes(), nil
			}
			return nil, err
		}
		if buf.Len()+len(frag) > maxSize {
			return nil, fmt.Errorf("%w: frame exceeds %d bytes", contracts.ErrMessageTooBig, maxSize)
		}
		buf.Write(frag)
		if !isPrefix {
			return buf.Bytes(), nil
		}
	}
}

func readContentLengthFrame(r *bufio.Reader, maxSize int) ([]byte, error) {
	contentLength := -1
	for {
		line, err := readBoundedHeaderLine(r, 8192)
		if err != nil {
			return nil, err
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			break
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "content-length:") {
			val := strings.TrimSpace(trimmed[len("content-length:"):])
			n, err := strconv.Atoi(val)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("%w: invalid Content-Length %q", contracts.ErrInvalidParams, val)
			}
			if n > maxSize {
				return nil, fmt.Errorf("%w: Content-Length %d exceeds %d bytes", contracts.ErrMessageTooBig, n, maxSize)
			}
			contentLength = n
		}
	}
	if contentLength < 0 {
		return nil, fmt.Errorf("%w: missing Content-Length header", contracts.ErrInvalidParams)
	}
	payload := make([]byte, contentLength)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func readBoundedHeaderLine(r *bufio.Reader, maxLen int) (string, error) {
	var buf bytes.Buffer
	for {
		b, err := r.ReadByte()
		if err != nil {
			return "", err
		}
		buf.WriteByte(b)
		if b == '\n' {
			return buf.String(), nil
		}
		if buf.Len() > maxLen {
			return "", fmt.Errorf("%w: header line exceeds %d bytes", contracts.ErrMessageTooBig, maxLen)
		}
	}
}

func normalizeID(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return "s:" + s
	}
	return "n:" + string(trimmed)
}

// ListenUnix creates a Unix domain socket at socketPath with 0600 permissions.
func ListenUnix(socketPath string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o700); err != nil {
		return nil, err
	}
	_ = os.Remove(socketPath)
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(socketPath)
		return nil, err
	}
	return ln, nil
}

// DialUnix connects to a Unix domain socket with context cancellation support.
func DialUnix(ctx context.Context, socketPath string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "unix", socketPath)
}

// StdioReadWriteCloser adapts a subprocess stdout reader and stdin writer to io.ReadWriteCloser.
type StdioReadWriteCloser struct {
	r         io.ReadCloser
	w         io.WriteCloser
	closeOnce sync.Once
	onClose   func() error
}

// NewStdioReadWriteCloser wraps r and w into an io.ReadWriteCloser.
func NewStdioReadWriteCloser(r io.ReadCloser, w io.WriteCloser, onClose func() error) *StdioReadWriteCloser {
	return &StdioReadWriteCloser{r: r, w: w, onClose: onClose}
}

func (s *StdioReadWriteCloser) Read(p []byte) (int, error)  { return s.r.Read(p) }
func (s *StdioReadWriteCloser) Write(p []byte) (int, error) { return s.w.Write(p) }

func (s *StdioReadWriteCloser) Close() error {
	var err error
	s.closeOnce.Do(func() {
		wErr := s.w.Close()
		rErr := s.r.Close()
		var cErr error
		if s.onClose != nil {
			cErr = s.onClose()
		}
		err = errors.Join(wErr, rErr, cErr)
	})
	return err
}
