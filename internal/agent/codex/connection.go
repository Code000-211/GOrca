package codex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// DefaultMaxFrameBytes bounds a single JSONL-RPC frame read from stdout.
	DefaultMaxFrameBytes = 16 * 1024 * 1024
	// DefaultRequestTimeout is the default per-RPC request deadline.
	DefaultRequestTimeout = 30 * time.Second
	// DefaultHandshakeTimeout is the default initialize handshake deadline.
	DefaultHandshakeTimeout = 15 * time.Second
	// DefaultCapabilityRetryInterval is how long missing capabilities remain cached.
	DefaultCapabilityRetryInterval = 30 * time.Minute
	// DefaultCapabilityMaxEntries bounds the host capability cache size.
	DefaultCapabilityMaxEntries = 256
	// MaxStderrTailBytes bounds captured stderr diagnostics.
	MaxStderrTailBytes = 8 * 1024
	// maxTimedOutRemembered caps remembered timed-out request ids.
	maxTimedOutRemembered = 64
	// maxPrefixScanBytes caps the retained prefix of an oversized line.
	maxPrefixScanBytes = 4096
)

// ServerRequest represents a server-initiated JSON-RPC request (both method and id).
type ServerRequest struct {
	ID     any             `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

// ConnectionHandlers receives asynchronous notifications, server requests, and lifecycle events.
type ConnectionHandlers struct {
	OnNotification   func(method string, params json.RawMessage)
	OnServerRequest  func(req ServerRequest)
	OnUnhandledFrame func(kind string, payload any)
	OnClose          func(err error)
	OnExit           func(err error, proof ExitProof)
}

// ExitProof records observable subprocess exit status after shutdown or failure.
type ExitProof struct {
	Exited     bool
	TreeExited bool
	ExitCode   int
	HasCode    bool
	Signal     string
	StderrTail string
}

// ConnectionConfig configures a codex app-server stdio JSONL-RPC Connection.
type ConnectionConfig struct {
	MaxFrameBytes    int
	RequestTimeout   time.Duration
	HandshakeTimeout time.Duration
	RequestFloor     int64
	MergeDeltas      bool // Enabled by default when using DefaultConnectionConfig; explicit in structs.
	Handlers         ConnectionHandlers
}

// DefaultConnectionConfig returns recommended defaults for Connection.
func DefaultConnectionConfig() ConnectionConfig {
	return ConnectionConfig{
		MaxFrameBytes:    DefaultMaxFrameBytes,
		RequestTimeout:   DefaultRequestTimeout,
		HandshakeTimeout: DefaultHandshakeTimeout,
		MergeDeltas:      true,
	}
}

// ProcessSpec configures spawning a `codex app-server` subprocess.
type ProcessSpec struct {
	Command string
	Args    []string
	Cwd     string
	Env     map[string]string
}

// BuildReadOnlyAppServerArgs returns the canonical arguments for a read-only
// codex app-server process, overriding approval_policy to on-request.
func BuildReadOnlyAppServerArgs() []string {
	return []string{"-c", "approval_policy=on-request", "app-server"}
}

// BuildDisablePluginsArgs returns flags disabling Codex plugins for probes.
func BuildDisablePluginsArgs() []string {
	return []string{"-c", "features.plugins=false"}
}

// BuildShortLivedProbeAppServerArgs returns args for short-lived probe sessions
// (disables plugins so marketplace clones cannot outlive teardown).
func BuildShortLivedProbeAppServerArgs() []string {
	return []string{"-c", "approval_policy=on-request", "-c", "features.plugins=false", "app-server"}
}

// CapabilityEntry stores a cached capability probe outcome for a host key.
type CapabilityEntry struct {
	Supported bool
	Reason    string
	CheckedAt time.Time
}

// CapabilityCache caches host-keyed app-server capability probes with bounded
// cardinality and TTL retry (matching codex-app-server-capability-cache.ts).
type CapabilityCache struct {
	ttl        time.Duration
	maxEntries int
	now        func() time.Time

	mu      sync.Mutex
	entries map[string]CapabilityEntry
	order   []string
}

// NewCapabilityCache constructs a CapabilityCache.
func NewCapabilityCache(ttl time.Duration, maxEntries int) *CapabilityCache {
	if ttl <= 0 {
		ttl = DefaultCapabilityRetryInterval
	}
	if maxEntries <= 0 {
		maxEntries = DefaultCapabilityMaxEntries
	}
	return &CapabilityCache{
		ttl:        ttl,
		maxEntries: maxEntries,
		now:        time.Now,
		entries:    make(map[string]CapabilityEntry),
	}
}

// Get returns a non-expired cached capability entry for hostKey.
func (c *CapabilityCache) Get(hostKey string) (CapabilityEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[hostKey]
	if !ok {
		return CapabilityEntry{}, false
	}
	if c.now().Sub(entry.CheckedAt) >= c.ttl {
		delete(c.entries, hostKey)
		return CapabilityEntry{}, false
	}
	return entry, true
}

// Set records a capability probe outcome for hostKey.
func (c *CapabilityCache) Set(hostKey string, supported bool, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.entries[hostKey]; !exists {
		if len(c.entries) >= c.maxEntries {
			// Evict oldest valid entry.
			for len(c.order) > 0 {
				oldest := c.order[0]
				c.order = c.order[1:]
				if _, ok := c.entries[oldest]; ok {
					delete(c.entries, oldest)
					break
				}
			}
		}
		c.order = append(c.order, hostKey)
	}
	c.entries[hostKey] = CapabilityEntry{
		Supported: supported,
		Reason:    reason,
		CheckedAt: c.now(),
	}
}

// Invalidate removes a cached entry for hostKey.
func (c *CapabilityCache) Invalidate(hostKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, hostKey)
}

type pendingCall struct {
	method string
	ch     chan rpcResult
}

type rpcResult struct {
	result json.RawMessage
	err    error
}

type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf = append(b.buf, p...)
	if len(b.buf) > b.max {
		b.buf = append([]byte(nil), b.buf[len(b.buf)-b.max:]...)
	}
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

// Connection manages a persistent stdio JSONL-RPC session with `codex app-server`.
type Connection struct {
	cfg      ConnectionConfig
	handlers ConnectionHandlers

	stdin  io.WriteCloser
	stdout io.ReadCloser
	cmd    *exec.Cmd
	pgid   int
	stderr *tailBuffer

	writeMu sync.Mutex

	mu               sync.Mutex
	nextID           int64
	requestFloor     int64
	pending          map[int64]*pendingCall
	timedOutOrder    []int64
	timedOutMethods  map[int64]string
	closing          bool
	closed           bool
	terminalErr      error
	exitProof        ExitProof
	exitReported     bool
	closeReported    bool
	initializeResult json.RawMessage

	readerDone chan struct{}
	waitDone   chan struct{}
	closeOnce  sync.Once
}

// StartProcess spawns `codex app-server` in its own process group and starts
// the bounded JSONL-RPC reader goroutine.
func StartProcess(ctx context.Context, spec ProcessSpec, cfg ConnectionConfig) (*Connection, error) {
	if spec.Command == "" {
		return nil, fmt.Errorf("%w: empty command", ErrInvalidConfig)
	}
	args := spec.Args
	if len(args) == 0 {
		args = BuildReadOnlyAppServerArgs()
	}
	cmd := exec.Command(spec.Command, args...)
	if spec.Cwd != "" {
		cmd.Dir = spec.Cwd
	}
	if len(spec.Env) > 0 {
		envMap := make(map[string]string)
		for _, kv := range os.Environ() {
			if k, v, ok := strings.Cut(kv, "="); ok {
				envMap[k] = v
			}
		}
		for k, v := range spec.Env {
			envMap[k] = v
		}
		envList := make([]string, 0, len(envMap))
		for k, v := range envMap {
			envList = append(envList, k+"="+v)
		}
		cmd.Env = envList
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("codex stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("codex stdout pipe: %w", err)
	}
	stderrTail := &tailBuffer{max: MaxStderrTailBytes}
	cmd.Stderr = stderrTail

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("codex start %q: %w", spec.Command, err)
	}

	c := newConnection(stdin, stdout, cfg)
	c.cmd = cmd
	c.pgid = cmd.Process.Pid
	c.stderr = stderrTail
	c.waitDone = make(chan struct{})

	go c.waitProcess()
	go c.readLoop()

	if ctx != nil && ctx.Err() != nil {
		_ = c.Close()
		return nil, ctx.Err()
	}
	return c, nil
}

// NewStreamConnection wraps arbitrary stdio streams (useful for testing and relays).
func NewStreamConnection(stdin io.WriteCloser, stdout io.ReadCloser, cfg ConnectionConfig) *Connection {
	c := newConnection(stdin, stdout, cfg)
	go c.readLoop()
	return c
}

func newConnection(stdin io.WriteCloser, stdout io.ReadCloser, cfg ConnectionConfig) *Connection {
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = DefaultRequestTimeout
	}
	if cfg.HandshakeTimeout <= 0 {
		cfg.HandshakeTimeout = DefaultHandshakeTimeout
	}
	return &Connection{
		cfg:             cfg,
		handlers:        cfg.Handlers,
		stdin:           stdin,
		stdout:          stdout,
		nextID:          cfg.RequestFloor + 1,
		requestFloor:    cfg.RequestFloor,
		pending:         make(map[int64]*pendingCall),
		timedOutMethods: make(map[int64]string),
		readerDone:      make(chan struct{}),
	}
}

// PID returns the subprocess PID, or 0 for stream-only connections.
func (c *Connection) PID() int {
	if c.cmd == nil || c.cmd.Process == nil {
		return 0
	}
	return c.cmd.Process.Pid
}

// InitializeResult returns a copy of the raw initialize result payload.
func (c *Connection) InitializeResult() json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.initializeResult) == 0 {
		return nil
	}
	out := make(json.RawMessage, len(c.initializeResult))
	copy(out, c.initializeResult)
	return out
}

// Closed reports whether the connection has closed or failed.
func (c *Connection) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed || c.closing || c.terminalErr != nil
}

// ExitProof returns the recorded subprocess exit proof.
func (c *Connection) ExitProof() ExitProof {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.exitProof
	if c.stderr != nil {
		p.StderrTail = c.stderr.String()
	}
	return p
}

// Handshake performs the `initialize` request followed by the `initialized`
// notification, returning a *HandshakeExitError with exit-proof diagnostics on failure.
func (c *Connection) Handshake(ctx context.Context, timeout time.Duration) (json.RawMessage, error) {
	if timeout <= 0 {
		timeout = c.cfg.HandshakeTimeout
	}
	hctx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		hctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	params := map[string]any{
		"clientInfo": map[string]any{
			"name":    "orca_desktop",
			"title":   "Orca",
			"version": "0.0.0",
		},
		"capabilities": map[string]any{
			"experimentalApi":                true,
			"requestAttestation":             false,
			"mcpServerOpenaiFormElicitation": false,
			"extensions": map[string]any{
				"openai/standard-form-input": map[string]any{},
			},
		},
	}
	res, err := c.Request(hctx, "initialize", params)
	if err != nil {
		// Wait briefly for process exit status if subprocess died during handshake.
		if c.waitDone != nil {
			select {
			case <-c.waitDone:
			case <-time.After(150 * time.Millisecond):
			}
		}
		proof := c.ExitProof()
		if StderrIndicatesMissingAppServer(proof.StderrTail) {
			return nil, fmt.Errorf("%w: %s", ErrUnsupported, strings.TrimSpace(proof.StderrTail))
		}
		return nil, &HandshakeExitError{
			Exited:     proof.Exited,
			TreeExited: proof.TreeExited,
			ExitCode:   proof.ExitCode,
			HasCode:    proof.HasCode,
			Signal:     proof.Signal,
			StderrTail: proof.StderrTail,
			Cause:      err,
		}
	}
	c.mu.Lock()
	c.initializeResult = append(json.RawMessage(nil), res...)
	c.mu.Unlock()
	c.Notify("initialized", nil)
	return res, nil
}

// Request sends a JSON-RPC request and waits for its correlated response.
func (c *Connection) Request(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	reqCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && c.cfg.RequestTimeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, c.cfg.RequestTimeout)
		defer cancel()
	}

	c.mu.Lock()
	if c.closing || c.closed {
		err := c.terminalErr
		if err == nil {
			err = ErrConnectionClosed
		}
		c.mu.Unlock()
		return nil, fmt.Errorf("%w (%s)", err, method)
	}
	if c.terminalErr != nil {
		err := c.terminalErr
		c.mu.Unlock()
		return nil, err
	}
	id := c.nextID
	c.nextID++
	waiter := &pendingCall{
		method: method,
		ch:     make(chan rpcResult, 1),
	}
	c.pending[id] = waiter
	c.mu.Unlock()

	payload := map[string]any{
		"method": method,
		"id":     id,
	}
	if params != nil {
		payload["params"] = params
	}
	if err := c.writeJSONLine(payload); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		c.failTransport(err)
		return nil, err
	}

	select {
	case res := <-waiter.ch:
		return res.result, res.err
	case <-reqCtx.Done():
		c.timeOutPending(id)
		if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: codex app-server %s exceeded deadline", ErrTimeout, method)
		}
		return nil, reqCtx.Err()
	}
}

// Notify sends a fire-and-forget JSON-RPC notification.
func (c *Connection) Notify(method string, params any) error {
	c.mu.Lock()
	if c.closing || c.closed || c.terminalErr != nil {
		err := c.terminalErr
		if err == nil {
			err = ErrConnectionClosed
		}
		c.mu.Unlock()
		return err
	}
	c.mu.Unlock()

	payload := map[string]any{"method": method}
	if params != nil {
		payload["params"] = params
	}
	return c.writeJSONLine(payload)
}

// Respond replies to a server-initiated JSON-RPC request.
func (c *Connection) Respond(id any, result any) bool {
	c.mu.Lock()
	open := !c.closed && c.terminalErr == nil
	c.mu.Unlock()
	if !open {
		return false
	}
	err := c.writeJSONLine(map[string]any{
		"id":     id,
		"result": result,
	})
	return err == nil
}

// RespondError replies to a server-initiated JSON-RPC request with an error object.
func (c *Connection) RespondError(id any, code int, message string) bool {
	c.mu.Lock()
	open := !c.closed && c.terminalErr == nil
	c.mu.Unlock()
	if !open {
		return false
	}
	err := c.writeJSONLine(map[string]any{
		"id": id,
		"error": map[string]any{
			"code":    code,
			"message": message,
		},
	})
	return err == nil
}

// Close shuts down the connection, kills the subprocess tree (if any),
// reaps the child process, and waits for the reader goroutine to exit.
func (c *Connection) Close() error {
	var closeErr error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closing = true
		notifyClose := !c.closeReported
		c.closeReported = true
		termErr := c.terminalErr
		if termErr == nil {
			termErr = ErrConnectionClosed
		}
		c.mu.Unlock()

		if notifyClose && c.handlers.OnClose != nil {
			c.handlers.OnClose(termErr)
		}

		// Close stdin first to signal orderly shutdown.
		c.writeMu.Lock()
		if c.stdin != nil {
			_ = c.stdin.Close()
		}
		c.writeMu.Unlock()

		// Terminate process group / tree when managing a subprocess.
		if c.cmd != nil && c.cmd.Process != nil {
			treeExited := c.killProcessTree()
			<-c.waitDone
			c.mu.Lock()
			c.exitProof.TreeExited = treeExited
			c.mu.Unlock()
		}

		if c.stdout != nil {
			_ = c.stdout.Close()
		}

		// Ensure reader goroutine finishes cleanly before returning.
		<-c.readerDone

		c.mu.Lock()
		c.closed = true
		c.failPendingLocked(termErr)
		proof := c.exitProof
		if c.stderr != nil {
			proof.StderrTail = c.stderr.String()
		}
		notifyExit := c.cmd != nil && !c.exitReported
		if notifyExit {
			c.exitReported = true
		}
		c.mu.Unlock()

		if notifyExit && c.handlers.OnExit != nil {
			c.handlers.OnExit(termErr, proof)
		}
	})
	return closeErr
}

func (c *Connection) killProcessTree() bool {
	if c.cmd == nil || c.cmd.Process == nil {
		return true
	}
	// Try graceful SIGTERM to process group first.
	if c.pgid > 0 {
		_ = syscall.Kill(-c.pgid, syscall.SIGTERM)
	} else {
		_ = c.cmd.Process.Signal(syscall.SIGTERM)
	}
	select {
	case <-c.waitDone:
		// Confirm no stray processes remain in the group.
		if c.pgid > 0 {
			_ = syscall.Kill(-c.pgid, syscall.SIGKILL)
		}
		return true
	case <-time.After(200 * time.Millisecond):
	}
	// Force-kill entire process group.
	if c.pgid > 0 {
		_ = syscall.Kill(-c.pgid, syscall.SIGKILL)
	}
	_ = c.cmd.Process.Kill()
	select {
	case <-c.waitDone:
		return true
	case <-time.After(2 * time.Second):
		return false
	}
}

func (c *Connection) waitProcess() {
	defer close(c.waitDone)
	err := c.cmd.Wait()
	proof := ExitProof{Exited: true, TreeExited: true}
	if err == nil {
		proof.HasCode = true
		proof.ExitCode = 0
	} else {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok {
				if ws.Exited() {
					proof.HasCode = true
					proof.ExitCode = ws.ExitStatus()
				} else if ws.Signaled() {
					proof.Signal = ws.Signal().String()
				}
			}
		}
	}
	c.mu.Lock()
	c.exitProof = proof
	c.mu.Unlock()
}

func (c *Connection) writeJSONLine(payload map[string]any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.stdin == nil {
		return ErrConnectionClosed
	}
	_, err = c.stdin.Write(b)
	return err
}

func (c *Connection) readLoop() {
	defer close(c.readerDone)
	br := bufio.NewReaderSize(c.stdout, 64*1024)
	var merger *AgentMessageDeltaMerger
	if c.cfg.MergeDeltas {
		merger = NewAgentMessageDeltaMerger()
	}

	flushMerged := func() {
		if merger == nil {
			return
		}
		if method, params, ok := merger.Flush(); ok {
			if c.handlers.OnNotification != nil {
				c.handlers.OnNotification(method, params)
			}
		}
	}

	for {
		line, oversized, err := readBoundedLine(br, c.cfg.MaxFrameBytes)
		if oversized != nil {
			flushMerged()
			if fatal := c.handleOversizedLine(oversized); fatal != nil {
				c.failTransport(fatal)
				return
			}
			if err != nil {
				break
			}
			continue
		}
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var msg map[string]json.RawMessage
				if unmarshalErr := json.Unmarshal(trimmed, &msg); unmarshalErr != nil {
					flushMerged()
					if c.handlers.OnUnhandledFrame != nil {
						c.handlers.OnUnhandledFrame("frame:invalid-json", string(trimmed))
					}
				} else {
					c.dispatchRecord(msg, trimmed, merger, flushMerged)
				}
			}
		}
		if err != nil {
			break
		}
	}

	flushMerged()
	// Wait briefly for process exit status if subprocess died.
	if c.waitDone != nil {
		select {
		case <-c.waitDone:
		case <-time.After(100 * time.Millisecond):
		}
	}
	c.failTransport(c.buildExitError())
}

type oversizedFrameInfo struct {
	prefix        []byte
	observedBytes int
	maxBytes      int
}

// readBoundedLine reads one newline-delimited JSON frame without allocating
// more than maxBytes for line content. When a line exceeds maxBytes, the
// remainder through '\n' is discarded while counting observedBytes.
func readBoundedLine(br *bufio.Reader, maxBytes int) ([]byte, *oversizedFrameInfo, error) {
	var buf []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(buf)+len(frag) > maxBytes {
			// Oversized: retain only prefix up to maxPrefixScanBytes and drain remainder.
			prefix := make([]byte, 0, maxPrefixScanBytes)
			if len(buf) >= maxPrefixScanBytes {
				prefix = append(prefix, buf[:maxPrefixScanBytes]...)
			} else {
				prefix = append(prefix, buf...)
				rem := maxPrefixScanBytes - len(prefix)
				if len(frag) < rem {
					rem = len(frag)
				}
				prefix = append(prefix, frag[:rem]...)
			}
			observed := len(buf) + len(frag)
			drainErr := err
			for errors.Is(drainErr, bufio.ErrBufferFull) {
				var more []byte
				more, drainErr = br.ReadSlice('\n')
				observed += len(more)
			}
			// Do not count the trailing '\n' toward JSON payload bytes.
			if drainErr == nil && observed > 0 {
				observed--
			}
			return nil, &oversizedFrameInfo{
				prefix:        prefix,
				observedBytes: observed,
				maxBytes:      maxBytes,
			}, drainErr
		}
		buf = append(buf, frag...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return buf, nil, err
	}
}

func (c *Connection) handleOversizedLine(info *oversizedFrameInfo) error {
	prefix := string(info.prefix)
	kind, reqID, method := classifyOversizedPrefix(prefix)
	switch kind {
	case "response":
		if numID, ok := asInt64ID(reqID); ok {
			c.mu.Lock()
			waiter := c.pending[numID]
			if waiter != nil {
				delete(c.pending, numID)
			}
			floor := c.requestFloor
			_, wasTimedOut := c.timedOutMethods[numID]
			if wasTimedOut {
				delete(c.timedOutMethods, numID)
			}
			c.mu.Unlock()
			if waiter != nil {
				fserr := &FrameSizeError{
					Method:        waiter.method,
					ObservedBytes: info.observedBytes,
					MaxBytes:      info.maxBytes,
					Kind:          "response",
				}
				if c.handlers.OnUnhandledFrame != nil {
					c.handlers.OnUnhandledFrame("frame:oversized-response", fserr)
				}
				waiter.ch <- rpcResult{err: fserr}
				return nil
			}
			if wasTimedOut || numID <= floor {
				if c.handlers.OnUnhandledFrame != nil {
					c.handlers.OnUnhandledFrame("frame:oversized-response", info)
				}
				return nil
			}
		}
		fserr := &FrameSizeError{
			Method:        method,
			ObservedBytes: info.observedBytes,
			MaxBytes:      info.maxBytes,
			Kind:          "response",
		}
		if c.handlers.OnUnhandledFrame != nil {
			c.handlers.OnUnhandledFrame("frame:oversized-response", fserr)
		}
		return fserr

	case "server-request":
		c.RespondError(reqID, JSONRPCOversizedRequest, fmt.Sprintf("request exceeds %d byte limit", info.maxBytes))
		if c.handlers.OnUnhandledFrame != nil {
			c.handlers.OnUnhandledFrame("frame:oversized-request", info)
		}
		return nil

	default:
		fserr := &FrameSizeError{
			Method:        method,
			ObservedBytes: info.observedBytes,
			MaxBytes:      info.maxBytes,
			Kind:          kind,
		}
		if c.handlers.OnUnhandledFrame != nil {
			frameKind := "frame:oversized-unclassified"
			if kind == "notification" {
				frameKind = "frame:oversized-notification"
			}
			c.handlers.OnUnhandledFrame(frameKind, fserr)
		}
		return fserr
	}
}

func (c *Connection) dispatchRecord(msg map[string]json.RawMessage, raw []byte, merger *AgentMessageDeltaMerger, flushMerged func()) {
	var method string
	hasMethod := false
	if mRaw, ok := msg["method"]; ok && len(mRaw) > 0 && string(mRaw) != "null" {
		if json.Unmarshal(mRaw, &method) == nil && method != "" {
			hasMethod = true
		}
	}
	idRaw, hasIDField := msg["id"]
	hasID := hasIDField && len(idRaw) > 0 && string(idRaw) != "null"

	// Server-initiated request: both method and id present.
	if hasMethod && hasID {
		flushMerged()
		var id any
		if err := json.Unmarshal(idRaw, &id); err != nil {
			return
		}
		req := ServerRequest{
			ID:     id,
			Method: method,
			Params: append(json.RawMessage(nil), msg["params"]...),
		}
		if c.handlers.OnServerRequest != nil {
			c.handlers.OnServerRequest(req)
		}
		return
	}

	// Notification: method without id.
	if hasMethod {
		params := append(json.RawMessage(nil), msg["params"]...)
		if merger != nil && method == AgentMessageDeltaMethod {
			if merged, flushedMethod, flushedParams, ok := merger.Push(method, params); merged {
				if ok && c.handlers.OnNotification != nil {
					c.handlers.OnNotification(flushedMethod, flushedParams)
				}
				return
			}
		}
		flushMerged()
		if c.handlers.OnNotification != nil {
			c.handlers.OnNotification(method, params)
		}
		return
	}

	// Response: numeric id without method.
	flushMerged()
	if !hasID {
		if c.handlers.OnUnhandledFrame != nil {
			c.handlers.OnUnhandledFrame("frame:unclassified", string(raw))
		}
		return
	}
	var id int64
	if err := json.Unmarshal(idRaw, &id); err != nil {
		if c.handlers.OnUnhandledFrame != nil {
			c.handlers.OnUnhandledFrame("frame:unclassified", string(raw))
		}
		return
	}

	c.mu.Lock()
	waiter := c.pending[id]
	if waiter == nil {
		if id <= c.requestFloor {
			c.mu.Unlock()
			return
		}
		delete(c.timedOutMethods, id)
		c.mu.Unlock()
		return
	}
	delete(c.pending, id)
	c.mu.Unlock()

	if errRaw, hasErr := msg["error"]; hasErr && len(errRaw) > 0 && string(errRaw) != "null" {
		var rpcErr struct {
			Code    *int   `json:"code"`
			Message string `json:"message"`
			Data    any    `json:"data"`
		}
		_ = json.Unmarshal(errRaw, &rpcErr)
		code := 0
		hasCode := false
		if rpcErr.Code != nil {
			code = *rpcErr.Code
			hasCode = true
		}
		if IsMethodNotFoundError(code, hasCode, rpcErr.Message) {
			waiter.ch <- rpcResult{
				err: fmt.Errorf("%w: codex app-server does not support %s: %s", ErrUnsupported, waiter.method, rpcErr.Message),
			}
			return
		}
		waiter.ch <- rpcResult{
			err: &RequestError{
				Method:          waiter.method,
				Code:            code,
				HasCode:         hasCode,
				ProviderMessage: rpcErr.Message,
				Data:            rpcErr.Data,
			},
		}
		return
	}

	waiter.ch <- rpcResult{result: append(json.RawMessage(nil), msg["result"]...)}
}

func (c *Connection) timeOutPending(id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	waiter, ok := c.pending[id]
	if !ok {
		return
	}
	delete(c.pending, id)
	c.timedOutMethods[id] = waiter.method
	c.timedOutOrder = append(c.timedOutOrder, id)
	for len(c.timedOutMethods) > maxTimedOutRemembered && len(c.timedOutOrder) > 0 {
		oldest := c.timedOutOrder[0]
		c.timedOutOrder = c.timedOutOrder[1:]
		delete(c.timedOutMethods, oldest)
	}
}

func (c *Connection) failTransport(err error) {
	if err == nil {
		err = c.buildExitError()
	}
	c.mu.Lock()
	if c.terminalErr != nil {
		c.mu.Unlock()
		return
	}
	c.terminalErr = err
	c.failPendingLocked(err)
	notifyClose := !c.closeReported
	c.closeReported = true
	c.mu.Unlock()
	if notifyClose && c.handlers.OnClose != nil {
		c.handlers.OnClose(err)
	}
}

func (c *Connection) failPendingLocked(err error) {
	for id, waiter := range c.pending {
		delete(c.pending, id)
		waiter.ch <- rpcResult{err: err}
	}
}

func (c *Connection) buildExitError() error {
	proof := c.ExitProof()
	if StderrIndicatesMissingAppServer(proof.StderrTail) {
		return fmt.Errorf("%w: %s", ErrUnsupported, strings.TrimSpace(proof.StderrTail))
	}
	if proof.Exited {
		if proof.HasCode {
			return fmt.Errorf("%w: codex app-server exited (code=%d)", ErrConnectionClosed, proof.ExitCode)
		}
		if proof.Signal != "" {
			return fmt.Errorf("%w: codex app-server exited (signal=%s)", ErrConnectionClosed, proof.Signal)
		}
	}
	return ErrConnectionClosed
}

// classifyOversizedPrefix classifies a truncated JSON-RPC prefix line.
func classifyOversizedPrefix(prefix string) (kind string, id any, method string) {
	p := strings.TrimSpace(prefix)
	// Fast extraction of top-level "method" and "id" tokens from truncated JSON.
	if m, ok := extractPrefixStringField(p, "method"); ok {
		method = m
	}
	if rid, ok := extractPrefixIDField(p); ok {
		id = rid
	}
	if method != "" && id != nil {
		return "server-request", id, method
	}
	if method != "" {
		return "notification", nil, method
	}
	if id != nil {
		return "response", id, ""
	}
	return "message", nil, ""
}

func extractPrefixStringField(s, key string) (string, bool) {
	needle := `"` + key + `":`
	idx := strings.Index(s, needle)
	if idx < 0 {
		needle = `"` + key + `" :`
		idx = strings.Index(s, needle)
		if idx < 0 {
			return "", false
		}
	}
	rest := strings.TrimLeft(s[idx+len(needle):], " \t")
	if len(rest) == 0 || rest[0] != '"' {
		return "", false
	}
	end := 1
	for end < len(rest) {
		if rest[end] == '\\' {
			end += 2
			continue
		}
		if rest[end] == '"' {
			var out string
			if err := json.Unmarshal([]byte(rest[:end+1]), &out); err != nil {
				return "", false
			}
			return out, true
		}
		end++
	}
	return "", false
}

func extractPrefixIDField(s string) (any, bool) {
	needle := `"id":`
	idx := strings.Index(s, needle)
	if idx < 0 {
		needle = `"id" :`
		idx = strings.Index(s, needle)
		if idx < 0 {
			return nil, false
		}
	}
	rest := strings.TrimLeft(s[idx+len(needle):], " \t")
	if len(rest) == 0 {
		return nil, false
	}
	if rest[0] == '"' {
		end := 1
		for end < len(rest) && rest[end] != '"' {
			if rest[end] == '\\' {
				end += 2
				continue
			}
			end++
		}
		if end >= len(rest) {
			return nil, false
		}
		var out string
		if err := json.Unmarshal([]byte(rest[:end+1]), &out); err != nil {
			return nil, false
		}
		return out, true
	}
	end := 0
	if rest[0] == '-' {
		end++
	}
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	if end == 0 || (end == 1 && rest[0] == '-') {
		return nil, false
	}
	var num int64
	if err := json.Unmarshal([]byte(rest[:end]), &num); err != nil {
		return nil, false
	}
	return num, true
}

func asInt64ID(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		return int64(x), true
	default:
		return 0, false
	}
}
