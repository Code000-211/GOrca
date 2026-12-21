package claude

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Upstream transport timing and buffer bounds.
const (
	// ReaderDrainAfterExit mirrors CLAUDE_READER_DRAIN_AFTER_EXIT_MS (2 s).
	ReaderDrainAfterExit = 2 * time.Second
	// DefaultMaxFrameBytes bounds a single NDJSON line from Claude stdout.
	DefaultMaxFrameBytes = 16 * 1024 * 1024
	// DefaultStderrRingBytes bounds retained stderr output for exit diagnostics.
	DefaultStderrRingBytes = 64 * 1024
)

// ErrAgentEnded mirrors CLAUDE_AGENT_ENDED_ABORT.
var ErrAgentEnded = errors.New("the Claude agent ended")

// WithAgentEndedContext mirrors claudeAgentEndedSignal: when parent cancels and
// ended() holds at that moment, the returned context's cause is ErrAgentEnded.
func WithAgentEndedContext(parent context.Context, ended func() bool) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	// Derive from WithoutCancel so AfterFunc is the sole canceller and can attach ErrAgentEnded.
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(parent))
	stop := context.AfterFunc(parent, func() {
		if ended != nil && ended() {
			cancel(ErrAgentEnded)
			return
		}
		cancel(context.Cause(parent))
	})
	return ctx, func() {
		stop()
		cancel(nil)
	}
}

// StderrRing is a thread-safe fixed-capacity ring buffer capturing trailing stderr bytes.
type StderrRing struct {
	mu   sync.Mutex
	buf  []byte
	cap  int
	head int
	full bool
}

// NewStderrRing creates a ring retaining the most recent maxBytes of stderr.
func NewStderrRing(maxBytes int) *StderrRing {
	if maxBytes <= 0 {
		maxBytes = DefaultStderrRingBytes
	}
	return &StderrRing{
		buf: make([]byte, maxBytes),
		cap: maxBytes,
	}
}

// Write appends p to the ring buffer, overwriting the oldest bytes when full.
func (r *StderrRing) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(p) >= r.cap {
		copy(r.buf, p[len(p)-r.cap:])
		r.head = 0
		r.full = true
		return len(p), nil
	}
	n := copy(r.buf[r.head:], p)
	if n < len(p) {
		copy(r.buf[0:], p[n:])
		r.head = len(p) - n
		r.full = true
	} else {
		r.head += n
		if r.head == r.cap {
			r.head = 0
			r.full = true
		}
	}
	return len(p), nil
}

// String returns the retained stderr tail in chronological order.
func (r *StderrRing) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.full {
		return string(r.buf[:r.head])
	}
	out := make([]byte, r.cap)
	n := copy(out, r.buf[r.head:])
	copy(out[n:], r.buf[:r.head])
	return string(out)
}

// RawEvent represents one decoded NDJSON frame emitted by Claude stream-json stdout.
type RawEvent struct {
	Type            string         `json:"type"`
	Subtype         string         `json:"subtype,omitempty"`
	SessionID       string         `json:"session_id,omitempty"`
	UUID            string         `json:"uuid,omitempty"`
	ParentToolUseID string         `json:"parent_tool_use_id,omitempty"`
	AgentID         string         `json:"agent_id,omitempty"`
	Raw             map[string]any `json:"-"`
	RawLine         []byte         `json:"-"`
}

// ParseEventLine decodes a single NDJSON line into a RawEvent.
// Fails closed if the line is empty, invalid JSON, or not a JSON object.
func ParseEventLine(line []byte) (RawEvent, error) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return RawEvent{}, fmt.Errorf("%w: empty stream-json line", contracts.ErrInvalidParams)
	}
	var m map[string]any
	if err := json.Unmarshal(trimmed, &m); err != nil {
		return RawEvent{}, fmt.Errorf("decode stream-json line: %w", err)
	}
	if m == nil {
		return RawEvent{}, fmt.Errorf("%w: stream-json line must be a JSON object", contracts.ErrInvalidParams)
	}
	cp := make([]byte, len(trimmed))
	copy(cp, trimmed)
	return RawEvent{
		Type:            nonEmptyText(m["type"]),
		Subtype:         nonEmptyText(m["subtype"]),
		SessionID:       nonEmptyText(m["session_id"]),
		UUID:            nonEmptyText(m["uuid"]),
		ParentToolUseID: nonEmptyText(m["parent_tool_use_id"]),
		AgentID:         nonEmptyText(m["agent_id"]),
		Raw:             m,
		RawLine:         cp,
	}, nil
}

// StreamHandlers defines callbacks invoked outside stream locks in wire order.
type StreamHandlers struct {
	OnEvent         func(RawEvent)
	OnStdoutLine    func([]byte)
	OnMalformedLine func(line []byte, err error)
	OnFault         func(err error)
	OnExit          func(err error, expected bool)
}

// StreamConfig configures a bidirectional NDJSON StreamConnection.
type StreamConfig struct {
	Stdin           io.WriteCloser
	Stdout          io.ReadCloser
	Stderr          io.ReadCloser
	Wait            func() error
	KillGroup       func() error
	PID             int
	MaxFrameBytes   int
	StderrRingBytes int
	StrictJSON      bool
	DrainTimeout    time.Duration
	Handlers        StreamHandlers
}

// StreamConnection manages bidirectional NDJSON I/O with `claude --print --output-format stream-json`.
//
// Concurrency invariant: no mutex is ever held across blocking I/O or user callbacks.
type StreamConnection struct {
	stdin         io.WriteCloser
	stdout        io.ReadCloser
	stderr        io.ReadCloser
	waitFn        func() error
	killGroupFn   func() error
	pid           int
	maxFrameBytes int
	strictJSON    bool
	drainTimeout  time.Duration
	handlers      StreamHandlers
	stderrRing    *StderrRing

	writeMu sync.Mutex // serializes stdin writes only

	mu            sync.Mutex
	closing       bool
	rootExited    bool
	terminalErr   error
	faultReported bool
	exitReported  bool
	pauseCh       chan struct{} // non-nil while reading is paused; closed on resume/close

	readerDone chan struct{}
	stderrDone chan struct{}
	exitDone   chan struct{}
	waitErr    error
	waitOnce   sync.Once
	closeOnce  sync.Once
	closeErr   error
}

// NewStreamConnection starts stdout/stderr reader goroutines immediately.
func NewStreamConnection(cfg StreamConfig) (*StreamConnection, error) {
	if cfg.Stdin == nil || cfg.Stdout == nil {
		return nil, fmt.Errorf("%w: stream connection requires stdin and stdout", contracts.ErrInvalidParams)
	}
	maxFrame := cfg.MaxFrameBytes
	if maxFrame <= 0 {
		maxFrame = DefaultMaxFrameBytes
	}
	drain := cfg.DrainTimeout
	if drain <= 0 {
		drain = ReaderDrainAfterExit
	}
	c := &StreamConnection{
		stdin:         cfg.Stdin,
		stdout:        cfg.Stdout,
		stderr:        cfg.Stderr,
		waitFn:        cfg.Wait,
		killGroupFn:   cfg.KillGroup,
		pid:           cfg.PID,
		maxFrameBytes: maxFrame,
		strictJSON:    cfg.StrictJSON,
		drainTimeout:  drain,
		handlers:      cfg.Handlers,
		stderrRing:    NewStderrRing(cfg.StderrRingBytes),
		readerDone:    make(chan struct{}),
		stderrDone:    make(chan struct{}),
		exitDone:      make(chan struct{}),
	}
	if cfg.Stderr != nil {
		go c.readStderr()
	} else {
		close(c.stderrDone)
	}
	go c.readStdout()
	return c, nil
}

// PID returns the child process ID (0 when running over mock/in-memory pipes).
func (c *StreamConnection) PID() int {
	return c.pid
}

// StderrTail returns the trailing captured stderr output.
func (c *StreamConnection) StderrTail() string {
	return c.stderrRing.String()
}

// Closed reports whether Close was called, the root exited, or a terminal error occurred.
func (c *StreamConnection) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closing || c.rootExited || c.terminalErr != nil
}

// Faulted reports whether the connection failed unexpectedly without Close.
func (c *StreamConnection) Faulted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.terminalErr != nil && !c.closing
}

// ExitErr returns the terminal/exit error observed so far, if any.
func (c *StreamConnection) ExitErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.terminalErr
}

// Exited returns a channel closed once exit reporting completes.
func (c *StreamConnection) Exited() <-chan struct{} {
	return c.exitDone
}

// PauseReading pauses dispatching stdout frames until ResumeReading or Close.
func (c *StreamConnection) PauseReading() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || c.rootExited || c.terminalErr != nil || c.pauseCh != nil {
		return
	}
	c.pauseCh = make(chan struct{})
}

// ResumeReading unblocks stdout frame dispatch.
func (c *StreamConnection) ResumeReading() {
	c.mu.Lock()
	ch := c.pauseCh
	c.pauseCh = nil
	c.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (c *StreamConnection) waitUntilReadable() {
	c.mu.Lock()
	ch := c.pauseCh
	c.mu.Unlock()
	if ch != nil {
		<-ch
	}
}

// Send writes one JSON object as a compact NDJSON line to Claude's stdin.
func (c *StreamConnection) Send(ctx context.Context, payload json.RawMessage) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return fmt.Errorf("%w: empty payload", contracts.ErrInvalidParams)
	}
	var check map[string]any
	if err := json.Unmarshal(trimmed, &check); err != nil || check == nil {
		return fmt.Errorf("%w: payload must be a JSON object", contracts.ErrInvalidParams)
	}
	// Compact to a single line so embedded newlines cannot split NDJSON framing.
	var compact bytes.Buffer
	if err := json.Compact(&compact, trimmed); err != nil {
		return fmt.Errorf("compact stream-json payload: %w", err)
	}
	compact.WriteByte('\n')

	c.mu.Lock()
	closed := c.closing || c.rootExited || c.terminalErr != nil
	termErr := c.terminalErr
	c.mu.Unlock()
	if closed {
		if termErr != nil {
			return fmt.Errorf("%w: %w", ErrAgentEnded, termErr)
		}
		return ErrAgentEnded
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	c.mu.Lock()
	closed = c.closing || c.rootExited || c.terminalErr != nil
	termErr = c.terminalErr
	c.mu.Unlock()
	if closed {
		if termErr != nil {
			return fmt.Errorf("%w: %w", ErrAgentEnded, termErr)
		}
		return ErrAgentEnded
	}

	if _, err := c.stdin.Write(compact.Bytes()); err != nil {
		c.reportUnexpectedEnd(fmt.Errorf("write claude stdin: %w", err))
		return err
	}
	return nil
}

// SendUserMessage wraps text as a standard stream-json user envelope and sends it.
func (c *StreamConnection) SendUserMessage(ctx context.Context, text string, sessionID string) error {
	msg := map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": text,
		},
	}
	if sessionID != "" {
		msg["session_id"] = sessionID
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return c.Send(ctx, raw)
}

// Close shuts down stdin, drains stdout within DrainTimeout, kills the process group
// if still running, and ensures exit callbacks fire at most once.
func (c *StreamConnection) Close(ctx context.Context) error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closing = true
		ch := c.pauseCh
		c.pauseCh = nil
		c.mu.Unlock()
		if ch != nil {
			close(ch)
		}

		_ = c.stdin.Close()

		waitDone := make(chan struct{})
		go func() {
			defer close(waitDone)
			c.waitProcess()
		}()

		timeout := c.drainTimeout
		timer := time.NewTimer(timeout)
		defer timer.Stop()

		ctxDone := (<-chan struct{})(nil)
		if ctx != nil {
			ctxDone = ctx.Done()
		}

		select {
		case <-waitDone:
		case <-timer.C:
			if c.killGroupFn != nil {
				_ = c.killGroupFn()
			}
			_ = c.stdout.Close()
			if c.stderr != nil {
				_ = c.stderr.Close()
			}
			<-waitDone
		case <-ctxDone:
			if c.killGroupFn != nil {
				_ = c.killGroupFn()
			}
			_ = c.stdout.Close()
			if c.stderr != nil {
				_ = c.stderr.Close()
			}
			<-waitDone
		}

		drainTimer := time.NewTimer(c.drainTimeout)
		defer drainTimer.Stop()
		select {
		case <-c.readerDone:
		case <-drainTimer.C:
			_ = c.stdout.Close()
			<-c.readerDone
		}

		stderrTimer := time.NewTimer(c.drainTimeout)
		defer stderrTimer.Stop()
		select {
		case <-c.stderrDone:
		case <-stderrTimer.C:
			if c.stderr != nil {
				_ = c.stderr.Close()
			}
			<-c.stderrDone
		}

		c.waitOnce.Do(func() {}) // ensure waitErr snapshot is finalized
		c.finalizeExit(c.waitErr)
		c.closeErr = c.waitErr
	})
	return c.closeErr
}

func (c *StreamConnection) waitProcess() {
	c.waitOnce.Do(func() {
		if c.waitFn != nil {
			c.waitErr = c.waitFn()
		}
	})
}

func (c *StreamConnection) readStderr() {
	defer close(c.stderrDone)
	_, _ = io.Copy(c.stderrRing, c.stderr)
}

func (c *StreamConnection) readStdout() {
	defer close(c.readerDone)
	br := bufio.NewReaderSize(c.stdout, 64*1024)
	var lineBuf []byte
	for {
		c.waitUntilReadable()
		frag, err := br.ReadSlice('\n')
		if len(frag) > 0 {
			if len(lineBuf)+len(frag) > c.maxFrameBytes {
				c.reportUnexpectedEnd(fmt.Errorf("%w: frame exceeded %d bytes", contracts.ErrMessageTooBig, c.maxFrameBytes))
				return
			}
			lineBuf = append(lineBuf, frag...)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if len(lineBuf) > 0 {
			line := bytes.TrimSuffix(lineBuf, []byte{'\n'})
			line = bytes.TrimSuffix(line, []byte{'\r'})
			if len(bytes.TrimSpace(line)) > 0 {
				c.handleLine(line)
			}
			lineBuf = lineBuf[:0]
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				c.reportUnexpectedEnd(fmt.Errorf("read claude stdout: %w", err))
				return
			}
			c.waitProcess()
			c.finalizeExit(c.exitErrorWithStderr(c.waitErr))
			return
		}
	}
}

func (c *StreamConnection) handleLine(line []byte) {
	c.waitUntilReadable()
	if c.handlers.OnStdoutLine != nil {
		cp := make([]byte, len(line))
		copy(cp, line)
		c.handlers.OnStdoutLine(cp)
	}
	ev, err := ParseEventLine(line)
	if err != nil {
		if c.handlers.OnMalformedLine != nil {
			cp := make([]byte, len(line))
			copy(cp, line)
			c.handlers.OnMalformedLine(cp, err)
		}
		if c.strictJSON {
			c.reportUnexpectedEnd(err)
		}
		return
	}
	if c.handlers.OnEvent != nil {
		c.handlers.OnEvent(ev)
	}
}

func (c *StreamConnection) exitErrorWithStderr(waitErr error) error {
	if waitErr == nil {
		return nil
	}
	tail := strings.TrimSpace(c.stderrRing.String())
	if tail == "" {
		return waitErr
	}
	if len(tail) > 1024 {
		tail = tail[len(tail)-1024:]
	}
	return fmt.Errorf("%w: %s", waitErr, tail)
}

func (c *StreamConnection) reportUnexpectedEnd(cause error) {
	c.mu.Lock()
	if c.terminalErr == nil {
		c.terminalErr = cause
	}
	shouldFault := !c.closing && !c.faultReported
	if shouldFault {
		c.faultReported = true
	}
	err := c.terminalErr
	c.mu.Unlock()
	if shouldFault && c.handlers.OnFault != nil {
		c.handlers.OnFault(err)
	}
}

func (c *StreamConnection) finalizeExit(exitErr error) {
	c.mu.Lock()
	c.rootExited = true
	if c.terminalErr == nil {
		if exitErr != nil {
			c.terminalErr = exitErr
		} else {
			c.terminalErr = ErrAgentEnded
		}
	}
	expected := c.closing
	shouldFault := !expected && !c.faultReported && exitErr != nil
	if shouldFault {
		c.faultReported = true
	}
	shouldExit := !c.exitReported
	if shouldExit {
		c.exitReported = true
	}
	ch := c.pauseCh
	c.pauseCh = nil
	reportedErr := c.terminalErr
	c.mu.Unlock()

	if ch != nil {
		close(ch)
	}
	if shouldFault && c.handlers.OnFault != nil {
		c.handlers.OnFault(reportedErr)
	}
	if shouldExit {
		if c.handlers.OnExit != nil {
			c.handlers.OnExit(reportedErr, expected)
		}
		close(c.exitDone)
	}
}
