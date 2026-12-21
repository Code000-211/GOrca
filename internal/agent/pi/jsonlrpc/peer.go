package jsonlrpc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// oversizedPrefixBytes is the bounded prefix retained when an incoming NDJSON
// line exceeds MaxLineBytes.
const oversizedPrefixBytes = 512

var (
	// Matches an optional reply issued by a peer (with its 12-hex prefix and sequence number).
	reOversizedOptionalReply = regexp.MustCompile(`^\{"id":"(orca-optional-([0-9a-f]{12})-([1-9]\d*))","type":"response"[,}]`)
	// Matches any orca-prefixed reply from a peer (used to ignore stale replies from prior peers).
	reOversizedOtherPeerReply = regexp.MustCompile(`^\{"id":"orca-(?:optional-)?([0-9a-f]{12})-[1-9]\d*","type":"response"[,}]`)
	// Matches a Pi event leading with its type field.
	reOversizedEventHead = regexp.MustCompile(`^\{"type":"([a-z_]+)"[,}]`)
)

// Record is a decoded JSONL RPC object guaranteed to have a string "type" field.
type Record map[string]any

// Type returns the record's "type" field.
func (r Record) Type() string {
	t, _ := r["type"].(string)
	return t
}

// Handlers receives asynchronous records, oversized-event notices, diagnostics,
// and lifecycle callbacks from a Peer.
type Handlers struct {
	// OnRecord is invoked for every non-reply JSON record with a string "type" field.
	OnRecord func(record Record)
	// OnOversizedEvent is invoked when an event exceeding MaxLineBytes is skipped;
	// the stream remains open.
	OnOversizedEvent func(eventType string, prefix string)
	// OnDiagnostic receives non-fatal transport diagnostics (e.g. non-JSON stdout lines).
	OnDiagnostic func(message string)
	// OnClose is invoked exactly once when the peer terminates.
	OnClose func(err error)
	// OnInputEnd optionally holds peer close at EOF (e.g. while awaiting child exit status);
	// the callback must invoke finish to complete closing.
	OnInputEnd func(finish func())
}

type pendingRequest struct {
	command string
	ch      chan replyResult
	timer   *time.Timer
}

type replyResult struct {
	data any
	err  error
}

type queuedWrite struct {
	data []byte
	done chan error
}

// Peer is a transport-only NDJSON RPC peer over an io.ReadCloser / io.WriteCloser pair.
type Peer struct {
	input    io.ReadCloser
	output   io.WriteCloser
	handlers Handlers
	limits   ResolvedOptions
	idPrefix string

	mu                sync.Mutex
	pending           map[string]*pendingRequest
	nextID            uint64
	nextOptionalID    uint64
	terminalErr       error
	inputEndErr       error
	closeOnce         sync.Once
	paused            bool
	pauseCond         *sync.Cond
	writeQueue        []queuedWrite
	queuedWriteBytes  int
	writeClosed       bool
	writeCond         *sync.Cond
	readerDone        chan struct{}
	writerDone        chan struct{}
	oversizedDropSeen atomic.Bool
}

// NewPeer constructs and starts a Peer reading from input and writing to output.
// If options contain negative values, ResolveOptions returns ErrInvalidLimits.
func NewPeer(input io.ReadCloser, output io.WriteCloser, handlers Handlers, opts Options) (*Peer, error) {
	resolved, err := ResolveOptions(opts)
	if err != nil {
		return nil, err
	}
	if input == nil || output == nil {
		return nil, fmt.Errorf("%w: input and output must be non-nil", ErrInvalidLimits)
	}
	prefixBytes := make([]byte, 6)
	if _, err := rand.Read(prefixBytes); err != nil {
		return nil, fmt.Errorf("jsonlrpc: generate id prefix: %w", err)
	}
	p := &Peer{
		input:      input,
		output:     output,
		handlers:   handlers,
		limits:     resolved,
		idPrefix:   hex.EncodeToString(prefixBytes),
		pending:    make(map[string]*pendingRequest),
		readerDone: make(chan struct{}),
		writerDone: make(chan struct{}),
	}
	p.pauseCond = sync.NewCond(&p.mu)
	p.writeCond = sync.NewCond(&p.mu)

	go p.writeLoop()
	go p.readLoop()
	return p, nil
}

// RequestIDPrefix returns this peer's unique 12-hex request correlation prefix.
func (p *Peer) RequestIDPrefix() string {
	return p.idPrefix
}

// Limits returns the validated resource limits in force for this peer.
func (p *Peer) Limits() ResolvedOptions {
	return p.limits
}

// Closed reports whether the peer has reached a terminal closed state.
func (p *Peer) Closed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.terminalErr != nil
}

// PendingCount returns the number of outstanding RPC requests awaiting replies.
func (p *Peer) PendingCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pending)
}

// FinishOnInputEnd records an error to report when the input stream reaches EOF
// (for example, a child exit report observed before stdout finishes draining).
func (p *Peer) FinishOnInputEnd(err error) {
	p.mu.Lock()
	p.inputEndErr = err
	p.mu.Unlock()
}

// PauseReading pauses NDJSON record dispatch without losing already-buffered bytes.
func (p *Peer) PauseReading() {
	p.mu.Lock()
	p.paused = true
	p.mu.Unlock()
}

// ResumeReading resumes NDJSON record dispatch if the peer is still open.
func (p *Peer) ResumeReading() {
	p.mu.Lock()
	if p.terminalErr != nil {
		p.mu.Unlock()
		return
	}
	p.paused = false
	p.pauseCond.Broadcast()
	p.mu.Unlock()
}

// Request sends an RPC command with a unique correlation ID and waits for its matching response.
func (p *Peer) Request(ctx context.Context, command string, params map[string]any, opts RequestOptions) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if command == "" {
		return nil, fmt.Errorf("%w: empty command", ErrInvalidResponse)
	}
	if opts.Timeout < 0 {
		return nil, fmt.Errorf("%w: request timeout must be positive", ErrInvalidLimits)
	}

	timeout := p.limits.RequestTimeout
	if opts.Timeout > 0 {
		timeout = opts.Timeout
	}

	p.mu.Lock()
	if p.terminalErr != nil {
		err := p.terminalErr
		p.mu.Unlock()
		return nil, err
	}
	if len(p.pending) >= p.limits.MaxPendingRequests {
		p.mu.Unlock()
		return nil, ErrPendingCapExceeded
	}
	var id string
	if opts.OversizedReplyReject {
		if p.nextOptionalID >= math.MaxInt64 {
			p.mu.Unlock()
			return nil, ErrOptionalIDExhausted
		}
		p.nextOptionalID++
		id = fmt.Sprintf("orca-optional-%s-%d", p.idPrefix, p.nextOptionalID)
	} else {
		p.nextID++
		id = fmt.Sprintf("orca-%s-%d", p.idPrefix, p.nextID)
	}

	ch := make(chan replyResult, 1)
	req := &pendingRequest{
		command: command,
		ch:      ch,
	}
	if !opts.NoTimeout {
		req.timer = time.AfterFunc(timeout, func() {
			p.rejectPending(id, fmt.Errorf("%w: %s", ErrRequestTimeout, command))
		})
	}
	p.pending[id] = req
	p.mu.Unlock()

	rec := make(Record, len(params)+2)
	for k, v := range params {
		rec[k] = v
	}
	rec["type"] = command
	rec["id"] = id

	if err := p.Send(rec); err != nil {
		p.rejectPending(id, err)
		return nil, err
	}

	select {
	case res := <-ch:
		return res.data, res.err
	case <-ctx.Done():
		p.rejectPending(id, ctx.Err())
		return nil, ctx.Err()
	}
}

// Send encodes record as a single NDJSON line and enqueues it on the ordered write queue.
// It fails with ErrLineTooLong if the encoded record exceeds MaxLineBytes, or
// ErrWriteQueueFull if queued bytes would exceed MaxQueuedWriteBytes.
func (p *Peer) Send(record Record) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if len(raw) > p.limits.MaxLineBytes {
		return fmt.Errorf("%w: encoded %d bytes > limit %d", ErrLineTooLong, len(raw), p.limits.MaxLineBytes)
	}
	line := append(raw, '\n')

	p.mu.Lock()
	if p.terminalErr != nil {
		err := p.terminalErr
		p.mu.Unlock()
		return err
	}
	if p.writeClosed {
		p.mu.Unlock()
		return ErrOutputClosed
	}
	if p.queuedWriteBytes+len(line) > p.limits.MaxQueuedWriteBytes {
		p.mu.Unlock()
		return ErrWriteQueueFull
	}
	done := make(chan error, 1)
	p.writeQueue = append(p.writeQueue, queuedWrite{data: line, done: done})
	p.queuedWriteBytes += len(line)
	p.writeCond.Signal()
	p.mu.Unlock()

	return <-done
}

// SendAsync enqueues record on the ordered write queue without waiting for the underlying
// writer to flush it. Returns an error immediately if closed, oversized, or queue-full.
func (p *Peer) SendAsync(record Record) (<-chan error, error) {
	raw, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	if len(raw) > p.limits.MaxLineBytes {
		return nil, fmt.Errorf("%w: encoded %d bytes > limit %d", ErrLineTooLong, len(raw), p.limits.MaxLineBytes)
	}
	line := append(raw, '\n')

	p.mu.Lock()
	if p.terminalErr != nil {
		err := p.terminalErr
		p.mu.Unlock()
		return nil, err
	}
	if p.writeClosed {
		p.mu.Unlock()
		return nil, ErrOutputClosed
	}
	if p.queuedWriteBytes+len(line) > p.limits.MaxQueuedWriteBytes {
		p.mu.Unlock()
		return nil, ErrWriteQueueFull
	}
	done := make(chan error, 1)
	p.writeQueue = append(p.writeQueue, queuedWrite{data: line, done: done})
	p.queuedWriteBytes += len(line)
	p.writeCond.Signal()
	p.mu.Unlock()

	return done, nil
}

// Close terminates the peer with err (defaulting to ErrStreamClosed), cancels all
// pending requests, wakes paused readers, and closes the underlying streams.
func (p *Peer) Close(err error) {
	if err == nil {
		err = ErrStreamClosed
	}
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.terminalErr = err
		p.writeClosed = true
		pending := p.pending
		p.pending = make(map[string]*pendingRequest)
		queue := p.writeQueue
		p.writeQueue = nil
		p.queuedWriteBytes = 0
		p.pauseCond.Broadcast()
		p.writeCond.Broadcast()
		p.mu.Unlock()

		for _, req := range pending {
			if req.timer != nil {
				req.timer.Stop()
			}
			req.ch <- replyResult{err: err}
		}
		for _, w := range queue {
			w.done <- err
		}

		_ = p.input.Close()
		_ = p.output.Close()

		if p.handlers.OnClose != nil {
			func() {
				defer func() {
					if r := recover(); r != nil {
						p.diagnose("agent RPC close observer panicked")
					}
				}()
				p.handlers.OnClose(err)
			}()
		}
	})
}

// Wait blocks until both reader and writer goroutines exit.
func (p *Peer) Wait() {
	<-p.readerDone
	<-p.writerDone
}

func (p *Peer) writeLoop() {
	defer close(p.writerDone)
	for {
		p.mu.Lock()
		for len(p.writeQueue) == 0 && !p.writeClosed {
			p.writeCond.Wait()
		}
		if len(p.writeQueue) == 0 && p.writeClosed {
			p.mu.Unlock()
			return
		}
		item := p.writeQueue[0]
		p.writeQueue = p.writeQueue[1:]
		if len(p.writeQueue) == 0 {
			p.writeQueue = nil
		}
		p.queuedWriteBytes -= len(item.data)
		p.mu.Unlock()

		_, err := p.output.Write(item.data)
		item.done <- err
		if err != nil {
			p.Close(fmt.Errorf("%w: %v", ErrOutputClosed, err))
			return
		}
	}
}

func (p *Peer) readLoop() {
	defer close(p.readerDone)
	br := bufio.NewReaderSize(p.input, 64*1024)
	maxBytes := p.limits.MaxLineBytes

	for {
		if !p.waitIfPaused() {
			return
		}
		line, oversized, prefix, observed, err := readBoundedLine(br, maxBytes)
		if oversized {
			if !p.waitIfPaused() {
				return
			}
			p.settleOversizedRecord(prefix, observed)
			if p.Closed() {
				return
			}
			continue
		}
		if len(line) > 0 {
			if !p.waitIfPaused() {
				return
			}
			p.handleLine(line)
			if p.Closed() {
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				p.handleInputEnd()
			} else {
				p.Close(err)
			}
			return
		}
	}
}

func (p *Peer) waitIfPaused() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.paused && p.terminalErr == nil {
		p.pauseCond.Wait()
	}
	return p.terminalErr == nil
}

func (p *Peer) handleInputEnd() {
	p.mu.Lock()
	endErr := p.inputEndErr
	onInputEnd := p.handlers.OnInputEnd
	closed := p.terminalErr != nil
	p.mu.Unlock()
	if closed {
		return
	}
	finish := func() {
		if endErr != nil {
			p.Close(endErr)
		} else {
			p.Close(ErrStreamClosed)
		}
	}
	if endErr != nil || onInputEnd == nil {
		finish()
		return
	}
	onInputEnd(finish)
}

func readBoundedLine(br *bufio.Reader, maxBytes int) (line []byte, oversized bool, prefix string, observed int, err error) {
	var buf []byte
	var prefixBuf []byte

	for {
		frag, readErr := br.ReadSlice('\n')
		if !oversized {
			if len(buf)+len(frag) > maxBytes {
				// Transition to oversized discarding mode; retain bounded prefix.
				oversized = true
				prefixBuf = append(prefixBuf, buf...)
				if need := oversizedPrefixBytes - len(prefixBuf); need > 0 {
					if len(frag) < need {
						prefixBuf = append(prefixBuf, frag...)
					} else {
						prefixBuf = append(prefixBuf, frag[:need]...)
					}
				}
				observed = len(buf) + len(frag)
				buf = nil
			} else {
				buf = append(buf, frag...)
			}
		} else {
			observed += len(frag)
			if need := oversizedPrefixBytes - len(prefixBuf); need > 0 {
				if len(frag) < need {
					prefixBuf = append(prefixBuf, frag...)
				} else {
					prefixBuf = append(prefixBuf, frag[:need]...)
				}
			}
		}

		if readErr == nil {
			// Reached '\n'.
			break
		}
		if errors.Is(readErr, bufio.ErrBufferFull) {
			continue
		}
		// EOF or read error.
		err = readErr
		break
	}

	if oversized {
		trimmed := bytes.TrimRight(prefixBuf, "\r\n")
		return nil, true, string(trimmed), observed, err
	}
	trimmed := bytes.TrimRight(buf, "\r\n")
	// Check logical line length excluding trailing CRLF.
	if len(trimmed) > maxBytes {
		pLen := len(trimmed)
		if pLen > oversizedPrefixBytes {
			pLen = oversizedPrefixBytes
		}
		return nil, true, string(trimmed[:pLen]), len(trimmed), err
	}
	return trimmed, false, "", len(trimmed), err
}

func (p *Peer) settleOversizedRecord(prefix string, observedBytes int) {
	droppedComplete := p.oversizedDropSeen.Load()

	// 1. Optional reply issued by this peer: fail only that request.
	if !droppedComplete {
		if m := reOversizedOptionalReply.FindStringSubmatch(prefix); m != nil && m[2] == p.idPrefix {
			num, err := strconv.ParseUint(m[3], 10, 64)
			p.mu.Lock()
			highest := p.nextOptionalID
			req := p.pending[m[1]]
			var cmd string
			if req != nil {
				cmd = req.command
			}
			p.mu.Unlock()
			if err == nil && num <= highest {
				if cmd != "" {
					p.rejectPending(m[1], &ReplyTooLargeError{
						Command:       cmd,
						ObservedBytes: observedBytes,
						MaxBytes:      p.limits.MaxLineBytes,
					})
				}
				return
			}
		}
	}

	// 2. Oversized reply from a different peer prefix: ignore safely.
	if !droppedComplete {
		if m := reOversizedOtherPeerReply.FindStringSubmatch(prefix); m != nil && m[1] != p.idPrefix {
			return
		}
	}

	// 3. Regular event (not response, not extension_ui_request): skip and keep stream open.
	if !droppedComplete {
		if m := reOversizedEventHead.FindStringSubmatch(prefix); m != nil {
			evType := m[1]
			if evType != "response" && evType != "extension_ui_request" {
				p.diagnose(fmt.Sprintf("skipped oversized agent RPC event: %s", evType))
				if p.handlers.OnOversizedEvent != nil {
					p.handlers.OnOversizedEvent(evType, prefix)
				}
				return
			}
		}
	}

	// 4. Anything else (required reply, dialog request, unknown): close stream fail-closed.
	p.Close(fmt.Errorf("%w: observed %d bytes (limit %d)", ErrLineTooLong, observedBytes, p.limits.MaxLineBytes))
}

func (p *Peer) handleLine(line []byte) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return
	}
	var rec Record
	if err := json.Unmarshal(trimmed, &rec); err != nil {
		p.diagnose("ignored non-JSON agent output")
		return
	}
	recType := rec.Type()
	if recType == "" {
		if id, ok := rec["id"].(string); ok {
			p.rejectPending(id, ErrInvalidResponse)
		}
		p.diagnose("ignored invalid agent RPC record")
		return
	}
	if p.settleReply(rec) {
		return
	}
	if p.handlers.OnRecord != nil {
		p.handlers.OnRecord(rec)
	}
}

func (p *Peer) settleReply(rec Record) bool {
	recType := rec.Type()
	id, hasStringID := rec["id"].(string)

	// Non-response, non-dialog record carrying a pending id + command/success is invalid.
	if recType != "response" && recType != "extension_ui_request" && hasStringID {
		_, hasCmd := rec["command"]
		_, hasSuccess := rec["success"]
		if hasCmd || hasSuccess {
			p.mu.Lock()
			_, waiting := p.pending[id]
			p.mu.Unlock()
			if waiting {
				p.rejectPending(id, ErrInvalidResponse)
				return true
			}
		}
	}

	if recType != "response" || !hasStringID {
		return false
	}

	p.mu.Lock()
	req, waiting := p.pending[id]
	if !waiting {
		p.mu.Unlock()
		return true
	}

	cmd, cmdOK := rec["command"].(string)
	success, successOK := rec["success"].(bool)
	if !cmdOK || !successOK || cmd != req.command {
		delete(p.pending, id)
		if req.timer != nil {
			req.timer.Stop()
		}
		p.mu.Unlock()
		req.ch <- replyResult{err: ErrInvalidResponse}
		return true
	}

	delete(p.pending, id)
	if req.timer != nil {
		req.timer.Stop()
	}
	p.mu.Unlock()

	if success {
		req.ch <- replyResult{data: rec["data"]}
	} else {
		msg, _ := rec["error"].(string)
		req.ch <- replyResult{err: &ResponseError{Command: req.command, Message: msg}}
	}
	return true
}

func (p *Peer) rejectPending(id string, err error) {
	p.mu.Lock()
	req, ok := p.pending[id]
	if ok {
		delete(p.pending, id)
		if req.timer != nil {
			req.timer.Stop()
		}
	}
	p.mu.Unlock()
	if ok {
		req.ch <- replyResult{err: err}
	}
}

func (p *Peer) diagnose(msg string) {
	if p.handlers.OnDiagnostic != nil {
		func() {
			defer func() { _ = recover() }()
			p.handlers.OnDiagnostic(msg)
		}()
	}
}
