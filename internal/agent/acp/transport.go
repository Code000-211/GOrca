package acp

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
	"sync"
	"syscall"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// DefaultMaxFrameBytes bounds a single NDJSON line received over stdio (4 MiB).
	DefaultMaxFrameBytes = 4 * 1024 * 1024

	// DefaultStderrRingBytes bounds retained subprocess stderr output (64 KiB).
	DefaultStderrRingBytes = 64 * 1024

	// DefaultShutdownGrace is the SIGTERM grace period before SIGKILL.
	DefaultShutdownGrace = 2 * time.Second
)

// Transport carries bounded NDJSON JSON-RPC 2.0 frames between Client and an ACP agent.
type Transport interface {
	Send(ctx context.Context, frame []byte) error
	Receive(ctx context.Context) ([]byte, error)
	Close() error
	Stderr() string
	PID() int
}

// StderrRing is a bounded, thread-safe circular buffer for capturing child stderr.
type StderrRing struct {
	mu   sync.Mutex
	buf  []byte
	cap  int
	pos  int
	full bool
}

// NewStderrRing allocates a StderrRing retaining at most capacity bytes.
func NewStderrRing(capacity int) *StderrRing {
	if capacity <= 0 {
		capacity = DefaultStderrRingBytes
	}
	return &StderrRing{buf: make([]byte, capacity), cap: capacity}
}

// Write implements io.Writer, retaining only the trailing capacity bytes.
func (r *StderrRing) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(p) >= r.cap {
		copy(r.buf, p[len(p)-r.cap:])
		r.pos = 0
		r.full = true
		return len(p), nil
	}
	n := copy(r.buf[r.pos:], p)
	r.pos += n
	if n < len(p) {
		r.full = true
		r.pos = copy(r.buf, p[n:])
	} else if r.pos == r.cap {
		r.full = true
		r.pos = 0
	}
	return len(p), nil
}

// String returns the retained stderr bytes in chronological order.
func (r *StderrRing) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.full {
		return string(r.buf[:r.pos])
	}
	out := make([]byte, r.cap)
	n := copy(out, r.buf[r.pos:])
	copy(out[n:], r.buf[:r.pos])
	return string(out)
}

// PipeTransport implements bounded NDJSON framing over an io.ReadCloser and io.WriteCloser.
type PipeTransport struct {
	maxFrameBytes int
	reader        *bufio.Reader
	rc            io.ReadCloser
	wc            io.WriteCloser
	stderr        *StderrRing

	writeMu   sync.Mutex
	readMu    sync.Mutex
	closeOnce sync.Once
	closeErr  error
	closed    bool
	closeMu   sync.RWMutex
}

// NewPipeTransport creates a PipeTransport with bounded NDJSON framing.
func NewPipeTransport(rc io.ReadCloser, wc io.WriteCloser, maxFrameBytes int) *PipeTransport {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	return &PipeTransport{
		maxFrameBytes: maxFrameBytes,
		reader:        bufio.NewReaderSize(rc, 32*1024),
		rc:            rc,
		wc:            wc,
		stderr:        NewStderrRing(DefaultStderrRingBytes),
	}
}

// Send writes a single NDJSON line, rejecting oversized or invalid JSON payloads.
func (t *PipeTransport) Send(ctx context.Context, frame []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(frame)
	if len(trimmed) == 0 {
		return fmt.Errorf("%w: empty ACP frame", contracts.ErrInvalidParams)
	}
	if len(trimmed) > t.maxFrameBytes {
		return fmt.Errorf("%w: ACP outbound frame %d bytes exceeds limit %d", contracts.ErrMessageTooLarge, len(trimmed), t.maxFrameBytes)
	}
	if bytes.IndexByte(trimmed, '\n') >= 0 || bytes.IndexByte(trimmed, '\r') >= 0 {
		return fmt.Errorf("%w: ACP frame contains embedded newline", contracts.ErrInvalidParams)
	}
	if !json.Valid(trimmed) {
		return fmt.Errorf("%w: invalid JSON in outbound ACP frame", contracts.ErrInvalidParams)
	}

	t.closeMu.RLock()
	if t.closed {
		t.closeMu.RUnlock()
		return io.ErrClosedPipe
	}
	t.closeMu.RUnlock()

	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	line := make([]byte, len(trimmed)+1)
	copy(line, trimmed)
	line[len(trimmed)] = '\n'
	_, err := t.wc.Write(line)
	return err
}

// Receive reads and validates the next NDJSON frame, enforcing maxFrameBytes.
func (t *PipeTransport) Receive(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.readMu.Lock()
	defer t.readMu.Unlock()

	for {
		line, err := readBoundedLine(t.reader, t.maxFrameBytes)
		if err != nil {
			return nil, err
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		if !json.Valid(trimmed) {
			return nil, fmt.Errorf("%w: malformed JSON in ACP frame", contracts.ErrInvalidParams)
		}
		out := make([]byte, len(trimmed))
		copy(out, trimmed)
		return out, nil
	}
}

// readBoundedLine reads until '\n' or EOF without allocating beyond maxBytes+1.
func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf bytes.Buffer
	limit := maxBytes + 1 // allow trailing '\r' or '\n' before rejecting
	for {
		frag, isPrefix, err := r.ReadLine()
		if len(frag) > 0 {
			if buf.Len()+len(frag) > limit {
				// Drain remainder of oversized line so framing doesn't silently desync.
				for isPrefix && err == nil {
					_, isPrefix, err = r.ReadLine()
				}
				return nil, fmt.Errorf("%w: ACP inbound frame exceeds %d bytes", contracts.ErrMessageTooLarge, maxBytes)
			}
			buf.Write(frag)
		}
		if err != nil {
			if buf.Len() > 0 && errors.Is(err, io.EOF) {
				if buf.Len() > maxBytes {
					return nil, fmt.Errorf("%w: ACP inbound frame exceeds %d bytes", contracts.ErrMessageTooLarge, maxBytes)
				}
				return buf.Bytes(), nil
			}
			return nil, err
		}
		if !isPrefix {
			if buf.Len() > maxBytes {
				return nil, fmt.Errorf("%w: ACP inbound frame exceeds %d bytes", contracts.ErrMessageTooLarge, maxBytes)
			}
			return buf.Bytes(), nil
		}
	}
}

// Close closes the underlying write and read ends exactly once.
func (t *PipeTransport) Close() error {
	t.closeOnce.Do(func() {
		t.closeMu.Lock()
		t.closed = true
		t.closeMu.Unlock()
		var errW, errR error
		if t.wc != nil {
			errW = t.wc.Close()
		}
		if t.rc != nil {
			errR = t.rc.Close()
		}
		t.closeErr = errors.Join(errW, errR)
	})
	return t.closeErr
}

// Stderr returns captured stderr output.
func (t *PipeTransport) Stderr() string {
	return t.stderr.String()
}

// PID returns 0 for in-memory/pipe transports without a managed subprocess.
func (t *PipeTransport) PID() int { return 0 }

// SubprocessConfig configures a managed stdio ACP child process.
type SubprocessConfig struct {
	Command       string
	Args          []string
	Dir           string
	Env           []string
	MaxFrameBytes int
	StderrBytes   int
	ShutdownGrace time.Duration
}

// SubprocessTransport runs an ACP agent subprocess in its own process group
// with bounded NDJSON stdio framing, stderr capture, and SIGTERM -> SIGKILL teardown.
type SubprocessTransport struct {
	cmd      *exec.Cmd
	pipe     *PipeTransport
	grace    time.Duration
	done     chan struct{}
	waitErr  error
	closeMu  sync.Mutex
	closed   bool
	closeErr error
}

// StartSubprocess spawns an ACP agent process and returns a live SubprocessTransport.
func StartSubprocess(ctx context.Context, cfg SubprocessConfig) (*SubprocessTransport, error) {
	if cfg.Command == "" {
		return nil, fmt.Errorf("%w: empty ACP subprocess command", contracts.ErrInvalidParams)
	}
	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = DefaultShutdownGrace
	}
	stderrBytes := cfg.StderrBytes
	if stderrBytes <= 0 {
		stderrBytes = DefaultStderrRingBytes
	}

	cmd := exec.Command(cfg.Command, cfg.Args...)
	cmd.Dir = cfg.Dir
	if len(cfg.Env) > 0 {
		cmd.Env = cfg.Env
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	stderrRing := NewStderrRing(stderrBytes)
	cmd.Stderr = stderrRing

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = signalProcessGroup(cmd.Process, syscall.SIGKILL)
		_ = cmd.Wait()
		return nil, err
	}

	pt := NewPipeTransport(stdout, stdin, cfg.MaxFrameBytes)
	pt.stderr = stderrRing

	st := &SubprocessTransport{
		cmd:   cmd,
		pipe:  pt,
		grace: grace,
		done:  make(chan struct{}),
	}
	go func() {
		st.waitErr = cmd.Wait()
		close(st.done)
	}()
	return st, nil
}

// Send writes a bounded NDJSON frame to the subprocess stdin.
func (s *SubprocessTransport) Send(ctx context.Context, frame []byte) error {
	return s.pipe.Send(ctx, frame)
}

// Receive reads the next bounded NDJSON frame from the subprocess stdout.
func (s *SubprocessTransport) Receive(ctx context.Context) ([]byte, error) {
	return s.pipe.Receive(ctx)
}

// Stderr returns the trailing captured subprocess stderr bytes.
func (s *SubprocessTransport) Stderr() string {
	return s.pipe.Stderr()
}

// PID returns the child process ID, or 0 if unavailable.
func (s *SubprocessTransport) PID() int {
	if s.cmd == nil || s.cmd.Process == nil {
		return 0
	}
	return s.cmd.Process.Pid
}

// Close closes stdin/stdout, sends SIGTERM to the process group, waits up to grace,
// then escalates to SIGKILL and waits for complete exit.
func (s *SubprocessTransport) Close() error {
	s.closeMu.Lock()
	if s.closed {
		err := s.closeErr
		s.closeMu.Unlock()
		return err
	}
	s.closed = true
	s.closeMu.Unlock()

	pipeErr := s.pipe.Close()

	select {
	case <-s.done:
		s.closeErr = pipeErr
		return s.closeErr
	default:
	}

	_ = signalProcessGroup(s.cmd.Process, syscall.SIGTERM)
	timer := time.NewTimer(s.grace)
	select {
	case <-s.done:
		timer.Stop()
	case <-timer.C:
		_ = signalProcessGroup(s.cmd.Process, syscall.SIGKILL)
		<-s.done
	}
	s.closeErr = pipeErr
	return s.closeErr
}

// Wait blocks until the subprocess exits and returns its exit error.
func (s *SubprocessTransport) Wait() error {
	<-s.done
	return s.waitErr
}

func signalProcessGroup(proc *os.Process, sig syscall.Signal) error {
	if proc == nil || proc.Pid <= 0 {
		return nil
	}
	if err := syscall.Kill(-proc.Pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return proc.Signal(sig)
	}
	return nil
}

// SharedServerPool pools transports for dialects declaring SharedServerConfig.Enabled.
type SharedServerPool struct {
	mu      sync.Mutex
	entries map[string]*sharedServerEntry
}

type sharedServerEntry struct {
	transport Transport
	refs      int
}

// NewSharedServerPool creates an empty SharedServerPool.
func NewSharedServerPool() *SharedServerPool {
	return &SharedServerPool{entries: make(map[string]*sharedServerEntry)}
}

// Acquire returns a pooled Transport for key, invoking factory on cache miss.
func (p *SharedServerPool) Acquire(key string, factory func() (Transport, error)) (Transport, error) {
	if key == "" {
		return nil, fmt.Errorf("%w: empty shared-server pool key", contracts.ErrInvalidParams)
	}
	p.mu.Lock()
	if entry, ok := p.entries[key]; ok {
		entry.refs++
		t := entry.transport
		p.mu.Unlock()
		return t, nil
	}
	p.mu.Unlock()

	t, err := factory()
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	if existing, ok := p.entries[key]; ok {
		existing.refs++
		p.mu.Unlock()
		_ = t.Close()
		return existing.transport, nil
	}
	p.entries[key] = &sharedServerEntry{transport: t, refs: 1}
	p.mu.Unlock()
	return t, nil
}

// Release decrements the reference count for key and closes the transport when it hits zero.
func (p *SharedServerPool) Release(key string) error {
	p.mu.Lock()
	entry, ok := p.entries[key]
	if !ok {
		p.mu.Unlock()
		return nil
	}
	entry.refs--
	if entry.refs > 0 {
		p.mu.Unlock()
		return nil
	}
	delete(p.entries, key)
	t := entry.transport
	p.mu.Unlock()
	return t.Close()
}

// Len returns the number of active pooled transports.
func (p *SharedServerPool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries)
}

// CloseAll closes and removes all pooled transports.
func (p *SharedServerPool) CloseAll() error {
	p.mu.Lock()
	entries := make([]*sharedServerEntry, 0, len(p.entries))
	for k, e := range p.entries {
		entries = append(entries, e)
		delete(p.entries, k)
	}
	p.mu.Unlock()

	var errs []error
	for _, e := range entries {
		if err := e.transport.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
