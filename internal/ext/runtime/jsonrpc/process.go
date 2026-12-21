package jsonrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

const (
	// DefaultShutdownGrace is the wait time between SIGTERM and SIGKILL.
	DefaultShutdownGrace = 2 * time.Second

	// DefaultStderrRingBytes caps buffered subprocess stderr diagnostics.
	DefaultStderrRingBytes = 32 * 1024

	// TransportStdio communicates via subprocess stdin/stdout pipes.
	TransportStdio = "stdio"

	// TransportUnix communicates via a 0600 Unix domain socket created by the host.
	TransportUnix = "unix"

	// EnvSocketPath is passed to Unix-transport subprocesses.
	EnvSocketPath = "ORCA_PLUGIN_SOCKET"
)

// StderrRing is a bounded, thread-safe ring buffer capturing subprocess stderr output.
type StderrRing struct {
	mu   sync.Mutex
	buf  []byte
	cap  int
	head int
	full bool
}

// NewStderrRing creates a bounded stderr ring buffer of capacity bytes.
func NewStderrRing(capacity int) *StderrRing {
	if capacity <= 0 {
		capacity = DefaultStderrRingBytes
	}
	return &StderrRing{
		buf: make([]byte, capacity),
		cap: capacity,
	}
}

// Write appends p to the ring buffer, overwriting oldest bytes on overflow.
func (r *StderrRing) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(p) >= r.cap {
		copy(r.buf, p[len(p)-r.cap:])
		r.head = 0
		r.full = true
		return len(p), nil
	}
	for _, b := range p {
		r.buf[r.head] = b
		r.head++
		if r.head >= r.cap {
			r.head = 0
			r.full = true
		}
	}
	return len(p), nil
}

// String returns the buffered stderr contents in chronological order.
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

// ProcessConfig describes an isolated JSON-RPC 2.0 OS subprocess.
type ProcessConfig struct {
	Command        string
	Args           []string
	Env            []string
	Dir            string
	Transport      string // "stdio" (default) or "unix"
	Framing        Framing
	MaxMessageSize int
	ShutdownGrace  time.Duration
	StderrCapacity int
	Handler        Handler
	OnExit         func(err error)
}

// Process owns an isolated subprocess, its JSON-RPC 2.0 Peer, and stderr ring buffer.
type Process struct {
	cmd       *exec.Cmd
	peer      *Peer
	stderr    *StderrRing
	grace     time.Duration
	socketDir string
	listener  net.Listener

	stopOnce sync.Once
	stopErr  error

	mu      sync.Mutex
	exited  bool
	exitErr error
	exitCh  chan struct{}
}

// StartProcess launches an isolated subprocess in its own process group and connects a Peer.
func StartProcess(ctx context.Context, cfg ProcessConfig) (*Process, error) {
	if cfg.Command == "" {
		return nil, errors.New("jsonrpc: empty subprocess command")
	}
	transport := cfg.Transport
	if transport == "" {
		transport = TransportStdio
	}
	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = DefaultShutdownGrace
	}

	stderrRing := NewStderrRing(cfg.StderrCapacity)
	cmd := exec.Command(cfg.Command, cfg.Args...)
	cmd.Dir = cfg.Dir
	cmd.Stderr = stderrRing
	if len(cfg.Env) > 0 {
		cmd.Env = append(os.Environ(), cfg.Env...)
	} else {
		cmd.Env = os.Environ()
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	proc := &Process{
		cmd:    cmd,
		stderr: stderrRing,
		grace:  grace,
		exitCh: make(chan struct{}),
	}

	var rwc io.ReadWriteCloser
	switch transport {
	case TransportStdio:
		stdin, err := cmd.StdinPipe()
		if err != nil {
			return nil, fmt.Errorf("jsonrpc stdin pipe: %w", err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			_ = stdin.Close()
			return nil, fmt.Errorf("jsonrpc stdout pipe: %w", err)
		}
		if err := cmd.Start(); err != nil {
			_ = stdin.Close()
			_ = stdout.Close()
			return nil, fmt.Errorf("jsonrpc start %s: %w", cfg.Command, err)
		}
		rwc = NewStdioReadWriteCloser(stdout, stdin, nil)

	case TransportUnix:
		sockDir, err := os.MkdirTemp("", "orca-rpc-*")
		if err != nil {
			return nil, fmt.Errorf("jsonrpc socket temp dir: %w", err)
		}
		sockPath := filepath.Join(sockDir, "bridge.sock")
		ln, err := ListenUnix(sockPath)
		if err != nil {
			_ = os.RemoveAll(sockDir)
			return nil, fmt.Errorf("jsonrpc listen unix: %w", err)
		}
		proc.socketDir = sockDir
		proc.listener = ln
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", EnvSocketPath, sockPath))
		if err := cmd.Start(); err != nil {
			_ = ln.Close()
			_ = os.RemoveAll(sockDir)
			return nil, fmt.Errorf("jsonrpc start unix %s: %w", cfg.Command, err)
		}
		connCh := make(chan net.Conn, 1)
		errCh := make(chan error, 1)
		go func() {
			conn, aErr := ln.Accept()
			if aErr != nil {
				errCh <- aErr
				return
			}
			connCh <- conn
		}()

		waitExit := make(chan error, 1)
		go func() {
			waitExit <- cmd.Wait()
		}()

		acceptCtx := ctx
		if acceptCtx == nil {
			acceptCtx = context.Background()
		}
		select {
		case conn := <-connCh:
			rwc = conn
			_ = ln.Close()
			proc.listener = nil
			proc.peer = NewPeer(rwc, PeerOptions{
				Framing:        cfg.Framing,
				MaxMessageSize: cfg.MaxMessageSize,
				Handler:        cfg.Handler,
			})
			go proc.finishWait(waitExit, cfg.OnExit)
			return proc, nil
		case aErr := <-errCh:
			killProcessGroup(cmd)
			_ = <-waitExit
			_ = ln.Close()
			_ = os.RemoveAll(sockDir)
			return nil, fmt.Errorf("jsonrpc unix accept: %w", aErr)
		case wErr := <-waitExit:
			_ = ln.Close()
			_ = os.RemoveAll(sockDir)
			return nil, fmt.Errorf("jsonrpc subprocess exited before connecting: %w (stderr: %s)", wErr, stderrRing.String())
		case <-acceptCtx.Done():
			killProcessGroup(cmd)
			_ = <-waitExit
			_ = ln.Close()
			_ = os.RemoveAll(sockDir)
			return nil, acceptCtx.Err()
		}

	default:
		return nil, fmt.Errorf("jsonrpc: unsupported transport %q", transport)
	}

	proc.peer = NewPeer(rwc, PeerOptions{
		Framing:        cfg.Framing,
		MaxMessageSize: cfg.MaxMessageSize,
		Handler:        cfg.Handler,
	})
	waitExit := make(chan error, 1)
	go func() {
		waitExit <- cmd.Wait()
	}()
	go proc.finishWait(waitExit, cfg.OnExit)
	return proc, nil
}

func (p *Process) finishWait(waitExit <-chan error, onExit func(err error)) {
	err := <-waitExit
	p.mu.Lock()
	p.exited = true
	p.exitErr = err
	p.mu.Unlock()
	close(p.exitCh)
	if p.peer != nil {
		_ = p.peer.Close()
	}
	if p.listener != nil {
		_ = p.listener.Close()
	}
	if p.socketDir != "" {
		_ = os.RemoveAll(p.socketDir)
	}
	if onExit != nil {
		onExit(err)
	}
}

// Peer returns the underlying JSON-RPC 2.0 Peer.
func (p *Process) Peer() *Peer { return p.peer }

// Stderr returns the bounded stderr diagnostic output collected so far.
func (p *Process) Stderr() string { return p.stderr.String() }

// ExitCh is closed once the subprocess has been reaped.
func (p *Process) ExitCh() <-chan struct{} { return p.exitCh }

// ExitErr returns the subprocess exit error once ExitCh is closed.
func (p *Process) ExitErr() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exitErr
}

// Exited reports whether the subprocess has already exited.
func (p *Process) Exited() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exited
}

// PID returns the OS process ID of the subprocess, or 0 if unavailable.
func (p *Process) PID() int {
	if p.cmd != nil && p.cmd.Process != nil {
		return p.cmd.Process.Pid
	}
	return 0
}

// Stop shuts down the subprocess gracefully: closes the peer, sends SIGTERM to
// the process group, waits up to ShutdownGrace, then sends SIGKILL if still alive.
func (p *Process) Stop(ctx context.Context) error {
	p.stopOnce.Do(func() {
		if p.peer != nil {
			_ = p.peer.Close()
		}
		if p.Exited() {
			return
		}
		signalProcessGroup(p.cmd, syscall.SIGTERM)

		timer := time.NewTimer(p.grace)
		defer timer.Stop()

		var done <-chan struct{}
		if ctx != nil {
			done = ctx.Done()
		}
		select {
		case <-p.exitCh:
			return
		case <-timer.C:
			killProcessGroup(p.cmd)
		case <-done:
			killProcessGroup(p.cmd)
		}
		<-p.exitCh
	})
	return p.stopErr
}

func signalProcessGroup(cmd *exec.Cmd, sig syscall.Signal) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	if pid > 0 {
		_ = syscall.Kill(-pid, sig)
	}
}

func killProcessGroup(cmd *exec.Cmd) {
	signalProcessGroup(cmd, syscall.SIGKILL)
}
