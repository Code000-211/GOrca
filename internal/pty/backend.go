package pty

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"

	creackpty "github.com/creack/pty"
)

// PTYHandle abstracts a POSIX PTY master descriptor (backed by github.com/creack/pty
// in production and injectable fakes in unit tests).
type PTYHandle interface {
	io.ReadWriteCloser
	Setsize(cols, rows uint16) error
	Signal(sig os.Signal) error
}

// Waiter is an optional interface implemented by PTYHandle backends backed by an
// OS child process so the reader pump can retrieve the exit status after EOF/EIO.
type Waiter interface {
	Wait() (int, error)
}

// PTYSpawner opens a new PTYHandle for a session spawn or respawn.
type PTYSpawner func(ctx context.Context, cols, rows uint16) (PTYHandle, error)

// ExecPTYHandle wraps an exec.Cmd attached to a POSIX PTY master via creack/pty.
type ExecPTYHandle struct {
	cmd       *exec.Cmd
	ptmx      *os.File
	closeOnce sync.Once
	closeErr  error
	waitOnce  sync.Once
	waitCode  int
	waitErr   error
}

// StartCommand launches cmd attached to a new POSIX PTY initialized to cols x rows.
func StartCommand(cmd *exec.Cmd, cols, rows uint16) (*ExecPTYHandle, error) {
	if cols == 0 || rows == 0 {
		return nil, ErrInvalidDimensions
	}
	ptmx, err := creackpty.StartWithSize(cmd, &creackpty.Winsize{
		Cols: cols,
		Rows: rows,
	})
	if err != nil {
		return nil, err
	}
	return &ExecPTYHandle{
		cmd:  cmd,
		ptmx: ptmx,
	}, nil
}

// NewExecSpawner returns a PTYSpawner that starts name with args inside a real POSIX PTY.
func NewExecSpawner(name string, args ...string) PTYSpawner {
	return func(ctx context.Context, cols, rows uint16) (PTYHandle, error) {
		cmd := exec.CommandContext(ctx, name, args...)
		return StartCommand(cmd, cols, rows)
	}
}

// Read reads output bytes from the PTY master file descriptor.
func (h *ExecPTYHandle) Read(p []byte) (int, error) {
	return h.ptmx.Read(p)
}

// Write writes input bytes to the PTY master file descriptor.
func (h *ExecPTYHandle) Write(p []byte) (int, error) {
	return h.ptmx.Write(p)
}

// Setsize applies the terminal dimensions (TIOCSWINSZ / SIGWINCH) via creack/pty.
func (h *ExecPTYHandle) Setsize(cols, rows uint16) error {
	if cols == 0 || rows == 0 {
		return ErrInvalidDimensions
	}
	return creackpty.Setsize(h.ptmx, &creackpty.Winsize{
		Cols: cols,
		Rows: rows,
	})
}

// Signal delivers sig to the child's process group (creack/pty spawns with Setsid: true).
func (h *ExecPTYHandle) Signal(sig os.Signal) error {
	if h.cmd == nil || h.cmd.Process == nil {
		return ErrAlreadyExited
	}
	if sysSig, ok := sig.(syscall.Signal); ok {
		return syscall.Kill(-h.cmd.Process.Pid, sysSig)
	}
	return h.cmd.Process.Signal(sig)
}

// Wait reaps the child process at most once and returns its normalized POSIX exit code.
func (h *ExecPTYHandle) Wait() (int, error) {
	h.waitOnce.Do(func() {
		if h.cmd == nil {
			h.waitCode = -1
			return
		}
		err := h.cmd.Wait()
		h.waitErr = err
		h.waitCode = ExitCodeFromError(err)
	})
	return h.waitCode, h.waitErr
}

// Close closes the PTY master descriptor idempotently.
func (h *ExecPTYHandle) Close() error {
	h.closeOnce.Do(func() {
		if h.ptmx != nil {
			h.closeErr = h.ptmx.Close()
		}
	})
	return h.closeErr
}

// ExitCodeFromError extracts a process exit code from cmd.Wait()'s error value.
// Signaled exits follow the POSIX convention 128 + signal number.
func ExitCodeFromError(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if code := exitErr.ExitCode(); code >= 0 {
			return code
		}
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return 128 + int(ws.Signal())
		}
	}
	return -1
}
