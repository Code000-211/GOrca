package pty

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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

// SpawnOptions configures dynamic OS PTY command execution.
type SpawnOptions struct {
	Cwd       string
	Shell     string
	Command   string
	Args      []string
	Env       []string
	EnvDelete []string
	Cols      uint16
	Rows      uint16
	ExtraEnv  map[string]string
}

func (o SpawnOptions) clone() SpawnOptions {
	cp := o
	if o.Args != nil {
		cp.Args = append([]string(nil), o.Args...)
	}
	if o.Env != nil {
		cp.Env = append([]string(nil), o.Env...)
	}
	if o.EnvDelete != nil {
		cp.EnvDelete = append([]string(nil), o.EnvDelete...)
	}
	if o.ExtraEnv != nil {
		cp.ExtraEnv = make(map[string]string, len(o.ExtraEnv))
		for k, v := range o.ExtraEnv {
			cp.ExtraEnv[k] = v
		}
	}
	return cp
}

// OptionsPTYSpawner opens a new PTYHandle using per-spawn SpawnOptions.
type OptionsPTYSpawner func(ctx context.Context, opts SpawnOptions) (PTYHandle, error)

// ExecPTYHandle wraps an exec.Cmd attached to a POSIX PTY master via creack/pty.
type ExecPTYHandle struct {
	cmd       *exec.Cmd
	ptmx      *os.File
	closeOnce sync.Once
	closeErr  error
	waitOnce  sync.Once
	waitCode  int
	waitErr   error
	reaped    atomic.Bool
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

// NewDynamicExecSpawner returns an OptionsPTYSpawner that honors SpawnOptions:
// resolves $SHELL -> /bin/bash -> /bin/sh when Command and Shell are empty,
// applies Cwd, merges os.Environ() minus EnvDelete plus default terminal env
// (TERM=xterm-256color, COLORTERM=truecolor) plus Env and ExtraEnv, and spawns
// inside a real POSIX PTY via StartCommand.
func NewDynamicExecSpawner() OptionsPTYSpawner {
	return func(ctx context.Context, opts SpawnOptions) (PTYHandle, error) {
		if opts.Cols == 0 || opts.Rows == 0 {
			return nil, ErrInvalidDimensions
		}
		name := opts.Command
		if name == "" {
			name = opts.Shell
		}
		if name == "" {
			name = resolveDefaultShell()
		}
		env := buildSpawnEnv(opts)
		if name != "" && !strings.ContainsRune(name, os.PathSeparator) {
			if resolved := lookPathInEnv(name, env); resolved != "" {
				name = resolved
			}
		}
		cmd := exec.CommandContext(ctx, name, opts.Args...)
		if opts.Cwd != "" {
			cmd.Dir = opts.Cwd
		}
		cmd.Env = env
		return StartCommand(cmd, opts.Cols, opts.Rows)
	}
}

func lookPathInEnv(name string, env []string) string {
	var pathVal string
	for _, kv := range env {
		if strings.HasPrefix(kv, "PATH=") {
			pathVal = strings.TrimPrefix(kv, "PATH=")
			break
		}
	}
	if strings.TrimSpace(pathVal) == "" {
		return ""
	}
	for _, dir := range filepath.SplitList(pathVal) {
		if dir == "" {
			continue
		}
		cand := filepath.Join(dir, name)
		fi, err := os.Stat(cand)
		if err != nil || fi.IsDir() {
			continue
		}
		if runtime.GOOS == "windows" || fi.Mode().Perm()&0o111 != 0 {
			return cand
		}
	}
	return ""
}

func resolveDefaultShell() string {
	if sh := os.Getenv("SHELL"); sh != "" {
		if p, err := exec.LookPath(sh); err == nil {
			return p
		}
	}
	if p, err := exec.LookPath("/bin/bash"); err == nil {
		return p
	}
	if p, err := exec.LookPath("/bin/sh"); err == nil {
		return p
	}
	return "/bin/sh"
}

func buildSpawnEnv(opts SpawnOptions) []string {
	envMap := make(map[string]string)
	for _, entry := range os.Environ() {
		if idx := strings.IndexByte(entry, '='); idx > 0 {
			envMap[entry[:idx]] = entry[idx+1:]
		}
	}
	for _, key := range opts.EnvDelete {
		if key != "" {
			delete(envMap, key)
		}
	}
	envMap["TERM"] = "xterm-256color"
	envMap["COLORTERM"] = "truecolor"
	for _, entry := range opts.Env {
		if idx := strings.IndexByte(entry, '='); idx > 0 {
			envMap[entry[:idx]] = entry[idx+1:]
		}
	}
	for k, v := range opts.ExtraEnv {
		if k != "" {
			envMap[k] = v
		}
	}
	if p := envMap["PATH"]; strings.TrimSpace(p) != "" {
		envMap["PATH"] = enrichPTYPath(p)
	}
	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+envMap[k])
	}
	return out
}

func enrichPTYPath(basePath string) string {
	home, _ := os.UserHomeDir()
	var candidates []string
	if home != "" {
		candidates = append(candidates,
			filepath.Join(home, ".local", "bin"),
			filepath.Join(home, "bin"),
			filepath.Join(home, ".micropi", "bin"),
			filepath.Join(home, "go", "bin"),
			filepath.Join(home, ".cargo", "bin"),
			filepath.Join(home, ".bun", "bin"),
		)
	}
	if runtime.GOOS != "windows" {
		candidates = append(candidates, "/opt/homebrew/bin", "/usr/local/bin")
	}
	seen := make(map[string]struct{})
	var out []string
	add := func(dir string) {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			return
		}
		clean := filepath.Clean(dir)
		if _, ok := seen[clean]; ok {
			return
		}
		seen[clean] = struct{}{}
		out = append(out, clean)
	}
	for _, p := range filepath.SplitList(basePath) {
		add(p)
	}
	for _, dir := range candidates {
		if fi, err := os.Stat(dir); err == nil && fi.IsDir() {
			add(dir)
		}
	}
	return strings.Join(out, string(os.PathListSeparator))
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
	if h.cmd == nil || h.cmd.Process == nil || h.reaped.Load() {
		return ErrAlreadyExited
	}
	pid := h.cmd.Process.Pid
	if pid <= 0 {
		return ErrAlreadyExited
	}
	if sysSig, ok := sig.(syscall.Signal); ok {
		return syscall.Kill(-pid, sysSig)
	}
	return h.cmd.Process.Signal(sig)
}

// Wait reaps the child process at most once and returns its normalized POSIX exit code.
func (h *ExecPTYHandle) Wait() (int, error) {
	h.waitOnce.Do(func() {
		if h.cmd == nil {
			h.waitCode = -1
			h.reaped.Store(true)
			return
		}
		err := h.cmd.Wait()
		h.waitErr = err
		h.waitCode = ExitCodeFromError(err)
		h.reaped.Store(true)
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
