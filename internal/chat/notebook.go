package chat

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// KernelState tracks the lifecycle state of a running notebook kernel.
type KernelState string

const (
	KernelStarting     KernelState = "starting"
	KernelIdle         KernelState = "idle"
	KernelBusy         KernelState = "busy"
	KernelShuttingDown KernelState = "shuttingDown"
	KernelStopped      KernelState = "stopped"
	KernelErrored      KernelState = "errored"
)

// ErrKernelNotFound indicates no running kernel exists for the requested ID.
var ErrKernelNotFound = fmt.Errorf("%w: notebook kernel not found", contracts.ErrInvalidState)

// PythonEnvironment describes a discovered Python interpreter.
type PythonEnvironment struct {
	Path      string `json:"path"`
	Version   string `json:"version"`
	IsVirtual bool   `json:"isVirtual"`
}

// KernelSpec describes how to launch a notebook kernel.
type KernelSpec struct {
	ID         string            `json:"id"`
	PythonPath string            `json:"pythonPath"`
	WorkDir    string            `json:"workDir,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
}

// KernelInfo is a snapshot of a managed kernel's metadata and state.
type KernelInfo struct {
	ID         string      `json:"id"`
	PythonPath string      `json:"pythonPath"`
	WorkDir    string      `json:"workDir,omitempty"`
	State      KernelState `json:"state"`
	StartedAt  time.Time   `json:"startedAt"`
	LastError  string      `json:"lastError,omitempty"`
}

// ExecutionResult captures output from executing a notebook cell.
type ExecutionResult struct {
	ExecutionCount int           `json:"executionCount"`
	Stdout         string        `json:"stdout,omitempty"`
	Stderr         string        `json:"stderr,omitempty"`
	Result         string        `json:"result,omitempty"`
	ErrorName      string        `json:"errorName,omitempty"`
	ErrorValue     string        `json:"errorValue,omitempty"`
	Duration       time.Duration `json:"duration"`
}

// KernelBackend abstracts a single Jupyter/Python kernel subprocess transport.
type KernelBackend interface {
	Execute(ctx context.Context, code string) (ExecutionResult, error)
	Interrupt(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

// KernelFactory constructs a KernelBackend for spec.
type KernelFactory func(ctx context.Context, spec KernelSpec) (KernelBackend, error)

type managedKernel struct {
	info    KernelInfo
	backend KernelBackend
	execMu  sync.Mutex // serializes cell executions on one kernel
	cancel  context.CancelFunc
	count   int
}

// KernelManager manages running notebook kernels with strict cleanup on cancel or shutdown.
type KernelManager struct {
	mu      sync.Mutex
	factory KernelFactory
	now     func() time.Time
	kernels map[string]*managedKernel
}

// NewKernelManager constructs a KernelManager using factory to spawn backends.
func NewKernelManager(factory KernelFactory) (*KernelManager, error) {
	if factory == nil {
		return nil, fmt.Errorf("%w: kernel factory is required", contracts.ErrInvalidParams)
	}
	return &KernelManager{
		factory: factory,
		now:     func() time.Time { return time.Now().UTC() },
		kernels: make(map[string]*managedKernel),
	}, nil
}

// Start launches a new kernel under spec.ID and registers it.
func (m *KernelManager) Start(ctx context.Context, spec KernelSpec) (KernelInfo, error) {
	if strings.TrimSpace(spec.ID) == "" || strings.TrimSpace(spec.PythonPath) == "" {
		return KernelInfo{}, fmt.Errorf("%w: kernel id and pythonPath are required", contracts.ErrInvalidParams)
	}
	m.mu.Lock()
	if _, exists := m.kernels[spec.ID]; exists {
		m.mu.Unlock()
		return KernelInfo{}, fmt.Errorf("%w: kernel %q already running", contracts.ErrInvalidState, spec.ID)
	}
	m.mu.Unlock()

	kctx, cancel := context.WithCancel(ctx)
	backend, err := m.factory(kctx, spec)
	if err != nil {
		cancel()
		return KernelInfo{}, err
	}
	mk := &managedKernel{
		info: KernelInfo{
			ID:         spec.ID,
			PythonPath: spec.PythonPath,
			WorkDir:    spec.WorkDir,
			State:      KernelIdle,
			StartedAt:  m.now(),
		},
		backend: backend,
		cancel:  cancel,
	}

	m.mu.Lock()
	if _, exists := m.kernels[spec.ID]; exists {
		m.mu.Unlock()
		cancel()
		_ = backend.Shutdown(context.Background())
		return KernelInfo{}, fmt.Errorf("%w: kernel %q already running", contracts.ErrInvalidState, spec.ID)
	}
	m.kernels[spec.ID] = mk
	info := mk.info
	m.mu.Unlock()

	// Guarantee strict cleanup when the owning context is cancelled.
	go func() {
		<-kctx.Done()
		_ = m.Shutdown(context.Background(), spec.ID)
	}()
	return info, nil
}

// Get returns a snapshot of kernelID.
func (m *KernelManager) Get(kernelID string) (KernelInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	mk, ok := m.kernels[kernelID]
	if !ok {
		return KernelInfo{}, ErrKernelNotFound
	}
	return mk.info, nil
}

// List returns snapshots of all currently registered kernels sorted by ID.
func (m *KernelManager) List() []KernelInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.kernels))
	for id := range m.kernels {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]KernelInfo, 0, len(ids))
	for _, id := range ids {
		out = append(out, m.kernels[id].info)
	}
	return out
}

// ExecuteCell executes code on kernelID, serializing concurrent cells per kernel.
func (m *KernelManager) ExecuteCell(ctx context.Context, kernelID, code string) (ExecutionResult, error) {
	m.mu.Lock()
	mk, ok := m.kernels[kernelID]
	if !ok {
		m.mu.Unlock()
		return ExecutionResult{}, ErrKernelNotFound
	}
	if mk.info.State == KernelShuttingDown || mk.info.State == KernelStopped {
		st := mk.info.State
		m.mu.Unlock()
		return ExecutionResult{}, fmt.Errorf("%w: kernel state is %s", contracts.ErrInvalidState, st)
	}
	m.mu.Unlock()

	mk.execMu.Lock()
	defer mk.execMu.Unlock()

	m.mu.Lock()
	if mk.info.State == KernelShuttingDown || mk.info.State == KernelStopped {
		st := mk.info.State
		m.mu.Unlock()
		return ExecutionResult{}, fmt.Errorf("%w: kernel state is %s", contracts.ErrInvalidState, st)
	}
	mk.info.State = KernelBusy
	m.mu.Unlock()

	start := m.now()
	res, err := mk.backend.Execute(ctx, code)
	elapsed := m.now().Sub(start)
	if res.Duration == 0 {
		res.Duration = elapsed
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	mk.count++
	if res.ExecutionCount == 0 {
		res.ExecutionCount = mk.count
	}
	if err != nil {
		mk.info.LastError = err.Error()
		if mk.info.State == KernelBusy {
			mk.info.State = KernelErrored
		}
		return res, err
	}
	if mk.info.State == KernelBusy {
		mk.info.State = KernelIdle
	}
	return res, nil
}

// Interrupt sends an interrupt signal to the running kernel.
func (m *KernelManager) Interrupt(ctx context.Context, kernelID string) error {
	m.mu.Lock()
	mk, ok := m.kernels[kernelID]
	if !ok {
		m.mu.Unlock()
		return ErrKernelNotFound
	}
	backend := mk.backend
	m.mu.Unlock()
	return backend.Interrupt(ctx)
}

// Shutdown stops and removes kernelID, returning any backend shutdown error.
func (m *KernelManager) Shutdown(ctx context.Context, kernelID string) error {
	m.mu.Lock()
	mk, ok := m.kernels[kernelID]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	mk.info.State = KernelShuttingDown
	delete(m.kernels, kernelID)
	cancel := mk.cancel
	backend := mk.backend
	m.mu.Unlock()

	cancel()
	err := backend.Shutdown(ctx)

	m.mu.Lock()
	mk.info.State = KernelStopped
	m.mu.Unlock()
	return err
}

// ShutdownAll shuts down all running kernels cleanly.
func (m *KernelManager) ShutdownAll(ctx context.Context) error {
	m.mu.Lock()
	ids := make([]string, 0, len(m.kernels))
	for id := range m.kernels {
		ids = append(ids, id)
	}
	m.mu.Unlock()

	var firstErr error
	for _, id := range ids {
		if err := m.Shutdown(ctx, id); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// PythonProbeFunc returns the Python version string for an executable path.
type PythonProbeFunc func(ctx context.Context, pythonPath string) (string, error)

// DiscoverPythonEnvironments scans searchDirs (plus venv/bin and .venv/bin) for
// Python executables and deduplicates resolved paths.
func DiscoverPythonEnvironments(ctx context.Context, searchDirs []string, probe PythonProbeFunc) []PythonEnvironment {
	if probe == nil {
		probe = func(ctx context.Context, pythonPath string) (string, error) {
			cmd := exec.CommandContext(ctx, pythonPath, "--version")
			out, err := cmd.CombinedOutput()
			if err != nil {
				return "", err
			}
			return strings.TrimSpace(string(out)), nil
		}
	}
	seen := make(map[string]struct{})
	var envs []PythonEnvironment
	candidates := make([]string, 0, len(searchDirs)*2)
	for _, dir := range searchDirs {
		if dir == "" {
			continue
		}
		candidates = append(candidates,
			filepath.Join(dir, "python3"),
			filepath.Join(dir, "python"),
			filepath.Join(dir, ".venv", "bin", "python3"),
			filepath.Join(dir, "venv", "bin", "python3"),
		)
	}
	for _, cand := range candidates {
		info, err := os.Stat(cand)
		if err != nil || info.IsDir() || info.Mode()&0o111 == 0 {
			continue
		}
		abs, err := filepath.EvalSymlinks(cand)
		if err != nil {
			abs = filepath.Clean(cand)
		}
		if _, dup := seen[abs]; dup {
			continue
		}
		seen[abs] = struct{}{}
		ver, err := probe(ctx, cand)
		if err != nil {
			continue
		}
		isVenv := strings.Contains(cand, ".venv") || strings.Contains(cand, "/venv/")
		envs = append(envs, PythonEnvironment{
			Path:      cand,
			Version:   ver,
			IsVirtual: isVenv,
		})
	}
	return envs
}
