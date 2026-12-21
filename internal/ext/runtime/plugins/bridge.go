package plugins

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/runtime/jsonrpc"
	"github.com/Code000-211/GORCA/internal/ext/supervision"
)

// ErrPluginNotFound is returned when referencing an unregistered plugin ID.
var ErrPluginNotFound = errors.New("plugin_not_found")

// ErrPluginNotRunning is returned when calling a plugin that is not currently running.
var ErrPluginNotRunning = errors.New("plugin_not_running")

// PluginEventKind classifies lifecycle and UI push events emitted by the bridge.
type PluginEventKind string

const (
	EventStarted  PluginEventKind = "plugin.started"
	EventStopped  PluginEventKind = "plugin.stopped"
	EventCrashed  PluginEventKind = "plugin.crashed"
	EventErrored  PluginEventKind = "plugin.errored"
	EventPanel    PluginEventKind = "plugin.panel.push"
	EventReset    PluginEventKind = "plugin.reset"
	EventDenial   PluginEventKind = "plugin.capability.denied"
)

// PluginEvent is emitted via a non-blocking contracts.EventSink[PluginEvent].
type PluginEvent struct {
	Kind     PluginEventKind            `json:"kind"`
	PluginID string                     `json:"pluginId"`
	Status   contracts.SupervisorStatus `json:"status"`
	PanelID  string                     `json:"panelId,omitempty"`
	Payload  any                        `json:"payload,omitempty"`
	Error    string                     `json:"error,omitempty"`
	At       time.Time                  `json:"at"`
}

// BridgeConfig configures an isolated subprocess plugin Bridge (ADR-0006).
type BridgeConfig struct {
	Supervisor     *supervision.Supervisor
	SlotPool       *supervision.WorkerSlotPool
	EventSink      contracts.EventSink[PluginEvent]
	HostHandler    jsonrpc.Handler
	RequiredCap    func(method string) (string, bool)
	MaxMessageSize int
	ShutdownGrace  time.Duration
	Now            func() time.Time
	// ResolveCommand allows tests or launchers to override how a plugin entrypoint
	// is executed as an OS subprocess (e.g. invoking a Go TestHelperProcess binary).
	ResolveCommand func(m PluginManifest, rootDir string) (cmd string, args []string, env []string, err error)
}

type pluginEntry struct {
	manifest     PluginManifest
	rootDir      string
	caps         CapabilitySet
	proc         *jsonrpc.Process
	stopping     bool
	generation   uint64
}

// Bridge hosts backend plugins exclusively as isolated OS subprocesses communicating
// via JSON-RPC 2.0 over stdin/stdout or Unix socket (0600), supervised through
// internal/ext/supervision (Supervisor + WorkerSlotPool).
//
// Lock discipline: Bridge.mu is a leaf lock (plugins.mu) and is NEVER held while
// calling Supervisor, WorkerSlotPool, subprocess I/O, HostHandler, or EventSink.TryEmit.
type Bridge struct {
	mu             sync.Mutex
	supervisor     *supervision.Supervisor
	slotPool       *supervision.WorkerSlotPool
	eventSink      contracts.EventSink[PluginEvent]
	hostHandler    jsonrpc.Handler
	requiredCap    func(method string) (string, bool)
	maxMessageSize int
	shutdownGrace  time.Duration
	now            func() time.Time
	resolveCommand func(m PluginManifest, rootDir string) (string, []string, []string, error)
	entries        map[string]*pluginEntry
	nextGen        uint64
}

// NewBridge creates a Bridge backed by T-13's Supervisor and WorkerSlotPool.
func NewBridge(cfg BridgeConfig) *Bridge {
	sup := cfg.Supervisor
	if sup == nil {
		sup = supervision.NewSupervisor(supervision.DefaultMaxCrashesInWindow)
	}
	pool := cfg.SlotPool
	if pool == nil {
		pool = supervision.NewWorkerSlotPool(supervision.DefaultMaxSlots)
	}
	reqCap := cfg.RequiredCap
	if reqCap == nil {
		reqCap = defaultRequiredCap
	}
	host := cfg.HostHandler
	if host == nil {
		host = func(ctx context.Context, req jsonrpc.Request) (any, error) {
			return nil, &jsonrpc.Error{
				Code:    jsonrpc.CodeMethodNotFound,
				Message: "host method not found: " + req.Method,
			}
		}
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = jsonrpc.DefaultShutdownGrace
	}
	return &Bridge{
		supervisor:     sup,
		slotPool:       pool,
		eventSink:      cfg.EventSink,
		hostHandler:    host,
		requiredCap:    reqCap,
		maxMessageSize: cfg.MaxMessageSize,
		shutdownGrace:  grace,
		now:            now,
		resolveCommand: cfg.ResolveCommand,
		entries:        make(map[string]*pluginEntry),
	}
}

func defaultRequiredCap(method string) (string, bool) {
	switch method {
	case "host/ping":
		return "", true
	case "host/panel.push":
		return "panels.push", true
	case "host/fs.read":
		return "fs.read", true
	case "host/fs.write":
		return "fs.write", true
	case "host/terminal.read":
		return "terminal.read", true
	case "host/terminal.send":
		return "terminal.send", true
	case "host/storage.get", "host/storage.set":
		return "storage.kv", true
	case "host/notifications.show":
		return "notifications", true
	case "host/network.fetch":
		return "network.http", true
	case "host/commands.exec":
		return "commands.exec", true
	case "host/themes.apply":
		return "themes.apply", true
	case "host/mcp.call":
		return "mcp.bridge", true
	default:
		return "", false
	}
}

// Register validates manifest and registers the plugin with rootDir.
func (b *Bridge) Register(manifest PluginManifest, rootDir string) error {
	if err := ValidateManifest(manifest); err != nil {
		return err
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.entries[manifest.ID]; ok && existing.proc != nil {
		return fmt.Errorf("%w: plugin %q is currently running", contracts.ErrInvalidState, manifest.ID)
	}
	b.entries[manifest.ID] = &pluginEntry{
		manifest: manifest,
		rootDir:  absRoot,
		caps:     NewCapabilitySet(manifest.Capabilities),
	}
	return nil
}

// Start transitions pluginID to running via Supervisor and spawns its isolated subprocess.
func (b *Bridge) Start(ctx context.Context, pluginID string) error {
	b.mu.Lock()
	e, ok := b.entries[pluginID]
	if !ok {
		b.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrPluginNotFound, pluginID)
	}
	if e.proc != nil {
		b.mu.Unlock()
		return supervision.ErrInvalidSupervisorTransition
	}
	manifest := e.manifest
	rootDir := e.rootDir
	caps := e.caps
	b.nextGen++
	gen := b.nextGen
	e.stopping = false
	e.generation = gen
	b.mu.Unlock()

	if err := b.supervisor.Start(ctx, pluginID); err != nil {
		return err
	}

	cmdPath, args, env, err := b.buildCommand(manifest, rootDir)
	if err != nil {
		_ = b.supervisor.CleanExit(pluginID)
		return err
	}

	handler := b.wrapHostHandler(pluginID, caps)
	proc, err := jsonrpc.StartProcess(ctx, jsonrpc.ProcessConfig{
		Command:        cmdPath,
		Args:           args,
		Env:            env,
		Dir:            rootDir,
		Transport:      manifest.Transport,
		Framing:        manifest.Framing,
		MaxMessageSize: b.maxMessageSize,
		ShutdownGrace:  b.shutdownGrace,
		Handler:        handler,
		OnExit: func(exitErr error) {
			b.handleSubprocessExit(pluginID, gen, exitErr)
		},
	})
	if err != nil {
		status, _ := b.supervisor.RecordCrash(pluginID, b.now())
		b.emit(PluginEvent{
			Kind:     eventKindForCrash(status),
			PluginID: pluginID,
			Status:   status,
			Error:    err.Error(),
			At:       b.now(),
		})
		return err
	}

	b.mu.Lock()
	if cur, exists := b.entries[pluginID]; exists && cur.generation == gen {
		cur.proc = proc
	} else {
		b.mu.Unlock()
		_ = proc.Stop(context.Background())
		return contracts.ErrInvalidState
	}
	b.mu.Unlock()

	b.emit(PluginEvent{
		Kind:     EventStarted,
		PluginID: pluginID,
		Status:   contracts.SupervisorRunning,
		At:       b.now(),
	})
	return nil
}

// Restart transitions a restarting plugin back to running via CompleteRestart and spawns
// a fresh isolated subprocess.
func (b *Bridge) Restart(ctx context.Context, pluginID string) error {
	b.mu.Lock()
	e, ok := b.entries[pluginID]
	if !ok {
		b.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrPluginNotFound, pluginID)
	}
	manifest := e.manifest
	rootDir := e.rootDir
	caps := e.caps
	b.nextGen++
	gen := b.nextGen
	e.stopping = false
	e.generation = gen
	b.mu.Unlock()

	if err := b.supervisor.CompleteRestart(pluginID); err != nil {
		return err
	}
	cmdPath, args, env, err := b.buildCommand(manifest, rootDir)
	if err != nil {
		status, _ := b.supervisor.RecordCrash(pluginID, b.now())
		b.emit(PluginEvent{Kind: eventKindForCrash(status), PluginID: pluginID, Status: status, Error: err.Error(), At: b.now()})
		return err
	}
	proc, err := jsonrpc.StartProcess(ctx, jsonrpc.ProcessConfig{
		Command:        cmdPath,
		Args:           args,
		Env:            env,
		Dir:            rootDir,
		Transport:      manifest.Transport,
		Framing:        manifest.Framing,
		MaxMessageSize: b.maxMessageSize,
		ShutdownGrace:  b.shutdownGrace,
		Handler:        b.wrapHostHandler(pluginID, caps),
		OnExit: func(exitErr error) {
			b.handleSubprocessExit(pluginID, gen, exitErr)
		},
	})
	if err != nil {
		status, _ := b.supervisor.RecordCrash(pluginID, b.now())
		b.emit(PluginEvent{Kind: eventKindForCrash(status), PluginID: pluginID, Status: status, Error: err.Error(), At: b.now()})
		return err
	}

	b.mu.Lock()
	if cur, exists := b.entries[pluginID]; exists && cur.generation == gen {
		cur.proc = proc
	} else {
		b.mu.Unlock()
		_ = proc.Stop(context.Background())
		return contracts.ErrInvalidState
	}
	b.mu.Unlock()

	b.emit(PluginEvent{Kind: EventStarted, PluginID: pluginID, Status: contracts.SupervisorRunning, At: b.now()})
	return nil
}

// Call invokes a JSON-RPC method on pluginID, guarded by T-13's WorkerSlotPool.
func (b *Bridge) Call(ctx context.Context, pluginID, method string, params, result any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	slotID, err := b.slotPool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer b.slotPool.Release(slotID)

	b.mu.Lock()
	e, ok := b.entries[pluginID]
	if !ok {
		b.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrPluginNotFound, pluginID)
	}
	proc := e.proc
	b.mu.Unlock()

	if proc == nil || proc.Exited() {
		return fmt.Errorf("%w: %s", ErrPluginNotRunning, pluginID)
	}
	return proc.Peer().Call(ctx, method, params, result)
}

// DispatchCommand invokes a plugin command contribution through WorkerSlotPool.
func (b *Bridge) DispatchCommand(ctx context.Context, pluginID, commandID string, args any, result any) error {
	return b.Call(ctx, pluginID, "plugin/command", map[string]any{
		"commandId": commandID,
		"args":      args,
	}, result)
}

// Stop gracefully stops pluginID and records CleanExit in Supervisor.
func (b *Bridge) Stop(ctx context.Context, pluginID string) error {
	b.mu.Lock()
	e, ok := b.entries[pluginID]
	if !ok {
		b.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrPluginNotFound, pluginID)
	}
	proc := e.proc
	e.stopping = true
	e.proc = nil
	b.mu.Unlock()

	if proc != nil {
		_ = proc.Stop(ctx)
	}
	if b.supervisor.LeanStatus(pluginID) == supervision.Running {
		if err := b.supervisor.CleanExit(pluginID); err != nil {
			return err
		}
	}
	b.emit(PluginEvent{
		Kind:     EventStopped,
		PluginID: pluginID,
		Status:   b.supervisor.Status(pluginID),
		At:       b.now(),
	})
	return nil
}

// ManualReset resets an errored plugin via Supervisor.ManualReset so it may be started again.
func (b *Bridge) ManualReset(pluginID string) error {
	if err := b.supervisor.ManualReset(pluginID); err != nil {
		return err
	}
	b.emit(PluginEvent{
		Kind:     EventReset,
		PluginID: pluginID,
		Status:   b.supervisor.Status(pluginID),
		At:       b.now(),
	})
	return nil
}

// Status returns the contracts.SupervisorStatus of pluginID.
func (b *Bridge) Status(pluginID string) contracts.SupervisorStatus {
	return b.supervisor.Status(pluginID)
}

// Supervisor returns the underlying T-13 Supervisor.
func (b *Bridge) Supervisor() *supervision.Supervisor { return b.supervisor }

// SlotPool returns the underlying T-13 WorkerSlotPool.
func (b *Bridge) SlotPool() *supervision.WorkerSlotPool { return b.slotPool }

// Close begins draining WorkerSlotPool and stops all running plugin subprocesses.
func (b *Bridge) Close(ctx context.Context) error {
	b.slotPool.BeginDrain()
	b.mu.Lock()
	ids := make([]string, 0, len(b.entries))
	for id := range b.entries {
		ids = append(ids, id)
	}
	b.mu.Unlock()

	var firstErr error
	for _, id := range ids {
		if err := b.Stop(ctx, id); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ResolveImage resolves an orca-plugin-image: URL for an installed plugin artifact.
func (b *Bridge) ResolveImage(rawURL string) (string, error) {
	ref, err := ParseImageURL(rawURL)
	if err != nil {
		return "", err
	}
	if ref.Kind != ImageRefInstalled {
		return "", fmt.Errorf("%w: bridge only resolves installed plugin image URLs", contracts.ErrInvalidParams)
	}
	b.mu.Lock()
	e, ok := b.entries[ref.PluginKey]
	if !ok {
		b.mu.Unlock()
		return "", fmt.Errorf("%w: %s", ErrPluginNotFound, ref.PluginKey)
	}
	rel, hasSlot := e.manifest.Images[ref.Slot]
	rootDir := e.rootDir
	contentHash := e.manifest.ContentHash
	b.mu.Unlock()

	if contentHash != "" && contentHash != ref.ContentHash {
		return "", fmt.Errorf("%w: plugin contentHash mismatch", contracts.ErrInvalidParams)
	}
	if !hasSlot {
		return "", fmt.Errorf("%w: unknown image slot %q", contracts.ErrInvalidParams, ref.Slot)
	}
	return ResolveArtifactPath(rootDir, rel)
}

func (b *Bridge) buildCommand(m PluginManifest, rootDir string) (string, []string, []string, error) {
	if b.resolveCommand != nil {
		return b.resolveCommand(m, rootDir)
	}
	entryPath, err := ResolveArtifactPath(rootDir, m.Entrypoint)
	if err != nil {
		return "", nil, nil, fmt.Errorf("resolve plugin entrypoint: %w", err)
	}
	info, err := os.Stat(entryPath)
	if err != nil {
		return "", nil, nil, err
	}
	if info.Mode()&0o111 == 0 {
		return "", nil, nil, fmt.Errorf("plugin entrypoint %q is not executable", entryPath)
	}
	return entryPath, m.Args, nil, nil
}

func (b *Bridge) wrapHostHandler(pluginID string, caps CapabilitySet) jsonrpc.Handler {
	checked := CapabilityMiddleware(pluginID, caps, b.requiredCap, func(ctx context.Context, req jsonrpc.Request) (any, error) {
		if req.Method == "host/panel.push" {
			b.emit(PluginEvent{
				Kind:     EventPanel,
				PluginID: pluginID,
				Status:   contracts.SupervisorRunning,
				Payload:  req.Params,
				At:       b.now(),
			})
			return map[string]bool{"accepted": true}, nil
		}
		if req.Method == "host/ping" {
			return map[string]string{"status": "ok"}, nil
		}
		return b.hostHandler(ctx, req)
	})

	return func(ctx context.Context, req jsonrpc.Request) (any, error) {
		res, err := checked(ctx, req)
		if err != nil {
			var rpcErr *jsonrpc.Error
			if errors.As(err, &rpcErr) && rpcErr.Code == RPCCodeCapabilityDenied {
				b.emit(PluginEvent{
					Kind:     EventDenial,
					PluginID: pluginID,
					Status:   b.supervisor.Status(pluginID),
					Error:    rpcErr.Message,
					At:       b.now(),
				})
			}
		}
		return res, err
	}
}

func (b *Bridge) handleSubprocessExit(pluginID string, gen uint64, exitErr error) {
	b.mu.Lock()
	e, ok := b.entries[pluginID]
	if !ok || e.generation != gen {
		b.mu.Unlock()
		return
	}
	wasStopping := e.stopping
	e.proc = nil
	b.mu.Unlock()

	if wasStopping {
		return
	}
	status, _ := b.supervisor.RecordCrash(pluginID, b.now())
	errMsg := ""
	if exitErr != nil {
		errMsg = exitErr.Error()
	}
	b.emit(PluginEvent{
		Kind:     eventKindForCrash(status),
		PluginID: pluginID,
		Status:   status,
		Error:    errMsg,
		At:       b.now(),
	})
}

func eventKindForCrash(status contracts.SupervisorStatus) PluginEventKind {
	if status == contracts.SupervisorErrored {
		return EventErrored
	}
	return EventCrashed
}

func (b *Bridge) emit(ev PluginEvent) {
	if b.eventSink != nil {
		_ = b.eventSink.TryEmit(ev)
	}
}
