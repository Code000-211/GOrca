package plugins

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/runtime/jsonrpc"
	"github.com/Code000-211/GORCA/internal/ext/supervision"
)

func TestHelperProcess(t *testing.T) {
	mode := os.Getenv("GO_WANT_PLUGIN_HELPER")
	if mode == "" {
		return
	}
	defer os.Exit(0)

	var rwc io.ReadWriteCloser
	if os.Getenv("GO_PLUGIN_TRANSPORT") == jsonrpc.TransportUnix {
		conn, err := net.Dial("unix", os.Getenv(jsonrpc.EnvSocketPath))
		if err != nil {
			fmt.Fprintf(os.Stderr, "dial unix: %v\n", err)
			os.Exit(2)
		}
		rwc = conn
	} else {
		rwc = jsonrpc.NewStdioReadWriteCloser(os.Stdin, os.Stdout, nil)
	}

	if mode == "crash-immediately" {
		os.Exit(42)
	}

	var peer *jsonrpc.Peer
	peer = jsonrpc.NewPeer(rwc, jsonrpc.PeerOptions{
		Handler: func(ctx context.Context, req jsonrpc.Request) (any, error) {
			switch req.Method {
			case "plugin/command":
				var p struct {
					CommandID string `json:"commandId"`
					Args      any    `json:"args"`
				}
				_ = json.Unmarshal(req.Params, &p)
				return map[string]any{"handled": p.CommandID, "args": p.Args}, nil
			case "plugin/callHost":
				var p struct {
					Method string `json:"method"`
				}
				_ = json.Unmarshal(req.Params, &p)
				var out any
				if err := peer.Call(ctx, p.Method, map[string]any{"from": "plugin"}, &out); err != nil {
					return nil, err
				}
				return out, nil
			case "plugin/hang":
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(10 * time.Second):
					return "never", nil
				}
			case "plugin/crash":
				go func() {
					time.Sleep(10 * time.Millisecond)
					os.Exit(99)
				}()
				return map[string]bool{"crashing": true}, nil
			default:
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: req.Method}
			}
		},
	})
	<-peer.Done()
}

type eventCollector struct {
	mu     sync.Mutex
	events []PluginEvent
	ch     chan PluginEvent
}

func newEventCollector() *eventCollector {
	return &eventCollector{ch: make(chan PluginEvent, 64)}
}

func (c *eventCollector) TryEmit(ev PluginEvent) bool {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
	select {
	case c.ch <- ev:
		return true
	default:
		return false
	}
}

func (c *eventCollector) waitFor(t *testing.T, kind PluginEventKind, timeout time.Duration) PluginEvent {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case ev := <-c.ch:
			if ev.Kind == kind {
				return ev
			}
		case <-deadline:
			t.Fatalf("timed out waiting for event %s", kind)
		}
	}
}

func helperResolver(mode string) func(PluginManifest, string) (string, []string, []string, error) {
	return func(m PluginManifest, rootDir string) (string, []string, []string, error) {
		transport := m.Transport
		if transport == "" {
			transport = jsonrpc.TransportStdio
		}
		return os.Args[0], []string{"-test.run=TestHelperProcess"}, []string{
			"GO_WANT_PLUGIN_HELPER=" + mode,
			"GO_PLUGIN_TRANSPORT=" + transport,
		}, nil
	}
}

func TestPluginBridgeRoundTrip(t *testing.T) {
	for _, transport := range []string{jsonrpc.TransportStdio, jsonrpc.TransportUnix} {
		t.Run(transport, func(t *testing.T) {
			events := newEventCollector()
			bridge := NewBridge(BridgeConfig{
				EventSink:      events,
				ResolveCommand: helperResolver("normal"),
				ShutdownGrace:  time.Second,
			})
			defer bridge.Close(context.Background())

			dir := t.TempDir()
			manifest := PluginManifest{
				ID:           "demo.plugin",
				Name:         "Demo Plugin",
				Version:      "1.0.0",
				Entrypoint:   "bin/plugin",
				Transport:    transport,
				Capabilities: []string{"panels.push"},
				Panels:       []PanelContribution{{ID: "main", Title: "Main"}},
			}
			if err := bridge.Register(manifest, dir); err != nil {
				t.Fatalf("Register: %v", err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := bridge.Start(ctx, "demo.plugin"); err != nil {
				t.Fatalf("Start: %v", err)
			}
			if got := bridge.Status("demo.plugin"); got != contracts.SupervisorRunning {
				t.Fatalf("expected running, got %s", got)
			}

			var cmdOut map[string]any
			if err := bridge.DispatchCommand(ctx, "demo.plugin", "say.hi", map[string]string{"name": "orca"}, &cmdOut); err != nil {
				t.Fatalf("DispatchCommand: %v", err)
			}
			if cmdOut["handled"] != "say.hi" {
				t.Fatalf("unexpected command result: %+v", cmdOut)
			}

			// Authorized panel push event emitted to EventSink.
			var pushOut map[string]any
			if err := bridge.Call(ctx, "demo.plugin", "plugin/callHost", map[string]string{"method": "host/panel.push"}, &pushOut); err != nil {
				t.Fatalf("authorized panel.push failed: %v", err)
			}
			events.waitFor(t, EventPanel, 2*time.Second)

			if err := bridge.Stop(ctx, "demo.plugin"); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if got := bridge.Status("demo.plugin"); got != contracts.SupervisorStopped {
				t.Fatalf("expected stopped, got %s", got)
			}
		})
	}
}

func TestCapabilityDenied(t *testing.T) {
	events := newEventCollector()
	bridge := NewBridge(BridgeConfig{
		EventSink:      events,
		ResolveCommand: helperResolver("normal"),
		HostHandler: func(ctx context.Context, req jsonrpc.Request) (any, error) {
			return map[string]string{"secret": "should-never-leak"}, nil
		},
	})
	defer bridge.Close(context.Background())

	manifest := PluginManifest{
		ID:           "unpriv.plugin",
		Name:         "Unprivileged",
		Version:      "0.1.0",
		Entrypoint:   "bin/plugin",
		Capabilities: []string{"panels.push"}, // intentionally lacks fs.write & unknown
	}
	if err := bridge.Register(manifest, t.TempDir()); err != nil {
		t.Fatalf("Register: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := bridge.Start(ctx, "unpriv.plugin"); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Unauthorized known host method -> RPCCodeCapabilityDenied + ErrCapabilityDenied.
	err := bridge.Call(ctx, "unpriv.plugin", "plugin/callHost", map[string]string{"method": "host/fs.write"}, nil)
	if err == nil || !strings.Contains(err.Error(), ErrCapabilityDenied.Error()) {
		t.Fatalf("expected ErrCapabilityDenied for host/fs.write, got %v", err)
	}
	events.waitFor(t, EventDenial, 2*time.Second)

	// Unknown host method -> fail-closed denial.
	err = bridge.Call(ctx, "unpriv.plugin", "plugin/callHost", map[string]string{"method": "host/evil.exec"}, nil)
	if err == nil || !strings.Contains(err.Error(), ErrCapabilityDenied.Error()) {
		t.Fatalf("expected ErrCapabilityDenied for unknown host method, got %v", err)
	}

	// Authorized host/ping (requires empty cap) succeeds.
	var ping map[string]string
	if err := bridge.Call(ctx, "unpriv.plugin", "plugin/callHost", map[string]string{"method": "host/ping"}, &ping); err != nil {
		t.Fatalf("host/ping failed: %v", err)
	}
	if ping["status"] != "ok" {
		t.Fatalf("unexpected ping response: %+v", ping)
	}
}

func TestPluginBridgeHungTimeoutIsolation(t *testing.T) {
	sup := supervision.NewSupervisor(3)
	pool := supervision.NewWorkerSlotPool(2)
	bridge := NewBridge(BridgeConfig{
		Supervisor:     sup,
		SlotPool:       pool,
		ResolveCommand: helperResolver("normal"),
	})
	defer bridge.Close(context.Background())

	dir := t.TempDir()
	for _, id := range []string{"hung.plugin", "healthy.plugin"} {
		if err := bridge.Register(PluginManifest{
			ID: id, Name: id, Version: "1.0.0", Entrypoint: "bin/plugin",
		}, dir); err != nil {
			t.Fatalf("Register(%s): %v", id, err)
		}
		if err := bridge.Start(context.Background(), id); err != nil {
			t.Fatalf("Start(%s): %v", id, err)
		}
	}

	hungCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := bridge.Call(hungCtx, "hung.plugin", "plugin/hang", nil, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	// Healthy plugin remains responsive and no slot is leaked.
	var out map[string]any
	if err := bridge.DispatchCommand(context.Background(), "healthy.plugin", "ok", nil, &out); err != nil {
		t.Fatalf("healthy plugin blocked after hung timeout: %v", err)
	}
	if stats := pool.Stats(); stats.ActiveSlots != 0 {
		t.Fatalf("expected 0 leaked slots, got %+v", stats)
	}
}

func TestPluginBridgeCrashSupervision(t *testing.T) {
	sup := supervision.NewSupervisor(3)
	events := newEventCollector()
	bridge := NewBridge(BridgeConfig{
		Supervisor:     sup,
		EventSink:      events,
		ResolveCommand: helperResolver("normal"),
	})
	defer bridge.Close(context.Background())

	manifest := PluginManifest{
		ID:         "flaky.plugin",
		Name:       "Flaky Plugin",
		Version:    "1.0.0",
		Entrypoint: "bin/plugin",
	}
	if err := bridge.Register(manifest, t.TempDir()); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx := context.Background()
	// Crash 1: running -> restarting (backoff)
	if err := bridge.Start(ctx, "flaky.plugin"); err != nil {
		t.Fatalf("Start #1: %v", err)
	}
	if err := bridge.Call(ctx, "flaky.plugin", "plugin/crash", nil, nil); err != nil {
		t.Fatalf("crash #1: %v", err)
	}
	ev1 := events.waitFor(t, EventCrashed, 3*time.Second)
	if ev1.Status != contracts.SupervisorBackoff {
		t.Fatalf("crash #1 expected backoff, got %s", ev1.Status)
	}

	// Crash 2: Restart -> running -> crash -> restarting (backoff)
	if err := bridge.Restart(ctx, "flaky.plugin"); err != nil {
		t.Fatalf("Restart #2: %v", err)
	}
	if err := bridge.Call(ctx, "flaky.plugin", "plugin/crash", nil, nil); err != nil {
		t.Fatalf("crash #2: %v", err)
	}
	ev2 := events.waitFor(t, EventCrashed, 3*time.Second)
	if ev2.Status != contracts.SupervisorBackoff {
		t.Fatalf("crash #2 expected backoff, got %s", ev2.Status)
	}

	// Crash 3: Restart -> running -> crash -> terminal errored
	if err := bridge.Restart(ctx, "flaky.plugin"); err != nil {
		t.Fatalf("Restart #3: %v", err)
	}
	if err := bridge.Call(ctx, "flaky.plugin", "plugin/crash", nil, nil); err != nil {
		t.Fatalf("crash #3: %v", err)
	}
	ev3 := events.waitFor(t, EventErrored, 3*time.Second)
	if ev3.Status != contracts.SupervisorErrored {
		t.Fatalf("crash #3 expected errored, got %s", ev3.Status)
	}
	if got := bridge.Status("flaky.plugin"); got != contracts.SupervisorErrored {
		t.Fatalf("expected supervisor errored, got %s", got)
	}

	// Starting while errored MUST fail closed with ErrSupervisorErrored.
	if err := bridge.Start(ctx, "flaky.plugin"); !errors.Is(err, contracts.ErrSupervisorErrored) {
		t.Fatalf("expected ErrSupervisorErrored on Start, got %v", err)
	}

	// Explicit ManualReset allows recovery.
	if err := bridge.ManualReset("flaky.plugin"); err != nil {
		t.Fatalf("ManualReset: %v", err)
	}
	events.waitFor(t, EventReset, time.Second)
	if err := bridge.Start(ctx, "flaky.plugin"); err != nil {
		t.Fatalf("Start after reset: %v", err)
	}
	if got := bridge.Status("flaky.plugin"); got != contracts.SupervisorRunning {
		t.Fatalf("expected running after reset, got %s", got)
	}
}

func TestPluginManifestValidationAndImages(t *testing.T) {
	badManifest := `{"id":"../evil","name":"Bad","version":"1.0.0","entrypoint":"bin/x"}`
	if _, err := ParseManifest([]byte(badManifest)); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for bad id, got %v", err)
	}
	badEntry := `{"id":"good.id","name":"Bad","version":"1.0.0","entrypoint":"../escape"}`
	if _, err := ParseManifest([]byte(badEntry)); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for traversal entrypoint, got %v", err)
	}
	badCap := `{"id":"good.id","name":"Bad","version":"1.0.0","entrypoint":"run.sh","capabilities":["godmode"]}`
	if _, err := ParseManifest([]byte(badCap)); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for unknown capability, got %v", err)
	}

	// Image URL parsing & artifact confinement.
	sha := strings.Repeat("a", 64)
	shaURL, err := SHAImageURL(sha)
	if err != nil {
		t.Fatalf("SHAImageURL: %v", err)
	}
	ref, err := ParseImageURL(shaURL)
	if err != nil || ref.Kind != ImageRefSHA || ref.SHA256 != sha {
		t.Fatalf("unexpected sha ref: %+v err=%v", ref, err)
	}

	hash := strings.Repeat("b", 32)
	instURL, err := InstalledImageURL("my.plugin", hash, "icon")
	if err != nil {
		t.Fatalf("InstalledImageURL: %v", err)
	}
	root := t.TempDir()
	outside := t.TempDir()
	secretFile := filepath.Join(outside, "secret.png")
	if err := os.WriteFile(secretFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	assetsDir := filepath.Join(root, "assets")
	if err := os.MkdirAll(assetsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	iconFile := filepath.Join(assetsDir, "icon.png")
	if err := os.WriteFile(iconFile, []byte("png"), 0o600); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(assetsDir, "escape.png")
	if err := os.Symlink(secretFile, escapeLink); err != nil {
		t.Fatal(err)
	}

	bridge := NewBridge(BridgeConfig{})
	if err := bridge.Register(PluginManifest{
		ID:          "my.plugin",
		Name:        "My Plugin",
		Version:     "1.0.0",
		Entrypoint:  "bin/plugin",
		ContentHash: hash,
		Images:      map[string]string{"icon": "assets/icon.png", "cover": "assets/escape.png"},
	}, root); err != nil {
		t.Fatalf("Register: %v", err)
	}

	resolved, err := bridge.ResolveImage(instURL)
	if err != nil {
		t.Fatalf("ResolveImage(icon): %v", err)
	}
	if !strings.HasSuffix(resolved, filepath.Join("assets", "icon.png")) {
		t.Fatalf("unexpected resolved icon path: %s", resolved)
	}
	coverURL, _ := InstalledImageURL("my.plugin", hash, "cover")
	if _, err := bridge.ResolveImage(coverURL); err == nil {
		t.Fatalf("expected symlink escape to be rejected")
	}
}

func TestPluginCatalogCache(t *testing.T) {
	calls := 0
	now := time.Now()
	cache := NewCatalogCache(time.Minute, func(ctx context.Context) ([]CatalogEntry, error) {
		calls++
		return []CatalogEntry{{ID: "p1", Name: "Plugin 1", Version: "1.0.0"}}, nil
	})
	cache.now = func() time.Time { return now }

	if _, err := cache.Get(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 fetch within TTL, got %d", calls)
	}
	now = now.Add(2 * time.Minute)
	if _, err := cache.Get(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("expected refetch after TTL, got %d", calls)
	}
	cache.SetActive("p1", true)
	if !cache.IsActive("p1") {
		t.Fatal("expected p1 active")
	}
	cache.SetActive("p1", false)
	if cache.IsActive("p1") {
		t.Fatal("expected p1 inactive")
	}
}
