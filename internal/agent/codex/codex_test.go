package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// TestHelperCodexAppServer runs a scripted fake `codex app-server` subprocess
// when invoked with GO_WANT_CODEX_HELPER=1.
func TestHelperCodexAppServer(t *testing.T) {
	if os.Getenv("GO_WANT_CODEX_HELPER") != "1" {
		return
	}
	mode := os.Getenv("CODEX_HELPER_MODE")
	if mode == "missing-subcommand" {
		_, _ = fmt.Fprintln(os.Stderr, "error: unrecognized subcommand 'app-server'")
		os.Exit(2)
	}
	if mode == "early-exit" {
		_, _ = fmt.Fprintln(os.Stderr, "fatal: failed to bind config")
		os.Exit(42)
	}
	if mode == "spawn-child" {
		pidFile := os.Getenv("CODEX_HELPER_CHILD_PID_FILE")
		child := exec.Command("sleep", "60")
		if err := child.Start(); err != nil {
			os.Exit(3)
		}
		if pidFile != "" {
			_ = os.WriteFile(pidFile, []byte(strconv.Itoa(child.Process.Pid)), 0o600)
		}
	}

	br := bufio.NewReader(os.Stdin)
	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	for {
		line, err := br.ReadString('\n')
		if len(strings.TrimSpace(line)) > 0 {
			var req struct {
				ID     any             `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal([]byte(line), &req) == nil && req.Method != "" {
				switch req.Method {
				case "initialize":
					writeJSON(map[string]any{
						"id": req.ID,
						"result": map[string]any{
							"userAgent": "codex-helper/0.162.1",
							"protocol":  "jsonl-rpc",
						},
					})
				case "initialized":
					// Fire-and-forget notification.
				case "thread/start":
					writeJSON(map[string]any{
						"id": req.ID,
						"result": map[string]any{
							"thread": map[string]any{
								"id":            "thr-1",
								"model":         "gpt-5-codex",
								"modelProvider": "openai",
							},
						},
					})
				case "turn/start":
					writeJSON(map[string]any{
						"id": req.ID,
						"result": map[string]any{
							"turn": map[string]any{
								"id":     "turn-1",
								"status": "inProgress",
							},
						},
					})
					// Emit a burst of deltas + non-mergeable delta + completion.
					for _, d := range []string{"Hel", "lo, ", "world!"} {
						writeJSON(map[string]any{
							"method": AgentMessageDeltaMethod,
							"params": map[string]any{
								"threadId": "thr-1",
								"turnId":   "turn-1",
								"itemId":   "item-1",
								"delta":    d,
							},
						})
					}
					writeJSON(map[string]any{
						"method": "turn/completed",
						"params": map[string]any{
							"threadId": "thr-1",
							"turn":     map[string]any{"id": "turn-1", "status": "completed"},
						},
					})
				case "turn/interrupt":
					writeJSON(map[string]any{"id": req.ID, "result": map[string]any{"ok": true}})
				case "thread/unsubscribe":
					writeJSON(map[string]any{"id": req.ID, "result": map[string]any{"status": "notLoaded"}})
				case "echo/big":
					big := strings.Repeat("x", 4096)
					writeJSON(map[string]any{"id": req.ID, "result": map[string]any{"blob": big}})
				case "echo/ping":
					writeJSON(map[string]any{"id": req.ID, "result": map[string]any{"pong": true}})
				default:
					writeJSON(map[string]any{
						"id":    req.ID,
						"error": map[string]any{"code": JSONRPCMethodNotFound, "message": "method not found"},
					})
				}
			}
		}
		if err != nil {
			os.Exit(0)
		}
	}
}

func helperEnv(mode string, extra map[string]string) map[string]string {
	env := map[string]string{
		"GO_WANT_CODEX_HELPER": "1",
		"CODEX_HELPER_MODE":    mode,
	}
	for k, v := range extra {
		env[k] = v
	}
	return env
}

func TestSubprocessHandshakeDeltaMergeAndCapabilities(t *testing.T) {
	caps := NewCapabilityCache(time.Minute, 16)
	var mu sync.Mutex
	var deltas []string
	completedCh := make(chan struct{}, 1)

	client := NewClient(ClientOptions{
		Command:      os.Args[0],
		Args:         []string{"-test.run=TestHelperCodexAppServer"},
		ReadOnly:     true,
		Capabilities: caps,
		HostKey:      "local:test",
		ConnectionConfig: ConnectionConfig{
			MaxFrameBytes:    64 * 1024,
			RequestTimeout:   5 * time.Second,
			HandshakeTimeout: 5 * time.Second,
			MergeDeltas:      true,
			Handlers: ConnectionHandlers{
				OnNotification: func(method string, params json.RawMessage) {
					if method == AgentMessageDeltaMethod {
						var p deltaParams
						if json.Unmarshal(params, &p) == nil {
							mu.Lock()
							deltas = append(deltas, p.Delta)
							mu.Unlock()
						}
					}
					if method == "turn/completed" {
						select {
						case completedCh <- struct{}{}:
						default:
						}
					}
				},
			},
		},
	})

	ctx := context.Background()
	if err := client.Start(ctx, t.TempDir(), helperEnv("normal", nil)); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() { _ = client.Stop(ctx) }()

	if client.ID() != "codex" {
		t.Fatalf("ID = %q, want codex", client.ID())
	}
	entry, ok := caps.Get("local:test")
	if !ok || !entry.Supported {
		t.Fatalf("expected supported capability cache entry, got ok=%v entry=%+v", ok, entry)
	}

	thr, err := client.StartThread(ctx, map[string]any{"cwd": t.TempDir()})
	if err != nil {
		t.Fatalf("StartThread failed: %v", err)
	}
	if thr.ID != "thr-1" || thr.Model != "gpt-5-codex" {
		t.Fatalf("unexpected thread info: %+v", thr)
	}

	turn, err := client.StartTurn(ctx, thr.ID, "say hi", nil)
	if err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	if turn.ID != "turn-1" {
		t.Fatalf("unexpected turn info: %+v", turn)
	}

	select {
	case <-completedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for turn/completed")
	}

	mu.Lock()
	gotDeltas := append([]string(nil), deltas...)
	mu.Unlock()
	if len(gotDeltas) != 1 || gotDeltas[0] != "Hello, world!" {
		t.Fatalf("expected single merged delta %q, got %#v", "Hello, world!", gotDeltas)
	}

	if err := client.InterruptTurn(ctx, thr.ID, turn.ID); err != nil {
		t.Fatalf("InterruptTurn failed: %v", err)
	}
	if err := client.CloseThread(ctx, thr.ID, true); err != nil {
		t.Fatalf("CloseThread failed: %v", err)
	}
	// Unsupported method maps cleanly to ErrUnsupported.
	if err := client.Send(ctx, json.RawMessage(`{"id":99,"method":"nonexistent/method"}`)); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported, got %v", err)
	}
}

func TestHandshakeExitFailureAndMissingAppServer(t *testing.T) {
	caps := NewCapabilityCache(time.Minute, 16)
	client := NewClient(ClientOptions{
		Command:      os.Args[0],
		Args:         []string{"-test.run=TestHelperCodexAppServer"},
		Capabilities: caps,
		HostKey:      "local:missing",
		ConnectionConfig: ConnectionConfig{
			HandshakeTimeout: 3 * time.Second,
			RequestTimeout:   3 * time.Second,
		},
	})
	err := client.Start(context.Background(), t.TempDir(), helperEnv("missing-subcommand", nil))
	if !errors.Is(err, ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported, got %v", err)
	}
	if entry, ok := caps.Get("local:missing"); !ok || entry.Supported {
		t.Fatalf("expected negative capability cache entry, got ok=%v entry=%+v", ok, entry)
	}

	client2 := NewClient(ClientOptions{
		Command: os.Args[0],
		Args:    []string{"-test.run=TestHelperCodexAppServer"},
		ConnectionConfig: ConnectionConfig{
			HandshakeTimeout: 3 * time.Second,
			RequestTimeout:   3 * time.Second,
		},
	})
	err = client2.Start(context.Background(), t.TempDir(), helperEnv("early-exit", nil))
	var hsErr *HandshakeExitError
	if !errors.As(err, &hsErr) {
		t.Fatalf("expected *HandshakeExitError, got %T: %v", err, err)
	}
	if !hsErr.Exited || !hsErr.HasCode || hsErr.ExitCode != 42 {
		t.Fatalf("unexpected exit proof: %+v", hsErr)
	}
	if !strings.Contains(hsErr.StderrTail, "failed to bind config") {
		t.Fatalf("expected stderr diagnostic in HandshakeExitError, got %q", hsErr.StderrTail)
	}
}

func TestProcessTreeKillOnClose(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	client := NewClient(ClientOptions{
		Command: os.Args[0],
		Args:    []string{"-test.run=TestHelperCodexAppServer"},
		ConnectionConfig: ConnectionConfig{
			HandshakeTimeout: 5 * time.Second,
			RequestTimeout:   5 * time.Second,
		},
	})
	ctx := context.Background()
	if err := client.Start(ctx, t.TempDir(), helperEnv("spawn-child", map[string]string{
		"CODEX_HELPER_CHILD_PID_FILE": pidFile,
	})); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Wait for helper to write its grandchild sleep PID.
	var childPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(pidFile); err == nil {
			if p, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil && p > 0 {
				childPID = p
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if childPID == 0 {
		_ = client.Stop(ctx)
		t.Fatal("helper did not spawn child process in time")
	}

	if err := client.Stop(ctx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	// Verify grandchild process in the killed process group is gone (or a zombie awaiting init reap).
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(childPID, 0); err != nil {
			return
		}
		if stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", childPID)); err == nil {
			// Format: pid (comm) state ...
			if idx := strings.LastIndex(string(stat), ") "); idx > 0 && idx+2 < len(stat) && stat[idx+2] == 'Z' {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	stat, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", childPID))
	t.Fatalf("child pid %d survived process-tree kill (stat=%q)", childPID, string(stat))
}

func TestOversizedFrames(t *testing.T) {
	// 1. Oversized response fails only its request; subsequent RPCs succeed.
	t.Run("oversized response isolates single request", func(t *testing.T) {
		cToS_R, cToS_W := io.Pipe()
		sToC_R, sToC_W := io.Pipe()
		defer func() {
			_ = cToS_R.Close()
			_ = sToC_W.Close()
		}()

		conn := NewStreamConnection(cToS_W, sToC_R, ConnectionConfig{
			MaxFrameBytes:  256,
			RequestTimeout: 2 * time.Second,
		})
		defer func() { _ = conn.Close() }()

		go func() {
			br := bufio.NewReader(cToS_R)
			for {
				line, err := br.ReadString('\n')
				if err != nil {
					return
				}
				var req struct {
					ID     int64  `json:"id"`
					Method string `json:"method"`
				}
				if json.Unmarshal([]byte(line), &req) != nil {
					continue
				}
				if req.Method == "big" {
					_, _ = fmt.Fprintf(sToC_W, `{"id":%d,"result":{"data":"%s"}}`+"\n", req.ID, strings.Repeat("A", 1024))
				} else {
					_, _ = fmt.Fprintf(sToC_W, `{"id":%d,"result":{"ok":true}}`+"\n", req.ID)
				}
			}
		}()

		_, err := conn.Request(context.Background(), "big", nil)
		if !errors.Is(err, ErrFrameTooLarge) || !errors.Is(err, contracts.ErrMessageTooLarge) {
			t.Fatalf("expected ErrFrameTooLarge / ErrMessageTooLarge, got %v", err)
		}
		var fse *FrameSizeError
		if !errors.As(err, &fse) || fse.Method != "big" || fse.ObservedBytes <= 256 {
			t.Fatalf("unexpected FrameSizeError: %+v", fse)
		}

		res, err := conn.Request(context.Background(), "ping", nil)
		if err != nil || !strings.Contains(string(res), "true") {
			t.Fatalf("expected connection to remain healthy, got res=%s err=%v", res, err)
		}
	})

	// 2. Oversized server-request responds with -32001.
	t.Run("oversized server-request replies -32001", func(t *testing.T) {
		cToS_R, cToS_W := io.Pipe()
		sToC_R, sToC_W := io.Pipe()
		defer func() {
			_ = cToS_R.Close()
			_ = sToC_W.Close()
		}()

		conn := NewStreamConnection(cToS_W, sToC_R, ConnectionConfig{
			MaxFrameBytes:  256,
			RequestTimeout: 2 * time.Second,
		})
		defer func() { _ = conn.Close() }()

		replyCh := make(chan string, 1)
		go func() {
			br := bufio.NewReader(cToS_R)
			line, _ := br.ReadString('\n')
			replyCh <- line
		}()

		_, _ = fmt.Fprintf(sToC_W, `{"id":7,"method":"execCommand","params":{"cmd":"%s"}}`+"\n", strings.Repeat("Z", 1024))
		select {
		case reply := <-replyCh:
			if !strings.Contains(reply, "-32001") || !strings.Contains(reply, `"id":7`) {
				t.Fatalf("unexpected oversized server-request reply: %s", reply)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for -32001 reply")
		}
	})

	// 3. Oversized notification terminates transport fail-closed.
	t.Run("oversized notification fails transport", func(t *testing.T) {
		_, cToS_W := io.Pipe()
		sToC_R, sToC_W := io.Pipe()
		closedCh := make(chan error, 1)
		conn := NewStreamConnection(cToS_W, sToC_R, ConnectionConfig{
			MaxFrameBytes:  256,
			RequestTimeout: 2 * time.Second,
			Handlers: ConnectionHandlers{
				OnClose: func(err error) { closedCh <- err },
			},
		})
		defer func() { _ = conn.Close() }()

		_, _ = fmt.Fprintf(sToC_W, `{"method":"item/agentMessage/delta","params":{"delta":"%s"}}`+"\n", strings.Repeat("B", 1024))
		select {
		case err := <-closedCh:
			if !errors.Is(err, ErrFrameTooLarge) {
				t.Fatalf("expected ErrFrameTooLarge on close, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for transport failure")
		}
	})
}

func TestAgentMessageDeltaMergerBoundsAndExtraFields(t *testing.T) {
	m := NewAgentMessageDeltaMerger()
	push := func(thread, turn, item, delta string) (bool, string) {
		raw, _ := json.Marshal(map[string]any{
			"threadId": thread, "turnId": turn, "itemId": item, "delta": delta,
		})
		merged, _, fp, flushed := m.Push(AgentMessageDeltaMethod, raw)
		if !merged {
			t.Fatal("expected merge")
		}
		if flushed {
			var p deltaParams
			_ = json.Unmarshal(fp, &p)
			return true, p.Delta
		}
		return false, ""
	}

	// Extra field refuses merge.
	extra := json.RawMessage(`{"threadId":"t","turnId":"u","itemId":"i","delta":"x","extra":1}`)
	if merged, _, _, _ := m.Push(AgentMessageDeltaMethod, extra); merged {
		t.Fatal("expected delta with extra field to bypass merger")
	}

	// Bounded by MaxMergedDeltaRecords (256).
	flushedCount := 0
	for i := 0; i < MaxMergedDeltaRecords+1; i++ {
		if flushed, _ := push("t1", "turn1", "item1", "a"); flushed {
			flushedCount++
		}
	}
	if flushedCount != 1 {
		t.Fatalf("expected 1 flush after %d records, got %d", MaxMergedDeltaRecords+1, flushedCount)
	}
	if _, fp, ok := m.Flush(); !ok || !strings.Contains(string(fp), `"delta":"a"`) {
		t.Fatalf("unexpected trailing flush: ok=%v payload=%s", ok, fp)
	}

	// Bounded by MaxMergedDeltaChars (64 KiB).
	big := strings.Repeat("q", MaxMergedDeltaChars)
	push("t1", "turn1", "item2", big)
	flushed, got := push("t1", "turn1", "item2", "tail")
	if !flushed || len(got) != MaxMergedDeltaChars {
		t.Fatalf("expected char-limit flush of %d bytes, got flushed=%v len=%d", MaxMergedDeltaChars, flushed, len(got))
	}
}

func TestRelayAckFloorAndContinuation(t *testing.T) {
	floor := NewRelayAckFloor()
	start := `{"method":"item/started","params":{"threadId":"t1","turnId":"u1","item":{"type":"agentMessage","id":"m1","status":"inProgress"}}}`
	floor.Observe(10, start)
	if f, ok := floor.Floor(0, false, 0); !ok || f != 10 {
		t.Fatalf("expected floor 10, got %d ok=%v", f, ok)
	}

	// Release cuts the open item and names its spooled key on every ack.
	floor.Released(10)
	if !floor.NamesEveryAck() {
		t.Fatal("expected NamesEveryAck=true after cut")
	}
	keys := floor.CutKeys(0, false)
	if len(keys) != 1 || keys[0] != `["t1","m1"]` {
		t.Fatalf("unexpected cut keys: %v", keys)
	}

	// Completion marks the cut item ending; once through >= endSeq it uncuts.
	end := `{"method":"item/completed","params":{"threadId":"t1","item":{"type":"agentMessage","id":"m1","status":"completed"}}}`
	floor.Observe(15, end)
	if _, ok := floor.Floor(14, true, 0); ok {
		t.Fatal("cut item should not hold floor")
	}
	if !floor.NamesEveryAck() {
		t.Fatal("expected cut item still named until through >= 15")
	}
	_, _ = floor.Floor(15, true, 0)
	if got := floor.CutKeys(0, false); len(got) != 0 {
		t.Fatalf("expected empty cut keys after through >= endSeq, got %v", got)
	}

	// Continuation helpers.
	ref, ok := ClassifyRelayItem(start)
	if !ok || !ref.Start || ref.InPlace {
		t.Fatalf("unexpected ClassifyRelayItem: %+v ok=%v", ref, ok)
	}
	cutMarker := MakeRelayCutMarker(start)
	if !strings.Contains(cutMarker, RelayItemCutMethod) {
		t.Fatalf("unexpected cut marker: %s", cutMarker)
	}
	rekeyed := RekeyRelayTextItem(start, "relay:r1:10")
	if !strings.Contains(rekeyed, `"id":"relay:r1:10:m1"`) {
		t.Fatalf("unexpected rekeyed item: %s", rekeyed)
	}
	if got := ContinuedItemID("relay:r1:10:m1"); got != "m1" {
		t.Fatalf("ContinuedItemID = %q, want m1", got)
	}
	finished := FinishRelayTextItem(end, "relay:r1:10")
	if len(finished) != 3 || !strings.Contains(finished[1], RelayContinuationRetiredMethod) {
		t.Fatalf("unexpected FinishRelayTextItem output: %#v", finished)
	}
	if g, ok := SettlesRelayTurnGroup(`{"method":"turn/completed","params":{"threadId":"t1"}}`); !ok || g != `["t1"]` {
		t.Fatalf("unexpected SettlesRelayTurnGroup: %q ok=%v", g, ok)
	}
}

func TestTOMLConfigRoundTripPreservesCommentsAndLocking(t *testing.T) {
	home := t.TempDir()
	initial := strings.Join([]string{
		"# user header comment",
		`model = "gpt-4o"`,
		`custom_key = "keep-me"`,
		"",
		"# keep this feature flag",
		"[features]",
		"experimental = true",
		"",
		"[notes]",
		`text = """`,
		"[fake.table]",
		`"""`,
		"",
	}, "\n")
	if err := os.WriteFile(ConfigPath(home), []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}

	lock := NewHomeProcessLock()
	model := "gpt-5-codex"
	effort := "high"
	policy := "on-request"
	enabled := true
	cfg, err := UpdateConfigFile(context.Background(), lock, home, ConfigPatch{
		Model:                &model,
		ModelReasoningEffort: &effort,
		ApprovalPolicy:       &policy,
		MCPServers: map[string]MCPServerConfig{
			"orca": {Command: "orca-mcp", Args: []string{"--stdio"}, Enabled: &enabled},
		},
		Profiles: map[string]ProfileConfig{
			"fast": {Model: "gpt-5-mini", SandboxMode: "workspace-write"},
		},
	})
	if err != nil {
		t.Fatalf("UpdateConfigFile failed: %v", err)
	}
	if cfg.Model != "gpt-5-codex" || cfg.ModelReasoningEffort != "high" || !cfg.Features["experimental"] {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}
	raw, _ := os.ReadFile(ConfigPath(home))
	text := string(raw)
	for _, want := range []string{"# user header comment", `custom_key = "keep-me"`, "# keep this feature flag", "[fake.table]", "[mcp_servers.orca]", "[profiles.fast]"} {
		if !strings.Contains(text, want) {
			t.Fatalf("expected updated config.toml to preserve %q; got:\n%s", want, text)
		}
	}

	// Malformed TOML must fail closed without touching the file.
	badHome := t.TempDir()
	badContent := "model = [unterminated\n"
	if err := os.WriteFile(ConfigPath(badHome), []byte(badContent), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := UpdateConfigFile(context.Background(), lock, badHome, ConfigPatch{Model: &model}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
	after, _ := os.ReadFile(ConfigPath(badHome))
	if string(after) != badContent {
		t.Fatalf("malformed config.toml was modified: %q", string(after))
	}

	// Verify HomeProcessLock serializes concurrent callers and survives errors.
	var active atomic.Int32
	var maxActive atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		i := i
		go func() {
			defer wg.Done()
			_ = lock.WithLock(context.Background(), home, func() error {
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(10 * time.Millisecond)
				active.Add(-1)
				if i == 2 {
					return errors.New("boom")
				}
				return nil
			})
		}()
	}
	wg.Wait()
	if maxActive.Load() != 1 {
		t.Fatalf("expected strict mutual exclusion under HomeProcessLock, maxActive=%d", maxActive.Load())
	}
}

func TestTrustGrantsFailClosed(t *testing.T) {
	home := t.TempDir()
	realProject := t.TempDir()
	linkParent := t.TempDir()
	linkProject := filepath.Join(linkParent, "proj-link")
	if err := os.Symlink(realProject, linkProject); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}

	initial := "# top comment\nmodel = \"gpt-5-codex\"\n"
	if err := os.WriteFile(ConfigPath(home), []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}

	store := NewTrustStore(NewHomeProcessLock())
	// Relative path refused.
	if _, err := store.GrantProjectTrust(context.Background(), home, "relative/path", TrustTrusted); !errors.Is(err, ErrUnverifiedPath) {
		t.Fatalf("expected ErrUnverifiedPath for relative path, got %v", err)
	}
	// Nonexistent path refused.
	if _, err := store.GrantProjectTrust(context.Background(), home, filepath.Join(home, "missing"), TrustTrusted); !errors.Is(err, ErrUnverifiedPath) {
		t.Fatalf("expected ErrUnverifiedPath for missing path, got %v", err)
	}
	// Invalid trust level refused.
	if _, err := store.GrantProjectTrust(context.Background(), home, realProject, TrustLevel("yolo")); !errors.Is(err, ErrTrustRefused) {
		t.Fatalf("expected ErrTrustRefused, got %v", err)
	}

	// Symlink resolves to canonical path.
	canonical, err := store.GrantProjectTrust(context.Background(), home, linkProject, TrustTrusted)
	if err != nil {
		t.Fatalf("GrantProjectTrust failed: %v", err)
	}
	if canonical != filepath.Clean(realProject) {
		obs := ObservePath(realProject)
		if canonical != obs.Resolved {
			t.Fatalf("canonical = %q, want %q", canonical, obs.Resolved)
		}
	}

	lvl, ok, err := store.GetProjectTrust(home, linkProject)
	if err != nil || !ok || lvl != TrustTrusted {
		t.Fatalf("expected trusted, got lvl=%q ok=%v err=%v", lvl, ok, err)
	}

	// Remove deletes only the project block, preserving header comment & model.
	if err := store.RemoveProjectTrust(context.Background(), home, realProject); err != nil {
		t.Fatalf("RemoveProjectTrust failed: %v", err)
	}
	raw, _ := os.ReadFile(ConfigPath(home))
	if HasProjectTrustContent(string(raw), canonical) {
		t.Fatalf("expected project trust removed, got:\n%s", raw)
	}
	if !strings.Contains(string(raw), "# top comment") || !strings.Contains(string(raw), `model = "gpt-5-codex"`) {
		t.Fatalf("expected unrelated config preserved, got:\n%s", raw)
	}

	// Hook trust hash determinism + timeout normalization.
	h1 := ComputeHookTrustedHash(HookTrustEntry{
		SourcePath: "/home/u/.codex/hooks.json", EventLabel: "interrupt",
		Command: "/bin/echo ok", TimeoutSec: 99,
	})
	h2 := ComputeHookTrustedHash(HookTrustEntry{
		SourcePath: "/home/u/.codex/hooks.json", EventLabel: "interrupt",
		Command: "/bin/echo ok", TimeoutSec: 3,
	})
	if h1 != h2 || !strings.HasPrefix(h1, "sha256:") {
		t.Fatalf("expected normalized interrupt timeout hashes to match: %s vs %s", h1, h2)
	}
}

func TestHistoryIndexMarkerForkAndCopy(t *testing.T) {
	home := t.TempDir()
	sessDir := filepath.Join(home, "sessions")
	archDir := filepath.Join(home, "archived_sessions")
	_ = os.MkdirAll(sessDir, 0o700)
	_ = os.MkdirAll(archDir, 0o700)

	rollout := strings.Join([]string{
		`{"type":"session_meta","payload":{"id":"s1","cli_version":"0.162.1","history_mode":"paginated","cwd":"/repo","source":"vscode"}}`,
		`{"type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}`,
		`{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage"}}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}`,
		`{"type":"event_msg","payload":{"type":"task_started","turn_id":"t2"}}`,
		`{"type":"event_msg","payload":{"type":"thread_rolled_back","num_turns":1}}`,
		`{"type":"event_msg","payload":{"type":"task_started","turn_id":"t3"}}`,
		`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"t3"}}`,
	}, "\n") + "\n"
	activePath := filepath.Join(sessDir, "rollout-s1.jsonl")
	archPath := filepath.Join(archDir, "rollout-s2.jsonl")
	if err := os.WriteFile(activePath, []byte(rollout), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(archPath, []byte(`{"type":"session_meta","payload":{"id":"s2"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	usage, err := ComputeDiskUsage(home)
	if err != nil {
		t.Fatalf("ComputeDiskUsage failed: %v", err)
	}
	if usage.SessionCount != 1 || usage.ArchivedCount != 1 || usage.TotalBytes != usage.SessionsBytes+usage.ArchivedBytes {
		t.Fatalf("unexpected usage: %+v", usage)
	}
	if usage.Entries[1].TurnCount != 2 {
		t.Fatalf("expected 2 turns after rollback, got %d (%+v)", usage.Entries[1].TurnCount, usage.Entries)
	}

	// Fork history sees t1 & t3, not rolled-back t2.
	fh, err := ParseForkHistory(activePath, "t3")
	if err != nil || fh.Index != 1 || !fh.Selected.Terminal {
		t.Fatalf("unexpected fork history: %+v err=%v", fh, err)
	}
	if _, err := ParseForkHistory(activePath, "t2"); !errors.Is(err, ErrForkVerificationFailed) {
		t.Fatalf("expected rolled-back turn t2 to fail closed, got %v", err)
	}

	// Atomic session marker publication & cancellation.
	markerPath := filepath.Join(home, "markers", "s1.json")
	if ok, err := PublishSessionMarker(markerPath, `{"ok":false}`, func() bool { return false }); err != nil || ok {
		t.Fatalf("expected cancelled marker publish, got ok=%v err=%v", ok, err)
	}
	if _, err := os.Stat(markerPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("marker should not exist after canCommit=false")
	}
	if ok, err := PublishSessionMarker(markerPath, `{"ok":true}`, func() bool { return true }); err != nil || !ok {
		t.Fatalf("expected committed marker publish, got ok=%v err=%v", ok, err)
	}

	// ForkModelOverrides.
	ov := ForkModelOverrides("", map[string]any{"model": "gpt-5-codex", "modelProvider": "openai"})
	if ov["model"] != "gpt-5-codex" || ov["modelProvider"] != "openai" {
		t.Fatalf("unexpected ForkModelOverrides: %+v", ov)
	}

	// CopyConversation over mock stream.
	cToS_R, cToS_W := io.Pipe()
	sToC_R, sToC_W := io.Pipe()
	conn := NewStreamConnection(cToS_W, sToC_R, DefaultConnectionConfig())
	client := NewClient(ClientOptions{})
	client.Attach(conn)
	defer func() { _ = client.Stop(context.Background()) }()

	go func() {
		br := bufio.NewReader(cToS_R)
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				return
			}
			var req struct {
				ID     int64          `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			if json.Unmarshal([]byte(line), &req) != nil {
				continue
			}
			reply := func(res any) {
				b, _ := json.Marshal(map[string]any{"id": req.ID, "result": res})
				_, _ = sToC_W.Write(append(b, '\n'))
			}
			switch req.Method {
			case "thread/read":
				reply(map[string]any{"thread": map[string]any{"id": "src", "model": "gpt-5-codex", "modelProvider": "openai"}})
			case "thread/turns/list":
				tid := req.Params["threadId"]
				if tid == "src" || tid == "fork-1" {
					reply(map[string]any{"data": []map[string]any{
						{"id": "t1", "status": "completed"},
						{"id": "t2", "status": "inProgress"},
					}})
				}
			case "thread/fork":
				reply(map[string]any{"thread": map[string]any{"id": "fork-1", "historyMode": "paginated"}})
			}
		}
	}()

	// Refuses active unsettled turn.
	if _, err := CopyConversation(context.Background(), client, ConversationCopyRequest{
		SourceThreadID: "src", TurnID: "t2", Settled: false,
	}); !errors.Is(err, ErrForkVerificationFailed) {
		t.Fatalf("expected active turn refusal, got %v", err)
	}

	copied, err := CopyConversation(context.Background(), client, ConversationCopyRequest{
		SourceThreadID: "src", TurnID: "t1", Cwd: "/repo",
	})
	if err != nil || copied.SessionID != "fork-1" || len(copied.TurnIDs) != 1 || copied.TurnIDs[0] != "t1" {
		t.Fatalf("unexpected CopyConversation result: %+v err=%v", copied, err)
	}
}

func TestApprovalRouterDelegatesToApprovalBookFailClosed(t *testing.T) {
	ctx := context.Background()

	// 1. Allow path settles exactly once with accept/approved.
	t.Run("allow path", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		var router *ApprovalRouter
		router = NewApprovalRouter(book, "w1", 7, 2*time.Second, func(_ context.Context, p ApprovalDecisionPrompt) error {
			go func() {
				_, _ = router.SettleAnswer(p.HoldID, p.Incarnation, approvals.VerdictAllow)
			}()
			return nil
		})
		out := router.HandleServerRequest(ctx, ServerRequest{ID: 1, Method: MethodExecCommandApproval, Params: json.RawMessage(`{"cmd":"ls"}`)})
		if out.Verdict != approvals.VerdictAllow || !out.Approved || out.Err != nil {
			t.Fatalf("expected allow, got %+v", out)
		}
		payload := out.ResponsePayload(MethodExecCommandApproval)
		if payload["decision"] != "approved" || payload["approved"] != true {
			t.Fatalf("unexpected execCommand payload: %+v", payload)
		}
	})

	// 2. personOnly refuses automated allow and fails closed to deny.
	t.Run("personOnly fails closed", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		var router *ApprovalRouter
		router = NewApprovalRouter(book, "w2", 1, 2*time.Second, func(_ context.Context, p ApprovalDecisionPrompt) error {
			go func() {
				if _, err := router.SettleAnswer(p.HoldID, p.Incarnation, approvals.VerdictAllow); !errors.Is(err, approvals.ErrPersonOnlyRequired) {
					t.Errorf("expected ErrPersonOnlyRequired, got %v", err)
				}
				_ = book.HookGone(p.HoldID)
			}()
			return nil
		})
		out := router.HandleServerRequest(ctx, ServerRequest{
			ID: 2, Method: MethodCommandReqApproval, Params: json.RawMessage(`{"personOnly":true}`),
		})
		if out.Verdict != approvals.VerdictDeny || out.Approved {
			t.Fatalf("expected deny on personOnly, got %+v", out)
		}
	})

	// 3. Stale process incarnation rejects allow and fails closed.
	t.Run("stale incarnation fails closed", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		var router *ApprovalRouter
		router = NewApprovalRouter(book, "w3", 3, 2*time.Second, func(_ context.Context, p ApprovalDecisionPrompt) error {
			go func() {
				router.AdvanceIncarnation()
				if _, err := router.SettleAnswer(p.HoldID, p.Incarnation, approvals.VerdictAllow); !IsStaleApprovalError(err) {
					t.Errorf("expected ErrBindingStale, got %v", err)
				}
				_ = book.HookGone(p.HoldID)
			}()
			return nil
		})
		out := router.HandleServerRequest(ctx, ServerRequest{ID: 3, Method: MethodApplyPatchApproval})
		if out.Verdict != approvals.VerdictDeny || out.Approved {
			t.Fatalf("expected deny on stale incarnation, got %+v", out)
		}
	})

	// 4. Budget timeout and disconnect fail closed with replyCount == 1.
	t.Run("timeout and disconnect fail closed", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		router := NewApprovalRouter(book, "w4", 1, 40*time.Millisecond, func(_ context.Context, _ ApprovalDecisionPrompt) error {
			return nil // Never answers.
		})
		out := router.HandleServerRequest(ctx, ServerRequest{ID: 4, Method: MethodNetworkPermission})
		if out.Verdict != approvals.VerdictDeny || out.Approved {
			t.Fatalf("expected deny on timeout, got %+v", out)
		}
		h, ok := book.Get(out.HoldID)
		if !ok || h.ReplyCount() != 1 || h.Status().Kind != approvals.HoldTimedOut {
			t.Fatalf("expected single timedOut settlement, got ok=%v count=%d status=%+v", ok, h.ReplyCount(), h.Status())
		}

		// Disconnect while waiting.
		dctx, cancel := context.WithCancel(context.Background())
		router2 := NewApprovalRouter(book, "w5", 1, 5*time.Second, func(_ context.Context, _ ApprovalDecisionPrompt) error {
			go func() {
				time.Sleep(15 * time.Millisecond)
				cancel()
			}()
			return nil
		})
		out2 := router2.HandleServerRequest(dctx, ServerRequest{ID: 5, Method: MethodFilePermission})
		if out2.Verdict != approvals.VerdictDeny || out2.Approved {
			t.Fatalf("expected deny on cancel, got %+v", out2)
		}
	})

	// 5. No prompter fails closed immediately.
	t.Run("nil prompter fails closed", func(t *testing.T) {
		router := NewApprovalRouter(nil, "w6", 1, time.Second, nil)
		out := router.HandleServerRequest(ctx, ServerRequest{ID: 6, Method: MethodPermissionRequest})
		if out.Verdict != approvals.VerdictDeny || out.Approved || out.Err == nil {
			t.Fatalf("expected immediate deny with nil prompter, got %+v", out)
		}
	})
}

func TestSharedServerPoolAndReadOnlyArgs(t *testing.T) {
	args := BuildReadOnlyAppServerArgs()
	if strings.Join(args, " ") != "-c approval_policy=on-request app-server" {
		t.Fatalf("unexpected read-only args: %v", args)
	}
	probe := BuildShortLivedProbeAppServerArgs()
	if !strings.Contains(strings.Join(probe, " "), "features.plugins=false") {
		t.Fatalf("unexpected probe args: %v", probe)
	}

	pool := NewSharedServerPool()
	makeConn := func() (*Connection, error) {
		_, w := io.Pipe()
		r, _ := io.Pipe()
		return NewStreamConnection(w, r, DefaultConnectionConfig()), nil
	}
	c1, reused1, err := pool.Acquire("k1", makeConn)
	if err != nil || reused1 {
		t.Fatalf("first Acquire: reused=%v err=%v", reused1, err)
	}
	c2, reused2, err := pool.Acquire("k1", makeConn)
	if err != nil || !reused2 || c1 != c2 {
		t.Fatalf("second Acquire: reused=%v same=%v err=%v", reused2, c1 == c2, err)
	}
	pool.RetireAuth("k1")
	if c1.Closed() {
		t.Fatal("retired shared server should stay open while refs > 0")
	}
	pool.Release("k1", c1)
	pool.Release("k1", c2)
	if !c1.Closed() {
		t.Fatal("retired shared server should close once all refs release")
	}
}

func TestStructuredThreadFactReaders(t *testing.T) {
	p := map[string]any{
		"thread": map[string]any{"id": "thr-42"},
		"turn":   map[string]any{"id": "trn-9", "status": "completed", "durationMs": float64(1234), "error": map[string]any{"message": "boom"}},
		"error": map[string]any{
			"message":           "rate limit",
			"additionalDetails": "retry soon",
			"codexErrorInfo":    map[string]any{"http": map[string]any{"httpStatusCode": float64(429)}},
		},
		"willRetry": true,
		"status":    map[string]any{"type": "active", "activeFlags": []any{"waitingOnApproval"}},
	}
	if ReadThreadID(p) != "thr-42" || ReadTurnID(p) != "trn-9" || ReadTurnStatus(p) != "completed" {
		t.Fatal("unexpected id/status extraction")
	}
	if dur, ok := ReadTurnDurationMs(p); !ok || dur != 1234 {
		t.Fatalf("unexpected duration: %v %v", dur, ok)
	}
	if ReadTurnErrorMessage(p) != "boom" || !ReadErrorWillRetry(p) || ReadErrorMessage(p) != "rate limit" || ReadErrorAdditionalDetails(p) != "retry soon" {
		t.Fatal("unexpected error extraction")
	}
	info, ok := ReadErrorInfo(p)
	if !ok || info.Error != "http" || !info.HasStatus || info.HTTPStatus != 429 {
		t.Fatalf("unexpected error info: %+v ok=%v", info, ok)
	}
	if !ThreadIsActive(p) || !ThreadWaitsOnUser(p) || ThreadStoppedRunning(p) {
		t.Fatal("unexpected active/waiting/stopped flags")
	}
}
