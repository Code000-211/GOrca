package claude

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// --- Helpers: in-memory stdio pipe process ---

type mockProc struct {
	stdinR  *io.PipeReader
	stdinW  *io.PipeWriter
	stdoutR *io.PipeReader
	stdoutW *io.PipeWriter
	stderrR *io.PipeReader
	stderrW *io.PipeWriter

	exitCh   chan error
	exitOnce sync.Once
	killed   atomic.Bool
}

func newMockProc() *mockProc {
	sr, sw := io.Pipe()
	or, ow := io.Pipe()
	er, ew := io.Pipe()
	return &mockProc{
		stdinR:  sr,
		stdinW:  sw,
		stdoutR: or,
		stdoutW: ow,
		stderrR: er,
		stderrW: ew,
		exitCh:  make(chan error, 1),
	}
}

func (m *mockProc) finish(err error) {
	m.exitOnce.Do(func() {
		_ = m.stdoutW.Close()
		_ = m.stderrW.Close()
		m.exitCh <- err
		close(m.exitCh)
	})
}

func (m *mockProc) emit(v any) {
	b, _ := json.Marshal(v)
	b = append(b, '\n')
	_, _ = m.stdoutW.Write(b)
}

func (m *mockProc) starter() ProcessStarter {
	return func(ctx context.Context, exe string, args []string, cwd string, env []string, cfg LaunchConfig, h StreamHandlers) (*StreamConnection, error) {
		return NewStreamConnection(StreamConfig{
			Stdin:           m.stdinW,
			Stdout:          m.stdoutR,
			Stderr:          m.stderrR,
			PID:             4242,
			MaxFrameBytes:   cfg.MaxFrameBytes,
			StderrRingBytes: cfg.StderrRingBytes,
			StrictJSON:      cfg.StrictJSON,
			DrainTimeout:    500 * time.Millisecond,
			Handlers:        h,
			Wait: func() error {
				err, ok := <-m.exitCh
				if !ok {
					return nil
				}
				return err
			},
			KillGroup: func() error {
				m.killed.Store(true)
				m.finish(errors.New("killed"))
				return nil
			},
		})
	}
}

// --- 1. Launch, Env, Resume Args, Read-Only Policy & Capabilities ---

func TestBuildArgsAndReadOnlyModes(t *testing.T) {
	args, err := BuildArgs(LaunchConfig{
		Model:                  "claude-opus-4-6",
		PermissionMode:         "acceptEdits",
		ResumeSessionID:        "sess-123",
		ForkSession:            true,
		SessionID:              "sess-456",
		IncludePartialMessages: true,
		ReplayUserMessages:     true,
		Settings:               `{"hooks":{}}`,
		AdditionalDirs:         []string{"/tmp/extra"},
		ExtraArgs:              []string{"--add-dir", "/tmp/other", "--debug", "hooks", "--print"}, // --print owned & ignored
	})
	if err != nil {
		t.Fatalf("BuildArgs failed: %v", err)
	}
	wantPrefix := []string{"--print", "--output-format", "stream-json", "--input-format", "stream-json", "--verbose"}
	if !slices.Equal(args[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("prefix = %v, want %v", args[:len(wantPrefix)], wantPrefix)
	}
	for _, tok := range []string{"--model", "claude-opus-4-6", "--resume", "sess-123", "--fork-session", "--session-id", "sess-456", "--settings", "--add-dir", "/tmp/extra", "/tmp/other", "--debug", "hooks"} {
		if !slices.Contains(args, tok) {
			t.Errorf("missing expected arg %q in %v", tok, args)
		}
	}

	// Mutual exclusion: ResumeSessionID + ContinueSession.
	if _, err := BuildArgs(LaunchConfig{ResumeSessionID: "a", ContinueSession: true}); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for resume+continue, got %v", err)
	}

	// Missing --add-dir value fails closed.
	if _, err := BuildArgs(LaunchConfig{ExtraArgs: []string{"--add-dir"}}); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for missing --add-dir value, got %v", err)
	}

	// Duplicate scalar extra arg fails closed.
	if _, err := BuildArgs(LaunchConfig{ExtraArgs: []string{"--debug", "a", "--debug", "b"}}); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for duplicate --debug, got %v", err)
	}

	// Read-only reply-only disables tools, MCP, hooks, and session persistence.
	roArgs, err := BuildArgs(LaunchConfig{ReadOnlyMode: ReadOnlyReplyOnly})
	if err != nil {
		t.Fatalf("BuildArgs reply-only failed: %v", err)
	}
	for _, tok := range []string{"--no-session-persistence", "--strict-mcp-config", "--tools", `{"disableAllHooks":true}`} {
		if !slices.Contains(roArgs, tok) {
			t.Errorf("reply-only missing %q in %v", tok, roArgs)
		}
	}
}

func TestBuildEnvScrubsInheritedConfigDir(t *testing.T) {
	inherited := []string{
		"PATH=/usr/bin",
		"CLAUDE_CONFIG_DIR=/ambient/leak",
		"ANTHROPIC_API_KEY=old-key",
	}
	env := BuildEnv(inherited, LaunchConfig{
		EnvToDelete: []string{"ANTHROPIC_API_KEY"},
		Env:         map[string]string{"CUSTOM": "1"},
	}, map[string]string{"EXTRA": "2"})

	envMap := make(map[string]string)
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		envMap[k] = v
	}
	if _, exists := envMap["CLAUDE_CONFIG_DIR"]; exists {
		t.Fatalf("inherited CLAUDE_CONFIG_DIR leaked: %v", envMap)
	}
	if _, exists := envMap["ANTHROPIC_API_KEY"]; exists {
		t.Fatalf("EnvToDelete failed to strip ANTHROPIC_API_KEY")
	}
	if envMap["CUSTOM"] != "1" || envMap["EXTRA"] != "2" || envMap["PATH"] != "/usr/bin" {
		t.Fatalf("unexpected env map: %v", envMap)
	}

	// Explicit ConfigDir pin succeeds.
	pinned := BuildEnv(inherited, LaunchConfig{ConfigDir: "/pinned/profile"}, nil)
	if !slices.Contains(pinned, "CLAUDE_CONFIG_DIR=/pinned/profile") {
		t.Fatalf("expected pinned CLAUDE_CONFIG_DIR, got %v", pinned)
	}
}

func TestParseResumeArgs(t *testing.T) {
	if r := ParseResumeArgs([]string{"--Continue", "hello"}); r == nil || !r.Targetless || r.Fork {
		t.Fatalf("unexpected --continue result: %+v", r)
	}
	if r := ParseResumeArgs([]string{"-R", "abc-123"}); r == nil || r.SessionID != "abc-123" || r.Targetless {
		t.Fatalf("unexpected -r result: %+v", r)
	}
	// Fork ignores --resume and only honors --session-id.
	if r := ParseResumeArgs([]string{"--fork-session", "--resume", "orig"}); r != nil {
		t.Fatalf("expected nil for fork without --session-id, got %+v", r)
	}
	if r := ParseResumeArgs([]string{"--fork-session", "--resume", "orig", "--session-id", "out-1"}); r == nil || !r.Fork || r.SessionID != "out-1" {
		t.Fatalf("unexpected fork result: %+v", r)
	}
}

func TestLookAroundToolDecision(t *testing.T) {
	if d := LookAroundToolDecision(ReadOnlyLookAround, "Read", nil); !d.Allow {
		t.Fatalf("expected Read allowed, got %+v", d)
	}
	if d := LookAroundToolDecision(ReadOnlyLookAround, "Write", nil); d.Allow {
		t.Fatalf("expected Write denied")
	}
	if d := LookAroundToolDecision(ReadOnlyLookAround, "Bash", map[string]any{"command": "git status"}); !d.Allow {
		t.Fatalf("expected git status allowed, got %+v", d)
	}
	if d := LookAroundToolDecision(ReadOnlyLookAround, "Bash", map[string]any{"command": "git status; rm -rf /"}); d.Allow {
		t.Fatalf("expected chained command denied")
	}
	if d := LookAroundToolDecision(ReadOnlyLookAround, "Bash", map[string]any{"command": "git branch -D foo"}); d.Allow {
		t.Fatalf("expected destructive git branch denied")
	}
	if d := LookAroundToolDecision(ReadOnlyLookAround, "Bash", map[string]any{"command": "gh pr view 42 --web"}); d.Allow {
		t.Fatalf("expected gh --web denied")
	}
	if d := LookAroundToolDecision(ReadOnlyReplyOnly, "Read", nil); d.Allow {
		t.Fatalf("expected reply-only to deny Read")
	}
	if !strings.Contains(ReadOnlyAskRefusal(ReadOnlyLookAround), "no one can give") {
		t.Fatalf("unexpected ask refusal text")
	}
}

func TestCLIVersionAndCapabilities(t *testing.T) {
	if got := ParseCLIVersionOutput("npx v10.9.0\n2.1.280 (Claude Code)\n"); got != "2.1.280" {
		t.Fatalf("got %q, want 2.1.280", got)
	}
	if got := ParseCLIVersionOutput("10.9.0"); got != "" {
		t.Fatalf("expected empty for non-Claude banner, got %q", got)
	}
	if !KnowsHookEvent("2.1.280", "PostToolBatch") {
		t.Fatalf("expected 2.1.280 to know PostToolBatch")
	}
	if KnowsHookEvent("2.0.0", "TeammateIdle") {
		t.Fatalf("expected 2.0.0 not to know TeammateIdle")
	}
	if !RunsAsyncPromptHook("2.1.280") || RunsAsyncPromptHook("2.1.279") {
		t.Fatalf("async prompt hook floor mismatch")
	}
	if !ChecksContextWithoutQueueing("2.1.304") || !NextJoinsCompactedRequest("2.1.339") {
		t.Fatalf("capability floors mismatch")
	}
}

// --- 2. Bidirectional stream-json Connection & Driver ---

func TestDriverMultiTurnStreaming(t *testing.T) {
	proc := newMockProc()
	var (
		mu       sync.Mutex
		rows     []TimelineRow
		gotStdin []string
		exitSeen atomic.Bool
	)
	drv := NewDriver(DriverOptions{
		Launch:  LaunchConfig{Model: "claude-sonnet-4-5"},
		Starter: proc.starter(),
		Now:     func() int64 { return 1000 },
		OnRow: func(r TimelineRow) {
			mu.Lock()
			rows = append(rows, r)
			mu.Unlock()
		},
		OnExit: func(err error, expected bool) {
			exitSeen.Store(true)
		},
	})
	if drv.ID() != "claude" {
		t.Fatalf("ID = %q, want claude", drv.ID())
	}
	ctx := context.Background()
	if err := drv.Start(ctx, "/tmp/wt", map[string]string{"FOO": "bar"}); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Capture outgoing stdin lines concurrently.
	stdinDone := make(chan struct{})
	go func() {
		defer close(stdinDone)
		buf := make([]byte, 4096)
		var rem []byte
		for {
			n, err := proc.stdinR.Read(buf)
			if n > 0 {
				rem = append(rem, buf[:n]...)
				for {
					idx := bytes.IndexByte(rem, '\n')
					if idx < 0 {
						break
					}
					mu.Lock()
					gotStdin = append(gotStdin, string(rem[:idx]))
					mu.Unlock()
					rem = rem[idx+1:]
				}
			}
			if err != nil {
				return
			}
		}
	}()

	// Emit init + turn 1 + tool_use + tool_result + result.
	proc.emit(map[string]any{
		"type":           "system",
		"subtype":        "init",
		"session_id":     "sess-1",
		"model":          "claude-sonnet-4-5[1m]",
		"cwd":            "/repo",
		"slash_commands": []any{"help", "anthropic-skills:review"},
		"skills":         []any{"anthropic-skills:review"},
	})
	if err := drv.Send(ctx, json.RawMessage(`{"type": "user", "message": {"role": "user", "content": "hi"}}`)); err != nil {
		t.Fatalf("Send turn 1 failed: %v", err)
	}
	proc.emit(map[string]any{
		"type":       "user",
		"uuid":       "u1",
		"session_id": "sess-1",
		"message":    map[string]any{"role": "user", "content": "hi"},
	})
	proc.emit(map[string]any{
		"type":       "assistant",
		"uuid":       "a1",
		"session_id": "sess-1",
		"message": map[string]any{
			"id":    "msg_1",
			"model": "claude-sonnet-4-5",
			"usage": map[string]any{"input_tokens": 100, "output_tokens": 20},
			"content": []any{
				map[string]any{"type": "text", "text": "Checking files"},
				map[string]any{"type": "tool_use", "id": "tu_1", "name": "Read", "input": map[string]any{"path": "a.go"}},
			},
		},
	})
	proc.emit(map[string]any{
		"type":       "user",
		"uuid":       "u2",
		"session_id": "sess-1",
		"message": map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "tool_result", "tool_use_id": "tu_1", "content": "package main"},
			},
		},
	})
	proc.emit(map[string]any{
		"type":        "result",
		"subtype":     "success",
		"session_id":  "sess-1",
		"result":      "done",
		"duration_ms": 150,
		"modelUsage": map[string]any{
			"claude-sonnet-4-5[1m]": map[string]any{"contextWindow": 1000000},
			"claude-haiku-4-5":      map[string]any{"contextWindow": 200000},
		},
	})

	// Multi-turn: send turn 2.
	if err := drv.Send(ctx, json.RawMessage(`{"type":"user","message":{"role":"user","content":"next"}}`)); err != nil {
		t.Fatalf("Send turn 2 failed: %v", err)
	}

	// Allow reader goroutine to process frames.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(rows)
		mu.Unlock()
		if n >= 6 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	proc.finish(nil)
	if err := drv.Stop(ctx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	<-stdinDone

	if !exitSeen.Load() {
		t.Fatalf("expected OnExit callback")
	}
	proj := drv.Projector()
	if proj.SessionID() != "sess-1" {
		t.Fatalf("sessionID = %q, want sess-1", proj.SessionID())
	}
	if proj.LastContextWindow() != 1_000_000 {
		t.Fatalf("context window = %d, want 1000000", proj.LastContextWindow())
	}
	if proj.LastUsage() == nil || proj.LastUsage().Total() != 120 {
		t.Fatalf("unexpected usage: %+v", proj.LastUsage())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotStdin) != 2 {
		t.Fatalf("got %d stdin lines, want 2: %v", len(gotStdin), gotStdin)
	}
	if strings.Contains(gotStdin[0], ": ") {
		t.Fatalf("expected compact JSON on stdin, got %q", gotStdin[0])
	}
	// Sending after Stop must fail closed with ErrAgentEnded.
	if err := drv.Send(ctx, json.RawMessage(`{"type":"user"}`)); !errors.Is(err, ErrAgentEnded) {
		t.Fatalf("expected ErrAgentEnded after Stop, got %v", err)
	}
}

func TestStreamLargeFrameMalformedAndStderrRing(t *testing.T) {
	proc := newMockProc()
	var malformedCount atomic.Int32
	var gotLargeLen atomic.Int64
	var faultErr atomic.Value

	conn, err := NewStreamConnection(StreamConfig{
		Stdin:         proc.stdinW,
		Stdout:        proc.stdoutR,
		Stderr:        proc.stderrR,
		MaxFrameBytes: 256 * 1024,
		Handlers: StreamHandlers{
			OnEvent: func(ev RawEvent) {
				if ev.Type == "assistant" {
					gotLargeLen.Store(int64(len(ev.RawLine)))
				}
			},
			OnMalformedLine: func(line []byte, err error) {
				malformedCount.Add(1)
			},
			OnFault: func(err error) {
				faultErr.Store(err)
			},
		},
		Wait: func() error { return <-proc.exitCh },
	})
	if err != nil {
		t.Fatalf("NewStreamConnection failed: %v", err)
	}

	// Write > 64 KiB single NDJSON line.
	bigText := strings.Repeat("x", 100*1024)
	proc.emit(map[string]any{"type": "assistant", "text": bigText})
	// Malformed line should trigger OnMalformedLine without killing reader.
	_, _ = proc.stdoutW.Write([]byte("{not valid json\n"))
	// Stderr ring capture.
	_, _ = proc.stderrW.Write([]byte("fatal boom diagnostic"))

	// Trigger abrupt exit.
	time.Sleep(30 * time.Millisecond)
	proc.finish(errors.New("exit status 1"))
	<-conn.Exited()

	if gotLargeLen.Load() < 100*1024 {
		t.Fatalf("large frame not delivered: len=%d", gotLargeLen.Load())
	}
	if malformedCount.Load() != 1 {
		t.Fatalf("malformedCount = %d, want 1", malformedCount.Load())
	}
	if !strings.Contains(conn.StderrTail(), "fatal boom diagnostic") {
		t.Fatalf("stderr tail missing diagnostic: %q", conn.StderrTail())
	}
	if !conn.Faulted() {
		t.Fatalf("expected connection Faulted() on abrupt exit")
	}
	if err, _ := faultErr.Load().(error); err == nil || !strings.Contains(err.Error(), "fatal boom diagnostic") {
		t.Fatalf("expected fault error to include stderr diagnostic, got %v", err)
	}

	// Oversized frame fails closed with ErrMessageTooBig.
	proc2 := newMockProc()
	var tooBig atomic.Bool
	c2, _ := NewStreamConnection(StreamConfig{
		Stdin:         proc2.stdinW,
		Stdout:        proc2.stdoutR,
		MaxFrameBytes: 64,
		Handlers: StreamHandlers{
			OnFault: func(err error) {
				if errors.Is(err, contracts.ErrMessageTooBig) {
					tooBig.Store(true)
				}
			},
		},
	})
	_, _ = proc2.stdoutW.Write([]byte(strings.Repeat("a", 128) + "\n"))
	time.Sleep(30 * time.Millisecond)
	if !tooBig.Load() {
		t.Fatalf("expected ErrMessageTooBig on oversized frame")
	}
	proc2.finish(nil)
	_ = c2.Close(context.Background())

	// WithAgentEndedContext sets ErrAgentEnded cause when ended() holds.
	parent, cancelParent := context.WithCancel(context.Background())
	ended := true
	actx, cancelA := WithAgentEndedContext(parent, func() bool { return ended })
	defer cancelA()
	cancelParent()
	<-actx.Done()
	if !errors.Is(context.Cause(actx), ErrAgentEnded) {
		t.Fatalf("expected ErrAgentEnded cause, got %v", context.Cause(actx))
	}
}

func TestStreamPauseResumeAndStderrRingWrap(t *testing.T) {
	ring := NewStderrRing(8)
	_, _ = ring.Write([]byte("12345"))
	_, _ = ring.Write([]byte("67890"))
	if got := ring.String(); got != "34567890" {
		t.Fatalf("ring tail = %q, want 34567890", got)
	}

	proc := newMockProc()
	var count atomic.Int32
	conn, _ := NewStreamConnection(StreamConfig{
		Stdin:  proc.stdinW,
		Stdout: proc.stdoutR,
		Handlers: StreamHandlers{
			OnEvent: func(ev RawEvent) { count.Add(1) },
		},
	})
	conn.PauseReading()
	emitDone := make(chan struct{})
	go func() {
		defer close(emitDone)
		proc.emit(map[string]any{"type": "system", "subtype": "ping"})
	}()
	time.Sleep(30 * time.Millisecond)
	if count.Load() != 0 {
		t.Fatalf("expected 0 events while paused, got %d", count.Load())
	}
	conn.ResumeReading()
	<-emitDone
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && count.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if count.Load() != 1 {
		t.Fatalf("expected 1 event after resume, got %d", count.Load())
	}
	proc.finish(nil)
	_ = conn.Close(context.Background())
}

// --- 3. Subagents, Aliases, Forked Commands & Provisional Row Corrections ---

func TestSubagentAliasProvisionalCorrectionAndGrandchildLinkage(t *testing.T) {
	proj := NewProjector(func() int64 { return 500 })

	// 1. Top-level spawn call records tool_use_id tu_spawn.
	proj.ProcessEvent(RawEvent{
		Type: "assistant",
		Raw: map[string]any{
			"type": "assistant",
			"message": map[string]any{
				"id": "m1",
				"content": []any{
					map[string]any{"type": "tool_use", "id": "tu_spawn", "name": "Task"},
				},
			},
		},
	})

	// 2. Child emits output BEFORE task_started arrives -> provisional stamp using tu_spawn!
	childRows := proj.ProcessEvent(RawEvent{
		Type:            "assistant",
		ParentToolUseID: "tu_spawn",
		Raw: map[string]any{
			"type":               "assistant",
			"parent_tool_use_id": "tu_spawn",
			"message": map[string]any{
				"id": "cm1",
				"content": []any{
					map[string]any{"type": "text", "text": "early child output"},
					map[string]any{"type": "tool_use", "id": "tu_child_call", "name": "Task"},
				},
			},
		},
	})
	if len(childRows) != 2 || childRows[0].Linkage.AgentID != "tu_spawn" {
		t.Fatalf("expected provisional tu_spawn linkage, got %+v", childRows)
	}

	// 3. task_started arrives binding tu_spawn -> agent_canon_1 -> provisional rows corrected in-place!
	proj.ProcessEvent(RawEvent{
		Type:    "system",
		Subtype: "task_started",
		Raw: map[string]any{
			"type":        "system",
			"subtype":     "task_started",
			"task_id":     "agent_canon_1",
			"tool_use_id": "tu_spawn",
			"task_type":   "local_agent",
			"description": "Investigate tests",
		},
	})
	if got := proj.CanonicalSubagentID("tu_spawn"); got != "agent_canon_1" {
		t.Fatalf("canonical(tu_spawn) = %q, want agent_canon_1", got)
	}
	rewrites := proj.Rewrites()
	if len(rewrites) != 2 {
		t.Fatalf("expected 2 provisional row rewrites, got %d: %+v", len(rewrites), rewrites)
	}
	for _, rw := range rewrites {
		if rw.Linkage.AgentID != "agent_canon_1" || rw.Linkage.ProviderParentRef != "tu_spawn" {
			t.Fatalf("unexpected rewritten linkage: %+v", rw.Linkage)
		}
	}

	// 4. Grandchild under tu_child_call resolves parent agent_canon_1.
	gcRows := proj.ProcessEvent(RawEvent{
		Type:            "assistant",
		ParentToolUseID: "tu_child_call",
		Raw: map[string]any{
			"type":               "assistant",
			"parent_tool_use_id": "tu_child_call",
			"message": map[string]any{
				"id":      "gcm1",
				"content": []any{map[string]any{"type": "text", "text": "grandchild"}},
			},
		},
	})
	if gcRows[0].Linkage.ParentAgentID != "agent_canon_1" {
		t.Fatalf("expected grandchild parentAgentId=agent_canon_1, got %+v", gcRows[0].Linkage)
	}
}

func TestForkedCommandSubagentAndCycleProtection(t *testing.T) {
	si := NewSubagentIdentities(SubagentIdentitiesDeps{})
	// Forked slash command flagged ambient:true must NOT be excluded.
	msg := map[string]any{
		"type":            "system",
		"subtype":         "task_started",
		"task_id":         "task_fork_1",
		"task_type":       "local_agent",
		"is_backgrounded": false,
		"spawn_depth":     1,
		"ambient":         true,
		"description":     "/review PR 10",
	}
	if !IsForkedCommandTask(msg) {
		t.Fatalf("expected IsForkedCommandTask = true")
	}
	si.ObserveFrame(msg)
	if si.IDs.IsExcluded("task_fork_1") {
		t.Fatalf("forked command subagent must not be excluded")
	}
	// Alias forked-command-<name> ref via agent_id.
	si.ObserveFrame(map[string]any{
		"type":               "assistant",
		"parent_tool_use_id": "forked-command-review",
		"agent_id":           "task_fork_1",
	})
	if got := si.IDs.Canonical("forked-command-review"); got != "task_fork_1" {
		t.Fatalf("canonical(forked-command-review) = %q, want task_fork_1", got)
	}

	// Self-parent cycles omitted cleanly.
	origins := NewToolOriginRegistry(nil)
	origins.RecordChildOwned("loop_a", "loop_b")
	origins.RecordChildOwned("loop_b", "loop_a")
	ids := NewSubagentIDs(nil)
	ids.Alias("loop_a", "loop_a")
	lnk := &SubagentLinkage{ids: ids, childOwnerRefOf: origins.ChildOwnerRef}
	v := lnk.SettledLinkageFor("loop_a")
	if v.ParentAgentID == v.AgentID {
		t.Fatalf("self-parent link should be omitted: %+v", v)
	}
}

func TestProvisionalCorrectionsBackpressureAndPerRefCap(t *testing.T) {
	ids := NewSubagentIDs(nil)
	origins := NewToolOriginRegistry(nil)
	origins.RecordTopLevel("tu_bp", "t1")
	lnk := &SubagentLinkage{ids: ids, isForwardedTool: origins.Has}

	allowWrite := false
	writes := 0
	pc := NewProvisionalRowCorrections(lnk, func(itemKey string, payload any, l ProducerLinkage, scope string) bool {
		if !allowWrite {
			return false
		}
		writes++
		return true
	}, nil)

	pc.Stamp("k1", "tu_bp", "s1", "body")
	ids.Alias("tu_bp", "canon_bp")
	if n := pc.Retry(); n != 0 || pc.Pending() != 1 {
		t.Fatalf("backpressured correction must stay pending: wrote=%d pending=%d", n, pc.Pending())
	}
	allowWrite = true
	if n := pc.Retry(); n != 1 || pc.Pending() != 0 || writes != 1 {
		t.Fatalf("expected correction settled on retry: n=%d pending=%d writes=%d", n, pc.Pending(), writes)
	}

	// Exceeding MaxCorrectionsPerRef gives up atomically on that producer.
	origins.RecordTopLevel("tu_flood", "t1")
	for i := 0; i <= MaxCorrectionsPerRef; i++ {
		pc.Stamp(fmt.Sprintf("flood-%d", i), "tu_flood", "s1", "x")
	}
	if pc.Pending() != 0 {
		t.Fatalf("expected atomic give-up for flooded ref, got pending=%d", pc.Pending())
	}
}

func TestJournaledSubagentIgnoresSelfStamp(t *testing.T) {
	snap := NewJournaledSubagentSnapshot()
	// Provisional self-stamp must not create alias.
	snap.RecordLinkage(ProducerLinkage{AgentID: "tu_1", ProviderParentRef: "tu_1", ProducerKind: "agent", Attempt: 1})
	if snap.Canonical("tu_1") != "" {
		t.Fatalf("provisional self-stamp should not alias")
	}
	// Settled alias establishes canonical mapping and attempt.
	snap.RecordLinkage(ProducerLinkage{AgentID: "ag_1", ProviderParentRef: "tu_1", ProducerKind: "agent", Attempt: 2})
	if snap.Canonical("tu_1") != "ag_1" || snap.Attempt("ag_1") != 2 || snap.LaunchOf("ag_1") != "tu_1" {
		t.Fatalf("unexpected journaled snapshot facts")
	}
}

// --- 4. Background Tasks & Overflow Terminal Rows ---

func TestBackgroundTaskRosterMergeAndSettlement(t *testing.T) {
	ts := int64(1000)
	tr := NewBackgroundTaskTracker(func() time.Time { return time.UnixMilli(ts) })

	// Start a foreground command and a background workflow.
	tr.Observe(map[string]any{"type": "system", "subtype": "task_started", "task_id": "fg_1", "task_type": "local_bash", "description": "go test"}, false)
	tr.Observe(map[string]any{"type": "system", "subtype": "task_started", "task_id": "bg_1", "task_type": "local_workflow", "is_backgrounded": true, "description": "deploy"}, false)

	// Aggregate roster omits fg_1 (authoritative only for background), must keep fg_1 alive!
	tr.Observe(map[string]any{
		"type":    "system",
		"subtype": "background_tasks_changed",
		"tasks":   []any{map[string]any{"task_id": "bg_1", "task_type": "local_workflow", "status": "running"}},
	}, false)
	st := tr.State()
	if st == nil || len(st.Tasks) != 2 {
		t.Fatalf("expected fg_1 + bg_1 retained, got %+v", st)
	}
	if tr.GoalBackgroundWork() != GoalWorkLive {
		t.Fatalf("expected GoalWorkLive, got %s", tr.GoalBackgroundWork())
	}

	// Progress updates token count on background task.
	tr.Observe(map[string]any{"type": "system", "subtype": "task_progress", "task_id": "bg_1", "usage": map[string]any{"total_tokens": 500}}, false)
	// Roster removes bg_1, then trailing task_notification settles it -> identity preserved!
	tr.Observe(map[string]any{"type": "system", "subtype": "background_tasks_changed", "tasks": []any{}}, false)
	tr.Observe(map[string]any{"type": "system", "subtype": "task_notification", "task_id": "bg_1", "status": "completed", "usage": map[string]any{"total_tokens": 750}}, false)

	// Foreground work still alive keeps settled context visible.
	st = tr.State()
	if st == nil || len(st.SettledTasks) != 1 || st.SettledTasks[0].ID != "bg_1" || st.SettledTasks[0].TotalTokens != 750 {
		t.Fatalf("expected settled bg_1 retained with 750 tokens, got %+v", st)
	}

	// Result settles foreground tasks and flushes settled context.
	tr.Observe(map[string]any{"type": "result"}, false)
	if tr.State() != nil {
		t.Fatalf("expected nil monitoring state after all tasks finished")
	}

	// Invalid roster payload marks coverage incomplete -> GoalWorkUnverifiable.
	tr.Observe(map[string]any{"type": "system", "subtype": "background_tasks_changed", "tasks": "bad"}, false)
	if tr.GoalBackgroundWork() != GoalWorkUnverifiable {
		t.Fatalf("expected GoalWorkUnverifiable, got %s", tr.GoalBackgroundWork())
	}
}

func TestOverflowTerminalRowsAndMonitorAdmission(t *testing.T) {
	var written []*BackgroundTaskRow
	ov := NewOverflowTerminalRows(func() time.Time { return time.UnixMilli(2000) }, func(r *BackgroundTaskRow, _ bool) {
		cp := *r
		written = append(written, &cp)
	})
	ov.ObservePatch("ov_1", map[string]any{"task_id": "ov_1", "task_type": "local_bash", "patch": map[string]any{"status": "failed", "error": "exit 2"}})
	if ov.Size() != 1 {
		t.Fatalf("expected overflow size 1, got %d", ov.Size())
	}
	final := ov.ObserveNotification("ov_1", map[string]any{"task_id": "ov_1", "status": "killed", "summary": "stopped by user"})
	if ov.Size() != 0 || final.State != TaskStateIdle || !final.TerminalNotificationReceived || final.Summary != "stopped by user" {
		t.Fatalf("unexpected finalized overflow row: %+v", final)
	}

	inv := NewTaskInvocations(nil, func(toolUseID string) bool { return toolUseID == "tu_mon" })
	if AdmitMonitorTask(map[string]any{"type": "system", "subtype": "task_started", "task_id": "m1", "tool_use_id": "tu_mon"}, "m1", inv) {
		t.Fatalf("expected monitor call to be excluded from admission")
	}
	if !AdmitMonitorTask(map[string]any{"type": "system", "subtype": "task_started", "task_id": "c1", "tool_use_id": "tu_ok", "task_type": "local_bash"}, "c1", inv) {
		t.Fatalf("expected regular command task to be admitted")
	}
}

// --- 5. Projection: Catalogs, Context Usage & Goal Journaling ---

func TestSlashCommandCatalogAndModelCatalog(t *testing.T) {
	cat := NewSlashCommandCatalog()
	cat.Observe(map[string]any{
		"type":           "system",
		"subtype":        "init",
		"cwd":            "/repo",
		"slash_commands": []any{"help", "anthropic-skills:deploy", "lint"},
		"skills":         []any{"anthropic-skills:deploy", "lint"},
	})
	// Adopt initialization respells anthropic-skills:deploy -> deploy and marks help builtin.
	cat.AdoptInitialization(map[string]any{
		"commands": []any{
			map[string]any{"name": "help", "description": "Show help", "builtin": true},
			map[string]any{"name": "deploy", "description": "Deploy app", "argumentHint": "<env>"},
		},
	})
	cmds := cat.Commands()
	if len(cmds) != 3 || cmds[0].Description != "Show help" || !cmds[0].Builtin || cmds[1].Name != "deploy" || cmds[1].ArgumentHint != "<env>" {
		t.Fatalf("unexpected slash commands: %+v", cmds)
	}
	if !cat.HasUserCommand("deploy") || cat.HasUserCommand("help") {
		t.Fatalf("HasUserCommand classification wrong")
	}

	// After /cd to another folder, launch-folder kinds are preserved.
	cat.Observe(map[string]any{
		"type":           "system",
		"subtype":        "commands_changed",
		"cwd":            "/repo/sub",
		"slash_commands": []any{"lint"},
		"skills":         []any{},
	})
	if cat.Commands()[0].Kind != "skill" {
		t.Fatalf("expected launch-cwd skill kind preserved for lint, got %+v", cat.Commands())
	}

	// Model catalog.
	mc := ParseModelCatalog(
		map[string]any{"complete": true, "models": []any{map[string]any{"value": "claude-opus-4-6", "displayName": "Opus 4.6", "contextWindow": 200000, "supportsFastMode": true}}},
		map[string]any{"applied": map[string]any{"model": "claude-opus-4-6", "effort": "high"}},
	)
	if !mc.Complete || len(mc.Models) != 1 || mc.ConfiguredEffort != "high" || !mc.Models[0].SupportsFast {
		t.Fatalf("unexpected model catalog: %+v", mc)
	}
}

func TestContextUsageAndGoalJournaling(t *testing.T) {
	if ExtractTokenUsage(map[string]any{"input_tokens": 0, "output_tokens": 0}) != nil {
		t.Fatalf("synthetic zero usage must return nil")
	}
	if ContextWindowHint("claude-opus-4-6[1m]") != 1_000_000 || ContextWindowHint("claude-opus-4-6") != 0 {
		t.Fatalf("ContextWindowHint mismatch")
	}
	// opusplan mismatch ignores resting initModel and uses responseModel.
	win := ContextWindowFromResult(map[string]any{
		"modelUsage": map[string]any{
			"claude-sonnet-4-5": map[string]any{"contextWindow": 200000},
			"claude-opus-4-6":   map[string]any{"contextWindow": 1000000},
		},
	}, MainThreadModel{InitModel: "claude-sonnet-4-5", ResponseModel: "claude-opus-4-6"})
	if win != 1_000_000 {
		t.Fatalf("expected opus window 1000000, got %d", win)
	}
	report := ParseContextReport(map[string]any{
		"model":                "claude-opus-4-6",
		"totalTokens":          50000,
		"rawMaxTokens":         200000,
		"isAutoCompactEnabled": true,
		"autoCompactThreshold": 160000,
		"categories":           []any{map[string]any{"name": "Messages", "tokens": 40000, "isDeferred": false}},
	}, 999)
	if report == nil || report.Percentage != 25 || !report.HasAutoCompact || report.AutoCompactAtTokens != 160000 {
		t.Fatalf("unexpected context report: %+v", report)
	}

	sink := &recordingStopSink{accept: true}
	var decided bool
	JournalGoal(sink, GoalSettlement{
		Ran:     &TimelineRow{Key: "g1", Text: "ran"},
		Stopped: &TimelineRow{Key: "g1", Text: "stopped"},
		Adopt:   func(s bool) { decided = s },
	}, "turn-1", 1234, "scope-1")
	if !sink.reviseCalled || !decided {
		t.Fatalf("expected stop-decided revision invoked")
	}
}

type recordingStopSink struct {
	accept       bool
	reviseCalled bool
	appended     []TimelineRow
}

func (s *recordingStopSink) TryReviseStopDecided(check StopCheck, readings StopReadings, turnScope string, onDecided func(bool)) bool {
	s.reviseCalled = true
	if !s.accept {
		return false
	}
	if onDecided != nil {
		onDecided(true)
	}
	return true
}

func (s *recordingStopSink) AppendRow(row TimelineRow, turnScope string) {
	s.appended = append(s.appended, row)
}

// --- 6. Transcripts: Resolution, Tail, Incremental Tailer & Row Projection ---

func TestTranscriptEncodingResolutionAndDiscovery(t *testing.T) {
	if got := EncodeProjectPath("/Users/alice/my repo/"); got != "-Users-alice-my-repo" {
		t.Fatalf("EncodeProjectPath = %q", got)
	}
	longPath := "/workspace/" + strings.Repeat("segment-", 30)
	buckets := ProjectBuckets(longPath)
	if len(buckets) != 2 || !IsOwnBucketName(buckets[1], buckets[0]) {
		t.Fatalf("expected truncated hashed bucket for long path: %v", buckets)
	}

	home := t.TempDir()
	cwd := "/tmp/project-x"
	bucketDir := filepath.Join(home, "projects", EncodeProjectPath(cwd))
	if err := os.MkdirAll(bucketDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sessionFile := filepath.Join(bucketDir, "sess-abc.jsonl")
	if err := os.WriteFile(sessionFile, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Symlink must be ignored by ResolveTranscriptPath and DiscoverConversations.
	symFile := filepath.Join(bucketDir, "sym.jsonl")
	_ = os.Symlink(sessionFile, symFile)

	res := ResolveTranscriptPath(home, "sess-abc", cwd)
	if res.Kind != ResolutionFound || res.TranscriptPath != sessionFile {
		t.Fatalf("unexpected resolution: %+v", res)
	}
	if res := ResolveTranscriptPath(home, "sym", cwd); res.Kind != ResolutionUnavailable {
		t.Fatalf("expected symlink unavailable, got %+v", res)
	}
	if res := ResolveTranscriptPath(home, "../escape", cwd); res.Kind != ResolutionUnavailable {
		t.Fatalf("expected path traversal unavailable, got %+v", res)
	}
	if res := ResolveTranscriptPath(home, "missing", cwd); res.Kind != ResolutionMissing {
		t.Fatalf("expected missing, got %+v", res)
	}
	files, err := DiscoverConversations(home, cwd)
	if err != nil || len(files) != 1 || files[0].SessionID != "sess-abc" {
		t.Fatalf("unexpected discovery: %+v err=%v", files, err)
	}
}

func TestTranscriptTailAndIncrementalTailer(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "s.jsonl")
	lines := []string{
		`{"uuid":"r0","type":"user","message":{"role":"user","content":"start"}}`,
		`{"uuid":"r1","parentUuid":"r0","type":"assistant","message":{"role":"assistant","content":"reply1"}}`,
		`{"uuid":"side1","parentUuid":"r1","isSidechain":true,"type":"assistant","message":{"role":"assistant","content":"side"}}`,
		`{"uuid":"r2","logicalParentUuid":"r1","type":"user","message":{"role":"user","content":"after compact"}}`,
		`{"uuid":"r3","parentUuid":"r2","type":"assistant","message":{"role":"assistant","content":"reply2"}}`,
	}
	if err := os.WriteFile(fp, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	tail, invalid, err := ReadTranscriptTail(TailOptions{FilePath: fp, LeafUUID: "r0", StrictSuffix: true})
	if err != nil || invalid || tail == nil {
		t.Fatalf("ReadTranscriptTail failed: tail=%+v invalid=%v err=%v", tail, invalid, err)
	}
	if tail.Rewound || len(tail.Rows) != 3 || tail.Rows[0]["uuid"] != "r1" || tail.Rows[2]["uuid"] != "r3" {
		t.Fatalf("unexpected main chain: rewound=%v rows=%+v", tail.Rewound, tail.Rows)
	}

	// Unterminated trailing line triggers invalidSuffix in strict mode.
	if err := os.WriteFile(fp, []byte(strings.Join(lines, "\n")+"\n{\"uuid\":\"partial\""), 0o644); err != nil {
		t.Fatal(err)
	}
	_, invalid, err = ReadTranscriptTail(TailOptions{FilePath: fp, LeafUUID: "r0", StrictSuffix: true})
	if err != nil || !invalid {
		t.Fatalf("expected strict invalid suffix, got invalid=%v err=%v", invalid, err)
	}

	// Incremental forward tailer buffers incomplete line until newline arrives.
	tf := filepath.Join(dir, "tail.jsonl")
	_ = os.WriteFile(tf, []byte(`{"uuid":"1"}`+"\n"+`{"uuid":"2"`), 0o644)
	tailer := NewTranscriptTailer(tf, 0)
	got1, err := tailer.Poll()
	if err != nil || len(got1) != 1 || got1[0]["uuid"] != "1" {
		t.Fatalf("poll 1 unexpected: %+v err=%v", got1, err)
	}
	f, _ := os.OpenFile(tf, os.O_APPEND|os.O_WRONLY, 0o644)
	_, _ = f.WriteString("}\n")
	_ = f.Close()
	got2, err := tailer.Poll()
	if err != nil || len(got2) != 1 || got2[0]["uuid"] != "2" {
		t.Fatalf("poll 2 unexpected: %+v err=%v", got2, err)
	}

	// TranscriptRowProjector strips unknown historical duration and skips duplicate saved user rows.
	saved := map[string]*TimelineRow{
		"u1": {Key: "u1", Kind: RowKindMessage, Role: "user", Text: "hi"},
	}
	rp := NewTranscriptRowProjector(func(k string) *TimelineRow { return saved[k] }, 10)
	_ = rp.Admit(TimelineRow{Key: "u1", Kind: RowKindMessage, Role: "user", Text: "hi"}, "s1", "s1", 100, false)
	_ = rp.Admit(TimelineRow{Key: "t1", Kind: RowKindTurn, State: "completed", Completed: true, DurationMs: 500}, "s1", "", 100, false)
	muts := rp.Mutations()
	if len(muts) != 1 || muts[0].Row.DurationMs != 0 || muts[0].Row.Completed {
		t.Fatalf("unexpected projected mutations: %+v", muts)
	}
}

// --- 7. Managed Hooks, Scripts & T-09 ApprovalBook Integration ---

func TestManagedHookPlanSettingsAndScript(t *testing.T) {
	// Unknown version never retires entries.
	unknownPlan := BuildManagedHookPlan("unknown")
	if len(unknownPlan.Retire) != 0 {
		t.Fatalf("unknown version must not retire hooks: %+v", unknownPlan.Retire)
	}
	// Old version retires SessionEnd / PostToolBatch / newer events.
	oldPlan := BuildManagedHookPlan("1.0.70")
	if len(oldPlan.Retire) == 0 || oldPlan.StatusLine != "install" {
		t.Fatalf("unexpected old plan: %+v", oldPlan)
	}
	// ApplyManagedHooks preserves user hooks and marks PermissionRequest timeout=130s.
	userSettings := SettingsConfig{
		Hooks: map[string][]HookDefinition{
			"PreToolUse": {{Matcher: "*", Hooks: []HookCommandConfig{{Type: "command", Command: "my-user-hook"}}}},
		},
		StatusLine: &HookCommandConfig{Type: "command", Command: "my-statusline"},
	}
	plan := BuildManagedHookPlan("2.1.300")
	applied := ApplyManagedHooks(userSettings, func(ev string) HookCommandConfig {
		return ManagedEventHook(ev, "/home/.orca/claude-hook.sh")
	}, "claude-hook.sh", plan, true)

	if len(applied.Hooks["PreToolUse"]) != 2 {
		t.Fatalf("expected user hook preserved alongside managed hook: %+v", applied.Hooks["PreToolUse"])
	}
	if got := applied.Hooks["PermissionRequest"][0].Hooks[0].Timeout; got != 130 {
		t.Fatalf("PermissionRequest timeout = %d, want 130", got)
	}
	if !applied.Hooks["UserPromptSubmit"][0].Hooks[0].Async {
		t.Fatalf("expected async UserPromptSubmit on 2.1.300")
	}
	// User-owned statusline is never overwritten.
	slApplied := ApplyManagedStatusLine(applied, "orca-statusline.sh", "orca-statusline")
	if slApplied.StatusLine.Command != "my-statusline" {
		t.Fatalf("user statusLine overwritten: %+v", slApplied.StatusLine)
	}
	// Async PermissionRequest prefixes ORCA_HOOK_ASYNC=1.
	asyncPerm := WithAsyncPermissionRequest("PermissionRequest", HookCommandConfig{Type: "command", Command: "claude-hook.sh", Async: true, Timeout: 130}, true)
	if !strings.HasPrefix(asyncPerm.Command, PosixHookAsyncFlag) || asyncPerm.Timeout != ManagedHookTimeoutSeconds {
		t.Fatalf("unexpected async permission hook: %+v", asyncPerm)
	}

	// RefuseProfileAtDefaultHome catches symlink aliases.
	tmpHome := t.TempDir()
	defDir := filepath.Join(tmpHome, ".claude")
	_ = os.MkdirAll(defDir, 0o755)
	linkDir := filepath.Join(tmpHome, "profile-link")
	_ = os.Symlink(defDir, linkDir)
	if err := RefuseProfileAtDefaultHome(linkDir, defDir); err == nil {
		t.Fatalf("expected symlink profile pointing to default home to be refused")
	}

	// Decision script contains exact timing & protocol contracts.
	script := BuildPosixDecisionHookScript(HookScriptConfig{EndpointURL: "http://127.0.0.1:9999/hook"})
	for _, want := range []string{PreToolUseDecision, PermissionRequestDecision, "max_time=8", "max_time=126", "ORCA_HOOK_ASYNC", DecisionHeader, "{}\\n"} {
		if !strings.Contains(script, want) {
			t.Errorf("decision script missing %q", want)
		}
	}
	// Both the non-deciding and deciding curl branches must include the Bearer header.
	const defaultBearer = `-H "authorization: Bearer ${ORCA_HOOK_TOKEN:-}"`
	if got := strings.Count(script, defaultBearer); got != 2 {
		t.Fatalf("expected Bearer auth header on both curl branches (count=2), got %d:\n%s", got, script)
	}
	customScript := BuildPosixDecisionHookScript(HookScriptConfig{EndpointURL: "http://127.0.0.1:9999/hook", TokenEnvVar: "CUSTOM_HOOK_TOKEN"})
	const customBearer = `-H "authorization: Bearer ${CUSTOM_HOOK_TOKEN:-}"`
	if got := strings.Count(customScript, customBearer); got != 2 {
		t.Fatalf("expected custom Bearer auth header on both curl branches (count=2), got %d", got)
	}
}

func TestInstallAndUninstallManagedHooksRoundTrip(t *testing.T) {
	// Include a space in configDir to verify safe POSIX quoting.
	base := t.TempDir()
	cfgDir := filepath.Join(base, "claude profile")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	origSettings := `{
  "model": "claude-opus-4-6",
  "env": {"CUSTOM_FLAG": "1"},
  "permissions": {"allow": ["Read"]},
  "hooks": {
    "PreToolUse": [
      {
        "matcher": "Bash",
        "hooks": [{"type": "command", "command": "/usr/local/bin/my-user-hook"}]
      }
    ]
  },
  "statusLine": {"type": "command", "command": "/usr/local/bin/my-statusline"}
}
`
	settingsPath := filepath.Join(cfgDir, "settings.json")
	if err := os.WriteFile(settingsPath, []byte(origSettings), 0o600); err != nil {
		t.Fatal(err)
	}

	plan := BuildManagedHookPlan("2.1.300")
	plan.EndpointURL = "http://127.0.0.1:9999/hook/claude"
	res, err := InstallManagedHooks(cfgDir, plan)
	if err != nil {
		t.Fatalf("InstallManagedHooks failed: %v", err)
	}
	if res.ScriptPath != filepath.Join(cfgDir, ManagedHooksDirName, ManagedHookScriptName) {
		t.Fatalf("unexpected ScriptPath: %q", res.ScriptPath)
	}
	info, err := os.Stat(res.ScriptPath)
	if err != nil {
		t.Fatalf("stat script: %v", err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("script mode = %o, want 0700", info.Mode().Perm())
	}
	scriptBytes, err := os.ReadFile(res.ScriptPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(scriptBytes), `-H "authorization: Bearer ${ORCA_HOOK_TOKEN:-}"`); got != 2 {
		t.Fatalf("installed script Bearer count = %d, want 2", got)
	}
	if shPath, err := exec.LookPath("sh"); err == nil {
		if out, err := exec.Command(shPath, "-n", res.ScriptPath).CombinedOutput(); err != nil {
			t.Fatalf("sh -n failed: %v: %s", err, string(out))
		}
	}
	// Backup contains exact original bytes.
	if res.BackupPath == "" {
		t.Fatal("expected BackupPath for existing settings.json")
	}
	bakBytes, err := os.ReadFile(res.BackupPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(bakBytes) != origSettings {
		t.Fatalf("backup mismatch:\ngot:  %s\nwant: %s", bakBytes, origSettings)
	}

	// Merged settings preserve user settings, user PreToolUse hook, and user statusLine.
	mergedBytes, err := os.ReadFile(settingsPath)
	if err != nil {
		t.Fatal(err)
	}
	var merged map[string]any
	if err := json.Unmarshal(mergedBytes, &merged); err != nil {
		t.Fatalf("decode merged settings: %v", err)
	}
	if merged["model"] != "claude-opus-4-6" {
		t.Fatalf("lost user model setting: %+v", merged)
	}
	if sl := mapRecord(merged["statusLine"]); sl == nil || sl["command"] != "/usr/local/bin/my-statusline" {
		t.Fatalf("user statusLine overwritten: %+v", merged["statusLine"])
	}
	hooksMap := mapRecord(merged["hooks"])
	preDefs, _ := hooksMap["PreToolUse"].([]any)
	if len(preDefs) != 2 {
		t.Fatalf("expected 2 PreToolUse defs (user + managed), got %d: %+v", len(preDefs), preDefs)
	}
	managedDef := mapRecord(preDefs[1])
	managedHook := mapRecord(managedDef["hooks"].([]any)[0])
	if cmd := nonEmptyText(managedHook["command"]); !strings.HasPrefix(cmd, "'") || !strings.Contains(cmd, ManagedHookScriptMark) {
		t.Fatalf("expected single-quoted managed command for path with space, got %q", cmd)
	}

	// Uninstall strips only Orca hooks and deletes managed script.
	if err := UninstallManagedHooks(cfgDir); err != nil {
		t.Fatalf("UninstallManagedHooks failed: %v", err)
	}
	if _, err := os.Stat(res.ScriptPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected managed script deleted, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(cfgDir, ManagedHooksDirName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected empty orca-hooks dir removed, err=%v", err)
	}
	afterBytes, err := os.ReadFile(settingsPath)
	if err != nil {
		t.Fatal(err)
	}
	var after map[string]any
	if err := json.Unmarshal(afterBytes, &after); err != nil {
		t.Fatal(err)
	}
	if after["model"] != "claude-opus-4-6" {
		t.Fatalf("lost user model after uninstall: %+v", after)
	}
	if sl := mapRecord(after["statusLine"]); sl == nil || sl["command"] != "/usr/local/bin/my-statusline" {
		t.Fatalf("user statusLine changed after uninstall: %+v", after["statusLine"])
	}
	afterHooks := mapRecord(after["hooks"])
	if len(afterHooks) != 1 {
		t.Fatalf("expected only user PreToolUse hook remaining, got %+v", afterHooks)
	}
	if afterPre, _ := afterHooks["PreToolUse"].([]any); len(afterPre) != 1 {
		t.Fatalf("expected 1 PreToolUse def remaining, got %+v", afterPre)
	}
	// Idempotent second uninstall.
	if err := UninstallManagedHooks(cfgDir); err != nil {
		t.Fatalf("second UninstallManagedHooks failed: %v", err)
	}

	// Managed statusLine install & uninstall round-trip on fresh dir without settings.json.
	freshDir := filepath.Join(base, "fresh")
	freshPlan := BuildManagedHookPlan("2.1.300")
	freshRes, err := InstallManagedHooks(freshDir, freshPlan)
	if err != nil {
		t.Fatalf("fresh InstallManagedHooks failed: %v", err)
	}
	if freshRes.BackupPath != "" {
		t.Fatalf("expected empty BackupPath for fresh dir, got %q", freshRes.BackupPath)
	}
	if freshRes.StatusLinePath == "" {
		t.Fatal("expected managed statusLine installed on fresh dir")
	}
	if err := UninstallManagedHooks(freshDir); err != nil {
		t.Fatalf("fresh UninstallManagedHooks failed: %v", err)
	}
	if _, err := os.Stat(freshRes.StatusLinePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected managed statusLine script deleted, err=%v", err)
	}

	// RefuseDefaultHome rejects symlink targeting default home without creating files.
	defDir := filepath.Join(base, "default-claude")
	if err := os.MkdirAll(defDir, 0o700); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(base, "link-claude")
	if err := os.Symlink(defDir, linkDir); err != nil {
		t.Fatal(err)
	}
	refusedPlan := BuildManagedHookPlan("2.1.300")
	refusedPlan.RefuseDefaultHome = true
	refusedPlan.DefaultHomeDir = defDir
	if _, err := InstallManagedHooks(linkDir, refusedPlan); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for refused default home, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(defDir, ManagedHooksDirName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused install must not create orca-hooks dir, err=%v", err)
	}

	// Corrupt settings.json fails closed without creating orca-hooks dir.
	badDir := filepath.Join(base, "bad-json")
	if err := os.MkdirAll(badDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(badDir, "settings.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InstallManagedHooks(badDir, BuildManagedHookPlan("2.1.300")); err == nil {
		t.Fatal("expected error for corrupt settings.json")
	}
	if _, err := os.Stat(filepath.Join(badDir, ManagedHooksDirName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt settings.json must not leave partial orca-hooks dir, err=%v", err)
	}
}

func TestPermissionHookBridgeWithApprovalsT09(t *testing.T) {
	if PermissionHoldBudgetMs != 122000 {
		t.Fatalf("PermissionHoldBudgetMs = %d, want 122000", PermissionHoldBudgetMs)
	}

	// 1. Allow once; second reply rejected ErrAlreadyReplied.
	book := approvals.NewApprovalBook()
	bridge := NewPermissionHookBridge(book)
	h1, err := bridge.Admit(PermissionHookRequest{HoldID: "p1", WorkerKey: "w1", Incarnation: 1})
	if err != nil {
		t.Fatalf("Admit p1 failed: %v", err)
	}
	defer h1.StopTimer()
	if err := bridge.Answer("p1", 1, approvals.VerdictAllow, ""); err != nil {
		t.Fatalf("Answer allow failed: %v", err)
	}
	if err := bridge.Answer("p1", 1, approvals.VerdictDeny, "late"); !errors.Is(err, approvals.ErrAlreadyReplied) {
		t.Fatalf("expected ErrAlreadyReplied, got %v", err)
	}
	v, body := h1.WaitReplyJSON(context.Background())
	if v != approvals.VerdictAllow || !strings.Contains(body, `"behavior":"allow"`) || strings.Contains(body, "updatedPermissions") {
		t.Fatalf("unexpected allow reply: v=%v body=%s", v, body)
	}
	if h1.ReplyCount() != 1 {
		t.Fatalf("replyCount = %d, want 1", h1.ReplyCount())
	}

	// 2. Timeout (via fast timer delay) fails closed to deny.
	bridge.SetBudgetDelay(20 * time.Millisecond)
	h2, err := bridge.Admit(PermissionHookRequest{HoldID: "p2", WorkerKey: "w1", Incarnation: 1})
	if err != nil {
		t.Fatalf("Admit p2 failed: %v", err)
	}
	defer h2.StopTimer()
	v2, body2 := h2.WaitReplyJSON(context.Background())
	if v2 != approvals.VerdictDeny || !strings.Contains(body2, `"behavior":"deny"`) || h2.ReplyCount() != 1 {
		t.Fatalf("expected fail-closed timeout deny: v=%v count=%d body=%s", v2, h2.ReplyCount(), body2)
	}
	bridge.SetBudgetDelay(0)

	// 3. Stale incarnation after MarkProcessRestarted -> ErrBindingStale.
	h3, err := bridge.Admit(PermissionHookRequest{HoldID: "p3", WorkerKey: "w2", Incarnation: 1})
	if err != nil {
		t.Fatalf("Admit p3 failed: %v", err)
	}
	defer h3.StopTimer()
	bridge.MarkProcessRestarted("w2")
	if bridge.StillBound("p3", 1) {
		t.Fatalf("expected p3 unbound after restart")
	}
	if err := bridge.Answer("p3", 1, approvals.VerdictAllow, ""); !errors.Is(err, approvals.ErrBindingStale) {
		t.Fatalf("expected ErrBindingStale, got %v", err)
	}
	if err := bridge.HookGone("p3"); err != nil {
		t.Fatalf("HookGone p3 failed: %v", err)
	}
	if v3, _ := h3.WaitReplyJSON(context.Background()); v3 != approvals.VerdictDeny {
		t.Fatalf("expected deny on hook-gone, got %v", v3)
	}

	// 4. personOnly refuses allow with ErrPersonOnlyRequired.
	h4, err := bridge.Admit(PermissionHookRequest{HoldID: "p4", WorkerKey: "w3", Incarnation: 1, PersonOnly: true})
	if err != nil {
		t.Fatalf("Admit p4 failed: %v", err)
	}
	defer h4.StopTimer()
	if err := bridge.Answer("p4", 1, approvals.VerdictAllow, ""); !errors.Is(err, approvals.ErrPersonOnlyRequired) {
		t.Fatalf("expected ErrPersonOnlyRequired, got %v", err)
	}

	// 5. AppQuit settles pending holds fail-closed deny.
	bridge.AppQuit()
	if v4, _ := h4.WaitReplyJSON(context.Background()); v4 != approvals.VerdictDeny || h4.ReplyCount() != 1 {
		t.Fatalf("expected deny on AppQuit, got v=%v count=%d", v4, h4.ReplyCount())
	}

	// 6. Concurrent settlement race: replyCount must equal exactly 1.
	h5, err := bridge.Admit(PermissionHookRequest{HoldID: "p5", WorkerKey: "w4", Incarnation: 1})
	if err != nil {
		t.Fatalf("Admit p5 failed: %v", err)
	}
	defer h5.StopTimer()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			switch id % 4 {
			case 0:
				_ = bridge.Answer("p5", 1, approvals.VerdictAllow, "")
			case 1:
				_ = bridge.Timeout("p5")
			case 2:
				_ = bridge.HookGone("p5")
			case 3:
				bridge.AppQuit()
			}
		}(i)
	}
	wg.Wait()
	if h5.ReplyCount() != 1 {
		t.Fatalf("concurrent replyCount = %d, want 1", h5.ReplyCount())
	}
}

func TestPermissionHookHTTPHandler(t *testing.T) {
	bridge := NewPermissionHookBridge(nil)
	admitted := make(chan PermissionHookRequest, 1)
	bridge.SetOnAdmit(func(req PermissionHookRequest) {
		admitted <- req
	})
	srv := httptest.NewServer(bridge.HTTPHandler(func(sessionID string) (string, uint64, bool) {
		return "wk-" + sessionID, 7, false
	}))
	defer srv.Close()

	// Missing decision header returns `{}`.
	resp, err := http.Post(srv.URL, "application/json", strings.NewReader(`{"hook_event_name":"PermissionRequest"}`))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(raw) != "{}" {
		t.Fatalf("expected {}, got %s", raw)
	}

	// Valid PermissionRequest blocks until Answer(allow).
	payload := `{"hook_event_name":"PermissionRequest","session_id":"s9","tool_use_id":"tu_99","tool_name":"Bash","tool_input":{"command":"ls"}}`
	req, _ := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(DecisionHeader, PermissionRequestDecision)

	done := make(chan string, 1)
	go func() {
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			done <- "ERR:" + err.Error()
			return
		}
		b, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		done <- string(b)
	}()

	admitReq := <-admitted
	if admitReq.HoldID != "tu_99" || admitReq.Incarnation != 7 {
		t.Fatalf("unexpected admitReq: %+v", admitReq)
	}
	if err := bridge.Answer("tu_99", 7, approvals.VerdictAllow, ""); err != nil {
		t.Fatalf("Answer failed: %v", err)
	}
	body := <-done
	if !strings.Contains(body, `"hookEventName":"PermissionRequest"`) || !strings.Contains(body, `"behavior":"allow"`) {
		t.Fatalf("unexpected HTTP reply: %s", body)
	}

	// Client disconnect triggers HookGone -> fail-closed deny in T-09.
	ctx, cancel := context.WithCancel(context.Background())
	req2, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, strings.NewReader(`{"hook_event_name":"PermissionRequest","session_id":"s9","tool_use_id":"tu_disc","tool_name":"Bash"}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set(DecisionHeader, PermissionRequestDecision)
	go func() {
		_, _ = http.DefaultClient.Do(req2)
	}()
	<-admitted
	cancel()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if h, ok := bridge.Book().Get("tu_disc"); ok && h.ReplyCount() == 1 {
			if h.EffectiveDecision() != approvals.VerdictDeny {
				t.Fatalf("expected deny on disconnect, got %v", h.EffectiveDecision())
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected tu_disc settled via HookGone on disconnect")
}

func TestPermissionHookHTTPHandlerAuthAndLoopback(t *testing.T) {
	bridge := NewPermissionHookBridge(nil)
	bridge.SetToken("hook-secret-token")
	handler := bridge.HTTPHandler(nil)

	// Non-loopback peer IP rejected with 403 even with valid token.
	nonLoopReq := httptest.NewRequest(http.MethodPost, "http://example.invalid/hook", strings.NewReader(`{"hook_event_name":"PermissionRequest"}`))
	nonLoopReq.RemoteAddr = "192.0.2.42:12345"
	nonLoopReq.Header.Set("Authorization", "Bearer hook-secret-token")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, nonLoopReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-loopback status = %d, want 403", rec.Code)
	}

	// Missing Bearer token rejected with 401.
	missingReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/hook", strings.NewReader(`{"hook_event_name":"PermissionRequest"}`))
	missingReq.RemoteAddr = "127.0.0.1:12345"
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, missingReq)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", rec.Code)
	}

	// Wrong Bearer token rejected with 401.
	wrongReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/hook", strings.NewReader(`{"hook_event_name":"PermissionRequest"}`))
	wrongReq.RemoteAddr = "127.0.0.1:12345"
	wrongReq.Header.Set("Authorization", "Bearer wrong")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, wrongReq)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token status = %d, want 401", rec.Code)
	}

	// Non-Bearer scheme rejected with 401.
	basicReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/hook", strings.NewReader(`{"hook_event_name":"PermissionRequest"}`))
	basicReq.RemoteAddr = "127.0.0.1:12345"
	basicReq.Header.Set("Authorization", "Basic hook-secret-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, basicReq)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("basic auth status = %d, want 401", rec.Code)
	}

	// Valid Bearer token from IPv6 loopback passes auth (returns `{}` without decision header).
	okReq := httptest.NewRequest(http.MethodPost, "http://[::1]/hook", strings.NewReader(`{"hook_event_name":"PermissionRequest"}`))
	okReq.RemoteAddr = "[::1]:12345"
	okReq.Header.Set("Authorization", "Bearer hook-secret-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, okReq)
	if rec.Code != http.StatusOK || rec.Body.String() != "{}" {
		t.Fatalf("valid auth got status=%d body=%q, want (200, {})", rec.Code, rec.Body.String())
	}

	// Non-loopback check applies even when Token == "".
	openBridge := NewPermissionHookBridge(nil)
	rec = httptest.NewRecorder()
	nonLoopOpen := httptest.NewRequest(http.MethodPost, "http://example.invalid/hook", strings.NewReader(`{}`))
	nonLoopOpen.RemoteAddr = "203.0.113.10:9999"
	openBridge.HTTPHandler(nil).ServeHTTP(rec, nonLoopOpen)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("open bridge non-loopback status = %d, want 403", rec.Code)
	}
}
