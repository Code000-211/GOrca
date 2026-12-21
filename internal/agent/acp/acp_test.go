package acp

import (
	"bufio"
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

// TestHelperACPSubprocess runs when re-executed by TestSubprocessTransport.
func TestHelperACPSubprocess(t *testing.T) {
	if os.Getenv("GO_WANT_ACP_HELPER") != "1" {
		return
	}
	fmt.Fprintln(os.Stderr, "helper-stderr-boot")
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		var msg RPCMessage
		if err := json.Unmarshal(sc.Bytes(), &msg); err != nil {
			continue
		}
		if msg.Method == "initialize" {
			resp := map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result": map[string]any{
					"protocolVersion": 1,
					"agentInfo":       map[string]any{"name": "mock-helper", "version": "1.0.0"},
				},
			}
			b, _ := json.Marshal(resp)
			fmt.Println(string(b))
		} else if msg.Method == "ping" {
			resp := map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result":  map[string]any{"pong": true},
			}
			b, _ := json.Marshal(resp)
			fmt.Println(string(b))
		}
	}
	// Stay alive briefly on EOF only if requested to verify SIGTERM teardown.
	if os.Getenv("GO_ACP_HELPER_HOLD") == "1" {
		time.Sleep(10 * time.Second)
	}
	os.Exit(0)
}

func TestAll22DialectsExhaustive(t *testing.T) {
	expected := []AgentID{
		"antigravity", "opencode", "opencode2", "hermes", "grok", "gemini",
		"cursor", "copilot", "kiro", "kimi", "devin", "droid", "dsh", "cline",
		"goose", "qwen-code", "auggie", "kilo", "mimo", "omp", "codebuddy", "qoder-cn",
	}
	gotIDs := AllAgentIDs()
	if len(gotIDs) != 22 {
		t.Fatalf("AllAgentIDs() returned %d agents, want 22", len(gotIDs))
	}
	if len(Dialects()) != 22 {
		t.Fatalf("Dialects() returned %d dialects, want 22", len(Dialects()))
	}

	seen := make(map[AgentID]bool)
	for _, id := range expected {
		t.Run(string(id), func(t *testing.T) {
			d, ok := LookupDialect(id)
			if !ok || d == nil {
				t.Fatalf("LookupDialect(%q) failed", id)
			}
			if d.ID != id {
				t.Fatalf("dialect ID=%q, want %q", d.ID, id)
			}
			if d.Binary == "" {
				t.Fatalf("dialect %q has empty Binary", id)
			}
			args := d.BuildArgs(LaunchOptions{FullAccess: true})
			if len(args) == 0 {
				t.Fatalf("dialect %q produced empty launch args", id)
			}
			if d.Auth.AccountHomeEnvVar == "" {
				t.Fatalf("dialect %q has empty AccountHomeEnvVar", id)
			}
			if d.ClassifyFailure == nil {
				t.Fatalf("dialect %q has nil ClassifyFailure", id)
			}
			if seen[id] {
				t.Fatalf("duplicate dialect %q", id)
			}
			seen[id] = true
		})
	}

	// Upstream aliases resolve cleanly.
	if d, ok := LookupDialect("aug"); !ok || d.ID != AgentAuggie {
		t.Fatalf("expected alias 'aug' to resolve to auggie, got %v %v", d, ok)
	}
	if d, ok := LookupDialect("mimo-code"); !ok || d.ID != AgentMiMo {
		t.Fatalf("expected alias 'mimo-code' to resolve to mimo, got %v %v", d, ok)
	}
	// Unknown fails closed.
	if _, ok := LookupDialect("nonexistent-agent"); ok {
		t.Fatalf("expected unknown agent lookup to return false")
	}
	// opencode2 carries plugin status source metadata.
	oc2 := MustDialect(AgentOpenCode2)
	if oc2.PluginStatusSource == "" {
		t.Fatalf("expected opencode2 to carry PluginStatusSource metadata")
	}
	if oc2.ModelCommandMode != ModelCommandSession {
		t.Fatalf("expected opencode2 model discovery mode session, got %s", oc2.ModelCommandMode)
	}
}

func TestDialectLaunchArgsAndEnvScrub(t *testing.T) {
	agy := MustDialect(AgentAntigravity)
	args := agy.BuildArgs(LaunchOptions{
		FullAccess:     true,
		AdditionalDirs: []string{"/extra"},
		UseOrcaHome:    true,
		OrcaHomePath:   "/state/antigravity-agy-chat",
		AppDataDir:     "antigravity-cli",
	})
	wantAgy := []string{"acp", "--dangerously-skip-permissions", "--add-dir", "/extra", "--gemini-dir", "/state/antigravity-agy-chat", "--app-data-dir", "antigravity-cli"}
	if !slices.Equal(args, wantAgy) {
		t.Fatalf("antigravity args = %v, want %v", args, wantAgy)
	}

	grok := MustDialect(AgentGrok)
	grokArgs := grok.BuildArgs(LaunchOptions{FullAccess: true, PluginDirs: []string{"/plug"}})
	wantGrok := []string{"agent", "--always-approve", "--plugin-dir", "/plug", "stdio"}
	if !slices.Equal(grokArgs, wantGrok) {
		t.Fatalf("grok args = %v, want %v", grokArgs, wantGrok)
	}
	if m := grok.Auth.SelectAuthMethod([]string{"xai.api_key", "cached_token"}, map[string]string{"XAI_API_KEY": "sk-1"}); m != "xai.api_key" {
		t.Fatalf("grok auth method = %q, want xai.api_key", m)
	}
	if m := grok.Auth.SelectAuthMethod([]string{"xai.api_key", "cached_token"}, map[string]string{}); m != "cached_token" {
		t.Fatalf("grok auth fallback = %q, want cached_token", m)
	}

	omp := MustDialect(AgentOMP)
	ompArgs := omp.BuildArgs(LaunchOptions{PluginDirs: []string{"/p"}, Model: "provider/m1", SessionDir: "/sess"})
	wantOmp := []string{"acp", "--plugin-dir", "/p", "--model", "provider/m1", "--session-dir", "/sess"}
	if !slices.Equal(ompArgs, wantOmp) {
		t.Fatalf("omp args = %v, want %v", ompArgs, wantOmp)
	}

	copilot := MustDialect(AgentCopilot)
	env := map[string]string{"COPILOT_ALLOW_ALL": "1", "COPILOT_ASSISTED_APPROVAL": "1", "GH_HOST": "github.com"}
	removed := copilot.ScrubEnv(env, false)
	if len(removed) != 2 || env["GH_HOST"] != "github.com" {
		t.Fatalf("copilot scrub failed: removed=%v env=%v", removed, env)
	}

	dsh := MustDialect(AgentDSH)
	dshEnv := map[string]string{"dsh_permission_mode": "bypass", "KEEP": "1"}
	dshRemoved := dsh.ScrubEnv(dshEnv, true)
	if len(dshRemoved) != 1 || dshEnv["KEEP"] != "1" {
		t.Fatalf("dsh windows scrub failed: removed=%v env=%v", dshRemoved, dshEnv)
	}

	kiro := MustDialect(AgentKiro)
	if !slices.Equal(kiro.BuildArgs(LaunchOptions{}), []string{"acp", "--agent-engine", "v3", "--auth-method", "cli"}) {
		t.Fatalf("unexpected kiro args: %v", kiro.BuildArgs(LaunchOptions{}))
	}
	if !kiro.IgnoreCommandSetting {
		t.Fatalf("expected kiro IgnoreCommandSetting=true")
	}
}

func TestPipeTransportBoundedFraming(t *testing.T) {
	ctx := context.Background()
	r, w := io.Pipe()
	tp := NewPipeTransport(r, w, 64)
	defer tp.Close()

	// Valid roundtrip.
	errCh := make(chan error, 1)
	go func() {
		errCh <- tp.Send(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	}()
	got, err := tp.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive failed: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if string(got) != `{"jsonrpc":"2.0","id":1,"method":"ping"}` {
		t.Fatalf("unexpected frame: %s", got)
	}

	// Oversized outbound rejected.
	big := fmt.Sprintf(`{"data":"%s"}`, strings.Repeat("a", 80))
	if err := tp.Send(ctx, []byte(big)); !errors.Is(err, contracts.ErrMessageTooLarge) {
		t.Fatalf("expected ErrMessageTooLarge on outbound, got %v", err)
	}
	// Malformed JSON outbound rejected.
	if err := tp.Send(ctx, []byte(`{not-json`)); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams on invalid JSON, got %v", err)
	}
	// Embedded newline rejected.
	if err := tp.Send(ctx, []byte("{\"a\":1}\n{\"b\":2}")); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams on embedded newline, got %v", err)
	}

	// Oversized inbound rejected and stream remains usable for next line.
	r2, w2 := io.Pipe()
	tp2 := NewPipeTransport(r2, w2, 32)
	defer tp2.Close()
	go func() {
		_, _ = fmt.Fprintf(w2, "{\"x\":\"%s\"}\n", strings.Repeat("b", 64))
		_, _ = fmt.Fprintf(w2, "{bad\n")
		_, _ = fmt.Fprintf(w2, "{\"ok\":true}\n")
		_ = w2.Close()
	}()
	if _, err := tp2.Receive(ctx); !errors.Is(err, contracts.ErrMessageTooLarge) {
		t.Fatalf("expected ErrMessageTooLarge on inbound, got %v", err)
	}
	if _, err := tp2.Receive(ctx); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams on malformed inbound, got %v", err)
	}
	okFrame, err := tp2.Receive(ctx)
	if err != nil || string(okFrame) != `{"ok":true}` {
		t.Fatalf("expected stream recovery to {\"ok\":true}, got %q err=%v", okFrame, err)
	}
	if _, err := tp2.Receive(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got %v", err)
	}
}

func TestSubprocessTransportLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := StartSubprocess(ctx, SubprocessConfig{
		Command:       os.Args[0],
		Args:          []string{"-test.run=TestHelperACPSubprocess"},
		Env:           append(os.Environ(), "GO_WANT_ACP_HELPER=1", "GO_ACP_HELPER_HOLD=1"),
		ShutdownGrace: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartSubprocess failed: %v", err)
	}
	if st.PID() <= 0 {
		t.Fatalf("expected positive child PID, got %d", st.PID())
	}

	if err := st.Send(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"ping"}`)); err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	frame, err := st.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive failed: %v", err)
	}
	if !strings.Contains(string(frame), `"pong":true`) {
		t.Fatalf("unexpected helper response: %s", frame)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	_ = st.Wait()
	if !strings.Contains(st.Stderr(), "helper-stderr-boot") {
		t.Fatalf("expected stderr ring to capture helper boot line, got %q", st.Stderr())
	}
	// Verify child process is no longer alive.
	if err := exec.Command("kill", "-0", fmt.Sprintf("%d", st.PID())).Run(); err == nil {
		t.Fatalf("expected helper PID %d to be terminated", st.PID())
	}
}

// --- Mock in-memory bidirectional ACP pipe pair ---

type mockACPServer struct {
	clientTP *PipeTransport
	serverTP *PipeTransport
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func newMockACPServer(handler func(ctx context.Context, s *mockACPServer, msg RPCMessage)) *mockACPServer {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	m := &mockACPServer{
		clientTP: NewPipeTransport(s2cR, c2sW, DefaultMaxFrameBytes),
		serverTP: NewPipeTransport(c2sR, s2cW, DefaultMaxFrameBytes),
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer cancel()
		for {
			raw, err := m.serverTP.Receive(ctx)
			if err != nil {
				return
			}
			var msg RPCMessage
			if err := json.Unmarshal(raw, &msg); err != nil {
				continue
			}
			handler(ctx, m, msg)
		}
	}()
	return m
}

func (m *mockACPServer) sendJSON(v any) {
	b, _ := json.Marshal(v)
	_ = m.serverTP.Send(context.Background(), b)
}

func (m *mockACPServer) reply(id json.RawMessage, result any) {
	m.sendJSON(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (m *mockACPServer) close() {
	m.stopOnce.Do(func() {
		_ = m.serverTP.Close()
		_ = m.clientTP.Close()
		m.wg.Wait()
	})
}

func TestClientFullLifecycleAndStreaming(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var permReply atomic.Value
	var unknownErrCode atomic.Int64
	var sawSteer atomic.Bool
	var sawCancel atomic.Bool
	var sawModel atomic.Value
	var sawKill atomic.Bool
	var sawResumeMethod atomic.Value
	var permPromptCh = make(chan PermissionPrompt, 1)

	book := approvals.NewApprovalBook()
	srv := newMockACPServer(func(_ context.Context, s *mockACPServer, msg RPCMessage) {
		switch {
		case msg.Method == "initialize":
			s.reply(msg.ID, map[string]any{
				"protocolVersion": 1,
				"agentInfo":       map[string]any{"name": "copilot-mock", "version": "1.0.125"},
				"_meta":           map[string]any{"steering": map[string]any{"supported": true}},
			})
		case msg.Method == "session/new":
			s.reply(msg.ID, map[string]any{"sessionId": "sess-1"})
		case msg.Method == "session/resume" || msg.Method == "session/load":
			sawResumeMethod.Store(msg.Method)
			s.reply(msg.ID, map[string]any{"sessionId": "sess-2"})
		case msg.Method == "session/fork":
			s.reply(msg.ID, map[string]any{"sessionId": "sess-fork"})
		case msg.Method == "session/set_model":
			var p map[string]any
			_ = json.Unmarshal(msg.Params, &p)
			sawModel.Store(p["modelId"])
			s.reply(msg.ID, map[string]any{})
		case msg.Method == "session/set_config_option":
			s.reply(msg.ID, map[string]any{})
		case msg.Method == "_session/steering":
			sawSteer.Store(true)
			s.reply(msg.ID, map[string]any{"outcome": "injected"})
		case msg.Method == "session/cancel":
			sawCancel.Store(true)
		case msg.Method == "session/prompt":
			// Stream thought, text, tool call, usage, then permission request, then unknown request.
			s.sendJSON(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{"sessionId": "sess-1", "update": map[string]any{
					"sessionUpdate": "agent_thought_chunk",
					"content":       map[string]any{"type": "text", "text": "thinking..."},
				}},
			})
			s.sendJSON(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{"sessionId": "sess-1", "update": map[string]any{
					"sessionUpdate": "agent_message_chunk",
					"content":       map[string]any{"type": "text", "text": "Hello "},
				}},
			})
			s.sendJSON(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{"sessionId": "sess-1", "update": map[string]any{
					"sessionUpdate": "agent_message_chunk",
					"content":       map[string]any{"type": "text", "text": "world"},
				}},
			})
			s.sendJSON(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{"sessionId": "sess-1", "update": map[string]any{
					"sessionUpdate": "tool_call", "toolCallId": "tc-1", "status": "completed",
				}},
			})
			s.sendJSON(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{"sessionId": "sess-1", "update": map[string]any{
					"sessionUpdate": "usage_update", "used": 250, "size": 1000,
				}},
			})
			// Server -> Client permission request.
			s.sendJSON(map[string]any{
				"jsonrpc": "2.0", "id": 99, "method": "session/request_permission",
				"params": map[string]any{
					"sessionId": "sess-1",
					"toolCall":  map[string]any{"toolCallId": "tc-perm", "title": "run ls"},
					"options": []map[string]any{
						{"optionId": "opt-allow", "name": "Allow once", "kind": "allow_once"},
						{"optionId": "opt-deny", "name": "Deny", "kind": "reject_once"},
					},
				},
			})
			// Unknown server -> Client request.
			s.sendJSON(map[string]any{
				"jsonrpc": "2.0", "id": 100, "method": "unknown/vendor_rpc", "params": map[string]any{},
			})
			// Wait for permission reply before ending turn.
			go func(id json.RawMessage) {
				deadline := time.After(2 * time.Second)
				for permReply.Load() == nil {
					select {
					case <-deadline:
						s.reply(id, map[string]any{"stopReason": "error"})
						return
					default:
						time.Sleep(5 * time.Millisecond)
					}
				}
				s.reply(id, map[string]any{"stopReason": "end_turn"})
			}(msg.ID)
		case msg.IsResponse() && string(msg.ID) == "99":
			var pr PermissionResponse
			_ = json.Unmarshal(msg.Result, &pr)
			permReply.Store(pr)
		case msg.IsResponse() && string(msg.ID) == "100":
			if msg.Error != nil {
				unknownErrCode.Store(int64(msg.Error.Code))
			}
		case msg.Method == "session/kill_background_task":
			sawKill.Store(true)
			s.reply(msg.ID, map[string]any{})
		}
	})
	defer srv.close()

	client, err := NewClient(ClientConfig{
		AgentID:      AgentCopilot,
		Transport:    srv.clientTP,
		ApprovalBook: book,
		OnPermissionPrompt: func(p PermissionPrompt) {
			permPromptCh <- p
		},
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if client.ID() != "copilot" {
		t.Fatalf("ID()=%q, want copilot", client.ID())
	}
	if err := client.Start(ctx, "/tmp", nil); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer client.Stop(ctx)

	sess, err := client.NewSession(ctx, "/tmp", nil)
	if err != nil || sess.ID != "sess-1" {
		t.Fatalf("NewSession failed: sess=%v err=%v", sess, err)
	}

	// Answer permission request asynchronously through ApprovalBook.
	go func() {
		p := <-permPromptCh
		if err := book.Answer(p.HoldID, p.IncarnationID, approvals.VerdictAllow); err != nil {
			t.Errorf("book.Answer failed: %v", err)
		}
	}()

	// Use AgentDriver.Send on active session.
	if err := client.Send(ctx, json.RawMessage(`"hi there"`)); err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	ts, ok := client.TurnState("sess-1")
	if !ok || ts.Status != TurnCompleted || ts.Text != "Hello world" {
		t.Fatalf("unexpected TurnState: %+v ok=%v", ts, ok)
	}
	if ts.Usage == nil || ts.Usage.Percentage != 25 {
		t.Fatalf("expected usage 25%%, got %+v", ts.Usage)
	}
	pr, _ := permReply.Load().(PermissionResponse)
	if pr.Outcome.Outcome != "selected" || pr.Outcome.OptionID != "opt-allow" {
		t.Fatalf("unexpected permission reply: %+v", pr)
	}
	if got := unknownErrCode.Load(); got != -32601 {
		t.Fatalf("expected -32601 for unknown RPC, got %d", got)
	}

	// Resume, Fork, Copy, SetModel, Steer, Cancel.
	if _, err := client.ResumeSession(ctx, "sess-2", "/tmp"); err != nil {
		t.Fatalf("ResumeSession failed: %v", err)
	}
	if sawResumeMethod.Load() != "session/load" {
		t.Fatalf("expected session/load for copilot, got %v", sawResumeMethod.Load())
	}
	forked, err := client.ForkSession(ctx, "sess-1", "/tmp")
	if err != nil || forked.ForkedFrom != "sess-1" {
		t.Fatalf("ForkSession failed: %+v err=%v", forked, err)
	}
	copied, err := client.CopyConversation(ctx, "sess-1", "/other")
	if err != nil || copied.CopiedFrom != "sess-1" {
		t.Fatalf("CopyConversation failed: %+v err=%v", copied, err)
	}
	if err := client.SetModel(ctx, "sess-1", "gpt-5", "high"); err != nil {
		t.Fatalf("SetModel failed: %v", err)
	}
	if sawModel.Load() != "gpt-5" {
		t.Fatalf("expected model gpt-5, got %v", sawModel.Load())
	}
	if err := client.Steer(ctx, "sess-1", "focus"); err != nil {
		t.Fatalf("Steer failed: %v", err)
	}
	if !sawSteer.Load() {
		t.Fatalf("expected _session/steering call")
	}
	if err := client.Cancel(ctx, "sess-1"); err != nil {
		t.Fatalf("Cancel failed: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	if !sawCancel.Load() {
		t.Fatalf("expected session/cancel notification")
	}
	// Copilot does not support background task kill.
	if err := client.KillBackgroundTask(ctx, "sess-1", "bg-1"); !errors.Is(err, contracts.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for copilot KillBackgroundTask, got %v", err)
	}
	_ = sawKill.Load()
}

func TestPermissionBridgeDelegationAndFailClosed(t *testing.T) {
	permReq := func(toolCallID string, optMeta json.RawMessage) PermissionRequest {
		return PermissionRequest{
			SessionID: "s1",
			ToolCall:  PermissionToolCall{ToolCallID: toolCallID, Title: "exec"},
			Options: []PermissionOption{
				{OptionID: "allow1", Kind: "allow_once", Meta: optMeta},
				{OptionID: "deny1", Kind: "reject_once"},
			},
		}
	}

	t.Run("allow", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		var hold *approvals.PermissionHold
		bridge := NewPermissionBridge(book, MustDialect(AgentAntigravity), "w-allow", 1,
			WithPermissionPromptNotifier(func(p PermissionPrompt) {
				hold = p.Hold
				_ = book.Answer(p.HoldID, p.IncarnationID, approvals.VerdictAllow)
			}),
		)
		resp := bridge.HandleRequest(context.Background(), permReq("tc1", nil))
		if resp.Outcome.Outcome != "selected" || resp.Outcome.OptionID != "allow1" {
			t.Fatalf("got %+v, want selected allow1", resp)
		}
		if hold.ReplyCount() != 1 {
			t.Fatalf("ReplyCount=%d, want 1", hold.ReplyCount())
		}
	})

	t.Run("deny", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		bridge := NewPermissionBridge(book, MustDialect(AgentAntigravity), "w-deny", 1,
			WithPermissionPromptNotifier(func(p PermissionPrompt) {
				_ = book.Answer(p.HoldID, p.IncarnationID, approvals.VerdictDeny)
			}),
		)
		resp := bridge.HandleRequest(context.Background(), permReq("tc2", nil))
		if resp.Outcome.Outcome != "cancelled" {
			t.Fatalf("got %+v, want cancelled", resp)
		}
	})

	t.Run("stale_incarnation", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		var staleErr error
		bridge := NewPermissionBridge(book, MustDialect(AgentAntigravity), "w-stale", 1,
			WithPermissionPromptNotifier(func(p PermissionPrompt) {
				// Simulate restart advancing incarnation before answer arrives.
				book.MarkRestarted("w-stale")
				staleErr = book.Answer(p.HoldID, p.IncarnationID, approvals.VerdictAllow)
				// Fail-closed hook disconnect settles hold.
				_ = book.HookGone(p.HoldID)
			}),
		)
		resp := bridge.HandleRequest(context.Background(), permReq("tc3", nil))
		if !errors.Is(staleErr, approvals.ErrBindingStale) {
			t.Fatalf("expected ErrBindingStale, got %v", staleErr)
		}
		if resp.Outcome.Outcome != "cancelled" {
			t.Fatalf("got %+v, want cancelled", resp)
		}
	})

	t.Run("person_only_refuses_full_access", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		var personOnlyErr error
		bridge := NewPermissionBridge(book, MustDialect(AgentAntigravity), "w-po", 1,
			WithPermissionFullAccess(true),
			WithPermissionPromptNotifier(func(p PermissionPrompt) {
				if !p.PersonOnly {
					t.Errorf("expected PersonOnly=true for agy security warning")
				}
				personOnlyErr = book.Answer(p.HoldID, p.IncarnationID, approvals.VerdictAllow)
				_ = book.Answer(p.HoldID, p.IncarnationID, approvals.VerdictDeny)
			}),
		)
		resp := bridge.HandleRequest(context.Background(), permReq("tc4", json.RawMessage(`{"agy.security.warning":{"message":"risky"}}`)))
		if !errors.Is(personOnlyErr, approvals.ErrPersonOnlyRequired) {
			t.Fatalf("expected ErrPersonOnlyRequired, got %v", personOnlyErr)
		}
		if resp.Outcome.Outcome != "cancelled" {
			t.Fatalf("got %+v, want cancelled", resp)
		}
	})

	t.Run("budget_timeout", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		var hold *approvals.PermissionHold
		bridge := NewPermissionBridge(book, MustDialect(AgentAntigravity), "w-to", 1,
			WithPermissionBudgetOverride(30*time.Millisecond),
			WithPermissionPromptNotifier(func(p PermissionPrompt) {
				hold = p.Hold
			}),
		)
		resp := bridge.HandleRequest(context.Background(), permReq("tc5", nil))
		if resp.Outcome.Outcome != "cancelled" {
			t.Fatalf("got %+v, want cancelled on timeout", resp)
		}
		if hold.Status().Kind != approvals.HoldTimedOut || hold.ReplyCount() != 1 {
			t.Fatalf("unexpected hold state: %+v replyCount=%d", hold.Status(), hold.ReplyCount())
		}
	})

	t.Run("ctx_cancel_and_concurrent_race", func(t *testing.T) {
		book := approvals.NewApprovalBook()
		bridge := NewPermissionBridge(book, MustDialect(AgentHermes), "w-race", 1,
			WithPermissionPromptNotifier(func(p PermissionPrompt) {
				go func() {
					_ = book.Answer(p.HoldID, p.IncarnationID, approvals.VerdictAllow)
					_ = book.Answer(p.HoldID, p.IncarnationID, approvals.VerdictDeny)
					_ = book.HookGone(p.HoldID)
				}()
			}),
		)
		var wg sync.WaitGroup
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				resp := bridge.HandleRequest(context.Background(), permReq(fmt.Sprintf("tc-%d", idx), nil))
				if resp.Outcome.Outcome != "selected" {
					t.Errorf("req %d expected selected, got %+v", idx, resp)
				}
			}(i)
		}
		wg.Wait()

		// Context cancel settles fail-closed.
		cctx, ccancel := context.WithCancel(context.Background())
		ccancel()
		if resp := bridge.HandleRequest(cctx, permReq("tc-cancel", nil)); resp.Outcome.Outcome != "cancelled" {
			t.Fatalf("expected cancelled on pre-cancelled ctx, got %+v", resp)
		}
	})
}

func TestRateLimitAndBillingClassifiers(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)

	if !IsProviderBillingRefusal("Insufficient balance on account") {
		t.Fatalf("expected billing refusal")
	}
	if !IsProviderBillingRefusal("x-ratelimit-limit-requests: 0") {
		t.Fatalf("expected zero-allowance billing refusal")
	}
	if IsProviderBillingRefusal("Rate limit exceeded. Resets in 2h30m.") {
		t.Fatalf("resettable limit must not classify as billing refusal")
	}

	wait, ok := ParseProviderResetWait("Please retry in 2h30m15s")
	if !ok || wait != 2*time.Hour+30*time.Minute+15*time.Second {
		t.Fatalf("got wait=%v ok=%v", wait, ok)
	}
	if w, ok := ParseProviderResetWait("Resets in 3 hours, and 5 minutes."); !ok || w != 3*time.Hour+5*time.Minute {
		t.Fatalf("got wait=%v ok=%v", w, ok)
	}
	if w, ok := ParseProviderResetWait("Try again in ~500ms"); !ok || w != 500*time.Millisecond {
		t.Fatalf("got wait=%v ok=%v", w, ok)
	}
	if _, ok := ParseProviderResetWait("Resets in 2 months"); ok {
		t.Fatalf("must not match '2 months' as '2m'")
	}

	agyNotice := "\u26a0 Individual quota reached. Resets in 1h."
	if !IsAntigravityQuotaNotice(agyNotice) {
		t.Fatalf("expected antigravity quota notice")
	}
	fc := ClassifyAntigravityQuota(429, agyNotice, nil, now)
	if fc.Kind != RateLimitResettable || !fc.HasResetAt || fc.ResetsAtMs != now.Add(time.Hour).UnixMilli() {
		t.Fatalf("unexpected antigravity classification: %+v", fc)
	}

	dfc := ClassifyDevinRateLimit(429, "Your weekly usage quota has been exhausted. Resets at 14:30 UTC", nil, now)
	if dfc.Kind != RateLimitResettable || !dfc.Weekly || !dfc.HasResetAt {
		t.Fatalf("unexpected devin classification: %+v", dfc)
	}

	ofc := ClassifyOmpRateLimit(0, "429 usage_limit_reached retry-after-ms=5000", nil, now)
	if ofc.Kind != RateLimitResettable || !ofc.HasResetAt || ofc.ResetsAtMs != now.Add(5*time.Second).UnixMilli() {
		t.Fatalf("unexpected omp classification: %+v", ofc)
	}
	ofcAuth := ClassifyOmpRateLimit(0, "No API key found for openai", nil, now)
	if ofcAuth.Kind != RateLimitAuthRequired || !ofcAuth.NotSignedIn {
		t.Fatalf("unexpected omp auth classification: %+v", ofcAuth)
	}

	models := ParseQoderCnModelListing("MODEL\n-----\nAuto (auto)\nQwen Coder (qwen-coder)\nbare-model\n")
	if !slices.Equal(models, []string{"auto", "qwen-coder", "bare-model"}) {
		t.Fatalf("unexpected qoder-cn models: %v", models)
	}
}

type fakeTextTaskProc struct {
	stdout      *io.PipeReader
	stdoutW     *io.PipeWriter
	stdinClosed atomic.Bool
	stopped     atomic.Bool
	waited      atomic.Bool
	done        chan struct{}
	once        sync.Once
}

func newFakeTextTaskProc(readyLine string) *fakeTextTaskProc {
	r, w := io.Pipe()
	p := &fakeTextTaskProc{stdout: r, stdoutW: w, done: make(chan struct{})}
	go func() {
		if readyLine != "" {
			_, _ = fmt.Fprintln(w, readyLine)
		}
	}()
	return p
}

func (f *fakeTextTaskProc) Stdout() io.Reader  { return f.stdout }
func (f *fakeTextTaskProc) CloseStdin() error  { f.stdinClosed.Store(true); return nil }
func (f *fakeTextTaskProc) Stop(context.Context) error {
	f.stopped.Store(true)
	f.once.Do(func() {
		_ = f.stdoutW.Close()
		close(f.done)
	})
	return nil
}
func (f *fakeTextTaskProc) Wait() error {
	<-f.done
	f.waited.Store(true)
	return nil
}

func TestOpenCodeTextTaskLifecycle(t *testing.T) {
	// Reject non-loopback URLs.
	if _, err := ValidateOpenCodeLoopbackURL("http://evil.example.com:8080"); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected non-loopback rejection, got %v", err)
	}
	if _, err := ValidateOpenCodeLoopbackURL("https://127.0.0.1:8080"); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected non-http rejection, got %v", err)
	}

	t.Run("v1_success_and_cleanup", func(t *testing.T) {
		var mu sync.Mutex
		var calls []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			calls = append(calls, r.Method+" "+r.URL.Path)
			mu.Unlock()
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/session":
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "oc-1"})
			case r.Method == http.MethodPost && r.URL.Path == "/session/oc-1/message":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"info":  map[string]any{"id": "m1"},
					"parts": []map[string]any{{"type": "text", "text": "feat: add ACP client"}},
				})
			case r.Method == http.MethodDelete && r.URL.Path == "/session/oc-1":
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		proc := newFakeTextTaskProc("opencode server listening on " + srv.URL)
		res, err := RunOpenCodeTextTask(context.Background(), OpenCodeTextTaskOptions{
			Version: OpenCodeV1,
			Prompt:  "Generate commit title",
			Spawn: func(context.Context, TextTaskSpawnRequest) (ManagedTextTaskProcess, error) {
				return proc, nil
			},
		})
		if err != nil {
			t.Fatalf("RunOpenCodeTextTask v1 failed: %v", err)
		}
		if res.Text != "feat: add ACP client" || res.SessionID != "oc-1" {
			t.Fatalf("unexpected v1 result: %+v", res)
		}
		if !proc.stopped.Load() || !proc.waited.Load() || !proc.stdinClosed.Load() {
			t.Fatalf("child process not cleanly closed")
		}
		if _, err := os.Stat(res.TempDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temp dir %q leaked after completion", res.TempDir)
		}
		if !slices.Contains(calls, "DELETE /session/oc-1") {
			t.Fatalf("expected session DELETE cleanup, calls=%v", calls)
		}
	})

	t.Run("v2_http_failure_aborts_and_cleans_up", func(t *testing.T) {
		var mu sync.Mutex
		var calls []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			calls = append(calls, r.Method+" "+r.URL.Path)
			mu.Unlock()
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/session":
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"id": "oc-2"}})
			case r.Method == http.MethodPost && r.URL.Path == "/api/session/oc-2/prompt":
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("boom"))
			default:
				w.WriteHeader(http.StatusOK)
			}
		}))
		defer srv.Close()

		proc := newFakeTextTaskProc(fmt.Sprintf(`{"url":%q}`, srv.URL))
		var capturedDir string
		_, err := RunOpenCodeTextTask(context.Background(), OpenCodeTextTaskOptions{
			Version: OpenCodeV2,
			Prompt:  "fail please",
			Spawn: func(_ context.Context, req TextTaskSpawnRequest) (ManagedTextTaskProcess, error) {
				capturedDir = req.Dir
				return proc, nil
			},
		})
		if err == nil {
			t.Fatalf("expected error on HTTP 500")
		}
		if !proc.stopped.Load() || !proc.waited.Load() {
			t.Fatalf("expected child process stopped & waited on failure")
		}
		if _, err := os.Stat(capturedDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temp dir %q leaked on HTTP failure", capturedDir)
		}
		if !slices.Contains(calls, "POST /api/session/oc-2/interrupt") || !slices.Contains(calls, "DELETE /api/session/oc-2") {
			t.Fatalf("expected interrupt+delete on failure, calls=%v", calls)
		}
	})

	t.Run("ctx_cancel_kills_process_and_removes_tempdir", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		proc := newFakeTextTaskProc("") // never prints ready line
		var capturedDir string
		go func() {
			time.Sleep(40 * time.Millisecond)
			cancel()
		}()
		_, err := RunOpenCodeTextTask(ctx, OpenCodeTextTaskOptions{
			Version: OpenCodeV1,
			Prompt:  "cancel me",
			Spawn: func(_ context.Context, req TextTaskSpawnRequest) (ManagedTextTaskProcess, error) {
				capturedDir = req.Dir
				return proc, nil
			},
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if !proc.stopped.Load() || !proc.waited.Load() {
			t.Fatalf("expected child process killed on ctx cancel")
		}
		if _, err := os.Stat(capturedDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temp dir %q leaked on ctx cancel", capturedDir)
		}
	})
}

func TestAntigravityMultiAccountAndHomeIsolation(t *testing.T) {
	tmp := t.TempDir()
	userHome := filepath.Join(tmp, "user")
	stateDir := filepath.Join(tmp, "state")

	hostHome := ResolveAntigravityHome(userHome, stateDir, "", AgyAuthOAuthPersonal)
	if hostHome.IsOrcaHome || hostHome.Path != filepath.Join(userHome, ".gemini") {
		t.Fatalf("unexpected host home: %+v", hostHome)
	}
	if args := AntigravityOrcaHomeArgs(hostHome); args != nil {
		t.Fatalf("host home should not emit --gemini-dir, got %v", args)
	}

	acctA := ResolveAntigravityHome(userHome, stateDir, "acct-a", AgyAuthOAuthPersonal)
	acctB := ResolveAntigravityHome(userHome, stateDir, "acct-b", AgyAuthGeminiAPIKey)
	if !acctA.IsOrcaHome || !acctB.IsOrcaHome || acctA.Path == acctB.Path {
		t.Fatalf("distinct accounts must isolate homes: A=%+v B=%+v", acctA, acctB)
	}
	if !slices.Equal(AntigravityOrcaHomeArgs(acctA), []string{"--gemini-dir", acctA.Path, "--app-data-dir", AntigravityACPHomeSubdir}) {
		t.Fatalf("unexpected Orca home args: %v", AntigravityOrcaHomeArgs(acctA))
	}

	// Scrubbing prevents GEMINI_API_KEY bleed into Google-OAuth Orca home.
	scrubbed := ScrubAntigravityEnv(map[string]string{
		"GEMINI_API_KEY":             "host-secret",
		"agy_cli_disable_auto_update": "false",
	}, acctA, true)
	if _, leaked := scrubbed["GEMINI_API_KEY"]; leaked {
		t.Fatalf("GEMINI_API_KEY leaked into Google-OAuth Orca home")
	}
	if _, dup := scrubbed["agy_cli_disable_auto_update"]; dup {
		t.Fatalf("alternate-case updater key was not scrubbed on Windows")
	}
	if scrubbed["AGY_CLI_DISABLE_AUTO_UPDATE"] != "true" || scrubbed["GEMINI_HOME"] != acctA.Path || scrubbed["HOME"] != acctA.Path {
		t.Fatalf("unexpected scrubbed env: %v", scrubbed)
	}

	// Quota group classification.
	if g := ClassifyAntigravityQuotaGroup("google/gemini-2.5-pro"); g != AgyQuotaGemini {
		t.Fatalf("got %s, want gemini", g)
	}
	if g := ClassifyAntigravityQuotaGroup("anthropic/claude-opus-4"); g != AgyQuota3P {
		t.Fatalf("got %s, want 3p", g)
	}
	if g := ClassifyAntigravityQuotaGroup("custom-model"); g != AgyQuotaAll {
		t.Fatalf("got %s, want all", g)
	}

	// Non-Google auth state (missing=google, modelProvider=nonGoogle, corrupt=unusable).
	if st := ReadNonGoogleAuthState(acctA); st != AuthStateGoogle {
		t.Fatalf("missing settings should be google, got %s", st)
	}
	settingsDir := filepath.Join(acctB.Path, AntigravityACPHomeSubdir)
	if err := os.MkdirAll(settingsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(settingsDir, "settings.json"), []byte(`{"modelProvider":"gemini"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if st := ReadNonGoogleAuthState(acctB); st != AuthStateNonGoogle {
		t.Fatalf("expected nonGoogle, got %s", st)
	}
	pres := CheckCredentialPresence(acctB, map[string]string{"GEMINI_API_KEY": "k"})
	if !pres.HasAPIKeyEnv || !pres.HasSettings || pres.HasOAuthToken {
		t.Fatalf("unexpected credential presence: %+v", pres)
	}
	if err := os.WriteFile(filepath.Join(settingsDir, "settings.json"), []byte(`{corrupt`), 0o600); err != nil {
		t.Fatal(err)
	}
	if st := ReadNonGoogleAuthState(acctB); st != AuthStateUnusable {
		t.Fatalf("corrupt settings must fail closed as unusable, got %s", st)
	}

	// Stranded login detection requires empty marker file.
	slotsDir := filepath.Join(tmp, "slots")
	strandedDir := filepath.Join(slotsDir, "slot-1")
	normalDir := filepath.Join(slotsDir, "slot-2")
	_ = os.MkdirAll(strandedDir, 0o700)
	_ = os.MkdirAll(normalDir, 0o700)
	_ = os.WriteFile(filepath.Join(strandedDir, AntigravityTokenFileName), []byte("tok"), 0o600)
	_ = os.WriteFile(filepath.Join(strandedDir, AntigravityNoLoginMarker), []byte(""), 0o600)
	_ = os.WriteFile(filepath.Join(normalDir, AntigravityTokenFileName), []byte("tok"), 0o600)

	stranded, err := DetectStrandedLogins(slotsDir)
	if err != nil {
		t.Fatalf("DetectStrandedLogins failed: %v", err)
	}
	if len(stranded) != 1 || stranded[0].SlotDir != strandedDir {
		t.Fatalf("expected only slot-1 stranded, got %+v", stranded)
	}

	// Account-to-process tracker & restart selection preservation under -race.
	tracker := NewAntigravityAccountProcessTracker()
	tracker.SelectAccount("acct-a")
	tracker.TrackProcess(101, "acct-a", true)
	tracker.TrackProcess(102, "acct-b", false)
	if !tracker.HasTrackedProcess("acct-a") || !tracker.OtherAccountRunning("acct-a") {
		t.Fatalf("expected acct-b detected as other running account")
	}
	gen := tracker.BeginSwitch("acct-b")
	if tracker.ConfirmSwitch(gen - 1) {
		t.Fatalf("stale switch generation must not confirm")
	}
	if !tracker.ConfirmSwitch(gen) {
		t.Fatalf("matching switch generation must confirm")
	}
	if tracker.RestoreSelection() != "acct-b" {
		t.Fatalf("expected restart selection acct-b, got %q", tracker.RestoreSelection())
	}
	tracker.MarkExited(102)
	if tracker.HasTrackedProcess("acct-b") {
		t.Fatalf("expected exited PID removed")
	}
}

func TestSharedServerPool(t *testing.T) {
	pool := NewSharedServerPool()
	var creates atomic.Int32
	factory := func() (Transport, error) {
		creates.Add(1)
		r, w := io.Pipe()
		return NewPipeTransport(r, w, 1024), nil
	}
	t1, err := pool.Acquire("grok:/home/a", factory)
	if err != nil {
		t.Fatal(err)
	}
	t2, err := pool.Acquire("grok:/home/a", factory)
	if err != nil {
		t.Fatal(err)
	}
	if t1 != t2 || creates.Load() != 1 || pool.Len() != 1 {
		t.Fatalf("expected pooled reuse: creates=%d len=%d", creates.Load(), pool.Len())
	}
	_ = pool.Release("grok:/home/a")
	if pool.Len() != 1 {
		t.Fatalf("expected pool entry retained while refcount > 0")
	}
	_ = pool.Release("grok:/home/a")
	if pool.Len() != 0 {
		t.Fatalf("expected pool entry removed at refcount 0")
	}
	_, _ = pool.Acquire("grok:/home/b", factory)
	if err := pool.CloseAll(); err != nil || pool.Len() != 0 {
		t.Fatalf("CloseAll failed: err=%v len=%d", err, pool.Len())
	}
}

func TestDialectHooksToolNormalizationAndQuestions(t *testing.T) {
	// antigravity tool input/output normalization.
	agy := MustDialect(AgentAntigravity)
	rawTool := json.RawMessage(`{"rawInput":{"CommandLine":"ls -la","WorkingDirectory":"/repo"},"rawOutput":{"combinedOutput":"ok","exit_code":0}}`)
	norm := agy.NormalizeTool(rawTool)
	if !strings.Contains(string(norm), `"command":"ls -la"`) || !strings.Contains(string(norm), `"stdout":"ok"`) || !strings.Contains(string(norm), `"exitCode":0`) {
		t.Fatalf("unexpected normalized antigravity tool: %s", norm)
	}

	// qwen-code detached informational request settlement.
	qwen := MustDialect(AgentQwenCode)
	settled, ok := qwen.SettleRequest("craft/drainMidTurnQueue", nil)
	if !ok || settled == nil {
		t.Fatalf("expected qwen-code to settle craft/drainMidTurnQueue")
	}

	// cursor question parsing and plan settlement.
	cursor := MustDialect(AgentCursor)
	q, ok := cursor.ParseQuestion("cursor/ask_question", json.RawMessage(`{"questions":[{"id":"q1","prompt":"Pick one","allowMultiple":false,"options":[{"id":"a","label":"A"}]}]}`))
	if !ok || q == nil || q.Question != "Pick one" || len(q.Options) != 1 {
		t.Fatalf("unexpected cursor question: %+v ok=%v", q, ok)
	}
	planSettled, ok := cursor.SettleRequest("cursor/create_plan", json.RawMessage(`{"plan":"Step 1"}`))
	if !ok || planSettled.Plan != "Step 1" {
		t.Fatalf("unexpected cursor plan settlement: %+v ok=%v", planSettled, ok)
	}

	// omp context report parsing.
	omp := MustDialect(AgentOMP)
	rep := omp.ParseContextReport("Context usage: 12,500 / 100,000 tokens (13%)")
	if rep == nil || rep.UsedTokens != 12500 || rep.WindowTokens != 100000 || rep.Percentage != 13 {
		t.Fatalf("unexpected omp context report: %+v", rep)
	}
}
