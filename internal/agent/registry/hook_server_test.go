package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/acp"
	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/contracts"
)

func startTestHookServer(t *testing.T, cfg HookServerConfig) *HookServer {
	t.Helper()
	srv, err := NewHookServer(cfg)
	if err != nil {
		t.Fatalf("NewHookServer failed: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Close(ctx)
	})
	return srv
}

func TestHookServerAuthAndLimits(t *testing.T) {
	srv := startTestHookServer(t, HookServerConfig{
		Token:        "super-secret-daemon-token",
		MaxBodyBytes: 256,
	})

	// Must bind strictly to loopback 127.0.0.1.
	if !strings.HasPrefix(srv.Addr(), "127.0.0.1:") {
		t.Fatalf("expected loopback bind 127.0.0.1:*, got %q", srv.Addr())
	}

	client := &http.Client{Timeout: 5 * time.Second}

	// GET rejected with 405.
	resp, err := client.Get(srv.URL())
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", resp.StatusCode)
	}

	// Missing token rejected with 401.
	resp, err = client.Post(srv.URL(), "application/json", strings.NewReader(`{"paneKey":"p1"}`))
	if err != nil {
		t.Fatalf("POST without auth failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	// Wrong token rejected with 401.
	req, _ := http.NewRequest(http.MethodPost, srv.URL(), strings.NewReader(`{"paneKey":"p1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer wrong-token")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST wrong token failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", resp.StatusCode)
	}

	// Unsupported Content-Type rejected with 415.
	req, _ = http.NewRequest(http.MethodPost, srv.URL(), strings.NewReader(`paneKey=p1`))
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("Authorization", "Bearer "+srv.Token())
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST text/plain failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for text/plain, got %d", resp.StatusCode)
	}

	// Oversized payload rejected with 413.
	big := `{"paneKey":"` + strings.Repeat("a", 512) + `"}`
	req, _ = http.NewRequest(http.MethodPost, srv.URL(), strings.NewReader(big))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+srv.Token())
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST oversized failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", resp.StatusCode)
	}

	// Malformed JSON rejected with 400.
	req, _ = http.NewRequest(http.MethodPost, srv.URL(), strings.NewReader(`{invalid-json`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Orca-Hook-Token", srv.Token())
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST malformed JSON failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for malformed JSON, got %d", resp.StatusCode)
	}

	// Empty paneKey accepted but tracked as unattributed.
	req, _ = http.NewRequest(http.MethodPost, srv.URL()+"/muse", strings.NewReader(`{"event":"PreToolUse"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+srv.Token())
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST empty paneKey failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || srv.UnattributedCount() != 1 {
		t.Fatalf("expected 200 and unattributed=1, got status=%d count=%d", resp.StatusCode, srv.UnattributedCount())
	}
}

func TestHookServerLifecycleAndPermissionHold(t *testing.T) {
	store := NewAgentStatusStore()
	book := approvals.NewApprovalBook()

	holdCh := make(chan *approvals.PermissionHold, 1)
	srv := startTestHookServer(t, HookServerConfig{
		Store:         store,
		Approvals:     book,
		PermissionTTL: 2 * time.Second,
		OnPermission: func(hold *approvals.PermissionHold, _ HookPayload) {
			holdCh <- hold
		},
	})

	post := func(path string, payload HookPayload) HookResponse {
		t.Helper()
		b, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, srv.URL()+path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+srv.Token())
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s failed: %v", path, err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s returned %d: %s", path, resp.StatusCode, string(body))
		}
		var out HookResponse
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		return out
	}

	// Normal lifecycle event updates status store.
	res := post("/openclaude", HookPayload{
		Event:         "PreToolUse",
		PaneKey:       "t1:l1",
		IncarnationID: 3,
	})
	if !res.Accepted || !res.Applied {
		t.Fatalf("expected accepted+applied, got %+v", res)
	}
	entry, ok := store.Get("t1:l1")
	if !ok || entry.State != AgentStateWorking || entry.ProviderID != ProviderOpenClaude {
		t.Fatalf("unexpected store entry: %+v ok=%v", entry, ok)
	}

	// PermissionRequest blocks until T-09 ApprovalBook answers.
	done := make(chan HookResponse, 1)
	go func() {
		done <- post("/qoder", HookPayload{
			Event:         "PermissionRequest",
			PaneKey:       "t1:l1",
			IncarnationID: 3,
			HoldID:        "hold-1",
		})
	}()

	select {
	case hold := <-holdCh:
		if err := book.Answer(hold.ID(), 3, approvals.VerdictAllow); err != nil {
			t.Fatalf("Answer failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for permission hold registration")
	}

	permRes := <-done
	if permRes.Decision != contracts.ApprovalAllow {
		t.Fatalf("expected allow decision, got %+v", permRes)
	}

	// SessionEnd tombstones the pane and blocks stale replay.
	exitRes := post("/qoder", HookPayload{
		Event:         "SessionEnd",
		PaneKey:       "t1:l1",
		IncarnationID: 3,
		EndedByUser:   true,
	})
	if !exitRes.Accepted || !exitRes.Applied {
		t.Fatalf("expected exit applied, got %+v", exitRes)
	}
	replayRes := post("/qoder", HookPayload{
		Event:         "PreToolUse",
		PaneKey:       "t1:l1",
		IncarnationID: 3,
	})
	if replayRes.Applied {
		t.Fatalf("expected stale post-exit hook to be dropped, got %+v", replayRes)
	}
}

func TestHookServerConcurrentIngestionRace(t *testing.T) {
	srv := startTestHookServer(t, HookServerConfig{})
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				b, _ := json.Marshal(HookPayload{
					Event:         "PreToolUse",
					PaneKey:       "race-pane",
					IncarnationID: 1,
				})
				req, _ := http.NewRequest(http.MethodPost, srv.URL()+"/zcode", bytes.NewReader(b))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer "+srv.Token())
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Errorf("concurrent POST failed: %v", err)
					return
				}
				_ = resp.Body.Close()
			}
		}(g)
	}
	wg.Wait()
}

func TestHookServerRealPayloadsAndProviders(t *testing.T) {
	store := NewAgentStatusStore()
	book := approvals.NewApprovalBook()

	type captured struct {
		hold    *approvals.PermissionHold
		payload HookPayload
	}
	permCh := make(chan captured, 4)
	srv := startTestHookServer(t, HookServerConfig{
		Store:         store,
		Approvals:     book,
		PermissionTTL: 150 * time.Millisecond,
		OnPermission: func(hold *approvals.PermissionHold, payload HookPayload) {
			permCh <- captured{hold: hold, payload: payload}
		},
	})

	postRaw := func(path string, body string, headers map[string]string) (int, HookResponse) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, srv.URL()+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+srv.Token())
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s failed: %v", path, err)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, _ := io.ReadAll(resp.Body)
		var out HookResponse
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("POST %s decode response %q: %v", path, string(raw), err)
		}
		return resp.StatusCode, out
	}

	// 1. Real Claude Code hook payload with extra/unknown fields succeeds on /hook/claude.
	claudeBody := `{
		"paneKey": "pane-claude",
		"session_id": "sess-claude-1",
		"hook_event_name": "PreToolUse",
		"tool_name": "Bash",
		"tool_input": {"command": "ls -la"},
		"tool_use_id": "tu-life-1",
		"cwd": "/repo",
		"transcript_path": "/home/u/.claude/t.jsonl",
		"permission_mode": "default",
		"prompt_id": "pr-1",
		"stop_hook_active": false,
		"future_field": {"nested": [1, 2, 3]}
	}`
	status, res := postRaw("/claude", claudeBody, nil)
	if status != http.StatusOK || !res.Accepted || !res.Applied {
		t.Fatalf("POST /claude got (%d, %+v), want (200, accepted+applied)", status, res)
	}
	entry, ok := store.Get("pane-claude")
	if !ok || entry.ProviderID != "claude" || entry.State != AgentStateWorking || entry.ProviderKey.ProviderSessionID != "sess-claude-1" {
		t.Fatalf("unexpected claude store entry: %+v ok=%v", entry, ok)
	}

	// 2. Real Codex hook payload with Codex-specific unknown fields and non-object tool_input succeeds on /hook/codex.
	codexBody := `{
		"paneKey": "pane-codex",
		"session_id": "sess-codex-1",
		"hook_event_name": "PreToolUse",
		"tool_name": "shell",
		"tool_input": "echo hi",
		"turn_id": "turn-7",
		"input_messages": ["hello"]
	}`
	status, res = postRaw("/codex", codexBody, nil)
	if status != http.StatusOK || !res.Accepted || !res.Applied {
		t.Fatalf("POST /codex got (%d, %+v), want (200, accepted+applied)", status, res)
	}
	if entry, ok := store.Get("pane-codex"); !ok || entry.ProviderID != "codex" {
		t.Fatalf("unexpected codex store entry: %+v ok=%v", entry, ok)
	}

	// 3. pi, micropi, and all 22 ACP dialect IDs are accepted on /hook/<provider>.
	ids := append([]string{"pi", "micropi"}, func() []string {
		all := acp.AllAgentIDs()
		out := make([]string, len(all))
		for i, id := range all {
			out[i] = string(id)
		}
		return out
	}()...)
	for _, id := range ids {
		status, res = postRaw("/"+id, `{"paneKey":"p-`+id+`","hook_event_name":"SessionStart"}`, nil)
		if status != http.StatusOK || !res.Accepted {
			t.Fatalf("POST /%s got (%d, %+v), want (200, accepted)", id, status, res)
		}
	}
	if entry, ok := store.Get("p-micropi"); !ok || entry.ProviderID != "micropi" || entry.State != AgentStateIdle {
		t.Fatalf("unexpected micropi store entry: %+v ok=%v", entry, ok)
	}

	// Unknown provider slug still fails closed with 400 unknown_provider.
	status, res = postRaw("/not-a-real-provider", `{"paneKey":"p-bad","hook_event_name":"SessionStart"}`, nil)
	if status != http.StatusBadRequest || res.Reason != "unknown_provider" {
		t.Fatalf("POST /not-a-real-provider got (%d, %+v), want (400, unknown_provider)", status, res)
	}

	// 4. Deciding PreToolUse registers a real ApprovalBook hold using tool_use_id and blocks until answered.
	decidingPre := `{
		"paneKey": "pane-dec",
		"incarnationId": 5,
		"session_id": "sess-dec-1",
		"hook_event_name": "PreToolUse",
		"tool_name": "Bash",
		"tool_input": {"command": "git status"},
		"tool_use_id": "tu-pre-1",
		"cwd": "/work",
		"transcript_path": "/tmp/tr.jsonl",
		"permission_mode": "ask",
		"prompt_id": "pr-9"
	}`
	done := make(chan HookResponse, 1)
	go func() {
		st, out := postRaw("/claude", decidingPre, map[string]string{
			HookDecisionHeader: "claude-pre-tool-use-v1",
		})
		if st != http.StatusOK {
			t.Errorf("deciding PreToolUse status = %d, want 200", st)
		}
		done <- out
	}()
	select {
	case c := <-permCh:
		if c.hold.ID() != "tu-pre-1" {
			t.Fatalf("hold ID = %q, want tu-pre-1", c.hold.ID())
		}
		if c.payload.SessionID != "sess-dec-1" || c.payload.ToolName != "Bash" || c.payload.CWD != "/work" ||
			c.payload.TranscriptPath != "/tmp/tr.jsonl" || c.payload.PermissionMode != "ask" || c.payload.PromptID != "pr-9" ||
			string(c.payload.ToolInput) != `{"command": "git status"}` {
			t.Fatalf("deciding payload fields lost: %+v", c.payload)
		}
		if err := book.Answer("tu-pre-1", 5, approvals.VerdictAllow); err != nil {
			t.Fatalf("book.Answer failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for deciding PreToolUse hold")
	}
	decRes := <-done
	if decRes.Decision != contracts.ApprovalAllow {
		t.Fatalf("deciding PreToolUse got %+v, want allow", decRes)
	}

	// 5. Deciding PreToolUse timeout fails closed to deny.
	status, timeoutRes := postRaw("/claude", `{
		"paneKey": "pane-timeout",
		"incarnationId": 1,
		"hook_event_name": "PreToolUse",
		"tool_name": "Bash",
		"tool_use_id": "tu-timeout-1"
	}`, map[string]string{
		HookDecisionHeader: "claude-pre-tool-use-v1",
	})
	if status != http.StatusOK || timeoutRes.Decision != contracts.ApprovalDeny || timeoutRes.Reason != "timed_out" {
		t.Fatalf("timeout PreToolUse got (%d, %+v), want (200, deny, timed_out)", status, timeoutRes)
	}
}
