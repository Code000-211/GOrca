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

	// Invalid JSON / unknown fields rejected with 400.
	req, _ = http.NewRequest(http.MethodPost, srv.URL(), strings.NewReader(`{"paneKey":"p1","bogus":1}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Orca-Hook-Token", srv.Token())
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST unknown field failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown JSON field, got %d", resp.StatusCode)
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
