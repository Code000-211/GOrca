package chat

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/store"
)

func TestClaudeJSONLScannerIncrementalAndMalformed(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()

	// Missing directory returns empty slice without error.
	emptyScanner := NewClaudeJSONLScanner(home)
	if recs, err := emptyScanner.Scan(ctx); err != nil || len(recs) != 0 {
		t.Fatalf("expected empty scan on missing dir, got len=%d err=%v", len(recs), err)
	}

	projDir := filepath.Join(home, ".claude", "projects", "repo-a")
	usageDir := filepath.Join(home, ".claude", "usage")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatalf("mkdir projDir: %v", err)
	}
	if err := os.MkdirAll(usageDir, 0o755); err != nil {
		t.Fatalf("mkdir usageDir: %v", err)
	}

	oversized := `{"message":{"id":"big","model":"claude-sonnet-4-5","usage":{"input_tokens":1,"output_tokens":1}},"pad":"` + strings.Repeat("x", 2048) + `"}`
	sessFile := filepath.Join(projDir, "session-1.jsonl")
	initialLines := strings.Join([]string{
		// Non-usage user message (ignored cleanly).
		`{"type":"user","sessionId":"s-claude-1","timestamp":"2026-12-20T10:00:00Z","message":{"role":"user","content":"hi"}}`,
		// Valid assistant message with cache tokens + 1h cache + costUSD.
		`{"type":"assistant","uuid":"u1","requestId":"r1","sessionId":"s-claude-1","timestamp":"2026-12-20T10:01:00Z","costUSD":0.25,"message":{"id":"m1","model":"claude-sonnet-4-5","usage":{"input_tokens":1000,"output_tokens":200,"cache_creation_input_tokens":500,"cache_read_input_tokens":300,"cache_creation":{"ephemeral_1h_input_tokens":100}}}}`,
		// Malformed JSON line.
		`{not-valid-json`,
		// Oversized line exceeding custom maxLineBytes=1024.
		oversized,
		// Valid entry without trailing newline (partial line test).
		`{"type":"assistant","uuid":"u2","requestId":"r2","sessionId":"s-claude-1","timestamp":"2026-12-20T10:02:00Z","message":{"id":"m2","model":"claude-opus-4-6","usage":{"input_tokens":500,"output_tokens":100}}}`,
	}, "\n")
	if err := os.WriteFile(sessFile, []byte(initialLines), 0o600); err != nil {
		t.Fatalf("write sessFile: %v", err)
	}

	usageFile := filepath.Join(usageDir, "daily.jsonl")
	usageLine := `{"sessionId":"s-claude-2","uuid":"u3","model":"claude-sonnet-4-5","timestamp":"2026-12-20T11:00:00Z","costUSD":0.10,"usage":{"input_tokens":400,"output_tokens":50}}` + "\n"
	if err := os.WriteFile(usageFile, []byte(usageLine), 0o600); err != nil {
		t.Fatalf("write usageFile: %v", err)
	}

	st := openTestStore(t)
	svc, err := NewUsageService(st)
	if err != nil {
		t.Fatalf("NewUsageService: %v", err)
	}
	scanner := NewClaudeJSONLScanner(home).WithMaxLineBytes(1024)
	if err := svc.RegisterScanner(UsageClaude, scanner); err != nil {
		t.Fatalf("RegisterScanner: %v", err)
	}

	// First scan reads both files.
	scanState, err := svc.Refresh(ctx, UsageClaude)
	if err != nil {
		t.Fatalf("Refresh 1: %v", err)
	}
	if scanState.RecordCount != 3 {
		t.Fatalf("expected 3 records, got %+v", scanState)
	}
	stats := scanner.Stats()
	if stats.FilesScanned != 2 || stats.MalformedLines != 1 || stats.OversizedLines != 1 {
		t.Fatalf("unexpected scanner stats: %+v", stats)
	}

	sum, err := svc.GetSummary(ctx, UsageFilter{Provider: UsageClaude})
	if err != nil {
		t.Fatalf("GetSummary: %v", err)
	}
	if sum.Tokens.InputTokens != 1900 || sum.Tokens.OutputTokens != 350 ||
		sum.Tokens.CacheWriteTokens != 500 || sum.Tokens.CacheReadTokens != 300 ||
		sum.Tokens.CacheWrite1hTokens != 100 {
		t.Fatalf("unexpected token totals: %+v", sum.Tokens)
	}
	// Expected cost: m1 reported 0.25 + m2 opus-4-6 (500*5 + 100*25)/1e6=0.005 + u3 reported 0.10 = 0.355
	if diffAbs(sum.EstimatedCost, 0.355) > 1e-9 {
		t.Fatalf("expected cost 0.355, got %v", sum.EstimatedCost)
	}

	// Second scan skips both unchanged files via watermark.
	if recs, err := scanner.Scan(ctx); err != nil || len(recs) != 0 {
		t.Fatalf("expected 0 records on unchanged watermark rescan, got len=%d err=%v", len(recs), err)
	}
	if scanner.Stats().FilesSkipped != 2 {
		t.Fatalf("expected 2 skipped files, got %+v", scanner.Stats())
	}

	// Append a new entry (touch mtime + size changes) and verify incremental ingestion without double-counting.
	extra := "\n" + `{"type":"assistant","uuid":"u4","requestId":"r4","sessionId":"s-claude-1","timestamp":"2026-12-20T12:00:00Z","costUSD":0.05,"message":{"id":"m4","model":"claude-sonnet-4-5","usage":{"input_tokens":100,"output_tokens":20}}}` + "\n"
	f, err := os.OpenFile(sessFile, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open append: %v", err)
	}
	if _, err := f.WriteString(extra); err != nil {
		_ = f.Close()
		t.Fatalf("append: %v", err)
	}
	_ = f.Close()
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(sessFile, future, future)

	scanState2, err := svc.Refresh(ctx, UsageClaude)
	if err != nil {
		t.Fatalf("Refresh 2: %v", err)
	}
	if scanState2.RecordCount != 4 || scanState2.DedupedRows != 2 {
		t.Fatalf("expected 4 records (2 deduped from grown file), got %+v", scanState2)
	}
	sum2, _ := svc.GetSummary(ctx, UsageFilter{Provider: UsageClaude})
	if sum2.Tokens.InputTokens != 2000 || sum2.Tokens.OutputTokens != 370 {
		t.Fatalf("unexpected totals after append: %+v", sum2.Tokens)
	}
	if diffAbs(sum2.EstimatedCost, 0.405) > 1e-9 {
		t.Fatalf("expected cost 0.405 after append, got %v", sum2.EstimatedCost)
	}
}

func TestCodexJSONLScannerIncrementalAndTokenEvents(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	sessDir := filepath.Join(home, ".codex", "sessions", "2026", "12")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatalf("mkdir sessDir: %v", err)
	}

	sessFile := filepath.Join(sessDir, "rollout-1.jsonl")
	lines := strings.Join([]string{
		`{"timestamp":"2026-12-20T09:00:00Z","type":"session_meta","payload":{"id":"codex-sess-1","model":"gpt-5.4"}}`,
		`{"timestamp":"2026-12-20T09:01:00Z","type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"input_tokens":1000,"cached_input_tokens":200,"output_tokens":150,"reasoning_output_tokens":50},"total_token_usage":{"input_tokens":1000,"cached_input_tokens":200,"output_tokens":150,"reasoning_output_tokens":50}}}}`,
		// Cumulative total_token_usage without last_token_usage -> emits delta only (500, 100, 50, 10).
		`{"timestamp":"2026-12-20T09:02:00Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":1500,"cached_input_tokens":300,"output_tokens":200,"reasoning_output_tokens":60}}}}`,
		// Flat token_count event with usage object and explicit model override.
		`{"timestamp":"2026-12-20T09:03:00Z","type":"token_count","model":"gpt-5.4-mini","request_id":"req-flat","usage":{"input_tokens":400,"output_tokens":80,"cached_input_tokens":50}}`,
		// Malformed line.
		`broken{json`,
		// Partial trailing line (truncated JSON).
		`{"type":"token_count","usage":{"input_tok`,
	}, "\n")
	if err := os.WriteFile(sessFile, []byte(lines), 0o600); err != nil {
		t.Fatalf("write codex file: %v", err)
	}

	st := openTestStore(t)
	svc, err := NewUsageService(st)
	if err != nil {
		t.Fatalf("NewUsageService: %v", err)
	}
	scanner := NewCodexJSONLScanner(home)
	if err := svc.RegisterScanner(UsageCodex, scanner); err != nil {
		t.Fatalf("RegisterScanner: %v", err)
	}

	scanState, err := svc.Refresh(ctx, UsageCodex)
	if err != nil {
		t.Fatalf("Refresh codex: %v", err)
	}
	if scanState.RecordCount != 3 {
		t.Fatalf("expected 3 codex records, got %+v", scanState)
	}
	stats := scanner.Stats()
	if stats.FilesScanned != 1 || stats.MalformedLines != 2 {
		t.Fatalf("unexpected codex scanner stats: %+v", stats)
	}

	sum, err := svc.GetSummary(ctx, UsageFilter{Provider: UsageCodex})
	if err != nil {
		t.Fatalf("GetSummary codex: %v", err)
	}
	if sum.Tokens.InputTokens != 1900 || sum.Tokens.OutputTokens != 280 ||
		sum.Tokens.CacheReadTokens != 350 || sum.Tokens.ReasoningTokens != 60 {
		t.Fatalf("unexpected codex token totals: %+v", sum.Tokens)
	}
	if sum.SessionCount != 1 {
		t.Fatalf("expected 1 codex session, got %d", sum.SessionCount)
	}

	// Verify concurrent watermark scans are race-free.
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = scanner.Scan(ctx)
		}()
	}
	wg.Wait()
	if scanner.Stats().FilesSkipped < 6 {
		t.Fatalf("expected at least 6 skipped scans, got %+v", scanner.Stats())
	}
}

func TestUsageJournalArtifactHydrateFromStore(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "persist.db")
	artDir := t.TempDir()
	attDir := t.TempDir()
	home := t.TempDir()

	// Seed a Claude JSONL entry.
	projDir := filepath.Join(home, ".claude", "projects", "demo")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(
		filepath.Join(projDir, "s1.jsonl"),
		[]byte(`{"uuid":"u1","sessionId":"s1","timestamp":"2026-12-20T10:00:00Z","costUSD":0.42,"message":{"id":"m1","model":"claude-sonnet-4-5","usage":{"input_tokens":100,"output_tokens":50}}}`+"\n"),
		0o600,
	); err != nil {
		t.Fatalf("write jsonl: %v", err)
	}

	st1, err := store.Open(ctx, dbPath, store.Options{OwnerID: "o1", DisableCutoverSidecar: true})
	if err != nil {
		t.Fatalf("store.Open 1: %v", err)
	}
	usage1, _ := NewUsageService(st1)
	_ = usage1.RegisterScanner(UsageClaude, NewClaudeJSONLScanner(home))
	if _, err := usage1.Refresh(ctx, UsageClaude); err != nil {
		t.Fatalf("usage Refresh: %v", err)
	}
	if err := usage1.SetEnabled(ctx, UsageMuse, false); err != nil {
		t.Fatalf("SetEnabled muse: %v", err)
	}

	journal1, _ := NewJournalStore(st1, attDir)
	_, _ = journal1.CreateSession(ctx, ChatSession{ID: "keep", Title: "Keep Me"})
	_, _ = journal1.AppendEvent(ctx, JournalEvent{SessionID: "keep", Role: RoleUser, Kind: EventMessage, Content: "hello"})
	_, _ = journal1.CreateCheckpoint(ctx, "keep", "cp1", "snap")
	_, _ = journal1.CreateSession(ctx, ChatSession{ID: "gone", Title: "Delete Me"})
	if err := journal1.DeleteSession(ctx, "gone"); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}

	art1, _ := NewArtifactService(st1, artDir, nil)
	rec, err := art1.Publish(ctx, PublishArtifactRequest{
		IntentID: "a1", IdempotencyKey: "k1", Title: "Saved", Filename: "doc.txt", Content: []byte("saved"),
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := art1.RevokeShareRecord(ctx, rec.ID); err != nil {
		t.Fatalf("RevokeShareRecord: %v", err)
	}

	if _, err := st1.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := st1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	// Reopen DB and hydrate fresh instances (twice to verify idempotency).
	st2, err := store.Open(ctx, dbPath, store.Options{OwnerID: "o1", DisableCutoverSidecar: true})
	if err != nil {
		t.Fatalf("store.Open 2: %v", err)
	}
	defer func() { _ = st2.Close() }()

	usage2, _ := NewUsageService(st2)
	for i := 0; i < 2; i++ {
		if err := usage2.HydrateFromStore(ctx); err != nil {
			t.Fatalf("usage HydrateFromStore %d: %v", i, err)
		}
	}
	uSum, err := usage2.GetSummary(ctx, UsageFilter{Provider: UsageClaude})
	if err != nil || uSum.RecordCount != 1 || uSum.Tokens.InputTokens != 100 || diffAbs(uSum.EstimatedCost, 0.42) > 1e-9 {
		t.Fatalf("unexpected hydrated usage summary: %+v err=%v", uSum, err)
	}
	museState, _ := usage2.GetScanState(UsageMuse)
	if museState.Enabled {
		t.Fatalf("expected hydrated muse enabled=false")
	}

	journal2, _ := NewJournalStore(st2, attDir)
	for i := 0; i < 2; i++ {
		if err := journal2.HydrateFromStore(ctx); err != nil {
			t.Fatalf("journal HydrateFromStore %d: %v", i, err)
		}
	}
	if sessList := journal2.ListSessions(); len(sessList) != 1 || sessList[0].ID != "keep" {
		t.Fatalf("unexpected hydrated sessions: %+v", sessList)
	}
	evs, err := journal2.Events("keep", EventQuery{})
	if err != nil || len(evs) != 1 || evs[0].Content != "hello" {
		t.Fatalf("unexpected hydrated events: %+v err=%v", evs, err)
	}
	if cps, err := journal2.ListCheckpoints("keep"); err != nil || len(cps) != 1 || cps[0].ID != "cp1" {
		t.Fatalf("unexpected hydrated checkpoints: %+v err=%v", cps, err)
	}

	art2, _ := NewArtifactService(st2, artDir, nil)
	for i := 0; i < 2; i++ {
		if err := art2.HydrateFromStore(ctx); err != nil {
			t.Fatalf("artifact HydrateFromStore %d: %v", i, err)
		}
	}
	gotRec, err := art2.GetShareRecord(rec.ID)
	if err != nil || !gotRec.Revoked || gotRec.Title != "Saved" {
		t.Fatalf("unexpected hydrated artifact record: %+v err=%v", gotRec, err)
	}
	replay, err := art2.Publish(ctx, PublishArtifactRequest{
		IntentID: "a1-replay", IdempotencyKey: "k1", Filename: "doc.txt", Content: []byte("saved"),
	})
	if err != nil || replay.ID != rec.ID {
		t.Fatalf("expected idempotent replay after hydrate, got %+v err=%v", replay, err)
	}
}
