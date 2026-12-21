package chat

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/store"
)

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := store.Open(context.Background(), dbPath, store.Options{
		OwnerID:               "test-owner",
		DisableCutoverSidecar: true,
	})
	if err != nil {
		t.Fatalf("open test store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func newTestAccounts(t *testing.T) *auth.AccountsService {
	t.Helper()
	return auth.NewAccountsService(auth.NewMemoryKeyring())
}

// --- Journal & Transcript Tail Tests ---

func TestJournalLifecycleAndRetention(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	attDir := filepath.Join(t.TempDir(), "attachments")
	j, err := NewJournalStore(st, attDir)
	if err != nil {
		t.Fatalf("NewJournalStore: %v", err)
	}

	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	j.now = func() time.Time { return base }

	if _, err := j.CreateSession(ctx, ChatSession{
		ID:            "sess-1",
		Title:         "Initial",
		WorktreeID:    "wt-1",
		Agent:         "claude",
		RetainedUntil: base.Add(24 * time.Hour),
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := j.CreateSession(ctx, ChatSession{
		ID:            "sess-old",
		Title:         "Expired",
		RetainedUntil: base.Add(-1 * time.Hour),
	}); err != nil {
		t.Fatalf("CreateSession old: %v", err)
	}

	// Rename & adopt append journal events monotonically.
	renamed, err := j.RenameSession(ctx, "sess-1", "Renamed Title")
	if err != nil || renamed.Title != "Renamed Title" || renamed.NextSeq != 1 {
		t.Fatalf("RenameSession unexpected: %+v err=%v", renamed, err)
	}
	adopted, err := j.AdoptSession(ctx, "sess-1", "ext-conv-42")
	if err != nil || adopted.AdoptedFrom != "ext-conv-42" || adopted.NextSeq != 2 {
		t.Fatalf("AdoptSession unexpected: %+v err=%v", adopted, err)
	}

	// Append events with subagent entry IDs.
	for _, tc := range []struct {
		entryID string
		sub     string
		role    ChatRole
		content string
	}{
		{"e-001", "sub-a", RoleUser, "first"},
		{"e-002", "sub-a", RoleAssistant, "second"},
		{"e-003", "sub-a", RoleAssistant, "third"},
		{"e-004", "sub-b", RoleUser, "other subagent"},
	} {
		if _, err := j.AppendEvent(ctx, JournalEvent{
			SessionID:  "sess-1",
			EntryID:    tc.entryID,
			SubagentID: tc.sub,
			Role:       tc.role,
			Kind:       EventMessage,
			Content:    tc.content,
		}); err != nil {
			t.Fatalf("AppendEvent %s: %v", tc.entryID, err)
		}
	}

	bounded, err := j.Events("sess-1", EventQuery{
		SubagentID: "sub-a",
		MinEntryID: "e-002",
		MaxEntryID: "e-003",
	})
	if err != nil || len(bounded) != 2 || bounded[0].EntryID != "e-002" || bounded[1].EntryID != "e-003" {
		t.Fatalf("bounded Events unexpected: %+v err=%v", bounded, err)
	}

	// Checkpoint & restore prefix.
	cp, err := j.CreateCheckpoint(ctx, "sess-1", "cp-1", "before extra")
	if err != nil || cp.Seq != 6 || cp.ContentHash == "" {
		t.Fatalf("CreateCheckpoint unexpected: %+v err=%v", cp, err)
	}
	if _, err := j.AppendEvent(ctx, JournalEvent{
		SessionID: "sess-1",
		Role:      RoleUser,
		Content:   "after checkpoint",
	}); err != nil {
		t.Fatalf("AppendEvent after cp: %v", err)
	}
	gotCP, prefix, err := j.RestoreCheckpoint("sess-1", "cp-1")
	if err != nil || gotCP.ID != "cp-1" || len(prefix) != 6 {
		t.Fatalf("RestoreCheckpoint unexpected: %+v len=%d err=%v", gotCP, len(prefix), err)
	}

	// Attachment save, read, and traversal rejection.
	if _, err := j.SaveAttachment(ctx, "sess-1", "../escape", "a.txt", "text/plain", []byte("x")); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal, got %v", err)
	}
	rec, err := j.SaveAttachment(ctx, "sess-1", "att-1", "notes.txt", "text/plain", []byte("hello attachment"))
	if err != nil || rec.Size != 16 {
		t.Fatalf("SaveAttachment unexpected: %+v err=%v", rec, err)
	}
	_, data, err := j.GetAttachment("sess-1", "att-1")
	if err != nil || string(data) != "hello attachment" {
		t.Fatalf("GetAttachment unexpected: %q err=%v", string(data), err)
	}

	// Retention pruning.
	pruned, err := j.PruneExpired(ctx, base)
	if err != nil || len(pruned) != 1 || pruned[0] != "sess-old" {
		t.Fatalf("PruneExpired unexpected: %v err=%v", pruned, err)
	}
	if err := j.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Verify durable commit actually landed in internal/store kv_state.
	if _, _, ok, err := st.GetMutationValue(ctx, "chat.session.sess-1"); err != nil || !ok {
		t.Fatalf("expected persisted chat.session.sess-1 in store, ok=%v err=%v", ok, err)
	}
}

func TestTranscriptTailReaderAndWatcher(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	path := filepath.Join(dir, "transcript.jsonl")
	initial := strings.Join([]string{
		`{"entryId":"001","subagentId":"sub-1","message":{"role":"user","content":[{"type":"text","text":"hello"}]}}`,
		`{"type":"heartbeat"}`,
		`{"entryId":"002","subagentId":"sub-1","message":{"role":"assistant","content":"world"}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatalf("write transcript: %v", err)
	}

	reader := NewTranscriptTailReader(path, "s1", TailOptions{
		SubagentID: "sub-1",
		MinEntryID: "001",
		MaxEntryID: "003",
	})
	evs, err := reader.ReadNew(ctx)
	if err != nil || len(evs) != 2 {
		t.Fatalf("initial ReadNew expected 2 events, got %d err=%v", len(evs), err)
	}
	if evs[0].Role != RoleUser || evs[0].Content != "hello" || evs[1].Content != "world" {
		t.Fatalf("unexpected normalized events: %+v", evs)
	}

	// Append partial line, verify it is buffered until newline arrives.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open append: %v", err)
	}
	_, _ = f.WriteString(`{"entryId":"003","subagentId":"sub-1","role":"user","text":"part`)
	_ = f.Close()
	if got, err := reader.ReadNew(ctx); err != nil || len(got) != 0 {
		t.Fatalf("expected 0 events for partial line, got %+v err=%v", got, err)
	}

	f, _ = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	_, _ = f.WriteString(`ial done"}` + "\n" + `{"entryId":"004","subagentId":"sub-1","role":"user","text":"out of bounds"}` + "\n")
	_ = f.Close()
	got, err := reader.ReadNew(ctx)
	if err != nil || len(got) != 1 || got[0].Content != "partial done" {
		t.Fatalf("expected 1 bounded event 'partial done', got %+v err=%v", got, err)
	}

	// Truncation resets offset cleanly.
	if err := os.WriteFile(path, []byte(`{"entryId":"001","subagentId":"sub-1","role":"assistant","text":"rotated"}`+"\n"), 0o600); err != nil {
		t.Fatalf("truncate transcript: %v", err)
	}
	got, err = reader.ReadNew(ctx)
	if err != nil || len(got) != 1 || got[0].Content != "rotated" {
		t.Fatalf("expected rotation read 'rotated', got %+v err=%v", got, err)
	}

	// Live fsnotify watcher smoke test.
	gotCh := make(chan JournalEvent, 4)
	tw, err := StartTranscriptWatcher(ctx, path, "s1", TailOptions{StartOffset: reader.Offset()}, func(batch []JournalEvent) {
		for _, e := range batch {
			gotCh <- e
		}
	})
	if err != nil {
		t.Fatalf("StartTranscriptWatcher: %v", err)
	}
	defer func() { _ = tw.Close() }()

	f, _ = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	_, _ = f.WriteString(`{"entryId":"009","role":"user","text":"live watch event"}` + "\n")
	_ = f.Close()

	select {
	case ev := <-gotCh:
		if ev.Content != "live watch event" {
			t.Fatalf("unexpected watched event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for fsnotify transcript event")
	}
}

// --- Real SQLite FTS5 AI-Vault Search Tests ---

func TestVaultSearchFTS5RankingDedupeCursorAndTypoRepair(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	eng, err := NewVaultSearchEngine(ctx, st)
	if err != nil {
		t.Fatalf("NewVaultSearchEngine: %v", err)
	}

	t0 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	sessions := []VaultSessionDoc{
		{SessionID: "s-title", Title: "Kubernetes Rollout Architecture", WorktreeID: "wt-1", Agent: "claude", UpdatedAt: t0.Add(3 * time.Hour)},
		{SessionID: "s-body1", Title: "Misc Notes", WorktreeID: "wt-1", Agent: "claude", UpdatedAt: t0.Add(2 * time.Hour)},
		{SessionID: "s-body2", Title: "Codex Session", WorktreeID: "wt-2", Agent: "codex", UpdatedAt: t0.Add(1 * time.Hour)},
		{SessionID: "s-old", Title: "Archived Thread", WorktreeID: "wt-1", Agent: "claude", UpdatedAt: t0.Add(-72 * time.Hour)},
	}
	for _, s := range sessions {
		if err := eng.UpsertSession(ctx, s); err != nil {
			t.Fatalf("UpsertSession %s: %v", s.SessionID, err)
		}
	}

	// Duplicate normalized content must dedupe.
	dup, err := eng.IndexMessage(ctx, VaultMessageDoc{
		SessionID: "s-body1", Seq: 1, Role: "user",
		Content:    "Debugging kubernetes deployment rollout failures",
		WorktreeID: "wt-1", Agent: "claude", Timestamp: t0.Add(2 * time.Hour),
	})
	if err != nil || dup {
		t.Fatalf("first IndexMessage expected dup=false, got %v err=%v", dup, err)
	}
	dup, err = eng.IndexMessage(ctx, VaultMessageDoc{
		SessionID: "s-body1", Seq: 2, Role: "user",
		Content:    "  debugging   KUBERNETES deployment   rollout failures ",
		WorktreeID: "wt-1", Agent: "claude", Timestamp: t0.Add(2 * time.Hour),
	})
	if err != nil || !dup {
		t.Fatalf("second IndexMessage expected dup=true, got %v err=%v", dup, err)
	}
	if _, err := eng.IndexMessage(ctx, VaultMessageDoc{
		SessionID: "s-body2", Seq: 1, Role: "assistant",
		Content:    "Another kubernetes architecture migration guide with rollout steps",
		WorktreeID: "wt-2", Agent: "codex", Timestamp: t0.Add(1 * time.Hour),
	}); err != nil {
		t.Fatalf("IndexMessage s-body2: %v", err)
	}
	if _, err := eng.IndexMessage(ctx, VaultMessageDoc{
		SessionID: "s-old", Seq: 1, Role: "user",
		Content:    "Ancient kubernetes note",
		WorktreeID: "wt-1", Agent: "claude", Timestamp: t0.Add(-72 * time.Hour),
	}); err != nil {
		t.Fatalf("IndexMessage s-old: %v", err)
	}

	// Title boost & scope filter.
	resp, err := eng.Search(ctx, VaultSearchRequest{
		Query: "kubernetes rollout",
		Scope: VaultSearchScope{WorktreeID: "wt-1", Agent: "claude"},
		Limit: 1,
	})
	if err != nil || len(resp.Hits) != 1 || resp.Hits[0].SessionID != "s-title" || resp.NextCursor == "" {
		t.Fatalf("unexpected first page: %+v err=%v", resp, err)
	}

	// Cursor pagination fetches second hit.
	page2, err := eng.Search(ctx, VaultSearchRequest{
		Query:  "kubernetes rollout",
		Scope:  VaultSearchScope{WorktreeID: "wt-1", Agent: "claude"},
		Limit:  1,
		Cursor: resp.NextCursor,
	})
	if err != nil || len(page2.Hits) != 1 || page2.Hits[0].SessionID != "s-body1" {
		t.Fatalf("unexpected second page: %+v err=%v", page2, err)
	}

	// Cursor error cases: different query & malformed.
	if _, err := eng.Search(ctx, VaultSearchRequest{Query: "different query", Cursor: resp.NextCursor}); !errors.Is(err, ErrCursorDifferentQuery) {
		t.Fatalf("expected ErrCursorDifferentQuery, got %v", err)
	}
	if _, err := eng.Search(ctx, VaultSearchRequest{Query: "kubernetes", Cursor: "ss2.not-valid-base64!!!"}); !errors.Is(err, ErrCursorMalformed) {
		t.Fatalf("expected ErrCursorMalformed, got %v", err)
	}

	// Typo repair finds "architecture" from "architecur" (doc freq >= 2 across indexed rows, distinct Porter stem).
	typoResp, err := eng.Search(ctx, VaultSearchRequest{Query: "architecur"})
	if err != nil {
		t.Fatalf("typo Search failed: %v", err)
	}
	if len(typoResp.Hits) == 0 || !strings.HasPrefix(string(typoResp.Route), "typo+") {
		t.Fatalf("expected typo-repaired hits, got route=%s hits=%d repaired=%v", typoResp.Route, len(typoResp.Hits), typoResp.RepairedTerms)
	}

	// Stale cursor rejected after mutation bumps revision.
	deleted, err := eng.PruneOlderThan(ctx, t0.Add(-24*time.Hour))
	if err != nil || deleted != 1 {
		t.Fatalf("PruneOlderThan expected 1 deleted, got %d err=%v", deleted, err)
	}
	if _, err := eng.Search(ctx, VaultSearchRequest{
		Query:  "kubernetes rollout",
		Scope:  VaultSearchScope{WorktreeID: "wt-1", Agent: "claude"},
		Cursor: resp.NextCursor,
	}); !errors.Is(err, ErrCursorStaleGeneration) {
		t.Fatalf("expected ErrCursorStaleGeneration, got %v", err)
	}

	// Snippet extraction centers around match.
	longText := strings.Repeat("alpha ", 50) + "targetkeyword " + strings.Repeat("omega ", 50)
	snip := BuildSnippet(longText, []string{"targetkeyword"}, 80)
	if !strings.Contains(snip, "targetkeyword") || len(snip) > 90 {
		t.Fatalf("unexpected snippet: %q", snip)
	}
}

// --- Consolidated UsageService Tests (All 4 Providers) ---

func TestUsageServiceConsolidationAllFourProviders(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	svc, err := NewUsageService(st)
	if err != nil {
		t.Fatalf("NewUsageService: %v", err)
	}

	if got := AllUsageProviders(); len(got) != 4 {
		t.Fatalf("expected 4 usage providers, got %v", got)
	}
	if _, err := svc.GetScanState("unknown"); !errors.Is(err, ErrUnknownUsageProvider) {
		t.Fatalf("expected ErrUnknownUsageProvider, got %v", err)
	}

	day1 := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 12, 20, 15, 0, 0, 0, time.UTC)

	// Register scanners for all 4 providers.
	_ = svc.RegisterScanner(UsageClaude, UsageScannerFunc(func(context.Context) ([]UsageEventRecord, error) {
		return []UsageEventRecord{
			{
				SessionID: "c-1", MessageID: "m1", RequestID: "r1",
				Model: "claude-sonnet-4-5-20250929", WorktreeID: "wt-1", AutomationID: "auto-1",
				Timestamp: day1,
				Tokens:    TokenTotals{InputTokens: 100_000, OutputTokens: 10_000, CacheReadTokens: 50_000, CacheWriteTokens: 20_000, CacheWrite1hTokens: 10_000},
			},
			// Duplicate of m1:r1 — must be deduplicated!
			{
				SessionID: "c-1", MessageID: "m1", RequestID: "r1",
				Model: "claude-sonnet-4-5", WorktreeID: "wt-1", Timestamp: day1,
				Tokens: TokenTotals{InputTokens: 999_999},
			},
			// Long context > 200k prompt tokens triggers Sonnet 4 long-context pricing.
			{
				SessionID: "c-1", MessageID: "m2", RequestID: "r2",
				Model: "model_placeholder_m35", WorktreeID: "wt-1", Timestamp: day2,
				Tokens: TokenTotals{InputTokens: 10_000, OutputTokens: 1_000},
			},
			// Unknown model stays unpriced.
			{
				SessionID: "c-2", UUID: "u-unknown", Model: "claude-mystery-99", Timestamp: day2,
				Tokens: TokenTotals{InputTokens: 500},
			},
		}, nil
	}))
	_ = svc.RegisterScanner(UsageCodex, UsageScannerFunc(func(context.Context) ([]UsageEventRecord, error) {
		return []UsageEventRecord{
			{
				SessionID: "x-1", RequestID: "xr1", Model: "gpt-5.4(high)", WorktreeID: "wt-1", Timestamp: day1,
				Tokens: TokenTotals{InputTokens: 300_000, CacheReadTokens: 0, OutputTokens: 10_000}, // >272k long context
			},
		}, nil
	}))
	_ = svc.RegisterScanner(UsageOpenCode, UsageScannerFunc(func(context.Context) ([]UsageEventRecord, error) {
		cost := 0.42
		return []UsageEventRecord{
			{
				SessionID: "o-1", MessageID: "om1", Model: "opencode/custom", WorktreeID: "wt-2", Timestamp: day2,
				Tokens: TokenTotals{InputTokens: 2000, OutputTokens: 500}, ReportedCost: &cost,
			},
		}, nil
	}))
	_ = svc.RegisterScanner(UsageMuse, UsageScannerFunc(func(context.Context) ([]UsageEventRecord, error) {
		return []UsageEventRecord{
			{
				SessionID: "m-1", MessageID: "mm1", Model: "claude-opus-4-6", WorktreeID: "wt-1", Timestamp: day2,
				Tokens: TokenTotals{InputTokens: 100_000, OutputTokens: 10_000},
			},
		}, nil
	}))

	// Disable + re-enable Muse to verify SetEnabled gating.
	if err := svc.SetEnabled(ctx, UsageMuse, false); err != nil {
		t.Fatalf("SetEnabled false: %v", err)
	}
	stMuse, err := svc.Refresh(ctx, UsageMuse)
	if err != nil || stMuse.Enabled || stMuse.RecordCount != 0 {
		t.Fatalf("expected disabled muse refresh to skip, got %+v err=%v", stMuse, err)
	}
	if err := svc.SetEnabled(ctx, UsageMuse, true); err != nil {
		t.Fatalf("SetEnabled true: %v", err)
	}

	for _, p := range AllUsageProviders() {
		if _, err := svc.Refresh(ctx, p); err != nil {
			t.Fatalf("Refresh %s: %v", p, err)
		}
	}

	snap, err := svc.GetSnapshot(ctx, UsageClaude)
	if err != nil {
		t.Fatalf("GetSnapshot claude: %v", err)
	}
	if snap.State.RecordCount != 3 || snap.State.DedupedRows != 1 {
		t.Fatalf("expected claude 3 records / 1 deduped, got %+v", snap.State)
	}
	if snap.Summary.UnpricedCount != 1 {
		t.Fatalf("expected 1 unpriced claude record, got %d", snap.Summary.UnpricedCount)
	}
	if len(snap.Daily) != 2 || snap.Daily[0].Day != "2026-12-19" || snap.Daily[1].Day != "2026-12-20" {
		t.Fatalf("unexpected daily buckets: %+v", snap.Daily)
	}

	// Verify exact pricing math against upstream tables.
	sonnetCost, ok := EstimateUsageCostUSD(UsageClaude, "claude-sonnet-4-5", TokenTotals{
		InputTokens: 100_000, OutputTokens: 10_000, CacheReadTokens: 50_000, CacheWriteTokens: 20_000, CacheWrite1hTokens: 10_000,
	})
	// Expected: 0.1*3 + 0.01*15 + 0.05*0.3 + 0.01*3.75 + 0.01*6 = 0.3 + 0.15 + 0.015 + 0.0375 + 0.06 = 0.5625
	if !ok || diffAbs(sonnetCost, 0.5625) > 1e-9 {
		t.Fatalf("unexpected sonnet cost: %v ok=%v", sonnetCost, ok)
	}
	codexLongCost, ok := EstimateUsageCostUSD(UsageCodex, "gpt-5.4(high)", TokenTotals{InputTokens: 300_000, OutputTokens: 10_000})
	// Expected (>272k long-context): 0.3*5 + 0.01*22.5 = 1.5 + 0.225 = 1.725
	if !ok || diffAbs(codexLongCost, 1.725) > 1e-9 {
		t.Fatalf("unexpected codex long cost: %v ok=%v", codexLongCost, ok)
	}

	// Cross-provider summary filtered by worktree.
	wtSummary, err := svc.GetSummary(ctx, UsageFilter{WorktreeID: "wt-1"})
	if err != nil || wtSummary.RecordCount != 4 || wtSummary.SessionCount != 3 {
		t.Fatalf("unexpected wt-1 summary: %+v err=%v", wtSummary, err)
	}
	breakdown, err := svc.GetBreakdown(ctx, UsageFilter{})
	if err != nil || len(breakdown) == 0 {
		t.Fatalf("unexpected breakdown: %+v err=%v", breakdown, err)
	}
	recent, err := svc.GetRecentSessions(ctx, UsageFilter{Limit: 2})
	if err != nil || len(recent) != 2 {
		t.Fatalf("unexpected recent sessions: %+v err=%v", recent, err)
	}

	if _, err := st.Flush(ctx); err != nil {
		t.Fatalf("store flush: %v", err)
	}
	if _, _, ok, _ := st.GetMutationValue(ctx, "usage.state.claude"); !ok {
		t.Fatalf("expected persisted usage.state.claude in store")
	}
}

func diffAbs(a, b float64) float64 {
	if a > b {
		return a - b
	}
	return b - a
}

// --- Consolidated RateLimitsService Tests (14 Providers) ---

func TestRateLimitsAll14ProvidersRetryAfterAndLiveMerge(t *testing.T) {
	ctx := context.Background()
	if got := AllRateLimitProviders(); len(got) != 14 {
		t.Fatalf("expected 14 rate-limit providers, got %d: %v", len(got), got)
	}

	accts := newTestAccounts(t)
	if _, err := accts.Add(auth.ProviderClaudeAccounts, auth.AddAccountInput{ID: "acct-1"}); err != nil {
		t.Fatalf("Add account: %v", err)
	}
	if err := accts.SetCredential(auth.ProviderClaudeAccounts, "acct-1", "tok-claude-secret"); err != nil {
		t.Fatalf("SetCredential: %v", err)
	}

	var calls atomic.Int32
	var return429 atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer tok-claude-secret" {
			http.Error(w, "missing auth", http.StatusUnauthorized)
			return
		}
		if return429.Load() {
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"buckets": []RateLimitBucket{
				{Name: "5h", UsedPercent: 32.5, WindowMinutes: 300},
				{Name: "7d", UsedPercent: 81.0, WindowMinutes: 10080},
			},
		})
	}))
	defer srv.Close()

	svc := NewRateLimitsService(AuthCredentialAdapter{Accounts: accts}, srv.Client())
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return now }

	if err := svc.ConfigureProvider(RLClaude, RateLimitProviderConfig{Endpoint: srv.URL}); err != nil {
		t.Fatalf("ConfigureProvider: %v", err)
	}

	snap, err := svc.Refresh(ctx, RLClaude)
	if err != nil {
		t.Fatalf("Refresh claude: %v", err)
	}
	if snap.MostConstrained == nil || snap.MostConstrained.UsedPercent != 81.0 {
		t.Fatalf("expected most constrained bucket 81.0, got %+v", snap.MostConstrained)
	}

	// Trigger 429 with Retry-After: 120; subsequent refresh before deadline must be gated.
	return429.Store(true)
	_, err = svc.Refresh(ctx, RLClaude)
	if err == nil {
		t.Fatalf("expected error on 429")
	}
	beforeGate := calls.Load()
	gated, err := svc.Refresh(ctx, RLClaude)
	if err != nil || calls.Load() != beforeGate {
		t.Fatalf("expected Retry-After gate to suppress HTTP call, before=%d after=%d err=%v", beforeGate, calls.Load(), err)
	}
	if !gated.NextAllowedAt.Equal(now.Add(120 * time.Second)) {
		t.Fatalf("unexpected NextAllowedAt: %v", gated.NextAllowedAt)
	}

	// Live merge ignores older timestamp and accepts newer timestamp.
	staleSnap, _ := svc.ApplyLiveReading(RateLimitReading{
		Provider:   RLClaude,
		ObservedAt: now.Add(-10 * time.Minute),
		Buckets:    []RateLimitBucket{{Name: "stale", UsedPercent: 1}},
	})
	if staleSnap.MostConstrained.UsedPercent != 81.0 {
		t.Fatalf("stale live reading overwrote newer state: %+v", staleSnap)
	}
	freshSnap, _ := svc.ApplyLiveReading(RateLimitReading{
		Provider:   RLClaude,
		ObservedAt: now.Add(5 * time.Second),
		Buckets:    []RateLimitBucket{{Name: "live", UsedPercent: 95.5}},
	})
	if freshSnap.MostConstrained.UsedPercent != 95.5 {
		t.Fatalf("expected fresh live reading 95.5, got %+v", freshSnap)
	}

	// ParseRetryAfter caps hostile values at 24h and handles HTTP-date.
	if got := ParseRetryAfter("99999999", now); got != MaxUsageRetryAfter {
		t.Fatalf("expected 24h cap, got %v", got)
	}
	dateHdr := now.Add(45 * time.Second).UTC().Format(http.TimeFormat)
	if got := ParseRetryAfter(dateHdr, now); got != 45*time.Second {
		t.Fatalf("expected 45s from HTTP-date, got %v", got)
	}

	// RefreshAll returns all 14 snapshots without race.
	all := svc.RefreshAll(ctx)
	if len(all) != 14 {
		t.Fatalf("expected 14 snapshots from RefreshAll, got %d", len(all))
	}
	svc.StartPolling(ctx, 20*time.Millisecond)
	time.Sleep(35 * time.Millisecond)
	svc.StopPolling()
}

// --- Speech Streaming & Model Cache Tests ---

func TestSpeechStreamingOpenAIAndModelCache(t *testing.T) {
	ctx := context.Background()
	accts := newTestAccounts(t)
	_, _ = accts.Add(auth.ProviderCodexAccounts, auth.AddAccountInput{ID: "sp-1"})
	_ = accts.SetCredential(auth.ProviderCodexAccounts, "sp-1", "sk-speech-test")

	var gotAuth string
	var gotWAV []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		if err := r.ParseMultipartForm(4 << 20); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		file, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer file.Close()
		gotWAV, _ = io.ReadAll(file)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"text":     "um hello world",
			"language": "en",
		})
	}))
	defer srv.Close()

	client := NewOpenAITranscriptionClient(OpenAITranscriptionConfig{
		BaseURL:      srv.URL,
		AuthProvider: auth.ProviderCodexAccounts,
		HTTPClient:   srv.Client(),
	}, AuthCredentialAdapter{Accounts: accts})

	sess, err := NewSpeechSession(ctx, client, AudioFormat{SampleRate: 16000, Channels: 1, BitsPerSample: 16}, "en",
		func(_ context.Context, raw string) (string, error) {
			return strings.TrimPrefix(raw, "um "), nil
		},
	)
	if err != nil {
		t.Fatalf("NewSpeechSession: %v", err)
	}
	frame := make([]byte, 3200) // 100ms of 16kHz 16-bit mono
	if err := sess.PushPCM(frame); err != nil {
		t.Fatalf("PushPCM: %v", err)
	}
	res, err := sess.Finish(ctx)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if gotAuth != "Bearer sk-speech-test" {
		t.Fatalf("expected auth header from internal/auth, got %q", gotAuth)
	}
	if len(gotWAV) != 44+len(frame) || string(gotWAV[0:4]) != "RIFF" || string(gotWAV[8:12]) != "WAVE" {
		t.Fatalf("invalid WAV header/length: %d", len(gotWAV))
	}
	if res.Text != "um hello world" || res.CleanedText != "hello world" || res.Duration != 100*time.Millisecond {
		t.Fatalf("unexpected transcription result: %+v", res)
	}
	if err := sess.PushPCM(frame); !errors.Is(err, contracts.ErrInvalidState) {
		t.Fatalf("expected ErrInvalidState pushing after Finish, got %v", err)
	}

	// Model cache list & delete.
	cacheDir := t.TempDir()
	cache, err := NewSpeechModelCache(cacheDir, nil)
	if err != nil {
		t.Fatalf("NewSpeechModelCache: %v", err)
	}
	p, err := cache.ModelPath("whisper-tiny-en")
	if err != nil {
		t.Fatalf("ModelPath: %v", err)
	}
	if err := os.WriteFile(p, []byte("weights"), 0o600); err != nil {
		t.Fatalf("write fake model: %v", err)
	}
	list := cache.List()
	if !list[0].Installed || list[0].CachedBytes != 7 {
		t.Fatalf("expected whisper-tiny-en installed, got %+v", list[0])
	}
	if err := cache.Delete("whisper-tiny-en"); err != nil {
		t.Fatalf("Delete model: %v", err)
	}
	if cache.List()[0].Installed {
		t.Fatalf("expected model removed after Delete")
	}
}

// --- Notebook Kernel Manager Tests ---

type mockKernelBackend struct {
	mu          sync.Mutex
	execCount   int
	interrupted bool
	shutdown    bool
}

func (m *mockKernelBackend) Execute(_ context.Context, code string) (ExecutionResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.execCount++
	if code == "raise" {
		return ExecutionResult{ErrorName: "ValueError"}, errors.New("boom")
	}
	return ExecutionResult{Stdout: "ok:" + code, ExecutionCount: m.execCount}, nil
}

func (m *mockKernelBackend) Interrupt(context.Context) error {
	m.mu.Lock()
	m.interrupted = true
	m.mu.Unlock()
	return nil
}

func (m *mockKernelBackend) Shutdown(context.Context) error {
	m.mu.Lock()
	m.shutdown = true
	m.mu.Unlock()
	return nil
}

func TestNotebookKernelLifecycleAndDiscovery(t *testing.T) {
	var lastMock *mockKernelBackend
	var mu sync.Mutex
	mgr, err := NewKernelManager(func(_ context.Context, _ KernelSpec) (KernelBackend, error) {
		mk := &mockKernelBackend{}
		mu.Lock()
		lastMock = mk
		mu.Unlock()
		return mk, nil
	})
	if err != nil {
		t.Fatalf("NewKernelManager: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	if _, err := mgr.Start(ctx, KernelSpec{ID: "k1", PythonPath: "/usr/bin/python3"}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	res, err := mgr.ExecuteCell(ctx, "k1", "1+1")
	if err != nil || res.Stdout != "ok:1+1" || res.ExecutionCount != 1 {
		t.Fatalf("ExecuteCell unexpected: %+v err=%v", res, err)
	}
	if err := mgr.Interrupt(ctx, "k1"); err != nil {
		t.Fatalf("Interrupt: %v", err)
	}
	if _, err := mgr.ExecuteCell(ctx, "k1", "raise"); err == nil {
		t.Fatalf("expected error from raise cell")
	}
	info, _ := mgr.Get("k1")
	if info.State != KernelErrored {
		t.Fatalf("expected KernelErrored, got %s", info.State)
	}

	// Cancel owning context -> automatic strict cleanup.
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(mgr.List()) == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(mgr.List()) != 0 {
		t.Fatalf("expected kernel cleaned up on context cancel")
	}
	mu.Lock()
	if !lastMock.interrupted || !lastMock.shutdown {
		t.Fatalf("expected interrupted & shutdown true, got %+v", lastMock)
	}
	mu.Unlock()

	// Python environment discovery.
	binDir := t.TempDir()
	fakePy := filepath.Join(binDir, "python3")
	if err := os.WriteFile(fakePy, []byte("#!/bin/sh\necho Python 3.12.1\n"), 0o755); err != nil {
		t.Fatalf("write fake python3: %v", err)
	}
	envs := DiscoverPythonEnvironments(context.Background(), []string{binDir}, func(_ context.Context, _ string) (string, error) {
		return "Python 3.12.1", nil
	})
	if len(envs) != 1 || envs[0].Version != "Python 3.12.1" {
		t.Fatalf("unexpected discovered envs: %+v", envs)
	}
}

// --- Artifacts Service Tests ---

type mockArtifactCloud struct {
	failWithRetry time.Duration
	calls         int
}

func (c *mockArtifactCloud) Publish(_ context.Context, intent ArtifactCreateIntent, _ []byte, _ string) (ArtifactCloudResult, error) {
	c.calls++
	if c.failWithRetry > 0 {
		return ArtifactCloudResult{RetryAfter: c.failWithRetry}, errors.New("429 rate limited")
	}
	return ArtifactCloudResult{ShareID: "share-" + intent.ID, ShareURL: "https://artifacts.test/" + intent.ID}, nil
}

func TestArtifactsIntentWriteRateLimitAndRetention(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	rootDir := t.TempDir()
	cloud := &mockArtifactCloud{}
	svc, err := NewArtifactService(st, rootDir, cloud)
	if err != nil {
		t.Fatalf("NewArtifactService: %v", err)
	}
	base := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return base }

	rec, err := svc.Publish(ctx, PublishArtifactRequest{
		IntentID:       "art-1",
		IdempotencyKey: "idem-1",
		Title:          "Report",
		Filename:       "report.html",
		MimeType:       "text/html",
		Content:        []byte("<h1>ok</h1>"),
		TTL:            time.Hour,
	})
	if err != nil || rec.ID != "share-art-1" || cloud.calls != 1 {
		t.Fatalf("Publish unexpected: %+v calls=%d err=%v", rec, cloud.calls, err)
	}
	// Idempotent replay returns same record without calling cloud again.
	replay, err := svc.Publish(ctx, PublishArtifactRequest{
		IntentID: "art-1-dup", IdempotencyKey: "idem-1", Filename: "report.html", Content: []byte("<h1>ok</h1>"),
	})
	if err != nil || replay.ID != rec.ID || cloud.calls != 1 {
		t.Fatalf("expected idempotent replay, got %+v calls=%d err=%v", replay, cloud.calls, err)
	}

	// Verify 0600 secure file mode.
	fi, err := os.Stat(filepath.Join(rootDir, rec.LocalPath))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 artifact file, got %v err=%v", fi.Mode().Perm(), err)
	}

	// Cloud rate-limit sets backoff.
	cloud.failWithRetry = 60 * time.Second
	if _, err := svc.Publish(ctx, PublishArtifactRequest{IntentID: "art-2", Filename: "b.txt", Content: []byte("b")}); err == nil {
		t.Fatalf("expected rate-limit failure")
	}
	if _, err := svc.Publish(ctx, PublishArtifactRequest{IntentID: "art-3", Filename: "c.txt", Content: []byte("c")}); !errors.Is(err, ErrArtifactRateLimited) {
		t.Fatalf("expected ErrArtifactRateLimited, got %v", err)
	}

	// Revoke & prune expired.
	if err := svc.RevokeShareRecord(ctx, rec.ID); err != nil {
		t.Fatalf("RevokeShareRecord: %v", err)
	}
	got, _ := svc.GetShareRecord(rec.ID)
	if !got.Revoked {
		t.Fatalf("expected revoked=true")
	}
	pruned, err := svc.PruneExpired(ctx, base.Add(2*time.Hour))
	if err != nil || len(pruned) != 1 || pruned[0] != rec.ID {
		t.Fatalf("PruneExpired unexpected: %v err=%v", pruned, err)
	}
}

// --- Media Preview & RFC 7233 Range Tests ---

func makePNGHeader(w, h uint32) []byte {
	b := make([]byte, 32)
	copy(b[0:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'})
	binary.BigEndian.PutUint32(b[8:12], 13)
	copy(b[12:16], "IHDR")
	binary.BigEndian.PutUint32(b[16:20], w)
	binary.BigEndian.PutUint32(b[20:24], h)
	return b
}

func TestMediaGrantsSignaturesTraversalAndRFC7233Range(t *testing.T) {
	rootDir := t.TempDir()
	outsideDir := t.TempDir()
	pdfBytes := []byte("%PDF-1.7\n0123456789ABCDEF")
	if err := os.WriteFile(filepath.Join(rootDir, "doc.pdf"), pdfBytes, 0o600); err != nil {
		t.Fatalf("write pdf: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "fake.pdf"), []byte("<html>not a pdf</html>"), 0o600); err != nil {
		t.Fatalf("write fake pdf: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "huge.png"), makePNGHeader(20000, 100), 0o600); err != nil {
		t.Fatalf("write huge png: %v", err)
	}
	outsideFile := filepath.Join(outsideDir, "secret.pdf")
	_ = os.WriteFile(outsideFile, pdfBytes, 0o600)
	_ = os.Symlink(outsideFile, filepath.Join(rootDir, "escape.pdf"))

	reg := NewPreviewGrantRegistry()
	// Reject traversal & symlink escape.
	if _, err := reg.Issue(rootDir, "../secret.pdf", PreviewPDF, "application/pdf", time.Minute); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected traversal rejection, got %v", err)
	}
	if _, err := reg.Issue(rootDir, "escape.pdf", PreviewPDF, "application/pdf", time.Minute); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected symlink escape rejection, got %v", err)
	}

	pdfGrant, err := reg.Issue(rootDir, "doc.pdf", PreviewPDF, "application/pdf", time.Minute)
	if err != nil {
		t.Fatalf("Issue pdfGrant: %v", err)
	}
	fakeGrant, _ := reg.Issue(rootDir, "fake.pdf", PreviewPDF, "application/pdf", time.Minute)
	hugeGrant, _ := reg.Issue(rootDir, "huge.png", PreviewImage, "image/png", time.Minute)

	handler := NewPreviewHTTPHandler(reg)

	// Invalid grant -> 403.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/preview?token=nope", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for bad grant, got %d", rec.Code)
	}

	// Signature mismatch -> 415.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/preview?token="+fakeGrant.Token, nil))
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for fake pdf, got %d", rec.Code)
	}

	// Oversized raster header -> 413.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/preview?token="+hugeGrant.Token, nil))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized png, got %d", rec.Code)
	}

	// Full read -> 200.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/preview?token="+pdfGrant.Token, nil))
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), pdfBytes) {
		t.Fatalf("expected 200 full body, got %d %q", rec.Code, rec.Body.Bytes())
	}

	// Bounded range -> 206 Partial Content.
	req := httptest.NewRequest(http.MethodGet, "/preview?token="+pdfGrant.Token, nil)
	req.Header.Set("Range", "bytes=0-7")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent || rec.Body.String() != "%PDF-1.7" ||
		rec.Header().Get("Content-Range") != "bytes 0-7/25" {
		t.Fatalf("unexpected 206 response: code=%d body=%q range=%q", rec.Code, rec.Body.String(), rec.Header().Get("Content-Range"))
	}

	// Suffix range -> 206.
	req = httptest.NewRequest(http.MethodGet, "/preview?token="+pdfGrant.Token, nil)
	req.Header.Set("Range", "bytes=-6")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent || rec.Body.String() != "ABCDEF" {
		t.Fatalf("unexpected suffix range: code=%d body=%q", rec.Code, rec.Body.String())
	}

	// Out-of-bounds range -> 416.
	req = httptest.NewRequest(http.MethodGet, "/preview?token="+pdfGrant.Token, nil)
	req.Header.Set("Range", "bytes=999-1000")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestedRangeNotSatisfiable || rec.Header().Get("Content-Range") != "bytes */25" {
		t.Fatalf("expected 416 bytes */25, got %d %q", rec.Code, rec.Header().Get("Content-Range"))
	}

	// HEAD request returns headers with empty body.
	req = httptest.NewRequest(http.MethodHead, "/preview?token="+pdfGrant.Token, nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 || rec.Header().Get("Content-Length") != "25" {
		t.Fatalf("unexpected HEAD response: code=%d len=%d cl=%q", rec.Code, rec.Body.Len(), rec.Header().Get("Content-Length"))
	}

	// SVG signature validation.
	if !ValidateDocumentSignature(PreviewImage, "image/svg+xml", []byte("\xEF\xBB\xBF  <svg></svg>")) {
		t.Fatalf("expected valid SVG signature")
	}
	if ValidateDocumentSignature(PreviewImage, "image/png", []byte("<svg></svg>")) {
		t.Fatalf("expected markup rejected for image/png")
	}
}
