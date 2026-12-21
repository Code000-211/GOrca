package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/chat"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

var chatAuthNamespaces = map[string]bool{
	"nativeChat":  true,
	"aiVault":     true,
	"artifacts":   true,
	"speech":      true,
	"usage":       true,
	"accounts":    true,
	"orcaAccount": true,
	"pairing":     true,
}

func newFacadeChatAuthTestDaemon(t *testing.T) (*Daemon, *rpc.Router) {
	t.Helper()
	dataRoot := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "orca-ca-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(dataRoot)
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-machine-chat-auth"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		_ = d.Stop(stopCtx)
		chatAuthStatesMu.Lock()
		delete(chatAuthStates, d)
		chatAuthStatesMu.Unlock()
	})

	// Register our domain facades on a fresh router (and on d.router? No,
	// keep d.router isolated and test directly on a dedicated router with
	// not_implemented fallback pre-seeded for all 1,367 catalog methods so we
	// prove registerChatAuthDomainFacades overrides 100% of the 112 methods!).
	r := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  d.runtimeID,
		SourceID:   d.cfg.SourceID,
		AppVersion: d.cfg.AppVersion,
	})
	for _, m := range contracts.RPCMethods {
		if m == "status.get" {
			continue
		}
		r.Register(m, notImplementedHandler(m))
	}
	d.registerChatAuthDomainFacades(r)
	return d, r
}

func callFacade(r *rpc.Router, method string, params any) contracts.RPCResponse {
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			panic(err)
		}
		raw = b
	}
	return r.HandleRPC(context.Background(), contracts.RPCRequest{
		ID:     "test-" + method,
		Method: method,
		Params: raw,
	})
}

func mustFacadeOK(t *testing.T, r *rpc.Router, method string, params any) map[string]any {
	t.Helper()
	resp := callFacade(r, method, params)
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("rpc %s failed unexpectedly: %+v", method, resp.Error)
	}
	var out map[string]any
	if len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, &out); err != nil {
			t.Fatalf("unmarshal result for %s: %v (raw=%s)", method, err, string(resp.Result))
		}
	}
	return out
}

func mustFacadeErrCode(t *testing.T, r *rpc.Router, method string, params any, wantNot string) string {
	t.Helper()
	resp := callFacade(r, method, params)
	if resp.OK != nil && *resp.OK {
		t.Fatalf("rpc %s succeeded unexpectedly; expected error", method)
	}
	if resp.Error == nil {
		t.Fatalf("rpc %s returned ok=false with nil error", method)
	}
	if wantNot != "" && resp.Error.Code == wantNot {
		t.Fatalf("rpc %s returned forbidden error code %q: %+v", method, wantNot, resp.Error)
	}
	return resp.Error.Code
}

func TestFacadeChatAuthAll112MethodsRegisteredNoNotImplemented(t *testing.T) {
	_, r := newFacadeChatAuthTestDaemon(t)

	counts := make(map[string]int)
	var targetMethods []string
	for _, m := range contracts.RPCMethods {
		ns, _, _ := strings.Cut(m, ".")
		if chatAuthNamespaces[ns] {
			counts[ns]++
			targetMethods = append(targetMethods, m)
		}
	}

	wantCounts := map[string]int{
		"nativeChat":  3,
		"aiVault":     9,
		"artifacts":   9,
		"speech":      11,
		"usage":       1,
		"accounts":    57,
		"orcaAccount": 9,
		"pairing":     13,
	}
	for ns, want := range wantCounts {
		if counts[ns] != want {
			t.Fatalf("namespace %s count mismatch: got %d, want %d", ns, counts[ns], want)
		}
	}
	if len(targetMethods) != 112 {
		t.Fatalf("total target methods mismatch: got %d, want 112", len(targetMethods))
	}

	for _, m := range targetMethods {
		resp := callFacade(r, m, map[string]any{})
		if resp.Error != nil && (resp.Error.Code == "not_implemented" || resp.Error.Code == "method_not_found") {
			t.Errorf("method %s fell back to %s: %+v", m, resp.Error.Code, resp.Error)
		}
	}
}

func TestFacadeChatAuthNativeChatAndAIVault(t *testing.T) {
	d, r := newFacadeChatAuthTestDaemon(t)
	ctx := context.Background()

	// Seed journal session & events.
	if _, err := d.journal.CreateSession(ctx, chat.ChatSession{
		ID:         "sess-1",
		Title:      "Lean Proof Verification",
		WorktreeID: "wt-1",
		Agent:      "claude",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := d.journal.AppendEvent(ctx, chat.JournalEvent{
		SessionID: "sess-1",
		Role:      chat.RoleUser,
		Content:   "Verify single-flight OAuth refresh invariants",
	}); err != nil {
		t.Fatalf("AppendEvent: %v", err)
	}

	// nativeChat.readSession, subscribe, unsubscribe.
	readRes := mustFacadeOK(t, r, "nativeChat.readSession", map[string]any{"sessionId": "sess-1"})
	evs, _ := readRes["events"].([]any)
	if len(evs) != 1 {
		t.Fatalf("expected 1 event, got %d", len(evs))
	}
	sub := mustFacadeOK(t, r, "nativeChat.subscribe", map[string]any{"sessionId": "sess-1"})
	subID, _ := sub["subscriptionId"].(string)
	if subID == "" {
		t.Fatal("expected non-empty subscriptionId")
	}
	unsub := mustFacadeOK(t, r, "nativeChat.unsubscribe", map[string]any{"subscriptionId": subID})
	if unsub["unsubscribed"] != true {
		t.Fatalf("expected unsubscribed=true, got %+v", unsub)
	}

	// Seed vault FTS5 index.
	if err := d.vault.UpsertSession(ctx, chat.VaultSessionDoc{
		SessionID:  "sess-1",
		Title:      "Lean Proof Verification",
		WorktreeID: "wt-1",
		Agent:      "claude",
	}); err != nil {
		t.Fatalf("UpsertSession: %v", err)
	}
	if _, err := d.vault.IndexMessage(ctx, chat.VaultMessageDoc{
		SessionID:  "sess-1",
		Seq:        1,
		Role:       "user",
		Content:    "Single-flight OAuth refresh invariant verification details",
		WorktreeID: "wt-1",
		Agent:      "claude",
	}); err != nil {
		t.Fatalf("IndexMessage: %v", err)
	}

	status := mustFacadeOK(t, r, "aiVault.searchStatus", nil)
	if status["enabled"] != true || status["sessionCount"] != float64(1) {
		t.Fatalf("unexpected searchStatus: %+v", status)
	}

	search := mustFacadeOK(t, r, "aiVault.searchSessions", map[string]any{"query": "invariant"})
	hits, _ := search["hits"].([]any)
	if len(hits) != 1 {
		t.Fatalf("expected 1 FTS5 hit, got %+v", search)
	}

	list := mustFacadeOK(t, r, "aiVault.listSessions", map[string]any{"agent": "claude"})
	if list["count"] != float64(1) {
		t.Fatalf("expected 1 listed session, got %+v", list)
	}
	if sessionsArr, ok := list["sessions"].([]any); !ok || len(sessionsArr) != 1 {
		t.Fatalf("expected non-nil sessions array of len 1, got %+v", list["sessions"])
	}
	if issuesArr, ok := list["issues"].([]any); !ok || issuesArr == nil || len(issuesArr) != 0 {
		t.Fatalf("expected non-nil empty issues array, got %+v", list["issues"])
	}
	if scannedAt, ok := list["scannedAt"].(string); !ok || scannedAt == "" {
		t.Fatalf("expected non-empty scannedAt string, got %+v", list["scannedAt"])
	}

	// Empty list result must still return non-nil sessions and issues arrays.
	emptyList := mustFacadeOK(t, r, "aiVault.listSessions", map[string]any{"agent": "nonexistent-agent"})
	if sessionsArr, ok := emptyList["sessions"].([]any); !ok || sessionsArr == nil || len(sessionsArr) != 0 {
		t.Fatalf("expected non-nil empty sessions array, got %+v", emptyList["sessions"])
	}
	if issuesArr, ok := emptyList["issues"].([]any); !ok || issuesArr == nil || len(issuesArr) != 0 {
		t.Fatalf("expected non-nil empty issues array, got %+v", emptyList["issues"])
	}

	// resolveSessionTitles accepts both upstream { requests: [...] } and legacy { sessionIds: [...] }
	// and always returns { titles: [{ agent, sessionId, title, kind }] }.
	titlesFromReqs := mustFacadeOK(t, r, "aiVault.resolveSessionTitles", map[string]any{
		"requests": []map[string]any{
			{"agent": "claude", "sessionId": "sess-1"},
			{"agent": "codex", "sessionId": "missing-id"},
		},
	})
	titleArr, ok := titlesFromReqs["titles"].([]any)
	if !ok || len(titleArr) != 1 {
		t.Fatalf("expected titles array of len 1, got %+v", titlesFromReqs)
	}
	t0 := titleArr[0].(map[string]any)
	if t0["agent"] != "claude" || t0["sessionId"] != "sess-1" || t0["title"] != "Lean Proof Verification" || t0["kind"] != "named" {
		t.Fatalf("unexpected title entry from requests: %+v", t0)
	}

	titles := mustFacadeOK(t, r, "aiVault.resolveSessionTitles", map[string]any{"sessionIds": []string{"sess-1"}})
	legacyTitleArr, ok := titles["titles"].([]any)
	if !ok || len(legacyTitleArr) != 1 {
		t.Fatalf("expected titles array of len 1 from sessionIds, got %+v", titles)
	}
	lt0 := legacyTitleArr[0].(map[string]any)
	if lt0["sessionId"] != "sess-1" || lt0["title"] != "Lean Proof Verification" {
		t.Fatalf("unexpected title entry from sessionIds: %+v", lt0)
	}

	handoff := mustFacadeOK(t, r, "aiVault.prepareSessionHandoff", map[string]any{"sessionId": "sess-1"})
	if !strings.Contains(handoff["prompt"].(string), "Lean Proof Verification") {
		t.Fatalf("unexpected handoff prompt: %+v", handoff)
	}
	handoffPrompt := mustFacadeOK(t, r, "aiVault.prepareSessionHandoffPrompt", map[string]any{"sessionId": "sess-1"})
	if !strings.Contains(handoffPrompt["prompt"].(string), "invariant") {
		t.Fatalf("unexpected handoffPrompt: %+v", handoffPrompt)
	}
	resume := mustFacadeOK(t, r, "aiVault.prepareSessionResume", map[string]any{"sessionId": "sess-1"})
	if resume["found"] != true {
		t.Fatalf("unexpected resume: %+v", resume)
	}

	// Disable search and verify empty result with disabled=true.
	mustFacadeOK(t, r, "aiVault.setSearchEnabled", map[string]any{"enabled": false})
	disabledRes := mustFacadeOK(t, r, "aiVault.searchSessions", map[string]any{"query": "invariant"})
	if disabledRes["disabled"] != true {
		t.Fatalf("expected disabled=true, got %+v", disabledRes)
	}
	mustFacadeOK(t, r, "aiVault.setSearchEnabled", map[string]any{"enabled": true})

	// Delete session: rejected cases first, then real delete returns { outcome: "deleted" }.
	rejEmpty := mustFacadeOK(t, r, "aiVault.deleteSession", map[string]any{"agent": "claude", "filePath": "/tmp/foo"})
	if rejEmpty["outcome"] != "rejected" || rejEmpty["agent"] != "claude" || rejEmpty["reason"] != "invalid-path" {
		t.Fatalf("expected rejected invalid-path for empty sessionId, got %+v", rejEmpty)
	}
	rejAgent := mustFacadeOK(t, r, "aiVault.deleteSession", map[string]any{"agent": "bogus-agent", "sessionId": "sess-1"})
	if rejAgent["outcome"] != "rejected" || rejAgent["agent"] != "bogus-agent" || rejAgent["reason"] != "unsupported-agent" {
		t.Fatalf("expected rejected unsupported-agent, got %+v", rejAgent)
	}
	rejMissing := mustFacadeOK(t, r, "aiVault.deleteSession", map[string]any{"agent": "claude", "sessionId": "does-not-exist"})
	if rejMissing["outcome"] != "rejected" || rejMissing["agent"] != "claude" || rejMissing["reason"] != "undiscoverable-path" {
		t.Fatalf("expected rejected undiscoverable-path for missing session, got %+v", rejMissing)
	}

	delRes := mustFacadeOK(t, r, "aiVault.deleteSession", map[string]any{"agent": "claude", "sessionId": "sess-1"})
	if delRes["outcome"] != "deleted" {
		t.Fatalf("expected outcome=deleted, got %+v", delRes)
	}
	afterDel := mustFacadeOK(t, r, "aiVault.searchStatus", nil)
	if afterDel["sessionCount"] != float64(0) {
		t.Fatalf("expected 0 sessions after delete, got %+v", afterDel)
	}
}

func TestFacadeChatAuthArtifactsAndSpeechAndUsage(t *testing.T) {
	_, r := newFacadeChatAuthTestDaemon(t)

	// Artifacts full lifecycle.
	pub := mustFacadeOK(t, r, "artifacts.publish", map[string]any{
		"intentId": "art-test-1",
		"title":    "Report v1",
		"filename": "report.md",
		"mimeType": "text/markdown",
		"content":  "# Hello",
	})
	artID := pub["id"].(string)

	link := mustFacadeOK(t, r, "artifacts.getPublishedLink", map[string]any{"id": artID})
	if link["published"] != false {
		t.Fatalf("expected not published before share: %+v", link)
	}
	shared := mustFacadeOK(t, r, "artifacts.share", map[string]any{"id": artID})
	if !strings.HasPrefix(shared["shareUrl"].(string), "orca://artifact/") {
		t.Fatalf("unexpected shareUrl: %+v", shared)
	}
	updated := mustFacadeOK(t, r, "artifacts.update", map[string]any{
		"id":      artID,
		"title":   "Report v2",
		"content": "# Hello v2",
	})
	if updated["title"] != "Report v2" {
		t.Fatalf("expected updated title, got %+v", updated)
	}
	avail := mustFacadeOK(t, r, "artifacts.mobileAvailability", nil)
	if avail["count"] != float64(1) {
		t.Fatalf("expected 1 mobile-available artifact, got %+v", avail)
	}
	mobList := mustFacadeOK(t, r, "artifacts.mobileList", nil)
	if len(mobList["artifacts"].([]any)) != 1 {
		t.Fatalf("expected 1 mobile artifact: %+v", mobList)
	}
	mustFacadeOK(t, r, "artifacts.unshare", map[string]any{"id": artID})
	afterUnshare := mustFacadeOK(t, r, "artifacts.mobileList", nil)
	if len(afterUnshare["artifacts"].([]any)) != 0 {
		t.Fatalf("expected 0 active mobile artifacts after unshare: %+v", afterUnshare)
	}
	mustFacadeOK(t, r, "artifacts.delete", map[string]any{"id": artID})
	afterDel := mustFacadeOK(t, r, "artifacts.list", nil)
	if len(afterDel["artifacts"].([]any)) != 0 {
		t.Fatalf("expected 0 artifacts after delete: %+v", afterDel)
	}

	// Speech OpenAI key lifecycle (never leaks key).
	secretKey := "sk-super-secret-speech-key-12345"
	st0 := mustFacadeOK(t, r, "speech.openAiKey.status", nil)
	if st0["configured"] != false {
		t.Fatalf("expected configured=false initially: %+v", st0)
	}
	setResp := callFacade(r, "speech.openAiKey.set", map[string]any{"apiKey": secretKey})
	if strings.Contains(string(setResp.Result), secretKey) {
		t.Fatal("speech.openAiKey.set leaked secret key")
	}
	st1 := mustFacadeOK(t, r, "speech.openAiKey.status", nil)
	if st1["configured"] != true {
		t.Fatalf("expected configured=true: %+v", st1)
	}
	mustFacadeOK(t, r, "speech.openAiKey.clear", nil)
	st2 := mustFacadeOK(t, r, "speech.openAiKey.status", nil)
	if st2["configured"] != false {
		t.Fatalf("expected configured=false after clear: %+v", st2)
	}

	// Speech dictation session + model cache.
	setup := mustFacadeOK(t, r, "speech.dictation.setup", nil)
	if setup["maxBufferBytes"] != float64(chat.MaxSpeechBufferBytes) {
		t.Fatalf("unexpected setup: %+v", setup)
	}
	start := mustFacadeOK(t, r, "speech.dictation.start", map[string]any{"sessionId": "sp-1", "language": "en"})
	chunk := mustFacadeOK(t, r, "speech.dictation.chunk", map[string]any{
		"sessionId": start["sessionId"],
		"pcmBase64": base64.StdEncoding.EncodeToString([]byte{0, 1, 2, 3}),
	})
	if chunk["bufferedBytes"] != float64(4) {
		t.Fatalf("expected 4 buffered bytes, got %+v", chunk)
	}
	// Finish without API key fails closed with unauthorized (never not_implemented).
	if code := mustFacadeErrCode(t, r, "speech.dictation.finish", map[string]any{"sessionId": "sp-1"}, "not_implemented"); code != "unauthorized" {
		t.Fatalf("expected unauthorized when finishing without key, got %q", code)
	}
	start2 := mustFacadeOK(t, r, "speech.dictation.start", map[string]any{"sessionId": "sp-2"})
	cancel := mustFacadeOK(t, r, "speech.dictation.cancel", map[string]any{"sessionId": start2["sessionId"]})
	if cancel["state"] != string(chat.SpeechCancelled) {
		t.Fatalf("expected cancelled state, got %+v", cancel)
	}

	models := mustFacadeOK(t, r, "speech.models.list", nil)
	if len(models["models"].([]any)) == 0 {
		t.Fatalf("expected default speech model catalog, got %+v", models)
	}
	if code := mustFacadeErrCode(t, r, "speech.models.download", map[string]any{"modelId": "whisper-tiny-en"}, "not_implemented"); code != "unavailable" {
		t.Fatalf("expected unavailable for offline model download, got %q", code)
	}
	mustFacadeOK(t, r, "speech.models.delete", map[string]any{"modelId": "whisper-tiny-en"})

	// Usage call ops.
	mustFacadeOK(t, r, "usage.call", map[string]any{
		"op":       "ingest",
		"provider": string(chat.UsageClaude),
		"records": []chat.UsageEventRecord{{
			Provider:  chat.UsageClaude,
			DedupeKey: "d-1",
			SessionID: "s-1",
			Model:     "claude-sonnet-4",
			Timestamp: time.Now().UTC(),
			Tokens:    chat.TokenTotals{InputTokens: 100, OutputTokens: 50},
		}},
	})
	sum := mustFacadeOK(t, r, "usage.call", map[string]any{"op": "summary"})
	if sum["recordCount"] != float64(1) {
		t.Fatalf("expected 1 usage record in summary: %+v", sum)
	}
	mustFacadeOK(t, r, "usage.call", map[string]any{"op": "snapshot", "provider": "claude"})
	mustFacadeOK(t, r, "usage.call", map[string]any{"op": "daily"})
	mustFacadeOK(t, r, "usage.call", map[string]any{"op": "breakdown"})
	mustFacadeOK(t, r, "usage.call", map[string]any{"op": "recentSessions"})
	mustFacadeOK(t, r, "usage.call", map[string]any{"op": "scanState", "provider": "claude"})
	mustFacadeOK(t, r, "usage.call", map[string]any{"op": "setEnabled", "provider": "claude", "enabled": true})
	mustFacadeOK(t, r, "usage.call", map[string]any{"op": "rateLimits"})
	mustFacadeOK(t, r, "usage.call", map[string]any{"op": "providers"})
	mustFacadeErrCode(t, r, "usage.call", map[string]any{"op": "bogus"}, "not_implemented")
}

func TestFacadeChatAuthAccountsOrcaAccountAndPairing(t *testing.T) {
	d, r := newFacadeChatAuthTestDaemon(t)

	// Claude accounts + sign-in flow.
	mustFacadeOK(t, r, "accounts.addClaudeFromConfigDir", map[string]any{"accountId": "cl-1", "configDir": "/tmp/claude1"})
	renamed := mustFacadeOK(t, r, "accounts.renameClaude", map[string]any{"accountId": "cl-1", "name": "Work Claude"})
	if renamed["displayName"] != "Work Claude" {
		t.Fatalf("unexpected renameClaude result: %+v", renamed)
	}
	mustFacadeOK(t, r, "accounts.selectClaude", map[string]any{"accountId": "cl-1"})
	mustFacadeOK(t, r, "accounts.useClaudeResetGrant", map[string]any{"accountId": "cl-1"})

	// Verify accounts.list with {"refreshUsage": false} matches upstream AccountsListSnapshot shape.
	evCh, unsub := d.events.Subscribe(16)
	defer unsub()
	listSnap := mustFacadeOK(t, r, "accounts.list", map[string]any{"refreshUsage": false})
	if _, bad := listSnap["Providers"]; bad {
		t.Fatalf("accounts.list returned legacy PascalCase Providers: %+v", listSnap)
	}
	for _, key := range []string{"claude", "codex", "opencode", "devin", "antigravity", "grok", "cursor", "copilot", "minimax", "zcode", "deepseek"} {
		prov, ok := listSnap[key].(map[string]any)
		if !ok {
			t.Fatalf("accounts.list missing provider key %q: %+v", key, listSnap)
		}
		if _, ok := prov["accounts"].([]any); !ok {
			t.Fatalf("accounts.list[%s].accounts must be array, got %#v", key, prov["accounts"])
		}
		rt, ok := prov["activeAccountIdsByRuntime"].(map[string]any)
		if !ok {
			t.Fatalf("accounts.list[%s] missing activeAccountIdsByRuntime: %+v", key, prov)
		}
		if _, ok := rt["wsl"].(map[string]any); !ok {
			t.Fatalf("accounts.list[%s].activeAccountIdsByRuntime.wsl must be object, got %#v", key, rt["wsl"])
		}
	}
	claudeSnap := listSnap["claude"].(map[string]any)
	if claudeSnap["activeAccountId"] != "cl-1" {
		t.Fatalf("expected claude.activeAccountId=cl-1, got %+v", claudeSnap)
	}
	clAccts := claudeSnap["accounts"].([]any)
	if len(clAccts) != 1 || clAccts[0].(map[string]any)["displayName"] != "Work Claude" {
		t.Fatalf("expected renamed claude account in accounts.list snapshot, got %+v", clAccts)
	}
	if _, ok := listSnap["rateLimits"].(map[string]any); !ok {
		t.Fatalf("accounts.list missing rateLimits object: %+v", listSnap)
	}

	// Verify accounts.subscribe returns initial ready snapshot AND emits initial snapshot event.
	subRes := mustFacadeOK(t, r, "accounts.subscribe", nil)
	if subRes["type"] != "ready" || subRes["subscribed"] != true {
		t.Fatalf("unexpected accounts.subscribe response: %+v", subRes)
	}
	subSnap, ok := subRes["snapshot"].(map[string]any)
	if !ok {
		t.Fatalf("accounts.subscribe missing snapshot: %+v", subRes)
	}
	if _, ok := subSnap["claude"].(map[string]any)["accounts"].([]any); !ok {
		t.Fatalf("accounts.subscribe snapshot.claude.accounts must be array: %+v", subSnap)
	}
	if _, ok := subSnap["rateLimits"].(map[string]any); !ok {
		t.Fatalf("accounts.subscribe snapshot missing rateLimits: %+v", subSnap)
	}
	sawInitEvent := false
	deadline := time.After(2 * time.Second)
	for !sawInitEvent {
		select {
		case ev := <-evCh:
			if ev.Topic == "accounts.changed" {
				if m, ok := ev.Payload.(map[string]any); ok && m["type"] == "snapshot" && m["subscriptionId"] == subRes["subscriptionId"] {
					sawInitEvent = true
				}
			}
		case <-deadline:
			t.Fatal("timed out waiting for initial accounts.subscribe snapshot event")
		}
	}
	mustFacadeOK(t, r, "accounts.unsubscribe", map[string]any{"subscriptionId": subRes["subscriptionId"]})

	flow := mustFacadeOK(t, r, "accounts.beginClaudeSignIn", map[string]any{"accountId": "cl-oauth-1"})
	mustFacadeOK(t, r, "accounts.finishClaudeSignIn", map[string]any{
		"flowId":      flow["flowId"],
		"accountId":   "cl-oauth-1",
		"accessToken": "tok-claude-secret",
	})
	mustFacadeOK(t, r, "accounts.removeClaude", map[string]any{"accountId": "cl-1"})

	// Codex accounts + target + reset credit.
	mustFacadeOK(t, r, "accounts.addCodexFromHome", map[string]any{"accountId": "cx-1", "homeDir": "/tmp/cx1"})
	mustFacadeOK(t, r, "accounts.renameCodex", map[string]any{"accountId": "cx-1", "name": "Main Codex"})
	mustFacadeOK(t, r, "accounts.selectCodex", map[string]any{"accountId": "cx-1"})
	mustFacadeOK(t, r, "accounts.selectCodexForTarget", map[string]any{"targetId": "repo-1", "accountId": "cx-1"})
	mustFacadeOK(t, r, "accounts.consumeCodexResetCredit", map[string]any{"accountId": "cx-1"})
	mustFacadeOK(t, r, "accounts.removeCodex", map[string]any{"accountId": "cx-1"})

	// Generic Data accounts (grok/cursor/copilot/opencode-go).
	mustFacadeOK(t, r, "accounts.addDataFromHome", map[string]any{
		"provider":  string(auth.ProviderGrokAccounts),
		"accountId": "grok-1",
		"homeDir":   "/tmp/grok",
	})
	mustFacadeOK(t, r, "accounts.selectData", map[string]any{"provider": string(auth.ProviderGrokAccounts), "accountId": "grok-1"})
	mustFacadeOK(t, r, "accounts.listData", map[string]any{"provider": string(auth.ProviderGrokAccounts)})
	mustFacadeOK(t, r, "accounts.removeData", map[string]any{"provider": string(auth.ProviderGrokAccounts), "accountId": "grok-1"})

	// DeepSeek, MiniMax, ZCode Plan credentials (never expose secrets!).
	for _, tc := range []struct {
		save, status, clear string
		secret              string
	}{
		{"accounts.deepseekSaveApiKey", "accounts.deepseekCredentialsStatus", "accounts.deepseekClearApiKey", "sk-ds-secret"},
		{"accounts.minimaxSaveApiKey", "accounts.minimaxCredentialsStatus", "accounts.minimaxClearApiKey", "sk-mm-secret"},
		{"accounts.zcodePlanSaveApiKey", "accounts.zcodePlanCredentialsStatus", "accounts.zcodePlanClearApiKey", "sk-zc-secret"},
	} {
		resp := callFacade(r, tc.save, map[string]any{"apiKey": tc.secret})
		if strings.Contains(string(resp.Result), tc.secret) {
			t.Fatalf("%s leaked secret", tc.save)
		}
		st := mustFacadeOK(t, r, tc.status, nil)
		if st["apiKeyConfigured"] != true {
			t.Fatalf("%s expected apiKeyConfigured=true: %+v", tc.status, st)
		}
		mustFacadeOK(t, r, tc.clear, nil)
		stAfter := mustFacadeOK(t, r, tc.status, nil)
		if stAfter["apiKeyConfigured"] != false {
			t.Fatalf("%s expected apiKeyConfigured=false after clear: %+v", tc.status, stAfter)
		}
	}
	mustFacadeOK(t, r, "accounts.minimaxSaveSessionCookie", map[string]any{"sessionCookie": "mm-cookie-secret"})
	mmSt := mustFacadeOK(t, r, "accounts.minimaxCredentialsStatus", nil)
	if mmSt["sessionCookieConfigured"] != true {
		t.Fatalf("expected minimax sessionCookieConfigured=true: %+v", mmSt)
	}
	mustFacadeOK(t, r, "accounts.minimaxClearSessionCookie", nil)

	// Antigravity accounts + reorder + chat auth + API key.
	mustFacadeOK(t, r, "accounts.antigravityAddCurrent", map[string]any{"accountId": "ag-1", "displayName": "AG One"})
	mustFacadeOK(t, r, "accounts.antigravityAddCurrent", map[string]any{"accountId": "ag-2", "displayName": "AG Two"})
	mustFacadeOK(t, r, "accounts.antigravityReorder", map[string]any{"accountIds": []string{"ag-2", "ag-1"}})
	agList := mustFacadeOK(t, r, "accounts.antigravityList", nil)
	firstAG := agList["accounts"].([]any)[0].(map[string]any)
	if firstAG["id"] != "ag-2" {
		t.Fatalf("expected reordered first account ag-2, got %+v", firstAG)
	}
	mustFacadeOK(t, r, "accounts.antigravityChatApiKeySave", map[string]any{"apiKey": "ag-secret"})
	agAuth := mustFacadeOK(t, r, "accounts.antigravityChatAuthDetect", nil)
	if agAuth["recommendedMode"] != "apiKey" {
		t.Fatalf("expected recommendedMode=apiKey, got %+v", agAuth)
	}
	mustFacadeOK(t, r, "accounts.antigravityChatAuthApply", map[string]any{"mode": "apiKey"})
	mustFacadeOK(t, r, "accounts.antigravityChatApiKeyClear", nil)

	// orcaAccount lifecycle (never leaks accessToken).
	oaFlow := mustFacadeOK(t, r, "orcaAccount.signIn.start", nil)
	oaDone := callFacade(r, "orcaAccount.signIn.complete", map[string]any{
		"flowId":      oaFlow["flowId"],
		"userId":      "user-1",
		"email":       "dev@example.com",
		"orgs":        []string{"org-a", "org-b"},
		"accessToken": "orca-secret-token-xyz",
	})
	if strings.Contains(string(oaDone.Result), "orca-secret-token-xyz") {
		t.Fatal("orcaAccount.signIn.complete leaked access token")
	}
	oaStatus := mustFacadeOK(t, r, "orcaAccount.status", nil)
	if oaStatus["signedIn"] != true || oaStatus["orgId"] != "org-a" {
		t.Fatalf("unexpected orcaAccount.status: %+v", oaStatus)
	}
	mustFacadeOK(t, r, "orcaAccount.selectOrg", map[string]any{"orgId": "org-b"})
	mustFacadeOK(t, r, "orcaAccount.signOut", nil)
	oaAfter := mustFacadeOK(t, r, "orcaAccount.status", nil)
	if oaAfter["signedIn"] != false {
		t.Fatalf("expected signedIn=false after signOut: %+v", oaAfter)
	}

	// Pairing offer -> exchange (single-use!) -> registerDeviceKey -> relay -> revoke.
	offer := mustFacadeOK(t, r, "pairing.createOffer", map[string]any{"ttlSeconds": 60})
	uri, _ := offer["uri"].(string)
	if !strings.HasPrefix(uri, "orca://pair?") {
		t.Fatalf("expected orca://pair URI, got %q", uri)
	}
	ticket := offer["ticket"].(string)
	exchanged := mustFacadeOK(t, r, "pairing.exchangeTicket", map[string]any{
		"ticket":   ticket,
		"deviceId": "dev-desktop-1",
		"name":     "MacBook Pro",
	})
	if exchanged["deviceId"] != "dev-desktop-1" {
		t.Fatalf("unexpected exchange result: %+v", exchanged)
	}
	// Replay of single-use ticket must fail closed.
	mustFacadeErrCode(t, r, "pairing.exchangeTicket", map[string]any{"ticket": ticket}, "not_implemented")

	// Register v2 device key -> latches peer in authLatch.
	reg := mustFacadeOK(t, r, "pairing.registerDeviceKey", map[string]any{
		"deviceId":    "dev-desktop-1",
		"publicKey":   "pk-desktop-1",
		"e2eeVersion": 2,
	})
	if reg["v2Latched"] != true {
		t.Fatalf("expected v2Latched=true, got %+v", reg)
	}

	// Provision relay enforces host ID match.
	mustFacadeErrCode(t, r, "pairing.provisionRelay", map[string]any{
		"deviceId":       "dev-desktop-1",
		"relayUrl":       "wss://relay.example.com",
		"expectedHostId": "wrong-host",
	}, "not_implemented")
	mustFacadeOK(t, r, "pairing.provisionRelay", map[string]any{
		"deviceId":       "dev-desktop-1",
		"relayUrl":       "wss://relay.example.com",
		"expectedHostId": d.cfg.HostID,
	})

	// Delegated mobile flow + revocation closes hooks and blocks sync/re-registration.
	mobOffer := mustFacadeOK(t, r, "pairing.pairedDesktop.createMobileOffer", map[string]any{"desktopId": "dev-desktop-1"})
	mustFacadeOK(t, r, "pairing.exchangeTicket", map[string]any{
		"ticket":   mobOffer["ticket"],
		"deviceId": "dev-mobile-1",
		"name":     "Phone",
	})
	mobList := mustFacadeOK(t, r, "pairing.pairedDesktop.listMobile", map[string]any{"desktopId": "dev-desktop-1"})
	if len(mobList["devices"].([]any)) != 1 {
		t.Fatalf("expected 1 mobile device, got %+v", mobList)
	}
	mustFacadeOK(t, r, "pairing.delegatedMobileDevice.sync", map[string]any{"deviceId": "dev-mobile-1"})

	var revokedHookFired atomic.Bool
	d.authManager.OnDeviceRevoke("dev-mobile-1", func() { revokedHookFired.Store(true) })
	mustFacadeOK(t, r, "pairing.pairedDesktop.revokeMobile", map[string]any{"deviceId": "dev-mobile-1"})
	if !revokedHookFired.Load() || !d.authManager.IsPairingRevoked("dev-mobile-1") {
		t.Fatal("expected mobile revocation hook and authManager revoked flag")
	}
	if code := mustFacadeErrCode(t, r, "pairing.delegatedMobileDevice.sync", map[string]any{"deviceId": "dev-mobile-1"}, "not_implemented"); code != contracts.ErrPairingRevoked.Error() {
		t.Fatalf("expected pairing_revoked on revoked sync, got %q", code)
	}
	if code := mustFacadeErrCode(t, r, "pairing.registerDeviceKey", map[string]any{"deviceId": "dev-mobile-1", "publicKey": "pk2"}, "not_implemented"); code != contracts.ErrPairingRevoked.Error() {
		t.Fatalf("expected pairing_revoked on revoked registerDeviceKey, got %q", code)
	}
}

func TestFacadeChatAuthConcurrentRaceFree(t *testing.T) {
	_, r := newFacadeChatAuthTestDaemon(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_ = callFacade(r, "accounts.list", nil)
				_ = callFacade(r, "aiVault.searchStatus", nil)
				_ = callFacade(r, "artifacts.mobileAvailability", nil)
				_ = callFacade(r, "speech.openAiKey.status", nil)
				_ = callFacade(r, "usage.call", map[string]any{"op": "summary"})
				_ = callFacade(r, "orcaAccount.status", nil)
				_ = callFacade(r, "pairing.listDevices", nil)
				_ = callFacade(r, "pairing.getEndpoints", nil)
			}
		}(i)
	}
	wg.Wait()
}

func TestFacadeChatAuthPairingTokenPersistenceRelayAndCleanup(t *testing.T) {
	dataRoot := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "orca-ca-p-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(dataRoot)
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-machine-chat-auth-persist"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	r := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  d.runtimeID,
		SourceID:   d.cfg.SourceID,
		AppVersion: d.cfg.AppVersion,
	})
	d.registerChatAuthDomainFacades(r)

	// 1. pairing.createOffer includes ticket in orca://pair URI.
	offer := mustFacadeOK(t, r, "pairing.createOffer", map[string]any{"ttlSeconds": 60})
	rawURI, _ := offer["uri"].(string)
	parsedURI, err := url.Parse(rawURI)
	if err != nil {
		t.Fatalf("parse offer uri %q: %v", rawURI, err)
	}
	if parsedURI.Query().Get("ticket") != offer["ticket"].(string) {
		t.Fatalf("expected ticket in URI query, got %q (want %q)", parsedURI.Query().Get("ticket"), offer["ticket"].(string))
	}

	// 2. Desktop exchange registers CallerScopePaired token in Daemon & SQLite.
	dEx := mustFacadeOK(t, r, "pairing.exchangeTicket", map[string]any{
		"ticket":   offer["ticket"],
		"deviceId": "dev-desk-persist",
		"name":     "Desk",
	})
	deskTok := dEx["token"].(string)
	if dEx["scope"] != string(rpc.CallerScopePaired) {
		t.Fatalf("expected desktop scope paired, got %+v", dEx)
	}
	id, ok := d.resolveDevice(deskTok)
	if !ok || id.DeviceID != "dev-desk-persist" || id.Scope != rpc.CallerScopePaired {
		t.Fatalf("resolveDevice desktop failed: ok=%v id=%+v", ok, id)
	}

	// 3. Mobile exchange registers CallerScopeMobile token.
	mobOffer := mustFacadeOK(t, r, "pairing.pairedDesktop.createMobileOffer", map[string]any{"desktopId": "dev-desk-persist"})
	mEx := mustFacadeOK(t, r, "pairing.exchangeTicket", map[string]any{
		"ticket":   mobOffer["ticket"],
		"deviceId": "dev-mob-persist",
		"name":     "Phone",
	})
	mobTok := mEx["token"].(string)
	if mEx["scope"] != string(rpc.CallerScopeMobile) {
		t.Fatalf("expected mobile scope, got %+v", mEx)
	}
	mid, mok := d.resolveDevice(mobTok)
	if !mok || mid.DeviceID != "dev-mob-persist" || mid.Scope != rpc.CallerScopeMobile {
		t.Fatalf("resolveDevice mobile failed: ok=%v id=%+v", mok, mid)
	}

	persisted := d.ListPairedDevices()
	if len(persisted) != 2 {
		t.Fatalf("expected 2 persisted paired devices, got %+v", persisted)
	}

	// 4. RelayConnected is false when relay is not connected.
	prov := mustFacadeOK(t, r, "pairing.provisionRelay", map[string]any{
		"deviceId": "dev-desk-persist",
		"relayUrl": "wss://relay.example.com",
	})
	if prov["connected"] != false {
		t.Fatalf("expected provisionRelay connected=false, got %+v", prov)
	}
	avail := mustFacadeOK(t, r, "artifacts.mobileAvailability", nil)
	if avail["relayConnected"] != false {
		t.Fatalf("expected artifacts.mobileAvailability relayConnected=false, got %+v", avail)
	}

	// 5. Simulate restart by wiping in-memory st.devices; listDevices / listMobile merge SQLite!
	st := d.chatAuthState()
	st.mu.Lock()
	clear(st.devices)
	st.mu.Unlock()
	listed := mustFacadeOK(t, r, "pairing.listDevices", nil)
	if len(listed["devices"].([]any)) != 2 {
		t.Fatalf("expected 2 devices merged from ListPairedDevices, got %+v", listed)
	}
	mobListed := mustFacadeOK(t, r, "pairing.pairedDesktop.listMobile", nil)
	if len(mobListed["devices"].([]any)) != 1 {
		t.Fatalf("expected 1 mobile device merged from ListPairedDevices, got %+v", mobListed)
	}

	// 6. Revoke removes persisted token and rejects resolveDevice.
	mustFacadeOK(t, r, "pairing.revokeDevice", map[string]any{"deviceId": "dev-desk-persist"})
	if _, ok := d.resolveDevice(deskTok); ok {
		t.Fatal("expected revoked desktop token rejected")
	}
	mustFacadeOK(t, r, "pairing.pairedDesktop.revokeMobile", map[string]any{"deviceId": "dev-mob-persist"})
	if _, ok := d.resolveDevice(mobTok); ok {
		t.Fatal("expected revoked mobile token rejected")
	}
	if len(d.ListPairedDevices()) != 0 {
		t.Fatalf("expected 0 persisted paired devices after revoke, got %+v", d.ListPairedDevices())
	}

	// 7. nativeChat.readSession indexes into d.vault so aiVault.searchSessions returns results.
	if _, err := d.journal.CreateSession(ctx, chat.ChatSession{
		ID:         "sess-auto-idx",
		Title:      "Auto Indexed Session",
		WorktreeID: "wt-auto",
		Agent:      "claude",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := d.journal.AppendEvent(ctx, chat.JournalEvent{
		SessionID: "sess-auto-idx",
		Role:      chat.RoleUser,
		Kind:      chat.EventMessage,
		Content:   "quantum_lattice_search_token_42",
	}); err != nil {
		t.Fatalf("AppendEvent: %v", err)
	}
	mustFacadeOK(t, r, "nativeChat.readSession", map[string]any{"sessionId": "sess-auto-idx"})
	search := mustFacadeOK(t, r, "aiVault.searchSessions", map[string]any{"query": "quantum_lattice_search_token_42"})
	hits, _ := search["hits"].([]any)
	if len(hits) != 1 {
		t.Fatalf("expected 1 hit from auto-indexed nativeChat.readSession, got %+v", search)
	}

	// 8. Persist chat_auth.state (orca account, accountNames, artifactOverlays) and re-hydrate.
	oaFlow := mustFacadeOK(t, r, "orcaAccount.signIn.start", nil)
	mustFacadeOK(t, r, "orcaAccount.signIn.complete", map[string]any{
		"flowId":      oaFlow["flowId"],
		"userId":      "u-persist",
		"email":       "persist@example.com",
		"orgs":        []string{"org-p1"},
		"accessToken": "secret-not-persisted",
	})
	mustFacadeOK(t, r, "accounts.addClaudeFromConfigDir", map[string]any{
		"accountId":   "acct-p1",
		"displayName": "Original Name",
	})
	mustFacadeOK(t, r, "accounts.renameClaude", map[string]any{
		"accountId": "acct-p1",
		"name":      "Persisted Rename",
	})
	pub := mustFacadeOK(t, r, "artifacts.publish", map[string]any{
		"intentId": "art-persist-1",
		"title":    "Initial",
		"filename": "note.txt",
		"mimeType": "text/plain",
		"content":  "artifact body",
	})
	mustFacadeOK(t, r, "artifacts.update", map[string]any{
		"id":    pub["id"],
		"title": "Persisted Overlay Title",
	})

	deleteChatAuthState(d)
	oaStatus := mustFacadeOK(t, r, "orcaAccount.status", nil)
	if oaStatus["signedIn"] != true || oaStatus["email"] != "persist@example.com" || oaStatus["orgId"] != "org-p1" {
		t.Fatalf("expected hydrated orcaAccount state, got %+v", oaStatus)
	}
	artList := mustFacadeOK(t, r, "artifacts.list", nil)
	arts := artList["artifacts"].([]any)
	if len(arts) != 1 || arts[0].(map[string]any)["title"] != "Persisted Overlay Title" {
		t.Fatalf("expected hydrated artifact overlay title, got %+v", artList)
	}
	acctsList := mustFacadeOK(t, r, "accounts.list", map[string]any{"provider": string(auth.ProviderClaudeAccounts)})
	acctsRaw, _ := json.Marshal(acctsList)
	if !strings.Contains(string(acctsRaw), "Persisted Rename") {
		t.Fatalf("expected hydrated account rename, got %s", string(acctsRaw))
	}

	// 9. d.Stop() cleans up chatAuthStates[d] automatically via d.AddCleanup.
	chatAuthStatesMu.Lock()
	_, presentBefore := chatAuthStates[d]
	chatAuthStatesMu.Unlock()
	if !presentBefore {
		t.Fatal("expected daemon present in chatAuthStates before Stop")
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopCancel()
	if err := d.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	chatAuthStatesMu.Lock()
	_, presentAfter := chatAuthStates[d]
	chatAuthStatesMu.Unlock()
	if presentAfter {
		t.Fatal("expected daemon removed from chatAuthStates on Stop via AddCleanup")
	}
}

func TestFacadeChatAuthAiVaultMicroPi(t *testing.T) {
	d, r := newFacadeChatAuthTestDaemon(t)
	ctx := context.Background()

	if !isValidAiVaultAgent("micropi") {
		t.Fatal("expected micropi in validAiVaultAgents")
	}

	// Missing micropi session is rejected as undiscoverable-path (not unsupported-agent).
	rejMissing := mustFacadeOK(t, r, "aiVault.deleteSession", map[string]any{
		"agent":     "micropi",
		"sessionId": "missing-upi-sess",
	})
	if rejMissing["outcome"] != "rejected" || rejMissing["reason"] != "undiscoverable-path" {
		t.Fatalf("expected undiscoverable-path for missing micropi session, got %+v", rejMissing)
	}

	// Seed a real micropi session and verify listSessions, resolveSessionTitles, and deleteSession.
	if err := d.vault.UpsertSession(ctx, chat.VaultSessionDoc{
		SessionID:  "upi-vault-1",
		Title:      "µPi Session Title",
		WorktreeID: "wt-upi",
		Agent:      "micropi",
		UpdatedAt:  time.Now().UTC(),
	}); err != nil {
		t.Fatalf("UpsertSession: %v", err)
	}

	listed := mustFacadeOK(t, r, "aiVault.listSessions", map[string]any{"agent": "micropi"})
	if listed["count"] != float64(1) {
		t.Fatalf("expected 1 micropi session in listSessions, got %+v", listed)
	}

	titles := mustFacadeOK(t, r, "aiVault.resolveSessionTitles", map[string]any{
		"requests": []map[string]any{{"agent": "micropi", "sessionId": "upi-vault-1"}},
	})
	tlist := titles["titles"].([]any)
	if len(tlist) != 1 || tlist[0].(map[string]any)["agent"] != "micropi" || tlist[0].(map[string]any)["title"] != "µPi Session Title" {
		t.Fatalf("unexpected resolveSessionTitles result: %+v", titles)
	}

	del := mustFacadeOK(t, r, "aiVault.deleteSession", map[string]any{
		"agent":     "micropi",
		"sessionId": "upi-vault-1",
	})
	if del["outcome"] != "deleted" {
		t.Fatalf("expected outcome=deleted for micropi session, got %+v", del)
	}
}

func TestPairedDesktopMobileOfferQRAndClaim(t *testing.T) {
	d, r := newFacadeChatAuthTestDaemon(t)
	ctx := context.Background()

	// 1. Call pairing.pairedDesktop.createMobileOffer as a Tailscale Web client.
	rawParams, _ := json.Marshal(map[string]any{
		"connectionMode": "local-only",
		"rotate":         true,
	})
	resp := r.Dispatch(ctx, rpc.CallContext{
		Scope:          rpc.CallerScopePaired,
		DeviceID:       "web-client-1",
		ClientEndpoint: "wss://inference.taileba890.ts.net",
	}, contracts.RPCRequest{
		ID:     "qr-1",
		Method: "pairing.pairedDesktop.createMobileOffer",
		Params: rawParams,
	})
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("createMobileOffer failed: %+v", resp.Error)
	}
	var res map[string]any
	if err := json.Unmarshal(resp.Result, &res); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if res["available"] != true || res["direct"] != true || res["connectionMode"] != "local-only" {
		t.Fatalf("unexpected mobile offer shape: %+v", res)
	}
	pairingURL, _ := res["pairingUrl"].(string)
	if !strings.HasPrefix(pairingURL, "orca://pair?code=") {
		t.Fatalf("expected orca://pair?code= URL, got %q", pairingURL)
	}
	u, err := url.Parse(pairingURL)
	if err != nil {
		t.Fatalf("parse pairingUrl: %v", err)
	}
	codeBytes, err := base64.RawURLEncoding.DecodeString(u.Query().Get("code"))
	if err != nil {
		t.Fatalf("decode base64url code: %v", err)
	}
	var offerPayload struct {
		V              int    `json:"v"`
		Endpoint       string `json:"endpoint"`
		DeviceToken    string `json:"deviceToken"`
		PublicKeyB64   string `json:"publicKeyB64"`
		PairedDeviceID string `json:"pairedDeviceId"`
		Scope          string `json:"scope"`
	}
	if err := json.Unmarshal(codeBytes, &offerPayload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if offerPayload.V != 2 || offerPayload.Endpoint != "wss://inference.taileba890.ts.net" || offerPayload.Scope != "mobile" || len(offerPayload.PublicKeyB64) != 44 {
		t.Fatalf("unexpected decoded PairingOffer v2: %+v", offerPayload)
	}

	// 2. Pending QR must not pollute paired device list before phone connects.
	before := mustFacadeOK(t, r, "pairing.pairedDesktop.listMobile", nil)
	if len(before["devices"].([]any)) != 0 {
		t.Fatalf("expected 0 mobile devices before scan, got %+v", before)
	}

	// 3. Phone connecting with deviceToken claims the pending offer & persists it!
	ident, ok := d.resolveDevice(offerPayload.DeviceToken)
	if !ok || ident.DeviceID != offerPayload.PairedDeviceID || ident.Scope != rpc.CallerScopeMobile || !ident.DelegatedMobile {
		t.Fatalf("expected pending mobile token claimed, got ok=%v ident=%+v", ok, ident)
	}
	after := mustFacadeOK(t, r, "pairing.pairedDesktop.listMobile", nil)
	if len(after["devices"].([]any)) != 1 {
		t.Fatalf("expected 1 paired mobile device after claim, got %+v", after)
	}

	// 4. Revoke returns status=revoked and invalidates token.
	rev := mustFacadeOK(t, r, "pairing.pairedDesktop.revokeMobile", map[string]any{"deviceId": offerPayload.PairedDeviceID})
	if rev["status"] != "revoked" {
		t.Fatalf("expected status=revoked, got %+v", rev)
	}
	if _, ok := d.resolveDevice(offerPayload.DeviceToken); ok {
		t.Fatal("expected revoked mobile token rejected")
	}
}
