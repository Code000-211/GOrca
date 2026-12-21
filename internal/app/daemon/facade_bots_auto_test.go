package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func newFacadeBotsAutoTestDaemon(t *testing.T) (*Daemon, *rpc.Router) {
	t.Helper()
	dataRoot := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "orca-bots-auto-*")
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
	cfg.MachineID = "test-bots-auto"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	// Isolated router so we strictly verify registerBotsAutoDomainFacades itself
	// without relying on daemon.go/facades.go registrations.
	r := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  "test-rt",
		SourceID:   "test-src",
		AppVersion: "test",
	})
	d.registerBotsAutoDomainFacades(r)
	return d, r
}

func invokeBotsAutoRPC(t *testing.T, ctx context.Context, r *rpc.Router, method string, params any) contracts.RPCResponse {
	t.Helper()
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			t.Fatalf("marshal %s: %v", method, err)
		}
		raw = b
	}
	return r.HandleRPC(ctx, contracts.RPCRequest{
		ID:     "req-" + method,
		Method: method,
		Params: raw,
	})
}

func mustCallBotsAutoOK(t *testing.T, ctx context.Context, r *rpc.Router, method string, params any) map[string]any {
	t.Helper()
	resp := invokeBotsAutoRPC(t, ctx, r, method, params)
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("rpc %s failed unexpectedly: %+v", method, resp.Error)
	}
	var out map[string]any
	if len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, &out); err != nil {
			t.Fatalf("unmarshal %s result (%s): %v", method, string(resp.Result), err)
		}
	}
	return out
}

func TestFacadeBotsAutoAllCatalogMethodsRegistered(t *testing.T) {
	_, r := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	targetNS := map[string]int{
		"bots":       0,
		"automation": 0,
		"sharedBots": 0,
		"botShare":   0,
	}

	var methods []string
	for _, m := range contracts.RPCMethods {
		ns, _, ok := strings.Cut(m, ".")
		if !ok {
			continue
		}
		if _, wanted := targetNS[ns]; wanted {
			targetNS[ns]++
			methods = append(methods, m)
		}
	}

	if targetNS["bots"] != 194 || targetNS["automation"] != 8 || targetNS["sharedBots"] != 4 || targetNS["botShare"] != 2 {
		t.Fatalf("unexpected namespace counts: %+v", targetNS)
	}
	if len(methods) != 208 {
		t.Fatalf("expected 208 methods, got %d", len(methods))
	}

	for _, m := range methods {
		resp := invokeBotsAutoRPC(t, ctx, r, m, map[string]any{})
		if resp.OK == nil || !*resp.OK {
			if resp.Error == nil {
				t.Fatalf("method %s failed with nil error", m)
			}
			if resp.Error.Code == "method_not_found" {
				t.Fatalf("method %s is NOT registered (method_not_found)", m)
			}
			if resp.Error.Code == "not_implemented" {
				t.Fatalf("method %s returned not_implemented", m)
			}
		}
	}
}

func TestFacadeBotsAutoBotsAndAutomationLifecycle(t *testing.T) {
	_, r := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	created := mustCallBotsAutoOK(t, ctx, r, "bots.create", map[string]any{
		"id":         "bot-alpha",
		"name":       "Alpha",
		"agent":      "claude",
		"soulPrompt": "Be concise",
		"settings":   map[string]string{"mode": "fast", "api_key": "super-secret-value"},
	})
	if created["id"] != "bot-alpha" {
		t.Fatalf("unexpected bot id: %+v", created)
	}

	roster := mustCallBotsAutoOK(t, ctx, r, "bots.roster", nil)
	if roster["count"].(float64) != 1 {
		t.Fatalf("expected roster count 1, got %v", roster["count"])
	}

	mustCallBotsAutoOK(t, ctx, r, "bots.update", map[string]any{
		"id":    "bot-alpha",
		"name":  "Alpha v2",
		"agent": "claude",
	})

	sess := mustCallBotsAutoOK(t, ctx, r, "bots.session.start", map[string]any{"botId": "bot-alpha"})
	if sess["status"] != "active" {
		t.Fatalf("expected active session, got %+v", sess)
	}

	mustCallBotsAutoOK(t, ctx, r, "bots.kickoff.retry", map[string]any{"botId": "bot-alpha", "taskId": "task-1", "input": "ping"})
	mustCallBotsAutoOK(t, ctx, r, "bots.sendRunAgain", map[string]any{"botId": "bot-alpha", "taskId": "task-2", "input": "ping"})

	act := mustCallBotsAutoOK(t, ctx, r, "bots.activity", map[string]any{"botId": "bot-alpha"})
	if len(act["activity"].([]any)) == 0 {
		t.Fatalf("expected non-empty activity log")
	}

	// Share prepare must strip sensitive settings.
	prep := mustCallBotsAutoOK(t, ctx, r, "bots.share.prepare", map[string]any{"botId": "bot-alpha"})
	if strings.Contains(prep["bundle"].(string), "super-secret-value") {
		t.Fatalf("share bundle leaked secret setting!")
	}
	shareID := prep["id"].(string)
	mustCallBotsAutoOK(t, ctx, r, "bots.share.review", map[string]any{"id": shareID})
	pub := mustCallBotsAutoOK(t, ctx, r, "bots.share.publish", map[string]any{"id": shareID})
	if pub["status"] != "published" {
		t.Fatalf("expected published share, got %+v", pub)
	}
	mustCallBotsAutoOK(t, ctx, r, "bots.share.stop", map[string]any{"id": shareID})

	// Automation full lifecycle including runNow & cancelRun.
	auto := mustCallBotsAutoOK(t, ctx, r, "automation.create", map[string]any{
		"id":      "auto-1",
		"name":    "Nightly",
		"botId":   "bot-alpha",
		"cron":    "0 2 * * *",
		"trigger": "cron",
		"enabled": true,
	})
	if auto["id"] != "auto-1" {
		t.Fatalf("unexpected automation: %+v", auto)
	}
	mustCallBotsAutoOK(t, ctx, r, "automation.runNow", map[string]any{"id": "auto-1"})
	runs := mustCallBotsAutoOK(t, ctx, r, "automation.runs", map[string]any{"id": "auto-1"})
	if len(runs["runs"].([]any)) != 1 {
		t.Fatalf("expected 1 run record, got %+v", runs)
	}
	mustCallBotsAutoOK(t, ctx, r, "automation.cancelRun", map[string]any{"id": "auto-1"})
	mustCallBotsAutoOK(t, ctx, r, "automation.delete", map[string]any{"id": "auto-1"})
	mustCallBotsAutoOK(t, ctx, r, "bots.delete", map[string]any{"id": "bot-alpha"})
}

func TestFacadeBotsAutoSharedHostsAndConnectors(t *testing.T) {
	_, r := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	// SharedBots phone provision -> accept -> list -> decline.
	prov := mustCallBotsAutoOK(t, ctx, r, "sharedBots.phone.provision", map[string]any{"hostId": "phone-1", "label": "iPhone"})
	if prov["status"] != "pending" {
		t.Fatalf("expected pending status, got %+v", prov)
	}
	// Bad signature must fail closed.
	badResp := invokeBotsAutoRPC(t, ctx, r, "sharedBots.phone.accept", map[string]any{"hostId": "phone-1", "signature": "AAAA"})
	if badResp.OK != nil && *badResp.OK {
		t.Fatalf("expected bad signature to fail closed")
	}
	acc := mustCallBotsAutoOK(t, ctx, r, "sharedBots.phone.accept", map[string]any{"hostId": "phone-1"})
	if acc["status"] != "active" {
		t.Fatalf("expected active status after accept, got %+v", acc)
	}
	mustCallBotsAutoOK(t, ctx, r, "sharedBots.phone.decline", map[string]any{"hostId": "phone-1"})

	// botShare provision -> revoke.
	bs := mustCallBotsAutoOK(t, ctx, r, "botShare.provisionPhone", map[string]any{"hostId": "phone-2"})
	if bs["hostId"] != "phone-2" {
		t.Fatalf("unexpected botShare provision: %+v", bs)
	}
	mustCallBotsAutoOK(t, ctx, r, "botShare.revokePhone", map[string]any{"hostId": "phone-2"})

	// Slack handOff single-use token + replay refusal.
	tokRes := mustCallBotsAutoOK(t, ctx, r, "bots.slack.handOff", map[string]any{"action": "issue", "botId": "b1", "channelId": "C1", "userId": "U1"})
	tok := tokRes["token"].(string)
	mustCallBotsAutoOK(t, ctx, r, "bots.slack.handOff", map[string]any{"action": "redeem", "token": tok})
	replay := invokeBotsAutoRPC(t, ctx, r, "bots.slack.handOff", map[string]any{"action": "redeem", "token": tok})
	if replay.OK != nil && *replay.OK {
		t.Fatalf("expected replayed slack handOff token to be rejected")
	}

	// Telegram connect + diagnostics redaction.
	rawTGToken := "123456:ABCDEF-SECRET-TOKEN"
	mustCallBotsAutoOK(t, ctx, r, "bots.telegram.connectToken", map[string]any{"botToken": rawTGToken, "username": "orca_bot"})
	tgDiag := mustCallBotsAutoOK(t, ctx, r, "bots.telegram.exportDiagnostics", nil)
	if strings.Contains(tgDiag["tokenMasked"].(string), "ABCDEF-SECRET") {
		t.Fatalf("telegram diagnostics leaked raw token: %+v", tgDiag)
	}

	// Lark AppID validation + diagnostics redaction.
	badLark := invokeBotsAutoRPC(t, ctx, r, "bots.lark.connectManual", map[string]any{"appId": "bad", "appSecret": "sec"})
	if badLark.OK != nil && *badLark.OK {
		t.Fatalf("expected invalid lark appId to be rejected")
	}
	mustCallBotsAutoOK(t, ctx, r, "bots.lark.connectManual", map[string]any{
		"appId":     "cli_0123456789abcdef",
		"appSecret": "lark-super-secret",
		"region":    "feishu",
	})
	larkDiag := mustCallBotsAutoOK(t, ctx, r, "bots.lark.exportDiagnostics", nil)
	if strings.Contains(larkDiag["secretMasked"].(string), "super-secret") {
		t.Fatalf("lark diagnostics leaked secret: %+v", larkDiag)
	}

	// Composio key masking.
	mustCallBotsAutoOK(t, ctx, r, "bots.composio.setKey", map[string]any{"apiKey": "cmp_live_secret9999"})
	ckey := mustCallBotsAutoOK(t, ctx, r, "bots.composio.key", nil)
	if strings.Contains(ckey["keyMasked"].(string), "live_secret") {
		t.Fatalf("composio key response leaked secret: %+v", ckey)
	}

	// iMessage setup probe (never not_implemented).
	im := mustCallBotsAutoOK(t, ctx, r, "bots.imessage.setup", nil)
	if _, ok := im["platform"]; !ok {
		t.Fatalf("expected platform field in iMessage setup: %+v", im)
	}
}

func TestFacadeBotsAutoConcurrentAccess(t *testing.T) {
	_, r := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_ = invokeBotsAutoRPC(t, ctx, r, "bots.memory.edit", map[string]any{"botId": "b1", "content": "note"})
				_ = invokeBotsAutoRPC(t, ctx, r, "bots.memory.history", map[string]any{"botId": "b1"})
				_ = invokeBotsAutoRPC(t, ctx, r, "bots.items.add", map[string]any{"botId": "b1", "title": "item"})
				_ = invokeBotsAutoRPC(t, ctx, r, "bots.items.list", map[string]any{"botId": "b1"})
				_ = invokeBotsAutoRPC(t, ctx, r, "bots.connectors", nil)
				_ = invokeBotsAutoRPC(t, ctx, r, "bots.slack.handOff", map[string]any{"action": "issue", "botId": "b1"})
			}
		}(i)
	}
	wg.Wait()
}

func TestFacadeBotsAutoTelegramAndLarkRetentionAndCleanup(t *testing.T) {
	d, _ := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	st := newBotsAutoStateForDaemon(d)
	d.registerBotsAutoCleanup(st)
	r := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-ret", SourceID: "src-ret", AppVersion: "test"})
	d.registerBotsMessagingConnectorMethods(r, st)

	// Telegram connectToken retains live adapter and stores secret in keyring.
	const tgToken = "123456:ABCDEF-live-telegram-token"
	tgRes := mustCallBotsAutoOK(t, ctx, r, "bots.telegram.connectToken", map[string]any{
		"botId":    "tg-main",
		"botToken": tgToken,
		"username": "orca_bot",
	})
	if strings.Contains(tgRes["tokenMasked"].(string), "ABCDEF-live") {
		t.Fatalf("telegram response leaked token: %+v", tgRes)
	}
	st.mu.Lock()
	tgAdapter := st.telegramAdapters["tg-main"]
	st.mu.Unlock()
	if tgAdapter == nil {
		t.Fatal("expected live telegram adapter to be retained after connectToken")
	}
	gotTok, err := st.keyring.Get(botsKeyringService, "telegram:tg-main")
	if err != nil || gotTok != tgToken {
		t.Fatalf("expected telegram token in keyring, got %q err=%v", gotTok, err)
	}

	// Disconnect removes adapter and deletes token from keyring.
	mustCallBotsAutoOK(t, ctx, r, "bots.telegram.disconnect", map[string]any{"botId": "tg-main"})
	st.mu.Lock()
	_, tgStillThere := st.telegramAdapters["tg-main"]
	st.mu.Unlock()
	if tgStillThere {
		t.Fatal("expected telegram adapter removed after disconnect")
	}
	if _, err := st.keyring.Get(botsKeyringService, "telegram:tg-main"); err == nil {
		t.Fatal("expected telegram token deleted from keyring after disconnect")
	}

	// Reconnect Telegram and connect Lark manual; both stay retained until Daemon.Stop cleanup.
	mustCallBotsAutoOK(t, ctx, r, "bots.telegram.clearWebhookAndConnect", map[string]any{
		"botId":    "tg-keep",
		"botToken": "654321:XYZ-keep-telegram-token",
	})
	mustCallBotsAutoOK(t, ctx, r, "bots.lark.connectManual", map[string]any{
		"botId":     "lark-keep",
		"appId":     "cli_0123456789abcdef",
		"appSecret": "lark-super-secret-value",
		"region":    "lark",
	})
	st.mu.Lock()
	tgCount := len(st.telegramAdapters)
	larkCount := len(st.larkAdapters)
	st.mu.Unlock()
	if tgCount != 1 || larkCount != 1 {
		t.Fatalf("expected 1 retained telegram and 1 retained lark adapter, got tg=%d lark=%d", tgCount, larkCount)
	}
	if sec, err := st.keyring.Get(botsKeyringService, "lark:lark-keep"); err != nil || sec != "lark-super-secret-value" {
		t.Fatalf("expected lark secret in keyring, got %q err=%v", sec, err)
	}

	// Stop triggers AddCleanup which closes and clears both adapter maps.
	if err := d.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	st.mu.Lock()
	tgAfter := len(st.telegramAdapters)
	larkAfter := len(st.larkAdapters)
	st.mu.Unlock()
	if tgAfter != 0 || larkAfter != 0 {
		t.Fatalf("expected adapters cleared on Daemon.Stop, got tg=%d lark=%d", tgAfter, larkAfter)
	}
}

func TestFacadeBotsAutoGoogleSetupImportHostKeyAndPersistence(t *testing.T) {
	d, _ := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	st1 := newBotsAutoStateForDaemon(d)
	r1 := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-1", SourceID: "src-1", AppVersion: "test"})
	d.registerBotsChatMethods(r1, st1)
	d.registerBotsMemoryOfferShareMethods(r1, st1)
	d.registerBotsIntegrationConnectorMethods(r1, st1)

	const rawHostKey = "google-host-secret-key-987654"
	impRes := mustCallBotsAutoOK(t, ctx, r1, "bots.googleSetup.importHostKey", map[string]any{
		"key": rawHostKey,
	})
	if impRes["hasHostKey"] != true {
		t.Fatalf("expected hasHostKey=true, got %+v", impRes)
	}
	impJSON, _ := json.Marshal(impRes)
	if strings.Contains(string(impJSON), rawHostKey) {
		t.Fatalf("importHostKey leaked raw key in response: %s", string(impJSON))
	}
	storedKey, err := st1.keyring.Get(botsKeyringService, "googleSetup:hostKey")
	if err != nil || storedKey != rawHostKey {
		t.Fatalf("expected imported host key in keyring, got %q err=%v", storedKey, err)
	}

	// Verify read never leaks the secret either.
	readRes := mustCallBotsAutoOK(t, ctx, r1, "bots.googleSetup.read", nil)
	readJSON, _ := json.Marshal(readRes)
	if strings.Contains(string(readJSON), rawHostKey) {
		t.Fatalf("googleSetup.read leaked raw key: %s", string(readJSON))
	}

	// Persist chat + offer metadata to SQLite and verify no raw secrets in DB JSON.
	mustCallBotsAutoOK(t, ctx, r1, "bots.chat.open", map[string]any{"id": "chat-persist-1", "botId": "b1", "title": "Persisted Chat"})
	mustCallBotsAutoOK(t, ctx, r1, "bots.offer.create", map[string]any{"id": "offer-persist-1", "botId": "b1", "kind": "approval"})

	rec, ok, err := d.store.GetSetting(ctx, botsAutoStateKey)
	if err != nil || !ok {
		t.Fatalf("expected %s persisted in SQLite, ok=%v err=%v", botsAutoStateKey, ok, err)
	}
	if strings.Contains(rec.ValueJSON, rawHostKey) {
		t.Fatalf("raw host key must NEVER be persisted in SQLite: %s", rec.ValueJSON)
	}

	// Simulate daemon restart by building a brand-new botsAutoState over the same store.
	st2 := newBotsAutoStateForDaemon(d)
	r2 := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-2", SourceID: "src-2", AppVersion: "test"})
	d.registerBotsChatMethods(r2, st2)
	d.registerBotsMemoryOfferShareMethods(r2, st2)
	d.registerBotsIntegrationConnectorMethods(r2, st2)

	chatsRes := mustCallBotsAutoOK(t, ctx, r2, "bots.chats", map[string]any{"botId": "b1"})
	chatsList := chatsRes["chats"].([]any)
	if len(chatsList) != 1 || chatsList[0].(map[string]any)["title"] != "Persisted Chat" {
		t.Fatalf("expected persisted chat hydrated on fresh state, got %+v", chatsRes)
	}
	offerRes := mustCallBotsAutoOK(t, ctx, r2, "bots.offer.lookup", map[string]any{"id": "offer-persist-1"})
	if offerRes["kind"] != "approval" {
		t.Fatalf("expected persisted offer hydrated on fresh state, got %+v", offerRes)
	}
	gsRes := mustCallBotsAutoOK(t, ctx, r2, "bots.googleSetup.read", nil)
	if gsRes["hasHostKey"] != true {
		t.Fatalf("expected googleSetup.hasHostKey hydrated on fresh state, got %+v", gsRes)
	}
	_ = auth.ErrSecretNotFound
}
