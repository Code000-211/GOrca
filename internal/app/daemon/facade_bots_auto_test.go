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
	actObj, ok := act["activity"].(map[string]any)
	if !ok {
		t.Fatalf("expected activity object with workers/inProgress/completed/automations/waits, got %+v", act["activity"])
	}
	if _, hasWorkers := actObj["workers"].([]any); !hasWorkers {
		t.Fatalf("expected non-nil workers array in bots.activity, got %+v", actObj)
	}
	if len(act["notices"].([]any)) == 0 {
		t.Fatalf("expected non-empty activity notices")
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

func TestFacadeBotsAutoUpstreamDTOSchemas(t *testing.T) {
	_, r := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	assertValidBotDTO := func(t *testing.T, dto map[string]any) {
		t.Helper()
		for _, k := range []string{"id", "name", "folder", "folderWorkspaceId", "agent"} {
			if s, ok := dto[k].(string); !ok || s == "" {
				t.Fatalf("expected non-empty string %q in bot DTO, got %+v", k, dto)
			}
		}
		if dto["hostId"] != "local" {
			t.Fatalf("expected hostId=local, got %+v", dto["hostId"])
		}
		folder := dto["folder"].(string)
		for i := 0; i < len(folder); i++ {
			c := folder[i]
			valid := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || (c == '-' && i > 0 && i < len(folder)-1 && folder[i-1] != '-')
			if !valid {
				t.Fatalf("folder %q does not match /^[a-z0-9]+(?:-[a-z0-9]+)*$/", folder)
			}
		}
		if dto["avatar"] != nil {
			if _, ok := dto["avatar"].(string); !ok {
				t.Fatalf("expected avatar string or null, got %+v", dto["avatar"])
			}
		}
		if _, ok := dto["paused"].(bool); !ok {
			t.Fatalf("expected boolean paused, got %+v", dto["paused"])
		}
		notif, ok := dto["notifications"].(map[string]any)
		if !ok {
			t.Fatalf("expected notifications object, got %+v", dto["notifications"])
		}
		for _, nk := range []string{"needsPermission", "taskComplete", "couldNotFinish"} {
			if _, ok := notif[nk].(bool); !ok {
				t.Fatalf("expected boolean notifications.%s, got %+v", nk, notif)
			}
		}
		if _, ok := dto["members"].([]any); !ok {
			t.Fatalf("expected members array, got %+v", dto["members"])
		}
		if _, has := dto["slack"]; !has {
			t.Fatalf("expected slack key (null or object), got %+v", dto)
		}
		for _, tk := range []string{"createdAt", "updatedAt"} {
			ts, ok := dto[tk].(float64)
			if !ok || ts < 1_000_000_000_000 || ts != float64(int64(ts)) {
				t.Fatalf("expected Unix-ms integer %s, got %#v", tk, dto[tk])
			}
		}
	}

	// Create using upstream shape (no id, optional agent omitted -> defaults to claude).
	created := mustCallBotsAutoOK(t, ctx, r, "bots.create", map[string]any{
		"name": "My Review Bot!",
	})
	botObj, ok := created["bot"].(map[string]any)
	if !ok {
		t.Fatalf("expected { bot: ... } wrapper from bots.create, got %+v", created)
	}
	assertValidBotDTO(t, botObj)
	botID := botObj["id"].(string)

	// bots.get returns valid DTO.
	got := mustCallBotsAutoOK(t, ctx, r, "bots.get", map[string]any{"botId": botID})
	assertValidBotDTO(t, got["bot"].(map[string]any))

	// bots.list returns valid DTOs + upstream sidebar metadata.
	listed := mustCallBotsAutoOK(t, ctx, r, "bots.list", nil)
	if listed["botsEnabled"] != true {
		t.Fatalf("expected botsEnabled=true, got %+v", listed)
	}
	botsSlice, ok := listed["bots"].([]any)
	if !ok || len(botsSlice) != 1 {
		t.Fatalf("expected 1 bot in bots.list, got %+v", listed["bots"])
	}
	assertValidBotDTO(t, botsSlice[0].(map[string]any))
	if _, ok := listed["botSidebarView"].(map[string]any); !ok {
		t.Fatalf("expected botSidebarView map, got %+v", listed["botSidebarView"])
	}
	if _, ok := listed["botSidebarFolders"].(map[string]any); !ok {
		t.Fatalf("expected botSidebarFolders map, got %+v", listed["botSidebarFolders"])
	}

	// bots.update with upstream { botId, updates: { ... } } shape.
	updated := mustCallBotsAutoOK(t, ctx, r, "bots.update", map[string]any{
		"botId": botID,
		"updates": map[string]any{
			"name":   "Renamed Bot",
			"paused": true,
			"notifications": map[string]any{
				"needsPermission": false,
				"taskComplete":    true,
				"couldNotFinish":  true,
			},
		},
	})
	upBot := updated["bot"].(map[string]any)
	assertValidBotDTO(t, upBot)
	if upBot["name"] != "Renamed Bot" || upBot["paused"] != true {
		t.Fatalf("unexpected updated bot: %+v", upBot)
	}

	// automation.create with upstream rrule shape.
	createdAuto := mustCallBotsAutoOK(t, ctx, r, "automation.create", map[string]any{
		"name":    "Morning Check",
		"prompt":  "Summarize PRs",
		"agentId": "codex",
		"rrule":   "FREQ=DAILY;BYHOUR=9;BYMINUTE=30",
		"dtstart": 1700000000000,
	})
	autoObj, ok := createdAuto["automation"].(map[string]any)
	if !ok {
		t.Fatalf("expected { automation: ... } wrapper, got %+v", createdAuto)
	}
	autoID := autoObj["id"].(string)
	if autoObj["executionTargetType"] != "local" || autoObj["executionTargetId"] != "local" || autoObj["agentId"] != "codex" {
		t.Fatalf("unexpected automation DTO: %+v", autoObj)
	}

	// automation.list with self selector returns scoped items matching validateAutomationListResponse.
	autoList := mustCallBotsAutoOK(t, ctx, r, "automation.list", map[string]any{
		"selector": map[string]any{"kind": "self"},
	})
	items, ok := autoList["items"].([]any)
	if !ok || len(items) != 1 {
		t.Fatalf("expected 1 scoped automation item, got %+v", autoList)
	}
	item0 := items[0].(map[string]any)
	if item0["automationId"] != autoID || item0["selector"].(map[string]any)["kind"] != "self" {
		t.Fatalf("unexpected scoped item: %+v", item0)
	}

	// automation.list with ssh selector returns empty list.
	sshList := mustCallBotsAutoOK(t, ctx, r, "automation.list", map[string]any{
		"selector": map[string]any{"kind": "ssh", "targetId": "t1", "expectedTargetGeneration": 1},
	})
	if len(sshList["automations"].([]any)) != 0 || len(sshList["items"].([]any)) != 0 {
		t.Fatalf("expected empty ssh-scoped automation list, got %+v", sshList)
	}

	// automation.runNow + automation.runs with upstream automationId param.
	runNow := mustCallBotsAutoOK(t, ctx, r, "automation.runNow", map[string]any{"id": autoID})
	runObj, ok := runNow["run"].(map[string]any)
	if !ok || runObj["automationId"] != autoID || runObj["status"] != "completed" {
		t.Fatalf("unexpected runNow DTO: %+v", runNow)
	}
	runsRes := mustCallBotsAutoOK(t, ctx, r, "automation.runs", map[string]any{"automationId": autoID})
	if runs, ok := runsRes["runs"].([]any); !ok || len(runs) != 1 {
		t.Fatalf("expected 1 run via automationId, got %+v", runsRes)
	}
	if _, hasCursor := runsRes["nextCursor"]; !hasCursor {
		t.Fatalf("expected nextCursor key in automation.runs, got %+v", runsRes)
	}

	mustCallBotsAutoOK(t, ctx, r, "bots.delete", map[string]any{"botId": botID})
}

func TestFacadeBotsAutoFolderWorkspaceLifecycleAndAutomationFields(t *testing.T) {
	d, r := newFacadeBotsAutoTestDaemon(t)
	d.registerWorkspaceDomainFacades(r)
	ctx := context.Background()

	// Create a bot -> matching FolderWorkspace must appear in folderWorkspace.list and dir must exist on disk.
	created := mustCallBotsAutoOK(t, ctx, r, "bots.create", map[string]any{
		"name": "Sidebar Bot",
	})
	botObj := created["bot"].(map[string]any)
	botID := botObj["id"].(string)
	fwID := botObj["folderWorkspaceId"].(string)

	fwList := mustCallBotsAutoOK(t, ctx, r, "folderWorkspace.list", nil)
	fws, ok := fwList["folderWorkspaces"].([]any)
	if !ok || len(fws) != 1 {
		t.Fatalf("expected 1 folderWorkspace for created bot, got %+v", fwList)
	}
	fw := fws[0].(map[string]any)
	if fw["id"] != fwID || fw["name"] != "Sidebar Bot" {
		t.Fatalf("unexpected folderWorkspace: %+v (want id=%s)", fw, fwID)
	}
	folderPath, _ := fw["folderPath"].(string)
	if folderPath == "" {
		t.Fatalf("expected non-empty folderPath, got %+v", fw)
	}
	if st, err := os.Stat(folderPath); err != nil || !st.IsDir() {
		t.Fatalf("expected bot folder path %q to exist as dir, err=%v", folderPath, err)
	}

	// Delete the folderWorkspace out-of-band, then call bots.list -> must re-hydrate it!
	mustCallBotsAutoOK(t, ctx, r, "folderWorkspace.delete", map[string]any{"id": fwID})
	fwEmpty := mustCallBotsAutoOK(t, ctx, r, "folderWorkspace.list", nil)
	if len(fwEmpty["folderWorkspaces"].([]any)) != 0 {
		t.Fatalf("expected folderWorkspace deleted before hydration test")
	}
	mustCallBotsAutoOK(t, ctx, r, "bots.list", nil)
	fwHydrated := mustCallBotsAutoOK(t, ctx, r, "folderWorkspace.list", nil)
	if len(fwHydrated["folderWorkspaces"].([]any)) != 1 {
		t.Fatalf("expected bots.list to hydrate missing folderWorkspace, got %+v", fwHydrated)
	}

	// Delete bot -> matching folderWorkspace should be cleaned up.
	mustCallBotsAutoOK(t, ctx, r, "bots.delete", map[string]any{"id": botID})
	fwAfterDel := mustCallBotsAutoOK(t, ctx, r, "folderWorkspace.list", nil)
	if len(fwAfterDel["folderWorkspaces"].([]any)) != 0 {
		t.Fatalf("expected folderWorkspace cleaned up on bots.delete, got %+v", fwAfterDel)
	}

	// Automation create with ownerFencing, idempotencyKey, extraAgentArgs, setupChoice.
	auto1 := mustCallBotsAutoOK(t, ctx, r, "automation.create", map[string]any{
		"name":           "Fenced Check",
		"prompt":         "Check CI",
		"agentId":        "claude",
		"rrule":          "FREQ=DAILY;BYHOUR=8;BYMINUTE=0",
		"dtstart":        1700000000000,
		"idempotencyKey": "idem-key-1",
		"extraAgentArgs": "--verbose",
		"setupChoice":    "skip",
		"expectedOwner":  map[string]any{"selector": map[string]any{"kind": "self"}},
	})
	autoObj1 := auto1["automation"].(map[string]any)
	if autoObj1["extraAgentArgs"] != "--verbose" || autoObj1["setupChoice"] != "skip" || autoObj1["creationKey"] != "idem-key-1" {
		t.Fatalf("unexpected automation metadata: %+v", autoObj1)
	}
	// Idempotent replay with same idempotencyKey returns same automation ID.
	auto2 := mustCallBotsAutoOK(t, ctx, r, "automation.create", map[string]any{
		"name":           "Fenced Check",
		"prompt":         "Check CI",
		"idempotencyKey": "idem-key-1",
	})
	if auto2["automation"].(map[string]any)["id"] != autoObj1["id"] {
		t.Fatalf("expected idempotent replay to return same id, got %v vs %v", auto2["id"], autoObj1["id"])
	}
	// Non-self expectedOwner fails closed.
	resp := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
		ID:     "auto-bad-owner",
		Method: "automation.show",
		Params: json.RawMessage(`{"id":"` + autoObj1["id"].(string) + `","expectedOwner":{"selector":{"kind":"ssh","targetId":"t1","targetGeneration":1}}}`),
	})
	if resp.OK != nil && *resp.OK {
		t.Fatalf("expected non-self expectedOwner to fail closed")
	}
	// Run now -> status=completed, scheduledFor and finishedAt populated.
	runResp := mustCallBotsAutoOK(t, ctx, r, "automation.runNow", map[string]any{
		"id":            autoObj1["id"],
		"expectedOwner": map[string]any{"selector": map[string]any{"kind": "self"}},
	})
	runObj := runResp["run"].(map[string]any)
	if runObj["status"] != "completed" || runObj["scheduledFor"] == nil || runObj["finishedAt"] == nil {
		t.Fatalf("unexpected automation run DTO: %+v", runObj)
	}
	// CancelRun accepts upstream automationId param.
	mustCallBotsAutoOK(t, ctx, r, "automation.cancelRun", map[string]any{
		"automationId":  autoObj1["id"],
		"runId":         runObj["id"],
		"expectedOwner": map[string]any{"selector": map[string]any{"kind": "self"}},
	})
}

func TestFacadeBotsAutoFolderWorkspaceBareSlugNoShowCall(t *testing.T) {
	d, r := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	// Register a minimal folderWorkspace facade that traps folderWorkspace.show to prove
	// ensureBotFolderWorkspace never triggers folderWorkspace.show RPC error traces.
	var (
		mu      sync.Mutex
		folders = make(map[string]map[string]any)
	)
	r.Register("folderWorkspace.show", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		t.Fatalf("ensureBotFolderWorkspace must not call folderWorkspace.show")
		return nil, nil
	})
	r.Register("folderWorkspace.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		mu.Lock()
		defer mu.Unlock()
		list := make([]any, 0, len(folders))
		for _, fw := range folders {
			list = append(list, fw)
		}
		return map[string]any{"folderWorkspaces": list, "workspaces": list}, nil
	})
	r.Register("folderWorkspace.create", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p map[string]any
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, err
		}
		id, _ := p["id"].(string)
		mu.Lock()
		folders[id] = p
		mu.Unlock()
		return map[string]any{"folderWorkspace": p}, nil
	})
	r.Register("folderWorkspace.delete", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(params, &p)
		mu.Lock()
		delete(folders, p.ID)
		mu.Unlock()
		return map[string]any{"ok": true}, nil
	})

	created := mustCallBotsAutoOK(t, ctx, r, "bots.create", map[string]any{"name": "Bare Slug Bot"})
	botObj := created["bot"].(map[string]any)
	folder, _ := botObj["folder"].(string)
	fwID, _ := botObj["folderWorkspaceId"].(string)
	if folder == "" || fwID != folder || strings.HasPrefix(fwID, "folder:") {
		t.Fatalf("expected bare slug folderWorkspaceId matching folder (no folder: prefix), got folder=%q fwID=%q", folder, fwID)
	}
	if botObj["hostId"] != "local" {
		t.Fatalf("expected hostId=local, got %+v", botObj["hostId"])
	}

	fwList := mustCallBotsAutoOK(t, ctx, r, "folderWorkspace.list", nil)
	fws := fwList["folderWorkspaces"].([]any)
	if len(fws) != 1 {
		t.Fatalf("expected 1 folderWorkspace, got %+v", fwList)
	}
	fw := fws[0].(map[string]any)
	if fw["id"] != fwID || strings.HasPrefix(fw["id"].(string), "folder:") {
		t.Fatalf("expected folderWorkspace id=%q without folder: prefix, got %+v", fwID, fw)
	}

	// Re-hydrating via bots.list also avoids folderWorkspace.show.
	mustCallBotsAutoOK(t, ctx, r, "bots.list", nil)
	// Deleting the bot removes the bare-slug folder workspace.
	mustCallBotsAutoOK(t, ctx, r, "bots.delete", map[string]any{"id": botObj["id"]})
	mu.Lock()
	remaining := len(folders)
	mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected bare-slug folderWorkspace deleted, remaining=%d", remaining)
	}
	_ = d
}

func TestFacadeBotsAutoAutomationRunContextPersistenceAndDTO(t *testing.T) {
	d, r := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	runCtx := map[string]any{
		"kind":               "workspace-run",
		"projectId":          "proj-alpha",
		"hostId":             "local",
		"projectHostSetupId": "setup-alpha-local",
		"repoId":             "repo-alpha",
		"workspaceId":        "wt-alpha",
		"path":               "/tmp/alpha",
	}
	created := mustCallBotsAutoOK(t, ctx, r, "automation.create", map[string]any{
		"name":       "Daily Alpha",
		"prompt":     "Run checks",
		"agentId":    "claude",
		"rrule":      "FREQ=DAILY;BYHOUR=9;BYMINUTE=0",
		"dtstart":    1700000000000,
		"runContext": runCtx,
	})
	auto := created["automation"].(map[string]any)
	autoID := auto["id"].(string)
	assertAutoRunCtx := func(label string, obj map[string]any) {
		t.Helper()
		if obj["projectId"] != "proj-alpha" || obj["repoId"] != "repo-alpha" || obj["workspaceId"] != "wt-alpha" {
			t.Fatalf("%s: expected projectId=proj-alpha repoId=repo-alpha workspaceId=wt-alpha, got %+v", label, obj)
		}
		gotRC, ok := obj["runContext"].(map[string]any)
		if !ok {
			t.Fatalf("%s: expected runContext map, got %#v", label, obj["runContext"])
		}
		for k, want := range runCtx {
			if gotRC[k] != want {
				t.Fatalf("%s: runContext[%s]=%v, want %v", label, k, gotRC[k], want)
			}
		}
	}
	assertAutoRunCtx("create", auto)

	shown := mustCallBotsAutoOK(t, ctx, r, "automation.show", map[string]any{"id": autoID})
	assertAutoRunCtx("show", shown["automation"].(map[string]any))

	// Re-register on a fresh router to simulate daemon restart and verify store re-hydration.
	r2 := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  "test-rt-2",
		SourceID:   "test-src-2",
		AppVersion: "test",
	})
	d.registerBotsAutoDomainFacades(r2)

	listed := mustCallBotsAutoOK(t, ctx, r2, "automation.list", nil)
	autos := listed["automations"].([]any)
	if len(autos) != 1 {
		t.Fatalf("expected 1 listed automation, got %+v", listed)
	}
	assertAutoRunCtx("list-after-rehydrate", autos[0].(map[string]any))

	// Update runContext -> updates derived projectId/repoId/workspaceId too.
	nextRC := map[string]any{
		"kind":               "workspace-run",
		"projectId":          "proj-beta",
		"hostId":             "local",
		"projectHostSetupId": "setup-beta-local",
		"repoId":             "repo-beta",
		"workspaceId":        "wt-beta",
		"path":               "/tmp/beta",
	}
	updated := mustCallBotsAutoOK(t, ctx, r2, "automation.update", map[string]any{
		"id": autoID,
		"updates": map[string]any{
			"runContext": nextRC,
		},
	})
	updObj := updated["automation"].(map[string]any)
	if updObj["projectId"] != "proj-beta" || updObj["repoId"] != "repo-beta" || updObj["workspaceId"] != "wt-beta" {
		t.Fatalf("expected updated projectId/repoId/workspaceId from runContext, got %+v", updObj)
	}
	if updObj["runContext"].(map[string]any)["path"] != "/tmp/beta" {
		t.Fatalf("expected updated runContext.path=/tmp/beta, got %+v", updObj["runContext"])
	}

	// Invalid non-object runContext fails closed.
	badResp := r2.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
		ID:     "auto-bad-rc",
		Method: "automation.update",
		Params: json.RawMessage(`{"id":"` + autoID + `","updates":{"runContext":"bad"}}`),
	})
	if badResp.OK != nil && *badResp.OK {
		t.Fatalf("expected invalid runContext update to fail closed")
	}
}

func TestFacadeBotsAutoAutomationStripsIDSelectorPrefix(t *testing.T) {
	d, r := newFacadeBotsAutoTestDaemon(t)
	ctx := context.Background()

	created := mustCallBotsAutoOK(t, ctx, r, "automation.create", map[string]any{
		"name":      "Run Now Check",
		"prompt":    "Ping",
		"agentId":   "claude",
		"rrule":     "FREQ=DAILY;BYHOUR=9;BYMINUTE=0",
		"dtstart":   1700000000000,
		"repo":      "id:repo-1",
		"workspace": "id:repo-1::/tmp/demo",
		"runContext": map[string]any{
			"kind":        "workspace-run",
			"projectId":   "id:repo:proj-1",
			"repoId":      "id:repo-1",
			"workspaceId": "id:repo-1::/tmp/demo",
		},
	})
	auto := created["automation"].(map[string]any)
	autoID := auto["id"].(string)
	if auto["projectId"] != "repo-1" || auto["repoId"] != "repo-1" || auto["workspaceId"] != "repo-1::/tmp/demo" {
		t.Fatalf("create: expected stripped selector ids, got projectId=%v repoId=%v workspaceId=%v",
			auto["projectId"], auto["repoId"], auto["workspaceId"])
	}
	rc := auto["runContext"].(map[string]any)
	if rc["projectId"] != "repo:proj-1" || rc["repoId"] != "repo-1" || rc["workspaceId"] != "repo-1::/tmp/demo" {
		t.Fatalf("create: expected runContext ids stripped with repo: preserved, got %+v", rc)
	}

	// Verify persisted state via show and list.
	shown := mustCallBotsAutoOK(t, ctx, r, "automation.show", map[string]any{"id": autoID})["automation"].(map[string]any)
	if shown["projectId"] != "repo-1" || shown["repoId"] != "repo-1" || shown["workspaceId"] != "repo-1::/tmp/demo" {
		t.Fatalf("show: expected stripped selector ids, got %+v", shown)
	}

	// Update with prefixed repo/workspace/runContext.
	updated := mustCallBotsAutoOK(t, ctx, r, "automation.update", map[string]any{
		"id": autoID,
		"updates": map[string]any{
			"repo":      "id:repo:proj-2",
			"workspace": "id:repo-2::/tmp/demo-2",
		},
	})["automation"].(map[string]any)
	if updated["projectId"] != "repo:proj-2" || updated["repoId"] != "repo:proj-2" || updated["workspaceId"] != "repo-2::/tmp/demo-2" {
		t.Fatalf("update: expected stripped selector ids with repo: preserved, got projectId=%v repoId=%v workspaceId=%v",
			updated["projectId"], updated["repoId"], updated["workspaceId"])
	}

	updatedRC := mustCallBotsAutoOK(t, ctx, r, "automation.update", map[string]any{
		"id": autoID,
		"updates": map[string]any{
			"runContext": map[string]any{
				"projectId":   "id:repo-3",
				"repoId":      "id:repo-3",
				"workspaceId": "id:repo-3::/tmp/demo-3",
			},
		},
	})["automation"].(map[string]any)
	urc := updatedRC["runContext"].(map[string]any)
	if urc["projectId"] != "repo-3" || urc["repoId"] != "repo-3" || urc["workspaceId"] != "repo-3::/tmp/demo-3" {
		t.Fatalf("update runContext: expected stripped ids, got %+v", urc)
	}

	// Defensive stripping in automationToDTO for pre-existing prefixed metadata.
	rawAuto, err := d.botScheduler.Get(autoID)
	if err != nil {
		t.Fatalf("get automation: %v", err)
	}
	dto := automationToDTO(rawAuto, automationUIMeta{
		ProjectID:   "id:repo-legacy",
		RepoID:      "id:repo-legacy",
		WorkspaceID: "id:repo-legacy::/tmp/legacy",
		RunContext: map[string]any{
			"projectId":   "id:repo:legacy",
			"repoId":      "id:repo-legacy",
			"workspaceId": "id:repo-legacy::/tmp/legacy",
		},
	})
	if dto["projectId"] != "repo-legacy" || dto["repoId"] != "repo-legacy" || dto["workspaceId"] != "repo-legacy::/tmp/legacy" {
		t.Fatalf("dto: expected defensive id: stripping, got %+v", dto)
	}
	drc := dto["runContext"].(map[string]any)
	if drc["projectId"] != "repo:legacy" || drc["repoId"] != "repo-legacy" || drc["workspaceId"] != "repo-legacy::/tmp/legacy" {
		t.Fatalf("dto runContext: expected defensive id: stripping with repo: preserved, got %+v", drc)
	}
}
