package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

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
