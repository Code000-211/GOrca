package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/acp"
	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/agent/orchestration"
	"github.com/Code000-211/GORCA/internal/chat"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func newTestAgentsOrchDaemon(t *testing.T) (*Daemon, *rpc.Router, context.Context) {
	t.Helper()
	ctx := context.Background()
	dataRoot := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "orca-ao-*")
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
	cfg.MachineID = "test-ao-machine"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	r := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  "test-ao-runtime",
		SourceID:   "orcad",
		AppVersion: Version,
	})
	for _, method := range contracts.RPCMethods {
		if method == "status.get" {
			continue
		}
		r.Register(method, notImplementedHandler(method))
	}
	d.registerAgentsOrchDomainFacades(r)
	return d, r, ctx
}

func aoCall(ctx context.Context, r *rpc.Router, method string, params any) contracts.RPCResponse {
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			panic(err)
		}
		raw = b
	}
	return r.HandleRPC(ctx, contracts.RPCRequest{
		ID:     "ao-" + method,
		Method: method,
		Params: raw,
	})
}

func aoCallOK(t *testing.T, ctx context.Context, r *rpc.Router, method string, params any) map[string]any {
	t.Helper()
	resp := aoCall(ctx, r, method, params)
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("rpc %s failed unexpectedly: %+v", method, resp.Error)
	}
	var out map[string]any
	if len(resp.Result) > 0 {
		_ = json.Unmarshal(resp.Result, &out)
	}
	return out
}

func aoCallErrCode(t *testing.T, ctx context.Context, r *rpc.Router, method string, params any) string {
	t.Helper()
	resp := aoCall(ctx, r, method, params)
	if resp.OK != nil && *resp.OK {
		t.Fatalf("expected rpc %s to fail, got result: %s", method, string(resp.Result))
	}
	if resp.Error == nil {
		t.Fatalf("expected error payload for %s", method)
	}
	return resp.Error.Code
}

var aoAssignedNamespaces = map[string]int{
	"agent":                  7,
	"agentSession":           69,
	"agentSessionAttachment": 7,
	"agentActivity":          5,
	"agentHooks":             3,
	"agentTeams":             2,
	"agentCliUpdate":         9,
	"orchestration":          65,
	"preflight":              7,
}

func TestFacadeAgentsOrchAll174RegisteredAndNoNotImplemented(t *testing.T) {
	_, r, ctx := newTestAgentsOrchDaemon(t)

	counts := make(map[string]int)
	var methods []string
	for _, m := range contracts.RPCMethods {
		ns, _, ok := strings.Cut(m, ".")
		if !ok {
			continue
		}
		if _, assigned := aoAssignedNamespaces[ns]; !assigned {
			continue
		}
		counts[ns]++
		methods = append(methods, m)
	}

	if len(methods) != 174 {
		t.Fatalf("expected 174 catalog methods across 9 namespaces, got %d", len(methods))
	}
	for ns, want := range aoAssignedNamespaces {
		if got := counts[ns]; got != want {
			t.Fatalf("namespace %s: expected %d methods, got %d", ns, want, got)
		}
	}

	for _, method := range methods {
		resp := aoCall(ctx, r, method, nil)
		if resp.OK != nil && *resp.OK {
			continue
		}
		if resp.Error == nil {
			t.Fatalf("method %s failed with nil error", method)
		}
		if resp.Error.Code == "method_not_found" {
			t.Fatalf("method %s is NOT registered (method_not_found)", method)
		}
		if resp.Error.Code == "not_implemented" {
			t.Fatalf("method %s fell back to not_implemented!", method)
		}
	}
}

func TestFacadeAgentsOrchAgentsHooksTeamsCliPreflight(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)

	// agent.list includes registry (9), ACP dialects (22), structured drivers (3).
	listRes := aoCallOK(t, ctx, r, "agent.list", nil)
	if int(listRes["count"].(float64)) != d.agentRegistry.Count() {
		t.Fatalf("agent.list count mismatch: got %v want %d", listRes["count"], d.agentRegistry.Count())
	}
	if int(listRes["acpDialectCount"].(float64)) != len(acp.AllAgentIDs()) || len(acp.AllAgentIDs()) != 22 {
		t.Fatalf("expected 22 ACP dialects, got %v", listRes["acpDialectCount"])
	}

	// agent.show resolves registry, ACP, and structured drivers; rejects unknown.
	aoCallOK(t, ctx, r, "agent.show", map[string]any{"id": "amp"})
	aoCallOK(t, ctx, r, "agent.show", map[string]any{"id": "gemini"})
	aoCallOK(t, ctx, r, "agent.show", map[string]any{"id": "claude"})
	aoCallOK(t, ctx, r, "agent.show", map[string]any{"id": "codex"})
	aoCallOK(t, ctx, r, "agent.show", map[string]any{"id": "pi"})
	aoCallErrCode(t, ctx, r, "agent.show", map[string]any{"id": "does-not-exist"})

	// agent.launch -> launchReplay -> send -> read (timeout safe) -> wait.
	launched := aoCallOK(t, ctx, r, "agent.launch", map[string]any{
		"agent":     "claude",
		"sessionId": "ag-1",
		"paneKey":   "pane-1",
	})
	launchID := launched["launchId"].(string)
	if launched["spawned"] != true {
		t.Fatalf("expected spawned=true, got %+v", launched)
	}
	aoCallOK(t, ctx, r, "agent.launchReplay", map[string]any{"launchId": launchID})
	aoCallOK(t, ctx, r, "agent.send", map[string]any{"sessionId": "ag-1", "data": "hello"})
	readRes := aoCallOK(t, ctx, r, "agent.read", map[string]any{"sessionId": "ag-1", "timeoutMs": 30})
	if readRes["sessionId"] != "ag-1" {
		t.Fatalf("unexpected agent.read result: %+v", readRes)
	}

	// agentActivity.mark -> agent.wait wakes up -> setRead -> orchestration -> clear.
	waitDone := make(chan map[string]any, 1)
	go func() {
		waitDone <- aoCallOK(t, ctx, r, "agent.wait", map[string]any{"paneKey": "pane-1", "states": []string{"idle"}, "timeoutMs": 2000})
	}()
	aoCallOK(t, ctx, r, "agentActivity.mark", map[string]any{"paneKey": "pane-1", "providerId": "claude", "state": "idle", "incarnationId": launched["incarnationId"]})
	wres := <-waitDone
	if wres["matched"] != true {
		t.Fatalf("expected agent.wait matched=true, got %+v", wres)
	}
	aoCallOK(t, ctx, r, "agentActivity.marks", nil)
	aoCallOK(t, ctx, r, "agentActivity.setRead", map[string]any{"paneKey": "pane-1", "read": true})
	aoCallOK(t, ctx, r, "agentActivity.orchestration", nil)
	aoCallOK(t, ctx, r, "agentActivity.clear", map[string]any{"paneKey": "pane-1", "incarnationId": launched["incarnationId"]})

	// agentHooks.*
	hs := aoCallOK(t, ctx, r, "agentHooks.status", map[string]any{"claudeVersion": "2.0.0", "homeDir": t.TempDir(), "scriptDir": t.TempDir()})
	cl := hs["claude"].(map[string]any)
	if uint64(cl["permissionHoldMs"].(float64)) != approvals.HoldBudgetMs {
		t.Fatalf("expected HoldBudgetMs=%d, got %v", approvals.HoldBudgetMs, cl["permissionHoldMs"])
	}
	home := t.TempDir()
	pol := aoCallOK(t, ctx, r, "agentHooks.getClaudeSideloadPolicy", map[string]any{"configDir": home, "defaultHome": home, "mode": "deny"})
	if pol["defaultHomeRefused"] != true {
		t.Fatalf("expected defaultHomeRefused=true when configDir==defaultHome")
	}
	wsl := aoCallOK(t, ctx, r, "agentHooks.prepareCodexForWslPane", map[string]any{"paneKey": "pane-wsl", "wslDistro": "Ubuntu"})
	if wsl["prepared"] != true {
		t.Fatalf("expected prepared=true, got %+v", wsl)
	}

	// agentTeams.*
	team := aoCallOK(t, ctx, r, "agentTeams.prepareLaunch", map[string]any{
		"teamId": "team-1",
		"members": []map[string]any{
			{"agent": "claude"},
			{"agent": "gemini"},
			{"agent": "codex"},
			{"agent": "pi"},
		},
	})
	if len(team["members"].([]any)) != 4 {
		t.Fatalf("expected 4 team members, got %+v", team)
	}
	aoCallOK(t, ctx, r, "agentTeams.tmuxCompat", nil)

	// agentCliUpdate.* consent fail-closed & offline receipts
	aoCallOK(t, ctx, r, "agentCliUpdate.consentSet", map[string]any{"mode": "deny"})
	if c := aoCallOK(t, ctx, r, "agentCliUpdate.consentGet", nil); c["mode"] != "deny" {
		t.Fatalf("expected deny consent, got %+v", c)
	}
	if code := aoCallErrCode(t, ctx, r, "agentCliUpdate.run", map[string]any{"agent": "claude"}); code != contracts.ErrUnauthorized.Error() {
		t.Fatalf("expected unauthorized on denied consent, got %s", code)
	}
	aoCallOK(t, ctx, r, "agentCliUpdate.consentSet", map[string]any{"mode": "allow"})
	upd := aoCallOK(t, ctx, r, "agentCliUpdate.check", map[string]any{"agents": []string{"claude", "gemini"}})
	if _, hasAgents := upd["agents"]; hasAgents {
		t.Fatalf("agentCliUpdate.check must not return legacy 'agents' key: %+v", upd)
	}
	for _, key := range []string{"updates", "current", "channelLags"} {
		if _, ok := upd[key].([]any); !ok {
			t.Fatalf("agentCliUpdate.check expected non-nil array for %q, got %T (%+v)", key, upd[key], upd)
		}
	}
	aoCallOK(t, ctx, r, "agentCliUpdate.autoPlan", nil)
	aoCallOK(t, ctx, r, "agentCliUpdate.autoRun", map[string]any{"agents": []string{"claude"}})
	if res := aoCallOK(t, ctx, r, "agentCliUpdate.autoResult", nil); res["result"] == nil {
		t.Fatalf("expected non-nil autoResult")
	}
	if rcs := aoCallOK(t, ctx, r, "agentCliUpdate.autoReceipts", nil); int(rcs["count"].(float64)) == 0 {
		t.Fatalf("expected persisted receipts")
	}
	aoCallOK(t, ctx, r, "agentCliUpdate.subscribe", nil)

	// preflight.*
	pf := aoCallOK(t, ctx, r, "preflight.check", nil)
	if int(pf["acpDialectCount"].(float64)) != 22 {
		t.Fatalf("expected acpDialectCount=22, got %v", pf["acpDialectCount"])
	}
	detectResp := aoCall(ctx, r, "preflight.detectAgents", nil)
	if detectResp.OK == nil || !*detectResp.OK {
		t.Fatalf("rpc preflight.detectAgents failed unexpectedly: %+v", detectResp.Error)
	}
	var detectedIDs []string
	if err := json.Unmarshal(detectResp.Result, &detectedIDs); err != nil || detectedIDs == nil {
		t.Fatalf("preflight.detectAgents must return non-nil JSON string array, got %s (err=%v)", string(detectResp.Result), err)
	}
	aoCallOK(t, ctx, r, "preflight.installedAgents", nil)
	refResp := r.HandleRPC(ctx, contracts.RPCRequest{ID: "preflight-refresh-1", Method: "preflight.refreshAgents"})
	if refResp.OK == nil || !*refResp.OK {
		t.Fatalf("preflight.refreshAgents failed: %+v", refResp.Error)
	}
	var refreshedIDs []string
	if err := json.Unmarshal(refResp.Result, &refreshedIDs); err != nil || refreshedIDs == nil {
		t.Fatalf("preflight.refreshAgents must return non-nil JSON string array, got %s (err=%v)", string(refResp.Result), err)
	}
	models := aoCallOK(t, ctx, r, "preflight.agentModels", nil)
	if int(models["count"].(float64)) < 25 {
		t.Fatalf("expected rich model catalog across structured + 22 ACP + registry, got %v", models["count"])
	}
	aoCallOK(t, ctx, r, "preflight.detectRemoteAgents", map[string]any{"hostId": "remote-1"})
	aoCallOK(t, ctx, r, "preflight.detectRemoteWindowsTerminalCapabilities", map[string]any{"hostId": "local"})
}

func TestFacadeAgentsOrchSessionAndAttachments(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)

	aoCallOK(t, ctx, r, "agentSession.create", map[string]any{"sessionId": "s1", "agent": "claude", "title": "First", "worktreeId": "wt-1"})
	aoCallOK(t, ctx, r, "agentSession.createSupport", nil)
	aoCallOK(t, ctx, r, "agentSession.ensure", map[string]any{"sessionId": "s1"})
	found := aoCallOK(t, ctx, r, "agentSession.find", map[string]any{"worktreeId": "wt-1"})
	if int(found["count"].(float64)) != 1 {
		t.Fatalf("expected 1 session in wt-1, got %+v", found)
	}

	s1 := aoCallOK(t, ctx, r, "agentSession.send", map[string]any{"sessionId": "s1", "text": "Implement the parser"})
	seq1 := uint64(s1["seq"].(float64))
	rec1 := aoCallOK(t, ctx, r, "agentSession.sendRecorded", map[string]any{"sessionId": "s1", "recordedKey": "k-1", "text": "Unique turn"})
	rec2 := aoCallOK(t, ctx, r, "agentSession.sendRecorded", map[string]any{"sessionId": "s1", "recordedKey": "k-1", "text": "Unique turn"})
	if rec2["duplicate"] != true || rec2["seq"] != rec1["seq"] {
		t.Fatalf("expected idempotent sendRecorded duplicate, got %+v vs %+v", rec1, rec2)
	}

	aoCallOK(t, ctx, r, "agentSession.history", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.item", map[string]any{"sessionId": "s1", "seq": seq1})
	aoCallOK(t, ctx, r, "agentSession.earlierOperations", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.conversationOutline", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.conversationCommand", map[string]any{"sessionId": "s1", "command": "/goal", "args": "ship it"})
	aoCallOK(t, ctx, r, "agentSession.commands", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.agents", nil)
	aoCallOK(t, ctx, r, "agentSession.modelCatalog", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.setOption", map[string]any{"sessionId": "s1", "key": "model", "value": "claude-sonnet-4-5"})
	aoCallOK(t, ctx, r, "agentSession.options", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.setTargetSelection", map[string]any{"sessionId": "s1", "worktreeId": "wt-1", "cwd": "/tmp"})
	aoCallOK(t, ctx, r, "agentSession.signInEnv", map[string]any{"agent": "gemini"})
	aoCallOK(t, ctx, r, "agentSession.accountUsage", nil)
	aoCallOK(t, ctx, r, "agentSession.acknowledgeAttention", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.liveTextShown", map[string]any{"sessionId": "s1", "text": "hi", "seq": 1})
	aoCallOK(t, ctx, r, "agentSession.threadGoal", map[string]any{"sessionId": "s1"})
	tc := aoCallOK(t, ctx, r, "agentSession.toolCaller", map[string]any{"sessionId": "s1", "checkTool": "Write"})
	if tc["decision"].(map[string]any)["Allow"] != false {
		t.Fatalf("expected look-around Write denied, got %+v", tc)
	}
	bg := aoCallOK(t, ctx, r, "agentSession.backgroundCommand", map[string]any{"sessionId": "s1", "op": "start", "command": "go test"})
	aoCallOK(t, ctx, r, "agentSession.backgroundCommand", map[string]any{"sessionId": "s1", "op": "stop", "id": bg["id"]})

	// Hold + queued messages lifecycle.
	hold := aoCallOK(t, ctx, r, "agentSession.hold", map[string]any{"sessionId": "s1", "reason": "editing"})
	q1 := aoCallOK(t, ctx, r, "agentSession.send", map[string]any{"sessionId": "s1", "text": "queued 1"})
	q2 := aoCallOK(t, ctx, r, "agentSession.send", map[string]any{"sessionId": "s1", "text": "queued 2"})
	m1 := q1["message"].(map[string]any)["id"].(string)
	m2 := q2["message"].(map[string]any)["id"].(string)
	aoCallOK(t, ctx, r, "agentSession.queuedMessageUpdate", map[string]any{"sessionId": "s1", "messageId": m1, "content": "queued 1 edited"})
	aoCallOK(t, ctx, r, "agentSession.queuedMessageMove", map[string]any{"sessionId": "s1", "messageId": m2, "toIndex": 0})
	aoCallOK(t, ctx, r, "agentSession.queuedMessageEditHold", map[string]any{"sessionId": "s1", "messageId": m2, "held": true})
	aoCallErrCode(t, ctx, r, "agentSession.queuedMessageSend", map[string]any{"sessionId": "s1", "messageId": m2})
	aoCallOK(t, ctx, r, "agentSession.queuedMessageEditHold", map[string]any{"sessionId": "s1", "messageId": m2, "held": false})
	aoCallOK(t, ctx, r, "agentSession.queuedMessageSend", map[string]any{"sessionId": "s1", "messageId": m2})
	aoCallOK(t, ctx, r, "agentSession.queuedMessagesSendAll", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.queuedMessagesResume", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.release", map[string]any{"sessionId": "s1", "holdId": hold["holdId"]})

	// Approval enforcement delegates strictly to T-09 ApprovalBook.
	if err := d.Approvals().Register(contracts.ApprovalHold{ID: "ah-person", BoundIncarnation: 1, PersonOnly: true}); err != nil {
		t.Fatalf("register personOnly hold: %v", err)
	}
	if code := aoCallErrCode(t, ctx, r, "agentSession.respondToApproval", map[string]any{"id": "ah-person", "currentIncarnation": 1, "decision": "allow"}); code != contracts.ErrPersonOnly.Error() {
		t.Fatalf("expected person_only refusal, got %s", code)
	}
	aoCallOK(t, ctx, r, "agentSession.respondToApproval", map[string]any{"id": "ah-person", "currentIncarnation": 1, "decision": "deny"})
	if code := aoCallErrCode(t, ctx, r, "agentSession.respondToApproval", map[string]any{"id": "ah-person", "currentIncarnation": 1, "decision": "deny"}); code != contracts.ErrAlreadyReplied.Error() {
		t.Fatalf("expected already_replied, got %s", code)
	}

	// Checkpoints, rewind, rename, regenerateName, reveal, misc lifecycle.
	cp := aoCallOK(t, ctx, r, "agentSession.rewindCheckpoint", map[string]any{"sessionId": "s1", "checkpointId": "cp-1", "label": "before"})
	aoCallOK(t, ctx, r, "agentSession.rewind", map[string]any{"sessionId": "s1", "checkpointId": cp["id"]})
	aoCallOK(t, ctx, r, "agentSession.rename", map[string]any{"sessionId": "s1", "title": "Renamed"})
	aoCallOK(t, ctx, r, "agentSession.regenerateName", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.reveal", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.approveAutoReviewDenial", map[string]any{"sessionId": "s1", "denialId": "den-1"})
	aoCallOK(t, ctx, r, "agentSession.skipAsyncQuestions", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.currentRequests", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.continuationContext", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.continueInterrupted", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.cancel", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.handoffStatus", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.mcp", nil)
	aoCallOK(t, ctx, r, "agentSession.mcpAppSetModelContext", map[string]any{"sessionId": "s1", "context": map[string]any{"k": "v"}})
	aoCallOK(t, ctx, r, "agentSession.cancelUsageLimitContinue", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.resumeUsageLimitContinue", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.restartResumable", nil)
	aoCallOK(t, ctx, r, "agentSession.restartResumableDismiss", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.restartResume", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.restartContinue", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.restartLaunchSettled", map[string]any{"sessionId": "s1"})
	taken := aoCallOK(t, ctx, r, "agentSession.restartLaunchSettled", map[string]any{"until": "taken"})
	if sessions, ok := taken["sessions"].([]any); !ok || len(sessions) != 0 {
		t.Fatalf("expected restartLaunchSettled(taken) to return empty non-nil sessions array, got %+v", taken)
	}
	aoCallOK(t, ctx, r, "agentSession.sleepWorkspace", map[string]any{"worktreeId": "wt-1"})
	sub := aoCallOK(t, ctx, r, "agentSession.subscribe", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.subscribeAvailability", nil)
	aoCallOK(t, ctx, r, "agentSession.subscribeStatus", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.subscribeTurnCompletions", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.unsubscribe", map[string]any{"subscriptionId": sub["subscriptionId"]})

	// agentSessionAttachment.* chunked upload, UTF-8 safe readTextChunk, stream, abort, visual.
	upl := aoCallOK(t, ctx, r, "agentSessionAttachment.uploadStart", map[string]any{"sessionId": "s1", "name": "notes.txt", "mimeType": "text/plain"})
	uid := upl["uploadId"].(string)
	aoCallOK(t, ctx, r, "agentSessionAttachment.uploadAppend", map[string]any{"uploadId": uid, "text": "héllo "})
	aoCallOK(t, ctx, r, "agentSessionAttachment.uploadAppend", map[string]any{"uploadId": uid, "dataBase64": base64.StdEncoding.EncodeToString([]byte("world 🌍"))})
	att := aoCallOK(t, ctx, r, "agentSessionAttachment.uploadCommit", map[string]any{"uploadId": uid})
	aid := att["id"].(string)
	readAtt := aoCallOK(t, ctx, r, "agentSessionAttachment.read", map[string]any{"sessionId": "s1", "attachmentId": aid})
	if readAtt["dataBase64"] == "" {
		t.Fatalf("expected non-empty attachment bytes")
	}
	ch1 := aoCallOK(t, ctx, r, "agentSessionAttachment.readTextChunk", map[string]any{"sessionId": "s1", "attachmentId": aid, "offset": 0, "limit": 2})
	if ch1["text"].(string) != "h" {
		t.Fatalf("expected UTF-8 safe split 'h' without splitting 'é', got %q", ch1["text"])
	}
	aoCallOK(t, ctx, r, "agentSession.readVisual", map[string]any{"sessionId": "s1", "attachmentId": aid})
	aoCallOK(t, ctx, r, "agentSession.readVisualImage", map[string]any{"sessionId": "s1", "attachmentId": aid})

	uplAbort := aoCallOK(t, ctx, r, "agentSessionAttachment.uploadStart", map[string]any{"sessionId": "s1", "name": "tmp.bin"})
	aoCallOK(t, ctx, r, "agentSessionAttachment.uploadAbort", map[string]any{"uploadId": uplAbort["uploadId"]})
	aoCallOK(t, ctx, r, "agentSessionAttachment.uploadStream", map[string]any{"sessionId": "s1", "name": "stream.txt", "text": "fast"})
	aoCallErrCode(t, ctx, r, "agentSessionAttachment.uploadStream", map[string]any{"sessionId": "../escape", "name": "bad.txt", "text": "x"})

	aoCallOK(t, ctx, r, "agentSession.close", map[string]any{"sessionId": "s1"})
	aoCallOK(t, ctx, r, "agentSession.delete", map[string]any{"sessionId": "s1"})
}

func TestFacadeAgentsOrchOrchestrationLifecycle(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)

	// Runs & T-08 catch-up epoch idempotency.
	run := aoCallOK(t, ctx, r, "orchestration.runCreate", map[string]any{"id": "run-1", "title": "Wave", "epoch": 1})
	if run["id"] != "run-1" {
		t.Fatalf("unexpected run: %+v", run)
	}
	aoCallErrCode(t, ctx, r, "orchestration.run", map[string]any{"id": "run-stale", "epoch": 1})
	aoCallOK(t, ctx, r, "orchestration.runCurrent", nil)
	aoCallOK(t, ctx, r, "orchestration.runList", nil)
	aoCallOK(t, ctx, r, "orchestration.runUse", map[string]any{"runId": "run-1"})

	// Tasks & T-08 FSM + dispatch tokens.
	aoCallOK(t, ctx, r, "orchestration.taskCreate", map[string]any{"id": "t-1", "runId": "run-1", "title": "Build", "status": "ready"})
	tok := aoCallOK(t, ctx, r, "orchestration.dispatch", map[string]any{"taskId": "t-1", "epoch": 2, "consume": true})
	aoCallOK(t, ctx, r, "orchestration.dispatchShow", map[string]any{"token": tok["token"]})
	aoCallOK(t, ctx, r, "orchestration.taskUpdate", map[string]any{"taskId": "t-1", "status": "completed"})
	// Terminal task cannot transition back to ready.
	aoCallErrCode(t, ctx, r, "orchestration.taskUpdate", map[string]any{"taskId": "t-1", "status": "ready"})
	aoCallOK(t, ctx, r, "orchestration.taskList", map[string]any{"runId": "run-1"})
	chk := aoCallOK(t, ctx, r, "orchestration.check", nil)
	if chk["convergenceName"] != "allDone" {
		t.Fatalf("expected allDone convergence, got %+v", chk)
	}
	aoCallOK(t, ctx, r, "orchestration.reset", nil)

	// Gates (single-resolution invariant).
	aoCallOK(t, ctx, r, "orchestration.gateCreate", map[string]any{"id": "g-1", "runId": "run-1", "title": "Review"})
	aoCallOK(t, ctx, r, "orchestration.gateList", map[string]any{"runId": "run-1"})
	aoCallOK(t, ctx, r, "orchestration.gateResolve", map[string]any{"gateId": "g-1", "status": "approved"})
	aoCallErrCode(t, ctx, r, "orchestration.gateResolve", map[string]any{"gateId": "g-1", "status": "rejected"})

	// Approvals fail-closed on invalid decision.
	if err := d.Approvals().Register(contracts.ApprovalHold{ID: "oh-1", BoundIncarnation: 2}); err != nil {
		t.Fatalf("register approval hold: %v", err)
	}
	aoCallErrCode(t, ctx, r, "orchestration.approvalAnswer", map[string]any{"id": "oh-1", "currentIncarnation": 2, "decision": "maybe"})
	aoCallErrCode(t, ctx, r, "orchestration.approvalAnswer", map[string]any{"id": "oh-1", "currentIncarnation": 1, "decision": "allow"})
	aoCallOK(t, ctx, r, "orchestration.approvalAnswer", map[string]any{"id": "oh-1", "currentIncarnation": 2, "decision": "allow"})

	// Messaging, ask/reply, brief, identity, party, peerMail.
	aoCallOK(t, ctx, r, "orchestration.send", map[string]any{"from": "lead", "to": "w1", "body": "ping"})
	req := aoCallOK(t, ctx, r, "orchestration.ask", map[string]any{"from": "lead", "to": "w1", "prompt": "ready?"})
	aoCallOK(t, ctx, r, "orchestration.requestShow", map[string]any{"requestId": req["id"]})
	aoCallOK(t, ctx, r, "orchestration.reply", map[string]any{"requestId": req["id"], "reply": "yes"})
	aoCallErrCode(t, ctx, r, "orchestration.reply", map[string]any{"requestId": req["id"], "reply": "duplicate"})
	aoCallOK(t, ctx, r, "orchestration.inbox", map[string]any{"to": "lead"})
	aoCallOK(t, ctx, r, "orchestration.brief", nil)
	aoCallOK(t, ctx, r, "orchestration.callerShow", nil)
	addr := aoCallOK(t, ctx, r, "orchestration.sessionAddress", map[string]any{"sessionId": "s-lead"})
	aoCallOK(t, ctx, r, "orchestration.partyOpen", map[string]any{"address": addr["address"], "sessionId": "s-lead"})
	aoCallOK(t, ctx, r, "orchestration.partyLocation", map[string]any{"address": addr["address"]})
	pm := aoCallOK(t, ctx, r, "orchestration.peerMailDeliver", map[string]any{"to": "peer-1", "payload": "hi"})
	aoCallOK(t, ctx, r, "orchestration.peerMailPull", map[string]any{"to": "peer-1"})
	aoCallOK(t, ctx, r, "orchestration.peerMailAck", map[string]any{"id": pm["id"]})
	pm2 := aoCallOK(t, ctx, r, "orchestration.peerMailDeliver", map[string]any{"to": "peer-2", "payload": "bye"})
	aoCallOK(t, ctx, r, "orchestration.peerMailReturn", map[string]any{"id": pm2["id"], "reason": "offline"})

	// Workers & dock lifecycle.
	w := aoCallOK(t, ctx, r, "orchestration.workerStart", map[string]any{"id": "w-1", "runId": "run-1", "sessionId": "s-lead", "agent": "claude"})
	wid := w["id"].(string)
	aoCallOK(t, ctx, r, "orchestration.sessionWorkers", map[string]any{"sessionId": "s-lead"})
	aoCallOK(t, ctx, r, "orchestration.workerList", map[string]any{"runId": "run-1"})
	aoCallOK(t, ctx, r, "orchestration.workerShow", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerTerminalUserInput", map[string]any{"workerId": wid, "data": "ls\n"})
	aoCallOK(t, ctx, r, "orchestration.workerRead", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerTranscript", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerChatTouch", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerRetain", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerKeepOpen", map[string]any{"workerId": wid, "keepOpen": true})
	aoCallOK(t, ctx, r, "orchestration.workerDockResult", map[string]any{"workerId": wid, "result": map[string]any{"ok": true}})
	aoCallOK(t, ctx, r, "orchestration.workerDockRead", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerDockAcknowledge", map[string]any{"workerId": wid})
	wsub := aoCallOK(t, ctx, r, "orchestration.workerApprovalsSubscribe", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerApprovalsUnsubscribe", map[string]any{"subscriptionId": wsub["subscriptionId"]})
	aoCallOK(t, ctx, r, "orchestration.workerDockSubscribe", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerStop", map[string]any{"workerId": wid})
	// Retained & keepOpen worker must NOT be auto-closed.
	if ac := aoCallOK(t, ctx, r, "orchestration.workerAutoClose", nil); int(ac["count"].(float64)) != 0 {
		t.Fatalf("expected retained worker protected from autoClose, got %+v", ac)
	}
	aoCallOK(t, ctx, r, "orchestration.workerRelease", map[string]any{"workerId": wid})
	aoCallOK(t, ctx, r, "orchestration.workerKeepOpen", map[string]any{"workerId": wid, "keepOpen": false})
	if ac := aoCallOK(t, ctx, r, "orchestration.workerAutoClose", nil); int(ac["count"].(float64)) != 1 {
		t.Fatalf("expected released stopped worker auto-closed, got %+v", ac)
	}

	// Federation lifecycle.
	fed := aoCallOK(t, ctx, r, "orchestration.federationImport", map[string]any{"id": "fed-1", "hostId": "peer-a", "runId": "run-1"})
	fid := fed["id"].(string)
	aoCallOK(t, ctx, r, "orchestration.federationAttachStart", map[string]any{"id": fid})
	aoCallOK(t, ctx, r, "orchestration.federationShow", map[string]any{"id": fid})
	aoCallOK(t, ctx, r, "orchestration.federationRead", map[string]any{"id": fid})
	aoCallOK(t, ctx, r, "orchestration.federationReadOutput", map[string]any{"id": fid})
	aoCallOK(t, ctx, r, "orchestration.federationPull", map[string]any{"afterSeq": 0})
	aoCallOK(t, ctx, r, "orchestration.federationAck", map[string]any{"id": fid, "seq": 5})
	aoCallOK(t, ctx, r, "orchestration.federationRetain", map[string]any{"id": fid})
	aoCallOK(t, ctx, r, "orchestration.federationRelease", map[string]any{"id": fid})
	aoCallOK(t, ctx, r, "orchestration.federationStop", map[string]any{"id": fid})
	aoCallOK(t, ctx, r, "orchestration.federationFleetSnapshot", nil)

	aoCallOK(t, ctx, r, "orchestration.runShow", map[string]any{"runId": "run-1"})
	aoCallOK(t, ctx, r, "orchestration.runStop", map[string]any{"runId": "run-1"})
	aoCallOK(t, ctx, r, "orchestration.peerRunCancel", map[string]any{"runId": "run-1"})
}

func TestFacadeAgentsOrchConcurrentAccess(t *testing.T) {
	_, r, ctx := newTestAgentsOrchDaemon(t)
	aoCallOK(t, ctx, r, "agentSession.create", map[string]any{"sessionId": "conc-s", "agent": "claude"})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_ = aoCall(ctx, r, "agentSession.send", map[string]any{"sessionId": "conc-s", "text": fmt.Sprintf("msg-%d-%d", id, j)})
				_ = aoCall(ctx, r, "agentActivity.mark", map[string]any{"paneKey": fmt.Sprintf("pane-%d", id), "state": "working"})
				_ = aoCall(ctx, r, "orchestration.send", map[string]any{"from": "g", "to": "inbox", "body": fmt.Sprintf("%d-%d", id, j)})
				_ = aoCall(ctx, r, "agentCliUpdate.consentGet", nil)
				_ = aoCall(ctx, r, "preflight.agentModels", map[string]any{"agent": "claude"})
			}
		}(i)
	}
	wg.Wait()

	hist := aoCallOK(t, ctx, r, "agentSession.history", map[string]any{"sessionId": "conc-s"})
	if int(hist["count"].(float64)) != 40 {
		t.Fatalf("expected 40 concurrent events preserved in journal, got %v", hist["count"])
	}
}

func newTestAgentsOrchDaemonAt(t *testing.T, dataRoot, sockDir string) (*Daemon, *rpc.Router) {
	t.Helper()
	cfg := DefaultConfig(dataRoot)
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-ao-restart-machine"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	r := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  "test-ao-runtime",
		SourceID:   "orcad",
		AppVersion: Version,
	})
	d.registerAgentsOrchDomainFacades(r)
	return d, r
}

func TestFacadeAgentsOrchVaultIndexingAndMissingCLIFallback(t *testing.T) {
	t.Setenv("PATH", "")
	d, r, ctx := newTestAgentsOrchDaemon(t)

	evCh, unsub := d.events.Subscribe(64)
	defer unsub()

	aoCallOK(t, ctx, r, "agentSession.create", map[string]any{
		"sessionId":  "s-vault",
		"agent":      "claude",
		"title":      "Vault Indexing Test",
		"worktreeId": "wt-v",
	})
	res := aoCallOK(t, ctx, r, "agentSession.send", map[string]any{
		"sessionId": "s-vault",
		"text":      "Quantum entanglement indexing verification token",
	})
	if res["status"] != "idle" {
		t.Fatalf("expected missing CLI send to settle to idle, got %+v", res)
	}
	if res["cliAvailable"] != false {
		t.Fatalf("expected cliAvailable=false when claude binary missing, got %+v", res)
	}

	// Verify event published on d.events.
	sawMsg := false
	deadline := time.After(500 * time.Millisecond)
	for !sawMsg {
		select {
		case ev := <-evCh:
			if ev.Topic == "agentSession.message" {
				sawMsg = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for agentSession.message event")
		}
	}

	// Verify SQLite FTS5 indexing succeeded.
	sr, err := d.Vault().Search(ctx, chat.VaultSearchRequest{Query: "entanglement"})
	if err != nil {
		t.Fatalf("Vault.Search: %v", err)
	}
	if len(sr.Hits) != 1 || sr.Hits[0].SessionID != "s-vault" {
		t.Fatalf("expected 1 vault hit for s-vault, got %+v", sr.Hits)
	}

	// continueInterrupted also indexes into Vault and does not leave status stuck running.
	ci := aoCallOK(t, ctx, r, "agentSession.continueInterrupted", map[string]any{
		"sessionId": "s-vault",
		"prompt":    "Superposition continuation phrase",
	})
	if ci["continued"] != true || ci["status"] != "idle" {
		t.Fatalf("unexpected continueInterrupted result: %+v", ci)
	}
	sr2, err := d.Vault().Search(ctx, chat.VaultSearchRequest{Query: "superposition"})
	if err != nil {
		t.Fatalf("Vault.Search continuation: %v", err)
	}
	if len(sr2.Hits) != 1 || sr2.Hits[0].SessionID != "s-vault" {
		t.Fatalf("expected 1 vault hit for continuation phrase, got %+v", sr2.Hits)
	}

	// dryRun never leaves session stuck running.
	dr := aoCallOK(t, ctx, r, "agentSession.send", map[string]any{
		"sessionId": "s-vault",
		"text":      "dry run turn",
		"dryRun":    true,
	})
	if dr["dryRun"] != true || dr["status"] != "idle" {
		t.Fatalf("unexpected dryRun send response: %+v", dr)
	}
}

func TestFacadeAgentsOrchRealClaudeDriverStreaming(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)

	binDir := t.TempDir()
	envLog := filepath.Join(binDir, "hook_env.log")
	mockBin := filepath.Join(binDir, "mock-claude")
	script := fmt.Sprintf(`#!/bin/sh
echo "URL=$ORCA_HOOK_URL" > %q
echo "TOK=$ORCA_HOOK_TOKEN" >> %q
IFS= read -r _line
printf '%%s\n' '{"type":"assistant","uuid":"u-1","message":{"role":"assistant","content":[{"type":"text","text":"MockedClaudeStreamReply"}]}}'
printf '%%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"MockedClaudeStreamReply"}'
`, envLog, envLog)
	if err := os.WriteFile(mockBin, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock claude: %v", err)
	}

	evCh, unsub := d.events.Subscribe(64)
	defer unsub()

	aoCallOK(t, ctx, r, "agentSession.create", map[string]any{
		"sessionId": "s-drv",
		"agent":     "claude",
		"binary":    mockBin,
		"cwd":       binDir,
	})
	sendRes := aoCallOK(t, ctx, r, "agentSession.send", map[string]any{
		"sessionId": "s-drv",
		"text":      "run mock driver",
	})
	if sendRes["driver"] != "claude" || sendRes["cliAvailable"] != true {
		t.Fatalf("expected live claude driver dispatch, got %+v", sendRes)
	}

	sawAssistant := false
	sawCompleted := false
	deadline := time.After(5 * time.Second)
	for !sawCompleted {
		select {
		case ev := <-evCh:
			if ev.Topic != "agentSession.event" {
				continue
			}
			m, _ := ev.Payload.(map[string]any)
			if m["sessionId"] != "s-drv" {
				continue
			}
			if m["role"] == "assistant" && strings.Contains(fmt.Sprint(m["content"]), "MockedClaudeStreamReply") {
				sawAssistant = true
			}
			if m["kind"] == "turn_completed" && m["status"] == "idle" {
				sawCompleted = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for mock claude driver turn completion (sawAssistant=%v)", sawAssistant)
		}
	}
	if !sawAssistant {
		t.Fatal("expected assistant output event from mock claude driver")
	}

	// Verify hook env vars reached the subprocess.
	envBytes, err := os.ReadFile(envLog)
	if err != nil {
		t.Fatalf("read hook env log: %v", err)
	}
	envText := string(envBytes)
	if !strings.Contains(envText, "URL="+d.HookBaseURL()) || !strings.Contains(envText, "TOK="+d.HookToken()) {
		t.Fatalf("expected ORCA_HOOK_URL and ORCA_HOOK_TOKEN passed to driver, got %q", envText)
	}

	// Verify assistant message was indexed into SQLite FTS5 Vault.
	sr, err := d.Vault().Search(ctx, chat.VaultSearchRequest{Query: "MockedClaudeStreamReply"})
	if err != nil {
		t.Fatalf("Vault.Search assistant reply: %v", err)
	}
	if len(sr.Hits) != 1 || sr.Hits[0].SessionID != "s-drv" {
		t.Fatalf("expected assistant reply indexed in vault, got %+v", sr.Hits)
	}

	// Verify session returned cleanly to idle.
	found := aoCallOK(t, ctx, r, "agentSession.find", map[string]any{"sessionId": "s-drv"})
	sessions := found["sessions"].([]any)
	if len(sessions) != 1 || sessions[0].(map[string]any)["status"] != "idle" {
		t.Fatalf("expected s-drv back to idle after turn completion, got %+v", found)
	}
}

func TestFacadeAgentsOrchRealPTYLaunchAndWorkerDispatch(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)
	tmp := t.TempDir()

	launched := aoCallOK(t, ctx, r, "agent.launch", map[string]any{
		"sessionId":  "pty-real-1",
		"command":    "/bin/sh",
		"args":       []string{"-c", "echo ORCA_REAL_PTY:$ORCA_HOOK_URL"},
		"cwd":        tmp,
		"useRealPTY": true,
		"name":       "real-agent",
		"worktree":   "wt-pty",
		"from":       "lead",
		"on":         "local",
		"run":        "run-pty",
		"env":        map[string]string{"FOO": "bar"},
	})
	if launched["usedRealPTY"] != true || launched["hookEnvInjected"] != true {
		t.Fatalf("expected usedRealPTY=true and hookEnvInjected=true, got %+v", launched)
	}

	var out strings.Builder
	var afterSeq uint64
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(out.String(), "ORCA_REAL_PTY:"+d.HookBaseURL()) {
		rd := aoCallOK(t, ctx, r, "agent.read", map[string]any{
			"id":        "pty-real-1",
			"afterSeq":  afterSeq,
			"timeoutMs": 300,
		})
		out.WriteString(rd["data"].(string))
		if seq, ok := rd["seq"].(float64); ok && uint64(seq) > afterSeq {
			afterSeq = uint64(seq)
		}
		if rd["exited"] == true {
			break
		}
	}
	if !strings.Contains(out.String(), "ORCA_REAL_PTY:"+d.HookBaseURL()) {
		t.Fatalf("expected real PTY output with hook URL %q, got %q", d.HookBaseURL(), out.String())
	}

	// Orchestration workerStart consumes real dispatch token from d.orchestrator.
	aoCallOK(t, ctx, r, "orchestration.runCreate", map[string]any{"id": "run-w", "title": "Worker Run", "epoch": 1})
	aoCallOK(t, ctx, r, "orchestration.taskCreate", map[string]any{"id": "task-w", "runId": "run-w", "title": "Run worker", "status": "ready"})
	w := aoCallOK(t, ctx, r, "orchestration.workerStart", map[string]any{
		"id":       "w-real",
		"name":     "builder",
		"run":      "run-w",
		"taskId":   "task-w",
		"worktree": "wt-w",
		"from":     "lead",
		"command":  "/bin/sh",
		"args":     []string{"-c", "echo WORKER_REAL_OK"},
		"cwd":      tmp,
	})
	tok, _ := w["dispatchToken"].(string)
	if tok == "" {
		t.Fatalf("expected real dispatchToken consumed by workerStart, got %+v", w)
	}
	if w["usedRealPTY"] != true {
		t.Fatalf("expected workerStart usedRealPTY=true, got %+v", w)
	}
	if st, ok := d.Orchestrator().TaskState("task-w"); !ok || st != orchestration.TaskDispatched {
		t.Fatalf("expected task-w transitioned to dispatched in coordinator, got (%v, %v)", st, ok)
	}

	// Lookup/read/stop worker via dispatch alias.
	shown := aoCallOK(t, ctx, r, "orchestration.workerShow", map[string]any{"dispatch": tok})
	if shown["id"] != "w-real" {
		t.Fatalf("expected workerShow by dispatch token to find w-real, got %+v", shown)
	}
	wread := aoCallOK(t, ctx, r, "orchestration.workerRead", map[string]any{"dispatch": tok, "timeoutMs": 500})
	if wread["workerId"] != "w-real" {
		t.Fatalf("expected workerRead by dispatch token to find w-real, got %+v", wread)
	}
	wstop := aoCallOK(t, ctx, r, "orchestration.workerStop", map[string]any{"dispatch": tok})
	if wstop["status"] != "stopped" {
		t.Fatalf("expected workerStop by dispatch token to stop worker, got %+v", wstop)
	}

	// Complete task and verify workerStart fails closed on terminal task.
	aoCallOK(t, ctx, r, "orchestration.taskUpdate", map[string]any{"taskId": "task-w", "status": "completed"})
	aoCallErrCode(t, ctx, r, "orchestration.workerStart", map[string]any{
		"id":     "w-term",
		"taskId": "task-w",
		"agent":  "claude",
	})
}

func TestFacadeAgentsOrchHooksDiskInstallAndPersonApprovals(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)

	cfgDir := t.TempDir()
	hs := aoCallOK(t, ctx, r, "agentHooks.status", map[string]any{
		"claudeVersion": "2.1.300",
		"configDir":     cfgDir,
		"install":       true,
	})
	if hs["enabled"] != true {
		t.Fatalf("expected enabled=true with live HookServer, got %+v", hs)
	}
	if hs["hookBaseUrl"] != d.HookBaseURL() {
		t.Fatalf("expected hookBaseUrl=%q, got %v", d.HookBaseURL(), hs["hookBaseUrl"])
	}
	if hs["installed"] != true {
		t.Fatalf("expected installed=true, got %+v", hs)
	}
	if _, ok := hs["statuses"]; !ok {
		t.Fatalf("expected statuses key in agentHooks.status response: %+v", hs)
	}
	settingsPath := filepath.Join(cfgDir, "settings.json")
	scriptPath := filepath.Join(cfgDir, "orca-hooks", "claude-hook.sh")
	if _, err := os.Stat(settingsPath); err != nil {
		t.Fatalf("expected managed settings.json written on disk: %v", err)
	}
	if _, err := os.Stat(scriptPath); err != nil {
		t.Fatalf("expected managed hook script written on disk: %v", err)
	}
	scriptBytes, err := os.ReadFile(scriptPath)
	if err != nil {
		t.Fatalf("read hook script: %v", err)
	}
	if !strings.Contains(string(scriptBytes), d.HookBaseURL()) {
		t.Fatalf("expected live HookBaseURL in hook script, got %q", string(scriptBytes))
	}

	uninst := aoCallOK(t, ctx, r, "agentHooks.status", map[string]any{
		"configDir": cfgDir,
		"uninstall": true,
	})
	if uninst["uninstalled"] != true {
		t.Fatalf("expected uninstalled=true, got %+v", uninst)
	}
	if _, err := os.Stat(scriptPath); !os.IsNotExist(err) {
		t.Fatalf("expected hook script removed on uninstall, stat err=%v", err)
	}

	// Person-channel approvals on personOnly holds.
	if err := d.Approvals().Register(contracts.ApprovalHold{ID: "po-orch", BoundIncarnation: 3, PersonOnly: true}); err != nil {
		t.Fatalf("register po-orch: %v", err)
	}
	// Non-person call refuses allow.
	if code := aoCallErrCode(t, ctx, r, "orchestration.approvalAnswer", map[string]any{
		"approvalId":         "po-orch",
		"currentIncarnation": 3,
		"decision":           "allow",
	}); code != contracts.ErrPersonOnly.Error() {
		t.Fatalf("expected person_only refusal for non-person call, got %s", code)
	}
	// Delegated mobile call refuses even with byPerson=true.
	mobRaw, _ := json.Marshal(map[string]any{"dispatch": "po-orch", "incarnation": 3, "decision": "allow", "byPerson": true})
	mobResp := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeMobile, DelegatedMobile: true}, contracts.RPCRequest{
		ID: "mob-1", Method: "orchestration.approvalAnswer", Params: mobRaw,
	})
	if mobResp.OK != nil && *mobResp.OK {
		t.Fatalf("expected delegated mobile approval refused, got %s", string(mobResp.Result))
	}
	// Explicit byPerson=true with upstream aliases succeeds via AnswerAsPerson.
	okRes := aoCallOK(t, ctx, r, "orchestration.approvalAnswer", map[string]any{
		"prompt":      "po-orch",
		"incarnation": 3,
		"decision":    "allow",
		"reason":      "verified by user",
		"byPerson":    true,
	})
	if okRes["decision"] != string(contracts.ApprovalAllow) || okRes["byPerson"] != true || okRes["reason"] != "verified by user" {
		t.Fatalf("unexpected person approval result: %+v", okRes)
	}

	// CallerScopeDesktop approves personOnly hold on agentSession.respondToApproval.
	if err := d.Approvals().Register(contracts.ApprovalHold{ID: "po-desk", BoundIncarnation: 2, PersonOnly: true}); err != nil {
		t.Fatalf("register po-desk: %v", err)
	}
	deskRaw, _ := json.Marshal(map[string]any{"approvalId": "po-desk", "incarnation": 2, "decision": "allow"})
	deskResp := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeDesktop}, contracts.RPCRequest{
		ID: "desk-1", Method: "agentSession.respondToApproval", Params: deskRaw,
	})
	if deskResp.OK == nil || !*deskResp.OK {
		t.Fatalf("expected desktop CallerScopeDesktop to approve personOnly hold, got %+v", deskResp.Error)
	}
}

func TestFacadeAgentsOrchUpstreamAliases(t *testing.T) {
	_, r, ctx := newTestAgentsOrchDaemon(t)

	// agent.launch + agent.send (id, text) + agent.read (id) + agent.wait (requestId)
	launchedAlias := aoCallOK(t, ctx, r, "agent.launch", map[string]any{"agent": "claude", "sessionId": "ag-alias", "paneKey": "req-wait-1"})
	aoCallOK(t, ctx, r, "agent.send", map[string]any{"id": "ag-alias", "text": "hello alias"})
	rd := aoCallOK(t, ctx, r, "agent.read", map[string]any{"id": "ag-alias", "timeoutMs": 30})
	if rd["sessionId"] != "ag-alias" {
		t.Fatalf("expected agent.read id alias to work, got %+v", rd)
	}
	aoCallOK(t, ctx, r, "agentActivity.mark", map[string]any{
		"paneKey":       "req-wait-1",
		"providerId":    "claude",
		"state":         "idle",
		"incarnationId": launchedAlias["incarnationId"],
	})
	wt := aoCallOK(t, ctx, r, "agent.wait", map[string]any{"requestId": "req-wait-1", "states": []string{"idle"}, "timeoutMs": 200})
	if wt["matched"] != true {
		t.Fatalf("expected agent.wait requestId alias matched=true, got %+v", wt)
	}

	// agentSession.rename (name) returns name, title, applied: true
	aoCallOK(t, ctx, r, "agentSession.create", map[string]any{"sessionId": "s-alias", "agent": "claude"})
	rn := aoCallOK(t, ctx, r, "agentSession.rename", map[string]any{"sessionId": "s-alias", "name": "New Upstream Name"})
	if rn["name"] != "New Upstream Name" || rn["title"] != "New Upstream Name" || rn["applied"] != true {
		t.Fatalf("unexpected agentSession.rename result: %+v", rn)
	}

	// orchestration aliases: taskList (run), check (terminal, unread, wait), reply (id, body/answer), inbox (run, terminal -> run_id)
	aoCallOK(t, ctx, r, "orchestration.runCreate", map[string]any{"id": "run-a", "title": "Run A", "epoch": 1})
	aoCallOK(t, ctx, r, "orchestration.taskCreate", map[string]any{"id": "t-a", "runId": "run-a", "title": "Task A", "status": "ready"})
	tl := aoCallOK(t, ctx, r, "orchestration.taskList", map[string]any{"run": "run-a"})
	if int(tl["count"].(float64)) != 1 {
		t.Fatalf("expected taskList run alias count=1, got %+v", tl)
	}

	chkDone := make(chan map[string]any, 1)
	go func() {
		chkDone <- aoCallOK(t, ctx, r, "orchestration.check", map[string]any{
			"terminal":  "term-1",
			"unread":    true,
			"wait":      true,
			"timeoutMs": 2000,
		})
	}()
	time.Sleep(30 * time.Millisecond)
	aoCallOK(t, ctx, r, "orchestration.send", map[string]any{"run": "run-a", "from": "lead", "to": "term-1", "body": "wake up"})
	chk := <-chkDone
	if _, ok := chk["convergence"]; !ok {
		t.Fatalf("expected convergence preserved in orchestration.check: %+v", chk)
	}
	if _, ok := chk["lastDispatchedEpoch"]; !ok {
		t.Fatalf("expected lastDispatchedEpoch preserved in orchestration.check: %+v", chk)
	}
	if int(chk["unreadCount"].(float64)) != 1 {
		t.Fatalf("expected unreadCount=1 from orchestration.check wait, got %+v", chk)
	}

	req := aoCallOK(t, ctx, r, "orchestration.ask", map[string]any{"run": "run-a", "from": "term-1", "to": "lead", "prompt": "status?"})
	rep := aoCallOK(t, ctx, r, "orchestration.reply", map[string]any{"id": req["id"], "answer": "all green"})
	if rep["reply"] != "all green" {
		t.Fatalf("expected reply answer alias applied, got %+v", rep)
	}
	ib := aoCallOK(t, ctx, r, "orchestration.inbox", map[string]any{"run": "run-a", "terminal": "term-1"})
	if ib["run_id"] != "run-a" || int(ib["count"].(float64)) != 2 {
		t.Fatalf("expected inbox run_id=run-a and 2 messages (send+reply), got %+v", ib)
	}
}

func TestFacadeAgentsOrchRestartHydrationAndDelete(t *testing.T) {
	dataRoot := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "orca-ao-hyd-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	ctx := context.Background()
	d1, r1 := newTestAgentsOrchDaemonAt(t, dataRoot, sockDir)

	aoCallOK(t, ctx, r1, "agentSession.create", map[string]any{"sessionId": "s-keep", "agent": "claude", "title": "Original"})
	aoCallOK(t, ctx, r1, "agentSession.rename", map[string]any{"sessionId": "s-keep", "name": "Hydrated Title"})
	aoCallOK(t, ctx, r1, "agentSession.send", map[string]any{"sessionId": "s-keep", "text": "persist me"})

	aoCallOK(t, ctx, r1, "agentSession.create", map[string]any{"sessionId": "s-del", "agent": "claude", "title": "Delete Me"})
	aoCallOK(t, ctx, r1, "agentSession.delete", map[string]any{"sessionId": "s-del"})

	aoCallOK(t, ctx, r1, "orchestration.runCreate", map[string]any{"id": "run-h", "title": "Hydrate", "epoch": 5})
	aoCallOK(t, ctx, r1, "orchestration.taskCreate", map[string]any{"id": "t-done", "runId": "run-h", "title": "Done", "status": "ready"})
	aoCallOK(t, ctx, r1, "orchestration.dispatch", map[string]any{"taskId": "t-done", "epoch": 6, "consume": true})
	aoCallOK(t, ctx, r1, "orchestration.taskUpdate", map[string]any{"taskId": "t-done", "status": "completed"})

	aoCallOK(t, ctx, r1, "orchestration.taskCreate", map[string]any{"id": "t-ready", "runId": "run-h", "title": "Ready", "status": "ready"})

	aoCallOK(t, ctx, r1, "orchestration.taskCreate", map[string]any{"id": "t-fail", "runId": "run-h", "title": "Fail", "status": "ready"})
	aoCallOK(t, ctx, r1, "orchestration.dispatch", map[string]any{"taskId": "t-fail", "epoch": 7, "consume": true})
	aoCallOK(t, ctx, r1, "orchestration.taskUpdate", map[string]any{"taskId": "t-fail", "status": "failed"})

	if err := d1.Stop(ctx); err != nil {
		t.Fatalf("d1.Stop: %v", err)
	}

	d2, r2 := newTestAgentsOrchDaemonAt(t, dataRoot, sockDir)
	t.Cleanup(func() { _ = d2.Stop(context.Background()) })

	// Verify hydrated session metadata and deleted session excluded.
	found := aoCallOK(t, ctx, r2, "agentSession.find", nil)
	sessions := found["sessions"].([]any)
	if len(sessions) != 1 {
		t.Fatalf("expected exactly 1 hydrated session (s-keep), got %+v", found)
	}
	sKeep := sessions[0].(map[string]any)
	if sKeep["id"] != "s-keep" || sKeep["title"] != "Hydrated Title" {
		t.Fatalf("unexpected hydrated session: %+v", sKeep)
	}

	// Verify coordinator replayed persisted epoch and task FSM statuses.
	if got := d2.Orchestrator().LastDispatchedEpoch(); got != 7 {
		t.Fatalf("expected replayed LastDispatchedEpoch=7, got %d", got)
	}
	for id, want := range map[string]orchestration.TaskStatus{
		"t-done":  orchestration.TaskCompleted,
		"t-ready": orchestration.TaskReady,
		"t-fail":  orchestration.TaskFailed,
	} {
		if got, ok := d2.Orchestrator().TaskState(id); !ok || got != want {
			t.Fatalf("task %s: expected replayed state %v, got (%v, %v)", id, want, got, ok)
		}
	}
}

func TestFacadeAgentsOrchQARegressionFixes(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)

	// BUG-1: preflight.detectAgents returns non-nil JSON array [] even with empty PATH.
	t.Run("preflight.detectAgents_empty_array", func(t *testing.T) {
		t.Setenv("PATH", "")
		resp := aoCall(ctx, r, "preflight.detectAgents", nil)
		if resp.OK == nil || !*resp.OK {
			t.Fatalf("preflight.detectAgents failed: %+v", resp.Error)
		}
		if got := strings.TrimSpace(string(resp.Result)); got != "[]" {
			t.Fatalf("expected JSON [], got %s", got)
		}
	})

	// BUG-2: agentSession.restartLaunchSettled accepts {until: "taken"|"settled"} and {} without sessionId.
	t.Run("restartLaunchSettled_without_sessionId", func(t *testing.T) {
		taken := aoCallOK(t, ctx, r, "agentSession.restartLaunchSettled", map[string]any{"until": "taken"})
		if sessions, ok := taken["sessions"].([]any); !ok || len(sessions) != 0 {
			t.Fatalf("expected sessions:[], got %+v", taken)
		}
		settled := aoCallOK(t, ctx, r, "agentSession.restartLaunchSettled", map[string]any{"until": "settled"})
		if _, ok := settled["continuedSessionIds"].([]any); !ok {
			t.Fatalf("expected non-nil continuedSessionIds array, got %+v", settled)
		}
		if _, ok := settled["sessions"].([]any); !ok {
			t.Fatalf("expected non-nil sessions array, got %+v", settled)
		}
		omitted := aoCallOK(t, ctx, r, "agentSession.restartLaunchSettled", map[string]any{})
		if _, ok := omitted["sessions"].([]any); !ok {
			t.Fatalf("expected non-nil sessions array for empty params, got %+v", omitted)
		}
		if code := aoCallErrCode(t, ctx, r, "agentSession.restartLaunchSettled", map[string]any{"until": "bogus"}); code != contracts.ErrInvalidParams.Error() {
			t.Fatalf("expected invalid params for bogus until, got %s", code)
		}
	})

	// BUG-3: agentCliUpdate.check returns upstream shape {updates:[], current:[], channelLags:[]}.
	t.Run("agentCliUpdate.check_shape", func(t *testing.T) {
		t.Setenv("PATH", "")
		res := aoCallOK(t, ctx, r, "agentCliUpdate.check", map[string]any{"agents": []string{"claude", "codex"}})
		if _, hasLegacy := res["agents"]; hasLegacy {
			t.Fatalf("unexpected legacy 'agents' field in %+v", res)
		}
		updates, ok := res["updates"].([]any)
		if !ok || len(updates) != 0 {
			t.Fatalf("expected empty non-nil updates slice, got %+v", res["updates"])
		}
		current, ok := res["current"].([]any)
		if !ok || len(current) != 0 {
			t.Fatalf("expected empty non-nil current slice with empty PATH, got %+v", res["current"])
		}
		lags, ok := res["channelLags"].([]any)
		if !ok || len(lags) != 0 {
			t.Fatalf("expected empty non-nil channelLags slice, got %+v", res["channelLags"])
		}
	})

	// BUG-4: agentSession.delete purges the session from d.vault search index and counts.
	t.Run("agentSession.delete_purges_vault", func(t *testing.T) {
		if d.vault == nil {
			t.Fatal("expected daemon vault to be initialized")
		}
		aoCallOK(t, ctx, r, "agentSession.create", map[string]any{
			"sessionId":  "s-vault-del",
			"agent":      "claude",
			"title":      "Vault Purge Target",
			"worktreeId": "wt-v",
		})
		aoCallOK(t, ctx, r, "agentSession.send", map[string]any{
			"sessionId": "s-vault-del",
			"text":      "uniquevaultpurgekeyword42",
		})
		before, err := d.vault.Search(ctx, chat.VaultSearchRequest{Query: "uniquevaultpurgekeyword42"})
		if err != nil {
			t.Fatalf("vault.Search before delete: %v", err)
		}
		if len(before.Hits) == 0 {
			t.Fatalf("expected vault hit before delete, got %+v", before)
		}

		aoCallOK(t, ctx, r, "agentSession.delete", map[string]any{"sessionId": "s-vault-del"})

		after, err := d.vault.Search(ctx, chat.VaultSearchRequest{Query: "uniquevaultpurgekeyword42"})
		if err != nil {
			t.Fatalf("vault.Search after delete: %v", err)
		}
		if len(after.Hits) != 0 {
			t.Fatalf("expected 0 vault hits after delete, got %+v", after)
		}
		var sessionCount, messageCount int
		if err := d.store.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM chat_vault_sessions WHERE session_id = ?", "s-vault-del").Scan(&sessionCount); err != nil {
			t.Fatalf("count vault sessions: %v", err)
		}
		if err := d.store.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM chat_vault_messages WHERE session_id = ?", "s-vault-del").Scan(&messageCount); err != nil {
			t.Fatalf("count vault messages: %v", err)
		}
		if sessionCount != 0 || messageCount != 0 {
			t.Fatalf("expected vault rows purged, got sessions=%d messages=%d", sessionCount, messageCount)
		}
	})
}

func TestFacadeAgentsOrchMicroPiAndFullCLIDetection(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	// Non-empty PATH omitting ~/.local/bin mirrors systemd daemon environment.
	t.Setenv("PATH", "/usr/bin:/bin")

	localBin := filepath.Join(home, ".local", "bin")
	customBin := filepath.Join(home, "custom")
	upiAgentDir := filepath.Join(home, ".micropi", "agent")
	for _, dir := range []string{localBin, customBin, upiAgentDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writeExe := func(dir, name string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	writeExe(localBin, "claude")
	upiPath := writeExe(localBin, "upi")
	writeExe(localBin, "pi-bolt")
	agyPath := writeExe(localBin, "agy")
	writeExe(localBin, "dsh-tui")
	writeExe(localBin, "kimi-code")
	writeExe(localBin, "qoderclicn")
	customAider := writeExe(customBin, "my-aider")

	storeJSON := `{"models":[{"id":"micropi-fast-model","name":"µPi Fast","provider":"local","contextWindow":128000,"reasoning":true}]}`
	if err := os.WriteFile(filepath.Join(upiAgentDir, "models-store.json"), []byte(storeJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	d, r, ctx := newTestAgentsOrchDaemon(t)
	overridePayload, _ := json.Marshal(map[string]any{
		"agentCmdOverrides": map[string]string{
			"aider": customAider,
		},
	})
	if err := d.store.SetSetting(ctx, settingKeyFlat, string(overridePayload)); err != nil {
		t.Fatalf("seed settings.flat: %v", err)
	}

	// dsh-tui without required `dsh` binary must NOT be detected.
	detectResp := aoCall(ctx, r, "preflight.detectAgents", nil)
	if detectResp.OK == nil || !*detectResp.OK {
		t.Fatalf("preflight.detectAgents failed: %+v", detectResp.Error)
	}
	var ids []string
	if err := json.Unmarshal(detectResp.Result, &ids); err != nil {
		t.Fatalf("unmarshal detectAgents: %v", err)
	}
	idSet := make(map[string]bool, len(ids))
	for _, id := range ids {
		idSet[id] = true
	}
	for _, want := range []string{"claude", "micropi", "pi", "antigravity", "kimi", "qoder-cn", "aider"} {
		if !idSet[want] {
			t.Fatalf("expected %q detected in %v", want, ids)
		}
	}
	if idSet["dsh"] {
		t.Fatalf("expected dsh NOT detected without required 'dsh' binary, got %v", ids)
	}

	// Adding `dsh` makes dsh detected.
	writeExe(localBin, "dsh")
	inst := aoCallOK(t, ctx, r, "preflight.installedAgents", nil)
	allInstalled := inst["allInstalled"].([]any)
	instByID := make(map[string]map[string]any, len(allInstalled))
	for _, raw := range allInstalled {
		m := raw.(map[string]any)
		id := m["id"].(string)
		if _, dup := instByID[id]; dup {
			t.Fatalf("duplicate installed agent ID %q", id)
		}
		instByID[id] = m
	}
	if instByID["micropi"]["kind"] != "structured" || instByID["micropi"]["path"] != upiPath {
		t.Fatalf("unexpected micropi detection: %+v", instByID["micropi"])
	}
	if instByID["pi"]["kind"] != "structured" || instByID["pi"]["binary"] != "pi-bolt" {
		t.Fatalf("expected pi detected via pi-bolt fallback, got %+v", instByID["pi"])
	}
	if instByID["antigravity"]["kind"] != "acp" || instByID["antigravity"]["path"] != agyPath {
		t.Fatalf("expected antigravity detected as acp via agy, got %+v", instByID["antigravity"])
	}
	if instByID["aider"]["path"] != customAider {
		t.Fatalf("expected aider override path %q, got %+v", customAider, instByID["aider"])
	}
	if instByID["dsh"] == nil {
		t.Fatalf("expected dsh detected once required binary exists")
	}

	// preflight.refreshAgents returns detected TuiAgent[] matching upstream.
	refResp := r.HandleRPC(ctx, contracts.RPCRequest{ID: "refresh-agents-micropi", Method: "preflight.refreshAgents"})
	if refResp.OK == nil || !*refResp.OK {
		t.Fatalf("preflight.refreshAgents failed: %+v", refResp.Error)
	}
	var refIDs []string
	if err := json.Unmarshal(refResp.Result, &refIDs); err != nil {
		t.Fatalf("preflight.refreshAgents decode: %v (raw=%s)", err, string(refResp.Result))
	}
	if !slices.Contains(refIDs, "micropi") || !slices.Contains(refIDs, "claude") || !slices.Contains(refIDs, "antigravity") {
		t.Fatalf("expected micropi, claude, antigravity in refreshAgents, got %v", refIDs)
	}

	// agent.show and structuredDrivers include micropi.
	shown := aoCallOK(t, ctx, r, "agent.show", map[string]any{"id": "micropi"})
	if shown["id"] != "micropi" || shown["binary"] != "upi" {
		t.Fatalf("unexpected agent.show(micropi): %+v", shown)
	}
	for _, method := range []string{"preflight.check", "agentSession.createSupport"} {
		res := aoCallOK(t, ctx, r, method, nil)
		drvs := fmt.Sprint(res["structuredDrivers"])
		if !strings.Contains(drvs, "micropi") {
			t.Fatalf("%s missing micropi in structuredDrivers: %s", method, drvs)
		}
	}

	// agentSession.agents matches upstream AgentSessionRegisteredAgent schema.
	agentsRes := aoCallOK(t, ctx, r, "agentSession.agents", nil)
	agentRows := agentsRes["agents"].([]any)
	var upiRow map[string]any
	for _, raw := range agentRows {
		row := raw.(map[string]any)
		if row["agent"] == "micropi" {
			upiRow = row
		}
		if _, ok := row["capabilities"].(map[string]any); !ok {
			t.Fatalf("agent row missing capabilities object: %+v", row)
		}
	}
	if upiRow == nil {
		t.Fatalf("micropi missing from agentSession.agents")
	}
	caps := upiRow["capabilities"].(map[string]any)
	if caps["rewind"] != true || caps["portableRewind"] != true || caps["compact"] != true ||
		caps["contextUsage"] != true || caps["imagePrompts"] != true ||
		caps["fork"] != "portable" || caps["steering"] != "inject" || caps["approvalEnforcement"] != "provider" {
		t.Fatalf("unexpected micropi capabilities: %+v", caps)
	}

	// agentSession.subscribeAvailability emits availability frame via call.Emit.
	var emitted []any
	subResp := r.Dispatch(ctx, rpc.CallContext{
		Scope: rpc.CallerScopeDesktop,
		Emit: func(v any) bool {
			emitted = append(emitted, v)
			return true
		},
	}, contracts.RPCRequest{ID: "sub-avail-1", Method: "agentSession.subscribeAvailability"})
	if subResp.OK == nil || !*subResp.OK {
		t.Fatalf("subscribeAvailability failed: %+v", subResp.Error)
	}
	if len(emitted) != 1 {
		t.Fatalf("expected 1 emitted availability frame, got %d", len(emitted))
	}
	frame := emitted[0].(map[string]any)
	if frame["type"] != "availability" {
		t.Fatalf("expected type=availability, got %+v", frame["type"])
	}
	availByAgent := make(map[string]map[string]any)
	for _, raw := range frame["agents"].([]map[string]any) {
		availByAgent[raw["agent"].(string)] = raw
	}
	for _, want := range []string{"claude", "micropi", "pi", "antigravity"} {
		row := availByAgent[want]
		if row == nil || row["state"] != "available" || row["chatProgram"] != "available" {
			t.Fatalf("expected %q available in availability frame, got %+v", want, row)
		}
	}

	// agentSession.modelCatalog & preflight.agentModels return live µPi models from models-store.json.
	mc := aoCallOK(t, ctx, r, "agentSession.modelCatalog", map[string]any{"agent": "micropi"})
	mcModels := mc["models"].([]any)
	if len(mcModels) != 1 || mcModels[0].(map[string]any)["id"] != "micropi-fast-model" {
		t.Fatalf("unexpected micropi modelCatalog: %+v", mc)
	}
	pm := aoCallOK(t, ctx, r, "preflight.agentModels", map[string]any{"agent": "micropi"})
	pmModels := pm["models"].([]any)
	if len(pmModels) != 1 || pmModels[0].(map[string]any)["id"] != "micropi-fast-model" {
		t.Fatalf("unexpected micropi preflight.agentModels: %+v", pm)
	}

	// agentSession.commands includes µPi/Pi slash commands.
	cmdsRes := aoCallOK(t, ctx, r, "agentSession.commands", map[string]any{"agent": "micropi"})
	cmdNames := make(map[string]bool)
	for _, raw := range cmdsRes["commands"].([]any) {
		cmdNames[raw.(map[string]any)["name"].(string)] = true
	}
	for _, want := range []string{"compact", "model", "thinking", "session", "fork", "rewind", "tree", "reload"} {
		if !cmdNames[want] {
			t.Fatalf("micropi commands missing %q: %+v", want, cmdsRes["commands"])
		}
	}

	// agentSession.signInEnv returns PI_CODING_AGENT_DIR for micropi.
	signIn := aoCallOK(t, ctx, r, "agentSession.signInEnv", map[string]any{"agent": "micropi"})
	if signIn["accountHomeEnvVar"] != "PI_CODING_AGENT_DIR" {
		t.Fatalf("unexpected micropi signInEnv: %+v", signIn)
	}

	// resolveLaunch supports micropi, antigravity, and TUI-only agents with override.
	st := newAgentsOrchState(d)
	upiLaunch, err := st.resolveLaunch("micropi", "s-upi", "p-upi", "wt-1", "micropi-fast-model", nil, 0, 0)
	if err != nil {
		t.Fatalf("resolveLaunch(micropi): %v", err)
	}
	if upiLaunch.Binary != upiPath || !strings.Contains(strings.Join(upiLaunch.Args, " "), "--mode rpc") {
		t.Fatalf("unexpected micropi launch: %+v", upiLaunch)
	}
	agyLaunch, err := st.resolveLaunch("antigravity", "s-agy", "p-agy", "wt-1", "", nil, 0, 0)
	if err != nil {
		t.Fatalf("resolveLaunch(antigravity): %v", err)
	}
	if agyLaunch.Binary != agyPath {
		t.Fatalf("unexpected antigravity launch: %+v", agyLaunch)
	}
	tuiLaunch, err := st.resolveLaunch("aider", "s-aider", "p-aider", "wt-1", "", nil, 0, 0)
	if err != nil {
		t.Fatalf("resolveLaunch(aider): %v", err)
	}
	if tuiLaunch.Kind != "tui" || tuiLaunch.Binary != customAider {
		t.Fatalf("unexpected aider launch: %+v", tuiLaunch)
	}
}

func TestAgentSessionAttachmentUpstreamScreenshotUploadAndRead(t *testing.T) {
	_, r, ctx := newTestAgentsOrchDaemon(t)

	// status.get advertises agent-session.attachments.v1 and agent-session.attachments.phone.v1.
	stRes := aoCallOK(t, ctx, r, "status.get", nil)
	capsRaw, _ := stRes["capabilities"].([]any)
	hasAtt, hasPhoneAtt := false, false
	for _, c := range capsRaw {
		if c == rpc.AgentSessionAttachmentsCapability {
			hasAtt = true
		}
		if c == rpc.AgentSessionPhoneAttachmentsCapability {
			hasPhoneAtt = true
		}
	}
	if !hasAtt || !hasPhoneAtt {
		t.Fatalf("expected attachment capabilities in status.get, got hasAtt=%v hasPhoneAtt=%v", hasAtt, hasPhoneAtt)
	}

	// Create session and upload a PNG screenshot via upstream contentBase64 + byteLength wire format.
	aoCallOK(t, ctx, r, "agentSession.create", map[string]any{"sessionId": "s-shot", "agent": "claude"})
	pngBytes := []byte("\x89PNG\r\n\x1a\nSCREENSHOT_DATA_1234567890")
	start := aoCallOK(t, ctx, r, "agentSessionAttachment.uploadStart", map[string]any{
		"sessionId":  "s-shot",
		"name":       "pasted-image.png",
		"byteLength": len(pngBytes),
	})
	uid := start["uploadId"].(string)
	chunk1 := pngBytes[:12]
	chunk2 := pngBytes[12:]
	aoCallOK(t, ctx, r, "agentSessionAttachment.uploadAppend", map[string]any{
		"uploadId":      uid,
		"offset":        0,
		"contentBase64": base64.StdEncoding.EncodeToString(chunk1),
	})
	aoCallOK(t, ctx, r, "agentSessionAttachment.uploadAppend", map[string]any{
		"uploadId":      uid,
		"offset":        len(chunk1),
		"contentBase64": base64.StdEncoding.EncodeToString(chunk2),
	})
	committed := aoCallOK(t, ctx, r, "agentSessionAttachment.uploadCommit", map[string]any{
		"uploadId": uid,
	})
	savedPath, _ := committed["path"].(string)
	if !strings.Contains(savedPath, filepath.Join("agent-session-attachments", uid, "pasted-image.png")) {
		t.Fatalf("expected canonical agent-session-attachments/<uuid>/pasted-image.png path, got %q", savedPath)
	}
	if int(committed["byteLength"].(float64)) != len(pngBytes) {
		t.Fatalf("expected byteLength=%d, got %+v", len(pngBytes), committed)
	}

	// Upstream preview read by { path } returns { content, isBinary, isImage, mimeType }.
	preview := aoCallOK(t, ctx, r, "agentSessionAttachment.read", map[string]any{
		"path": savedPath,
	})
	if preview["isBinary"] != true || preview["isImage"] != true || preview["mimeType"] != "image/png" {
		t.Fatalf("unexpected image preview response: %+v", preview)
	}
	decoded, err := base64.StdEncoding.DecodeString(preview["content"].(string))
	if err != nil || string(decoded) != string(pngBytes) {
		t.Fatalf("unexpected preview bytes: err=%v got=%q", err, string(decoded))
	}

	// Traversal outside agent-session-attachments must fail closed.
	aoCallErrCode(t, ctx, r, "agentSessionAttachment.read", map[string]any{
		"path": "/etc/passwd",
	})
}
