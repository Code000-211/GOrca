package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

var terminalUIAssignedNamespaces = map[string]bool{
	"terminal":       true,
	"terminalDaemon": true,
	"window":         true,
	"layout":         true,
	"session":        true,
	"sidebarInputs":  true,
	"sidebarSession": true,
	"ui":             true,
	"clipboard":      true,
	"notifications":  true,
	"desktop":        true,
	"settings":       true,
	"diagnostics":    true,
	"stats":          true,
}

func startTestDaemonWithTerminalUI(t *testing.T) (*Daemon, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	sockDir, err := os.MkdirTemp("/tmp", "orca-tui-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-machine-tui"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = d.Stop(stopCtx)
	})
	d.registerTerminalUIDomainFacades(d.Router())
	return d, ctx
}

func callFacadeOK(t *testing.T, ctx context.Context, r *rpc.Router, method string, params any) json.RawMessage {
	t.Helper()
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			t.Fatalf("marshal %s: %v", method, err)
		}
		raw = b
	}
	resp := r.HandleRPC(ctx, contracts.RPCRequest{
		ID:     "tui-" + method,
		Method: method,
		Params: raw,
	})
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("rpc %s failed: %+v", method, resp.Error)
	}
	return resp.Result
}

func callFacadeRaw(ctx context.Context, r *rpc.Router, method string, params any) contracts.RPCResponse {
	var raw json.RawMessage
	if params != nil {
		raw, _ = json.Marshal(params)
	}
	return r.HandleRPC(ctx, contracts.RPCRequest{
		ID:     "tui-raw-" + method,
		Method: method,
		Params: raw,
	})
}

func TestFacadeTerminalUIAll128MethodsRegisteredZeroNotImplemented(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)

	// Fresh router proves registerTerminalUIDomainFacades itself registers 100% of
	// the assigned methods without relying on facades.go fallbacks.
	fresh := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-test", AppVersion: Version})
	d.registerTerminalUIDomainFacades(fresh)

	checked := 0
	for _, method := range contracts.RPCMethods {
		ns, _, ok := strings.Cut(method, ".")
		if !ok || !terminalUIAssignedNamespaces[ns] {
			continue
		}
		checked++

		// Verify registered on fresh router (no method_not_found).
		freshResp := fresh.HandleRPC(ctx, contracts.RPCRequest{
			ID:     "fresh-" + method,
			Method: method,
		})
		if freshResp.Error != nil && freshResp.Error.Code == contracts.ErrMethodNotFound.Error() {
			t.Fatalf("method %q not registered by registerTerminalUIDomainFacades", method)
		}
		if freshResp.Error != nil && freshResp.Error.Code == "not_implemented" {
			t.Fatalf("method %q returned not_implemented on fresh router", method)
		}

		// Verify wired daemon router never falls back to not_implemented or method_not_found.
		resp := d.Router().HandleRPC(ctx, contracts.RPCRequest{
			ID:     "wired-" + method,
			Method: method,
		})
		if resp.Error != nil {
			if resp.Error.Code == contracts.ErrMethodNotFound.Error() {
				t.Fatalf("method %q returned method_not_found on daemon router", method)
			}
			if resp.Error.Code == "not_implemented" {
				t.Fatalf("method %q returned not_implemented on daemon router", method)
			}
		}
	}

	if checked != 128 {
		t.Fatalf("expected 128 assigned methods (excluding status.get), checked %d", checked)
	}
}

func TestFacadeTerminalUITerminalAndDaemonFlows(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	// Enforce terminal daemon limit.
	callFacadeOK(t, ctx, r, "terminalDaemon.setLimit", map[string]any{"limit": 2})
	var lim struct {
		Limit  int `json:"limit"`
		Active int `json:"active"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminalDaemon.limit", nil), &lim)
	if lim.Limit != 2 {
		t.Fatalf("expected limit=2, got %d", lim.Limit)
	}

	// Create terminal + split (hits limit of 2; inMemory=true for deterministic ring assertions).
	var created terminalMeta
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"sessionId":  "term-1",
		"worktreeId": "wt-1",
		"tabId":      "tab-t1",
		"windowId":   "win-1",
		"cols":       100,
		"rows":       30,
		"inMemory":   true,
	}), &created)
	if created.SessionID != "term-1" || created.IncarnationID != 1 {
		t.Fatalf("unexpected created terminal: %+v", created)
	}

	callFacadeOK(t, ctx, r, "terminal.split", map[string]any{
		"sessionId":    "term-1",
		"newSessionId": "term-2",
		"direction":    "vertical",
	})
	overLimit := callFacadeRaw(ctx, r, "terminal.create", map[string]any{"sessionId": "term-3", "inMemory": true})
	if overLimit.OK != nil && *overLimit.OK {
		t.Fatal("expected terminal_limit_reached when creating 3rd terminal with limit=2")
	}
	if overLimit.Error == nil || overLimit.Error.Code != "terminal_limit_reached" {
		t.Fatalf("expected terminal_limit_reached, got %+v", overLimit.Error)
	}
	callFacadeOK(t, ctx, r, "terminalDaemon.setLimit", map[string]any{"limit": 16})

	// Send, read, ackOutput, scrollback, clearBuffer.
	callFacadeOK(t, ctx, r, "terminal.send", map[string]any{"sessionId": "term-1", "data": "hello world\n"})
	var readRes struct {
		Data string `json:"data"`
		Seq  uint64 `json:"seq"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.read", map[string]any{"sessionId": "term-1", "afterSeq": 0}), &readRes)
	if readRes.Data != "hello world\n" {
		t.Fatalf("expected hello world, got %q", readRes.Data)
	}
	callFacadeOK(t, ctx, r, "terminal.ackOutput", map[string]any{"sessionId": "term-1", "seq": readRes.Seq})

	// Non-blocking read when already caught up.
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.read", map[string]any{"sessionId": "term-1", "afterSeq": readRes.Seq}), &readRes)
	if readRes.Data != "" {
		t.Fatalf("expected empty non-blocking catch-up read, got %q", readRes.Data)
	}

	var sb struct {
		Data string `json:"data"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.readTerminalScrollback", map[string]any{"sessionId": "term-1"}), &sb)
	if !strings.Contains(sb.Data, "hello world") {
		t.Fatalf("expected scrollback to contain output, got %q", sb.Data)
	}
	callFacadeOK(t, ctx, r, "terminal.clearBuffer", map[string]any{"sessionId": "term-1"})
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.readTerminalScrollback", map[string]any{"sessionId": "term-1"}), &sb)
	if sb.Data != "" {
		t.Fatalf("expected empty scrollback after clearBuffer, got %q", sb.Data)
	}

	// Metadata, focus, resize, displayMode, autoRestoreFit, viewerColors, viewport.
	callFacadeOK(t, ctx, r, "terminal.rename", map[string]any{"sessionId": "term-1", "title": "Build Shell"})
	callFacadeOK(t, ctx, r, "terminal.setPaneTitle", map[string]any{"sessionId": "term-1", "title": "Main Pane"})
	callFacadeOK(t, ctx, r, "terminal.setDisplayMode", map[string]any{"sessionId": "term-1", "mode": "maximized"})
	callFacadeOK(t, ctx, r, "terminal.getDisplayMode", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.setAutoRestoreFit", map[string]any{"sessionId": "term-1", "enabled": false})
	callFacadeOK(t, ctx, r, "terminal.getAutoRestoreFit", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.focus", map[string]any{"sessionId": "term-1", "clientId": "c1", "role": "interactive"})
	callFacadeOK(t, ctx, r, "terminal.resizeForClient", map[string]any{"sessionId": "term-1", "clientId": "c1", "cols": 132, "rows": 43})
	callFacadeOK(t, ctx, r, "terminal.restoreFit", map[string]any{"sessionId": "term-1", "clientId": "c1", "cols": 80, "rows": 24})
	callFacadeOK(t, ctx, r, "terminal.setViewerColors", map[string]any{"sessionId": "term-1", "colors": map[string]string{"bg": "#000"}})
	callFacadeOK(t, ctx, r, "terminal.updateViewport", map[string]any{"sessionId": "term-1", "top": 12, "height": 24})
	callFacadeOK(t, ctx, r, "terminal.openInputSession", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.resetInputModes", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.reveal", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.show", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.list", nil)
	callFacadeOK(t, ctx, r, "terminal.resolveActive", nil)
	callFacadeOK(t, ctx, r, "terminal.resolvePane", map[string]any{"paneId": created.PaneID})
	callFacadeOK(t, ctx, r, "terminal.resolveIdentity", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.inspectProcess", map[string]any{"sessionId": "term-1"})

	// Sleep & recoverPane.
	callFacadeOK(t, ctx, r, "terminal.sleep", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.recoverPane", map[string]any{"sessionId": "term-1"})

	// Observer cannot claim focus / resize.
	obsResp := callFacadeRaw(ctx, r, "terminal.focus", map[string]any{"sessionId": "term-1", "clientId": "obs", "role": "observer"})
	if obsResp.OK != nil && *obsResp.OK {
		t.Fatal("expected observer focus claim to be rejected")
	}

	// Agent session helpers.
	callFacadeOK(t, ctx, r, "terminal.createAgentSession", map[string]any{"sessionId": "ag-1", "agentId": "claude", "inMemory": true})
	callFacadeOK(t, ctx, r, "terminal.ensureAgentSession", map[string]any{"sessionId": "ag-1", "agentId": "claude", "inMemory": true})
	callFacadeOK(t, ctx, r, "terminal.agentId", map[string]any{"sessionId": "ag-1"})
	callFacadeOK(t, ctx, r, "terminal.isRunningAgent", map[string]any{"sessionId": "ag-1"})
	callFacadeOK(t, ctx, r, "terminal.agentStatus", nil)
	callFacadeOK(t, ctx, r, "terminal.inferCodexQuestionSkip", map[string]any{"sessionId": "ag-1", "text": "please skip question"})

	// Kitty file read (safe + traversal denied).
	kittyDir := filepath.Join(d.cfg.DataRoot, "kitty")
	if err := os.MkdirAll(kittyDir, 0o700); err != nil {
		t.Fatalf("mkdir kitty: %v", err)
	}
	if err := os.WriteFile(filepath.Join(kittyDir, "img.bin"), []byte("kitty"), 0o600); err != nil {
		t.Fatalf("write kitty: %v", err)
	}
	callFacadeOK(t, ctx, r, "terminal.readKittyFile", map[string]any{"name": "img.bin"})
	if bad := callFacadeRaw(ctx, r, "terminal.readKittyFile", map[string]any{"name": "../orca.db"}); bad.OK != nil && *bad.OK {
		t.Fatal("expected path traversal rejection for terminal.readKittyFile")
	}

	// Subscriptions, views, multiplex, adoptOrphans, wait.
	var sub subscriptionRecord
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.subscribe", map[string]any{"sessionId": "term-1"}), &sub)
	callFacadeOK(t, ctx, r, "terminal.unsubscribe", map[string]any{"subscriptionId": sub.ID})
	callFacadeOK(t, ctx, r, "terminal.subscribeClaudeAgentViews", map[string]any{"sessionId": "ag-1"})
	callFacadeOK(t, ctx, r, "terminal.viewClaudeAgent", map[string]any{"sessionId": "ag-1", "view": map[string]any{"panel": "diff"}})
	callFacadeOK(t, ctx, r, "terminal.multiplex", map[string]any{"sessionIds": []string{"term-1", "term-2"}})
	callFacadeOK(t, ctx, r, "terminal.adoptOrphans", map[string]any{"windowId": "win-1"})
	callFacadeOK(t, ctx, r, "terminal.wait", map[string]any{"sessionId": "term-1", "timeoutMs": 0})

	// stopExact requires non-zero matching incarnationId.
	if bad := callFacadeRaw(ctx, r, "terminal.stopExact", map[string]any{"sessionId": "term-1", "incarnationId": 0}); bad.OK != nil && *bad.OK {
		t.Fatal("expected stopExact with incarnationId=0 to fail")
	}
	if bad := callFacadeRaw(ctx, r, "terminal.stopExact", map[string]any{"sessionId": "term-1", "incarnationId": 99}); bad.OK != nil && *bad.OK {
		t.Fatal("expected stopExact with stale incarnationId to fail")
	}
	callFacadeOK(t, ctx, r, "terminal.stopExact", map[string]any{"sessionId": "term-2", "incarnationId": 1})
	callFacadeOK(t, ctx, r, "terminal.stop", map[string]any{"sessionId": "ag-1"})
	callFacadeOK(t, ctx, r, "terminal.close", map[string]any{"sessionId": "term-1"})
	callFacadeOK(t, ctx, r, "terminal.closeTab", map[string]any{"tabId": "tab-t1"})
	callFacadeOK(t, ctx, r, "terminal.closeAll", nil)
	callFacadeOK(t, ctx, r, "terminalDaemon.severedStatus", nil)
	callFacadeOK(t, ctx, r, "terminalDaemon.restartSevered", nil)
}

func TestFacadeTerminalUIWindowLayoutTabsSidebarSettingsClipboardAndEvents(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	evCh, unsub := d.Events().Subscribe(128)
	defer unsub()

	// Window ownership & moveTabs.
	callFacadeOK(t, ctx, r, "window.claim", map[string]any{"ptyId": "p-1", "windowId": "win-a"})
	if dup := callFacadeRaw(ctx, r, "window.claim", map[string]any{"ptyId": "p-1", "windowId": "win-b"}); dup.OK != nil && *dup.OK {
		t.Fatal("expected double window.claim to fail with already_owned")
	}
	callFacadeOK(t, ctx, r, "window.focus", map[string]any{"windowId": "win-a"})
	callFacadeOK(t, ctx, r, "window.moveTabs", map[string]any{"ptyId": "p-1", "fromWindow": "win-a", "toWindow": "win-b"})
	callFacadeOK(t, ctx, r, "window.list", nil)
	callFacadeOK(t, ctx, r, "window.destinations", map[string]any{"sourceWindowId": "win-a"})
	callFacadeOK(t, ctx, r, "window.release", map[string]any{"ptyId": "p-1", "windowId": "win-b"})

	// Layout.
	callFacadeOK(t, ctx, r, "layout.apply", map[string]any{"scope": "main", "windowId": "win-a", "layout": map[string]any{"split": "row"}})
	callFacadeOK(t, ctx, r, "layout.getRemoteSnapshots", nil)
	callFacadeOK(t, ctx, r, "layout.reportView", map[string]any{"windowId": "win-a", "view": map[string]any{"zoom": 1.1}})
	callFacadeOK(t, ctx, r, "layout.reopenHeldPanes", map[string]any{"windowId": "win-a"})
	callFacadeOK(t, ctx, r, "layout.startWslHeldPanes", map[string]any{"windowId": "win-a"})
	var lsub subscriptionRecord
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "layout.subscribe", map[string]any{"scope": "main"}), &lsub)
	callFacadeOK(t, ctx, r, "layout.unsubscribe", map[string]any{"subscriptionId": lsub.ID})

	// Session tabs.
	var tabRes struct {
		Tab      tabRecord    `json:"tab"`
		Terminal terminalMeta `json:"terminal"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{"worktreeId": "wt-a", "title": "Shell 1"}), &tabRes)
	var fileRes struct {
		Tab tabRecord `json:"tab"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.openFile", map[string]any{"worktreeId": "wt-a", "filePath": "/tmp/a.go"}), &fileRes)
	callFacadeOK(t, ctx, r, "session.tabs.list", map[string]any{"worktreeId": "wt-a"})
	callFacadeOK(t, ctx, r, "session.tabs.listAll", nil)
	callFacadeOK(t, ctx, r, "session.tabs.activate", map[string]any{"tabId": tabRes.Tab.ID})
	callFacadeOK(t, ctx, r, "session.tabs.setTabProps", map[string]any{"tabId": tabRes.Tab.ID, "pinned": true})
	callFacadeOK(t, ctx, r, "session.tabs.updatePaneLayout", map[string]any{"tabId": tabRes.Tab.ID, "paneLayout": map[string]any{"ratio": 0.5}})
	callFacadeOK(t, ctx, r, "session.tabs.move", map[string]any{"tabId": fileRes.Tab.ID, "toIndex": 0})
	callFacadeOK(t, ctx, r, "session.tabs.movePaneToNewTab", map[string]any{"sourceTabId": tabRes.Tab.ID, "paneId": tabRes.Terminal.PaneID})
	callFacadeOK(t, ctx, r, "session.tabs.close", map[string]any{"tabId": fileRes.Tab.ID})
	callFacadeOK(t, ctx, r, "session.tabs.reopenClosed", map[string]any{"worktreeId": "wt-a"})
	callFacadeOK(t, ctx, r, "session.tabs.closeLifecycle", map[string]any{"tabId": fileRes.Tab.ID, "phase": "commit"})
	callFacadeOK(t, ctx, r, "session.tabs.terminalShellChoices", nil)
	var ts1, ts2 subscriptionRecord
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.subscribe", map[string]any{"worktreeId": "wt-a"}), &ts1)
	callFacadeOK(t, ctx, r, "session.tabs.unsubscribe", map[string]any{"subscriptionId": ts1.ID})
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.subscribeAll", nil), &ts2)
	callFacadeOK(t, ctx, r, "session.tabs.unsubscribeAll", map[string]any{"subscriptionId": ts2.ID})

	// Sidebar.
	callFacadeOK(t, ctx, r, "sidebarSession.begin", map[string]any{"sessionId": "sb-1", "windowId": "win-a"})
	callFacadeOK(t, ctx, r, "sidebarInputs.reportView", map[string]any{"sessionId": "sb-1", "view": map[string]any{"width": 280}})
	callFacadeOK(t, ctx, r, "sidebarInputs.read", nil)
	callFacadeOK(t, ctx, r, "sidebarInputs.activityFacts", nil)
	callFacadeOK(t, ctx, r, "sidebarInputs.desktopFacts", nil)
	callFacadeOK(t, ctx, r, "sidebarInputs.pairedServerRows", nil)
	callFacadeOK(t, ctx, r, "sidebarInputs.repoIcons", nil)
	callFacadeOK(t, ctx, r, "sidebarInputs.reviewFacts", nil)
	callFacadeOK(t, ctx, r, "sidebarInputs.temporal", nil)
	callFacadeOK(t, ctx, r, "sidebarInputs.workspaceCreations", nil)
	callFacadeOK(t, ctx, r, "sidebarInputs.workspaceRows", nil)

	// UI & settings persisted to SQLite.
	callFacadeOK(t, ctx, r, "ui.set", map[string]any{"key": "theme", "value": map[string]string{"mode": "dark"}})
	callFacadeOK(t, ctx, r, "ui.get", map[string]any{"key": "theme"})
	callFacadeOK(t, ctx, r, "ui.setCollapsed", map[string]any{"id": "sidebar", "collapsed": true})
	callFacadeOK(t, ctx, r, "ui.setJiraQuickFilters", map[string]any{"filters": []string{"mine"}})
	callFacadeOK(t, ctx, r, "ui.getJiraQuickFilters", nil)
	callFacadeOK(t, ctx, r, "ui.mutateJiraSavedFilters", map[string]any{"op": "add", "id": "f1", "filter": map[string]string{"name": "Open"}})
	callFacadeOK(t, ctx, r, "ui.getJiraSavedFilters", nil)
	callFacadeOK(t, ctx, r, "ui.mutateOrcaHookTrust", map[string]any{"hookId": "h1", "trusted": true})
	callFacadeOK(t, ctx, r, "ui.recordFeatureInteraction", map[string]any{"feature": "split-pane"})
	callFacadeOK(t, ctx, r, "ui.setWorkspaceNotificationMuted", map[string]any{"worktreeId": "wt-a", "muted": true})

	callFacadeOK(t, ctx, r, "settings.update", map[string]any{"key": "editor.fontSize", "value": 14})
	callFacadeOK(t, ctx, r, "settings.get", map[string]any{"key": "editor.fontSize"})
	callFacadeOK(t, ctx, r, "settings.mutateAgentLaunch", map[string]any{"defaultAgent": "claude"})
	callFacadeOK(t, ctx, r, "settings.getAgentLaunch", nil)
	callFacadeOK(t, ctx, r, "settings.updateTerminalQuickCommands", map[string]any{"commands": []map[string]string{{"label": "test", "cmd": "go test ./..."}}})
	callFacadeOK(t, ctx, r, "settings.getTerminalQuickCommands", nil)
	callFacadeOK(t, ctx, r, "settings.mutateNativeChatSessionOptions", map[string]any{"streaming": true})
	callFacadeOK(t, ctx, r, "settings.updatePRBotAuthorOverride", map[string]any{"override": "orca-bot"})

	// Clipboard chunked upload & direct save.
	imgBytes := []byte("fake-png-bytes")
	b64 := base64.StdEncoding.EncodeToString(imgBytes)
	var saved struct {
		Path  string `json:"path"`
		Bytes int    `json:"bytes"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "clipboard.saveImageAsTempFile", map[string]any{"base64": b64, "ext": "png"}), &saved)
	if saved.Bytes != len(imgBytes) {
		t.Fatalf("expected %d bytes saved, got %d", len(imgBytes), saved.Bytes)
	}
	if _, err := os.Stat(saved.Path); err != nil {
		t.Fatalf("expected clipboard file to exist at %s: %v", saved.Path, err)
	}
	var upStart struct {
		UploadID string `json:"uploadId"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "clipboard.startImageUpload", map[string]any{"filename": "shot.png"}), &upStart)
	callFacadeOK(t, ctx, r, "clipboard.appendImageUploadChunk", map[string]any{"uploadId": upStart.UploadID, "chunk": base64.StdEncoding.EncodeToString([]byte("abc"))})
	callFacadeOK(t, ctx, r, "clipboard.appendImageUploadChunk", map[string]any{"uploadId": upStart.UploadID, "chunk": base64.StdEncoding.EncodeToString([]byte("def"))})
	var committed struct {
		Path  string `json:"path"`
		Bytes int    `json:"bytes"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "clipboard.commitImageUpload", map[string]any{"uploadId": upStart.UploadID}), &committed)
	if committed.Bytes != 6 {
		t.Fatalf("expected 6 committed bytes, got %d", committed.Bytes)
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "clipboard.startImageUpload", map[string]any{"filename": "drop.png"}), &upStart)
	callFacadeOK(t, ctx, r, "clipboard.abortImageUpload", map[string]any{"uploadId": upStart.UploadID})

	// Notifications, desktop, diagnostics, stats.
	var nsub subscriptionRecord
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "notifications.subscribe", map[string]any{"scope": "global"}), &nsub)
	callFacadeOK(t, ctx, r, "notifications.registerPush", map[string]any{"token": "tok-1", "platform": "ios"})
	callFacadeOK(t, ctx, r, "notifications.pushCoverage", nil)
	callFacadeOK(t, ctx, r, "notifications.reportDesktopPresence", map[string]any{"windowId": "win-a", "active": true, "focused": true})
	callFacadeOK(t, ctx, r, "notifications.testPush", map[string]any{"title": "Ping", "body": "Hello"})
	var missed struct {
		Notifications []notificationEntry `json:"notifications"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "notifications.getMissedSince", map[string]any{"sinceSeq": 0}), &missed)
	if len(missed.Notifications) != 1 || missed.Notifications[0].Title != "Ping" {
		t.Fatalf("expected 1 missed notification 'Ping', got %+v", missed.Notifications)
	}
	callFacadeOK(t, ctx, r, "notifications.unregisterPush", map[string]any{"token": "tok-1"})
	callFacadeOK(t, ctx, r, "notifications.unsubscribe", map[string]any{"subscriptionId": nsub.ID})

	callFacadeOK(t, ctx, r, "desktop.openMobilePairing", map[string]any{"source": "menu"})
	callFacadeOK(t, ctx, r, "desktop.openWindowInBackground", map[string]any{"windowId": "win-bg"})
	callFacadeOK(t, ctx, r, "diagnostics.memory", nil)
	callFacadeOK(t, ctx, r, "stats.summary", nil)

	// Confirm EventBus received live notifications from our facades.
	sawPush := false
	sawDesktop := false
	for len(evCh) > 0 {
		ev := <-evCh
		if ev.Topic == "notifications.push" {
			sawPush = true
		}
		if ev.Topic == "desktop.openMobilePairing" {
			sawDesktop = true
		}
	}
	if !sawPush || !sawDesktop {
		t.Fatalf("expected EventBus notifications (sawPush=%v sawDesktop=%v)", sawPush, sawDesktop)
	}
}

func TestFacadeTerminalUIConcurrencyRace(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_ = callFacadeRaw(ctx, r, "terminal.list", nil)
				_ = callFacadeRaw(ctx, r, "window.list", nil)
				_ = callFacadeRaw(ctx, r, "diagnostics.memory", nil)
				_ = callFacadeRaw(ctx, r, "notifications.testPush", map[string]any{"title": "race"})
				_ = callFacadeRaw(ctx, r, "ui.recordFeatureInteraction", map[string]any{"feature": "concurrent"})
			}
		}(i)
	}
	wg.Wait()
}

func TestFacadeTerminalUIRealOSPTYAndClearBuffer(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	customCwd := t.TempDir()
	var created terminalMeta
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"id":       "real-pty-1",
		"cwd":      customCwd,
		"shell":    "/bin/sh",
		"command":  "/bin/sh",
		"args":     []string{"-i"},
		"env":      map[string]string{"ORCA_REAL_TEST": "yes_42"},
		"worktree": "wt-real",
		"leafId":   "leaf-real-1",
		"keepOpen": true,
		"cols":     100,
		"rows":     30,
	}), &created)
	if created.SessionID != "real-pty-1" || created.WorktreeID != "wt-real" || created.LeafID != "leaf-real-1" || !created.KeepOpen {
		t.Fatalf("unexpected real PTY metadata: %+v", created)
	}

	// Send command using CLI aliases {id, text}.
	callFacadeOK(t, ctx, r, "terminal.send", map[string]any{
		"id":   "real-pty-1",
		"text": "pwd; echo REAL_TERMINAL_OK:$ORCA_REAL_TEST\n",
	})

	// Read real shell stdout back.
	var combined strings.Builder
	var lastSeq uint64
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var readRes struct {
			Data string `json:"data"`
			Seq  uint64 `json:"seq"`
		}
		raw := callFacadeOK(t, ctx, r, "terminal.read", map[string]any{
			"id":        "real-pty-1",
			"afterSeq":  lastSeq,
			"wait":      true,
			"timeoutMs": 500,
		})
		_ = json.Unmarshal(raw, &readRes)
		if readRes.Data != "" {
			combined.WriteString(readRes.Data)
		}
		if readRes.Seq > lastSeq {
			lastSeq = readRes.Seq
		}
		if strings.Contains(combined.String(), "REAL_TERMINAL_OK:yes_42") && strings.Contains(combined.String(), customCwd) {
			break
		}
	}
	out := combined.String()
	if !strings.Contains(out, "REAL_TERMINAL_OK:yes_42") {
		t.Fatalf("expected real PTY stdout to contain REAL_TERMINAL_OK:yes_42, got %q", out)
	}
	if !strings.Contains(out, customCwd) {
		t.Fatalf("expected real PTY cwd %q in output, got %q", customCwd, out)
	}

	// Clear underlying ring buffer and verify catch-up read is empty and clearSeq advances.
	var clearRes struct {
		OK       bool   `json:"ok"`
		ClearSeq uint64 `json:"clearSeq"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.clearBuffer", map[string]any{"id": "real-pty-1"}), &clearRes)
	if !clearRes.OK || clearRes.ClearSeq < lastSeq {
		t.Fatalf("unexpected clearBuffer result: %+v (lastSeq=%d)", clearRes, lastSeq)
	}
	sess, ok := d.PTY().Session("real-pty-1")
	if !ok {
		t.Fatal("expected pty session to exist before stop")
	}
	if snap := sess.Snapshot(); snap.ClientCursor != snap.HeadSeq {
		t.Fatalf("expected ring buffer ClientCursor==HeadSeq after clearBuffer, got %d vs %d", snap.ClientCursor, snap.HeadSeq)
	}

	// CLI aliases on focus, resizeForClient, agentStatus, and stop.
	callFacadeOK(t, ctx, r, "terminal.focus", map[string]any{"id": "real-pty-1", "clientId": "cli-1"})
	callFacadeOK(t, ctx, r, "terminal.resizeForClient", map[string]any{"id": "real-pty-1", "clientId": "cli-1", "cols": 120, "rows": 36})
	callFacadeOK(t, ctx, r, "terminal.agentStatus", map[string]any{"id": "real-pty-1"})
	callFacadeOK(t, ctx, r, "terminal.stop", map[string]any{"id": "real-pty-1"})

	// Verify OS process actually terminates.
	waitDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitDeadline) {
		var waitRes struct {
			Exited bool `json:"exited"`
		}
		_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.wait", map[string]any{"sessionId": "real-pty-1", "timeoutMs": 200}), &waitRes)
		if waitRes.Exited {
			return
		}
	}
	t.Fatal("expected real OS PTY process to exit after terminal.stop")
}

func TestFacadeTerminalUISettingsDualMode(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	// Upstream flat partial update.
	var upFlat struct {
		OK       bool           `json:"ok"`
		Settings map[string]any `json:"settings"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.update", map[string]any{
		"machineName":             "my-box",
		"agentStatusHooksEnabled": false,
		"botsEnabled":             true,
	}), &upFlat)
	if !upFlat.OK || upFlat.Settings["machineName"] != "my-box" || upFlat.Settings["botsEnabled"] != true {
		t.Fatalf("unexpected flat settings.update response: %+v", upFlat)
	}

	// Legacy KV update mirrors into flat settings and preserves single-key get.
	callFacadeOK(t, ctx, r, "settings.update", map[string]any{"key": "editor.tabSize", "value": 4})
	var kvRec struct {
		Key       string `json:"key"`
		ValueJSON string `json:"valueJson"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.get", map[string]any{"key": "editor.tabSize"}), &kvRec)
	if kvRec.Key != "editor.tabSize" || kvRec.ValueJSON != "4" {
		t.Fatalf("unexpected legacy settings.get response: %+v", kvRec)
	}

	// Empty settings.get returns BOTH merged flat object AND KV records.
	var allRes struct {
		Settings map[string]any   `json:"settings"`
		Records  []map[string]any `json:"records"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.get", map[string]any{}), &allRes)
	if allRes.Settings["machineName"] != "my-box" {
		t.Fatalf("expected machineName=my-box in merged settings, got %+v", allRes.Settings)
	}
	if allRes.Settings["agentStatusHooksEnabled"] != false {
		t.Fatalf("expected agentStatusHooksEnabled=false, got %+v", allRes.Settings)
	}
	if allRes.Settings["defaultTuiAgent"] != "claude" {
		t.Fatalf("expected default defaultTuiAgent=claude, got %+v", allRes.Settings)
	}
	if got, _ := allRes.Settings["editor.tabSize"].(float64); got != 4 {
		t.Fatalf("expected mirrored editor.tabSize=4, got %+v", allRes.Settings["editor.tabSize"])
	}
	if len(allRes.Records) == 0 {
		t.Fatal("expected non-empty records slice in settings.get")
	}

	// Dual keys on getAgentLaunch / mutateAgentLaunch / QuickCommands.
	var agRes map[string]any
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.mutateAgentLaunch", map[string]any{"defaultAgent": "codex"}), &agRes)
	if agRes["agentLaunch"] == nil || agRes["settings"] == nil {
		t.Fatalf("expected both agentLaunch and settings keys, got %+v", agRes)
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.getAgentLaunch", nil), &agRes)
	if agRes["agentLaunch"] == nil || agRes["settings"] == nil {
		t.Fatalf("expected both agentLaunch and settings keys, got %+v", agRes)
	}
	var qcRes map[string]any
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.updateTerminalQuickCommands", map[string]any{
		"terminalQuickCommands": []map[string]string{{"label": "build", "cmd": "go build ./..."}},
	}), &qcRes)
	if qcRes["commands"] == nil || qcRes["terminalQuickCommands"] == nil {
		t.Fatalf("expected both commands and terminalQuickCommands keys, got %+v", qcRes)
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.getTerminalQuickCommands", nil), &qcRes)
	if qcRes["commands"] == nil || qcRes["terminalQuickCommands"] == nil {
		t.Fatalf("expected both commands and terminalQuickCommands keys, got %+v", qcRes)
	}
}

func TestFacadeTerminalUIRestartHydrationAndMoveRollback(t *testing.T) {
	dataRoot := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "orca-tui-hydr-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	startAtRoot := func() (*Daemon, context.Context, context.CancelFunc) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		cfg := DefaultConfig(dataRoot)
		cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
		cfg.DisableWS = true
		cfg.DisableRelay = true
		cfg.UseMemoryKeyring = true
		cfg.CheckLockOrder = true
		cfg.MachineID = "test-machine-hydr"
		d, err := New(cfg)
		if err != nil {
			cancel()
			t.Fatalf("New: %v", err)
		}
		if err := d.Start(ctx); err != nil {
			cancel()
			t.Fatalf("Start: %v", err)
		}
		return d, ctx, cancel
	}

	// --- First daemon lifetime: persist layout, tab, window, terminal meta, test moveTabs rollback ---
	d1, ctx1, cancel1 := startAtRoot()
	r1 := d1.Router()

	callFacadeOK(t, ctx1, r1, "window.claim", map[string]any{"ptyId": "mv-1", "windowId": "win-1"})
	callFacadeOK(t, ctx1, r1, "window.claim", map[string]any{"ptyId": "mv-2", "windowId": "win-2"})
	badMove := callFacadeRaw(ctx1, r1, "window.moveTabs", map[string]any{
		"ptyIds":     []string{"mv-1", "mv-2"},
		"fromWindow": "win-1",
		"toWindow":   "win-3",
	})
	if badMove.OK != nil && *badMove.OK {
		t.Fatal("expected partial window.moveTabs to fail atomically")
	}
	if owner, ok := d1.Ownership().OwnerOf("mv-1"); !ok || owner != "win-1" {
		t.Fatalf("expected mv-1 rolled back to win-1, got owner=%q ok=%v", owner, ok)
	}
	if owner, ok := d1.Ownership().OwnerOf("mv-2"); !ok || owner != "win-2" {
		t.Fatalf("expected mv-2 unchanged on win-2, got owner=%q ok=%v", owner, ok)
	}

	callFacadeOK(t, ctx1, r1, "window.focus", map[string]any{"windowId": "win-1"})
	callFacadeOK(t, ctx1, r1, "layout.apply", map[string]any{
		"scope":    "main",
		"windowId": "win-1",
		"layout":   map[string]any{"split": "col", "ratio": 0.4},
	})
	var tabRes struct {
		Tab      tabRecord    `json:"tab"`
		Terminal terminalMeta `json:"terminal"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx1, r1, "session.tabs.createTerminal", map[string]any{
		"tabId":      "tab-persist-1",
		"sessionId":  "term-persist-1",
		"worktreeId": "wt-p",
		"windowId":   "win-1",
		"title":      "Persisted Shell",
		"inMemory":   true,
	}), &tabRes)
	callFacadeOK(t, ctx1, r1, "terminal.rename", map[string]any{"sessionId": "term-persist-1", "title": "Renamed Persisted"})

	stopCtx1, stopCancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	_ = d1.Stop(stopCtx1)
	stopCancel1()
	cancel1()

	// --- Second daemon lifetime: verify hydration from SQLite ---
	d2, ctx2, cancel2 := startAtRoot()
	defer func() {
		stopCtx2, stopCancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel2()
		_ = d2.Stop(stopCtx2)
		cancel2()
	}()
	r2 := d2.Router()

	var layoutsRes struct {
		Snapshots []layoutSnapshot `json:"snapshots"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx2, r2, "layout.getRemoteSnapshots", nil), &layoutsRes)
	if len(layoutsRes.Snapshots) != 1 || layoutsRes.Snapshots[0].Scope != "main" {
		t.Fatalf("expected hydrated layout snapshot 'main', got %+v", layoutsRes.Snapshots)
	}

	var tabsRes struct {
		Tabs []tabRecord `json:"tabs"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx2, r2, "session.tabs.listAll", nil), &tabsRes)
	if len(tabsRes.Tabs) != 1 || tabsRes.Tabs[0].ID != "tab-persist-1" || tabsRes.Tabs[0].Title != "Persisted Shell" {
		t.Fatalf("expected hydrated tab-persist-1, got %+v", tabsRes.Tabs)
	}

	var winsRes struct {
		Windows         []windowRecord `json:"windows"`
		FocusedWindowID string         `json:"focusedWindowId"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx2, r2, "window.list", nil), &winsRes)
	if winsRes.FocusedWindowID != "win-1" || len(winsRes.Windows) < 2 {
		t.Fatalf("expected hydrated windows with focused win-1, got %+v", winsRes)
	}

	var termsRes struct {
		Terminals []terminalMeta `json:"terminals"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx2, r2, "terminal.list", nil), &termsRes)
	foundTerm := false
	for _, m := range termsRes.Terminals {
		if m.SessionID == "term-persist-1" {
			foundTerm = true
			if m.Title != "Renamed Persisted" || !m.Severed {
				t.Fatalf("expected hydrated terminal title='Renamed Persisted' and severed=true, got %+v", m)
			}
		}
	}
	if !foundTerm {
		t.Fatalf("expected hydrated terminal term-persist-1 in terminal.list, got %+v", termsRes.Terminals)
	}
}
