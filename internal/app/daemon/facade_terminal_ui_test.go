package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/pty"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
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

	// Clipboard chunked upload & direct save (matching upstream string path return).
	imgBytes := []byte("\x89PNG\r\n\x1a\nfake-png-bytes")
	b64 := base64.StdEncoding.EncodeToString(imgBytes)
	var savedPath string
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "clipboard.saveImageAsTempFile", map[string]any{"contentBase64": b64}), &savedPath); err != nil {
		t.Fatalf("expected string path from clipboard.saveImageAsTempFile: %v", err)
	}
	gotBytes, err := os.ReadFile(savedPath)
	if err != nil || string(gotBytes) != string(imgBytes) {
		t.Fatalf("expected clipboard file at %s with %d bytes, got err=%v len=%d", savedPath, len(imgBytes), err, len(gotBytes))
	}
	var upStart struct {
		UploadID string `json:"uploadId"`
	}
	fullB64 := base64.StdEncoding.EncodeToString([]byte("abcdef123456"))
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "clipboard.startImageUpload", map[string]any{
		"expectedBase64Length": len(fullB64),
		"fileName":             "shot.png",
	}), &upStart)
	callFacadeOK(t, ctx, r, "clipboard.appendImageUploadChunk", map[string]any{
		"uploadId":      upStart.UploadID,
		"offset":        0,
		"contentBase64": fullB64[:5],
	})
	callFacadeOK(t, ctx, r, "clipboard.appendImageUploadChunk", map[string]any{
		"uploadId":      upStart.UploadID,
		"offset":        5,
		"contentBase64": fullB64[5:],
	})
	var committedPath string
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "clipboard.commitImageUpload", map[string]any{"uploadId": upStart.UploadID}), &committedPath); err != nil {
		t.Fatalf("expected string path from clipboard.commitImageUpload: %v", err)
	}
	committedBytes, err := os.ReadFile(committedPath)
	if err != nil || string(committedBytes) != "abcdef123456" {
		t.Fatalf("expected committed clipboard bytes 'abcdef123456' at %s, got err=%v data=%q", committedPath, err, string(committedBytes))
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "clipboard.startImageUpload", map[string]any{"fileName": "drop.png"}), &upStart)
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

func TestFacadeTerminalUIBugFixesMultiplexAndContracts(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	// --- BUG-1a: terminal.create return shape aligns with RuntimeTerminalCreate ---
	var created struct {
		SessionID     string  `json:"sessionId"`
		Handle        string  `json:"handle"`
		PtyID         string  `json:"ptyId"`
		IncarnationID uint64  `json:"incarnationId"`
		WorktreeID    string  `json:"worktreeId"`
		Title         *string `json:"title"`
		PaneID        string  `json:"paneId"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"sessionId":  "bug1-a",
		"worktreeId": "wt-bug1",
		"cols":       80,
		"rows":       24,
		"inMemory":   true,
	}), &created)
	if created.Handle != "bug1-a" || created.PtyID != "bug1-a" || created.SessionID != "bug1-a" ||
		created.WorktreeID != "wt-bug1" || created.IncarnationID == 0 || created.Title != nil {
		t.Fatalf("unexpected terminal.create shape: %+v", created)
	}

	var createdTitled struct {
		Title *string `json:"title"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"sessionId": "bug1-titled",
		"title":     "Dev Shell",
		"inMemory":  true,
	}), &createdTitled)
	if createdTitled.Title == nil || *createdTitled.Title != "Dev Shell" {
		t.Fatalf("expected non-null title 'Dev Shell', got %+v", createdTitled.Title)
	}

	// --- BUG-1b: terminal.resizeForClient claims interactive owner cleanly, still rejects observers ---
	callFacadeOK(t, ctx, r, "terminal.focus", map[string]any{"sessionId": "bug1-a", "clientId": "owner-1", "role": "interactive"})
	callFacadeOK(t, ctx, r, "terminal.resizeForClient", map[string]any{"terminal": "bug1-a", "clientId": "owner-2", "cols": 100, "rows": 30})
	callFacadeOK(t, ctx, r, "terminal.resizeForClient", map[string]any{"terminal": "bug1-a", "clientId": "owner-2", "mode": "restore"})
	if bad := callFacadeRaw(ctx, r, "terminal.focus", map[string]any{"sessionId": "bug1-a", "clientId": "obs-1", "role": "observer"}); bad.OK != nil && *bad.OK {
		t.Fatal("expected observer focus rejection")
	}
	if bad := callFacadeRaw(ctx, r, "terminal.resizeForClient", map[string]any{"terminal": "bug1-a", "clientId": "obs-1", "cols": 90, "rows": 25}); bad.OK != nil && *bad.OK {
		t.Fatal("expected observer resizeForClient rejection")
	}

	// --- BUG-2: terminal.setViewerColors with optional sessionId and attributes ---
	var vcHost struct {
		Applied    bool            `json:"applied"`
		Attributes json.RawMessage `json:"attributes"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.setViewerColors", map[string]any{
		"colors":     map[string]string{"foreground": "#111111", "background": "#ffffff"},
		"attributes": map[string]any{"cursorStyle": "bar", "theme": "light"},
	}), &vcHost)
	if !vcHost.Applied || !strings.Contains(string(vcHost.Attributes), "bar") {
		t.Fatalf("expected host-wide viewer colors applied with attributes, got applied=%v attrs=%s", vcHost.Applied, vcHost.Attributes)
	}
	var vcEmpty struct {
		Applied bool `json:"applied"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.setViewerColors", map[string]any{
		"colors": map[string]string{},
	}), &vcEmpty)
	if vcEmpty.Applied {
		t.Fatal("expected applied=false for empty colors")
	}
	var vcSession struct {
		Applied   bool   `json:"applied"`
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.setViewerColors", map[string]any{
		"sessionId": "bug1-a",
		"colors":    map[string]string{"foreground": "#eeeeee", "background": "#000000"},
	}), &vcSession)
	if !vcSession.Applied || vcSession.SessionID != "bug1-a" {
		t.Fatalf("expected session viewer colors applied, got %+v", vcSession)
	}

	// --- BUG-3: ui.recordFeatureInteraction accepts bare string AND {"feature": ...}, returns {ui} ---
	var fi1 struct {
		UI map[string]any `json:"ui"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "ui.recordFeatureInteraction", "workspace-creation"), &fi1)
	fiMap1, _ := fi1.UI["featureInteractions"].(map[string]any)
	wsRec, _ := fiMap1["workspace-creation"].(map[string]any)
	if wsRec == nil || wsRec["interactionCount"] != float64(1) {
		t.Fatalf("expected bare string interaction recorded in ui.featureInteractions, got %+v", fi1.UI)
	}
	callFacadeOK(t, ctx, r, "ui.recordFeatureInteraction", "cmd-j")
	var fi2 struct {
		UI      map[string]any `json:"ui"`
		Count   int64          `json:"count"`
		Feature string         `json:"feature"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "ui.recordFeatureInteraction", map[string]any{"feature": "workspace-creation"}), &fi2)
	if fi2.Feature != "workspace-creation" || fi2.Count != 2 {
		t.Fatalf("expected object interaction count=2, got %+v", fi2)
	}
	fiMap2, _ := fi2.UI["featureInteractions"].(map[string]any)
	if fiMap2["cmd-j"] == nil {
		t.Fatalf("expected cmd-j retained in returned ui state, got %+v", fi2.UI)
	}

	// --- BUG-4: settings.get & settings.update filter auth.*/internal keys & default theme is system ---
	if err := d.Store().SetSetting(ctx, "auth.paired_devices.v1", `{"version":1,"devices":[{"deviceId":"dev-secret","tokenSha256":"deadbeef"}]}`); err != nil {
		t.Fatalf("seed auth.paired_devices.v1: %v", err)
	}
	if err := d.Store().SetSetting(ctx, "auth.extra", `"secret"`); err != nil {
		t.Fatalf("seed auth.extra: %v", err)
	}
	if err := d.Store().SetSetting(ctx, settingKeyFlat, `{"auth.paired_devices.v1":"leak","editor.tabSize":2}`); err != nil {
		t.Fatalf("seed settings.flat: %v", err)
	}
	var sgRes struct {
		Settings map[string]any `json:"settings"`
		Records  []struct {
			Key string `json:"key"`
		} `json:"records"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.get", nil), &sgRes)
	if sgRes.Settings["theme"] != "system" {
		t.Fatalf("expected default theme 'system', got %#v", sgRes.Settings["theme"])
	}
	for k := range sgRes.Settings {
		if isInternalSettingKey(k) {
			t.Fatalf("SECURITY: internal key %q leaked in settings.get settings", k)
		}
	}
	for _, rec := range sgRes.Records {
		if isInternalSettingKey(rec.Key) {
			t.Fatalf("SECURITY: internal key %q leaked in settings.get records", rec.Key)
		}
	}
	if bad := callFacadeRaw(ctx, r, "settings.get", map[string]any{"key": "auth.paired_devices.v1"}); bad.OK != nil && *bad.OK {
		t.Fatal("SECURITY: expected settings.get for auth.paired_devices.v1 to be forbidden")
	}
	if bad := callFacadeRaw(ctx, r, "settings.update", map[string]any{"key": "auth.paired_devices.v1", "value": "{}"}); bad.OK != nil && *bad.OK {
		t.Fatal("SECURITY: expected settings.update for auth.paired_devices.v1 to be forbidden")
	}
	if bad := callFacadeRaw(ctx, r, "settings.update", map[string]any{"auth.paired_devices.v1": map[string]any{}}); bad.OK != nil && *bad.OK {
		t.Fatal("SECURITY: expected flat settings.update for auth.paired_devices.v1 to be forbidden")
	}
	var suRes struct {
		Settings map[string]any `json:"settings"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "settings.update", map[string]any{"nativeChatPermissionMode": "ask"}), &suRes)
	if suRes.Settings["theme"] != "system" || suRes.Settings["nativeChatPermissionMode"] != "ask" {
		t.Fatalf("expected theme='system' and nativeChatPermissionMode='ask', got %+v", suRes.Settings)
	}
	for k := range suRes.Settings {
		if isInternalSettingKey(k) {
			t.Fatalf("SECURITY: internal key %q leaked in settings.update", k)
		}
	}
}

func TestDaemonTerminalMultiplexLiveProtocol0x74(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	type capturedFrames struct {
		mu     sync.Mutex
		frames []rpc.TerminalStreamFrame
	}
	makeCollector := func() (*capturedFrames, func([]byte) bool) {
		cf := &capturedFrames{}
		return cf, func(raw []byte) bool {
			f, ok := rpc.DecodeTerminalFrame(raw)
			if !ok {
				return false
			}
			cp := make([]byte, len(f.Payload))
			copy(cp, f.Payload)
			f.Payload = cp
			cf.mu.Lock()
			cf.frames = append(cf.frames, f)
			cf.mu.Unlock()
			return true
		}
	}
	waitFor := func(cf *capturedFrames, pred func([]rpc.TerminalStreamFrame) bool, desc string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			cf.mu.Lock()
			hit := pred(cf.frames)
			cf.mu.Unlock()
			if hit {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		cf.mu.Lock()
		defer cf.mu.Unlock()
		t.Fatalf("timed out waiting for %s (got %d frames: %+v)", desc, len(cf.frames), cf.frames)
	}

	// Simulate two WS connections ready BEFORE any PTY is spawned.
	d.onWSConnectionReady("ws-a", rpc.DeviceIdentity{DeviceID: "dev-a", Scope: rpc.CallerScopePaired})
	d.onWSConnectionReady("ws-b", rpc.DeviceIdentity{DeviceID: "dev-b", Scope: rpc.CallerScopePaired})

	cfA, sendA := makeCollector()
	cfB, sendB := makeCollector()

	respA := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopePaired, DeviceID: "dev-a", SocketID: "ws-a", SendBinary: sendA}, contracts.RPCRequest{
		ID:     "mux-a",
		Method: "terminal.multiplex",
		Params: json.RawMessage(`{}`),
	})
	if respA.OK == nil || !*respA.OK || !strings.Contains(string(respA.Result), `"type":"ready"`) {
		t.Fatalf("expected terminal.multiplex ready response for ws-a, got %+v", respA)
	}
	respB := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopePaired, DeviceID: "dev-b", SocketID: "ws-b", SendBinary: sendB}, contracts.RPCRequest{
		ID:     "mux-b",
		Method: "terminal.multiplex",
		Params: json.RawMessage(`{}`),
	})
	if respB.OK == nil || !*respB.OK || !strings.Contains(string(respB.Result), `"type":"ready"`) {
		t.Fatalf("expected terminal.multiplex ready response for ws-b, got %+v", respB)
	}

	// Spawn two PTYs AFTER connection ready: one real OS PTY and one in-memory PTY.
	callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"sessionId": "mux-pty-real",
		"command":   "/bin/sh",
		"args":      []string{"-c", "cat"},
		"cols":      80,
		"rows":      24,
	})
	callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"sessionId": "mux-pty-b",
		"cols":      80,
		"rows":      24,
		"inMemory":  true,
	})
	// Pre-populate scrollback before subscribe (including multi-byte UTF-8).
	callFacadeOK(t, ctx, r, "terminal.send", map[string]any{"sessionId": "mux-pty-b", "data": "boot❯✓\r\n"})
	// Wait briefly for async output callback to record scrollback.
	time.Sleep(30 * time.Millisecond)

	// Missing PTY yields Error frame on stream 99.
	subMissing, _ := json.Marshal(map[string]any{"streamId": 99, "terminal": "does-not-exist"})
	if err := d.BinaryRouter().Dispatch("ws-a", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSubscribe, StreamID: 0, Payload: subMissing,
	})); err != nil {
		t.Fatalf("dispatch missing subscribe: %v", err)
	}
	waitFor(cfA, func(fs []rpc.TerminalStreamFrame) bool {
		for _, f := range fs {
			if f.Opcode == rpc.TerminalOpcodeError && f.StreamID == 99 && string(f.Payload) == "no_connected_pty" {
				return true
			}
		}
		return false
	}, "no_connected_pty error frame")

	// BOTH connections allocate client streamId = 1 for DIFFERENT PTYs!
	subA, _ := json.Marshal(map[string]any{
		"streamId":       1,
		"terminal":       "mux-pty-real",
		"client":         map[string]any{"id": "browser-a", "type": "desktop"},
		"viewport":       map[string]any{"cols": 110, "rows": 33},
		"inputSessionId": "in-sess-a",
		"capabilities": map[string]any{
			"ackOutput":             1,
			"ackOutputSourceRanges": 1,
			"outputPause":           1,
			"outputPauseDropNotice": 1,
			"inputAck":              1,
			"outputCadence":         1,
		},
	})
	subB, _ := json.Marshal(map[string]any{
		"streamId": 1,
		"terminal": map[string]any{"ptyId": "mux-pty-b"},
		"client":   map[string]any{"id": "browser-b", "type": "desktop"},
		"capabilities": map[string]any{
			"outputPause":           1,
			"outputPauseDropNotice": 1,
		},
	})
	if err := d.BinaryRouter().Dispatch("ws-a", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSubscribe, StreamID: 0, Payload: subA,
	})); err != nil {
		t.Fatalf("dispatch subA: %v", err)
	}
	if err := d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSubscribe, StreamID: 0, Payload: subB,
	})); err != nil {
		t.Fatalf("dispatch subB: %v", err)
	}

	// Verify ws-b received initial SnapshotStart -> SnapshotChunk("boot❯✓\r\n") -> SnapshotEnd with UTF-16 seq = 8.
	waitFor(cfB, func(fs []rpc.TerminalStreamFrame) bool {
		var sawStart, sawChunk, sawEnd bool
		for _, f := range fs {
			if f.StreamID != 1 {
				continue
			}
			switch f.Opcode {
			case rpc.TerminalOpcodeSnapshotStart:
				if f.Seq == 8 && strings.Contains(string(f.Payload), `"seq":8`) {
					sawStart = true
				}
			case rpc.TerminalOpcodeSnapshotChunk:
				if string(f.Payload) == "boot❯✓\r\n" {
					sawChunk = true
				}
			case rpc.TerminalOpcodeSnapshotEnd:
				sawEnd = true
			}
		}
		return sawStart && sawChunk && sawEnd
	}, "ws-b initial snapshot with UTF-16 seq=8")

	// Verify ws-a received initial SnapshotEnd and viewport was applied to mux-pty-real.
	waitFor(cfA, func(fs []rpc.TerminalStreamFrame) bool {
		for _, f := range fs {
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeSnapshotEnd {
				return true
			}
		}
		return false
	}, "ws-a initial snapshot end")
	if sess, ok := d.PTY().Session("mux-pty-real"); !ok || sess.Snapshot().Cols != 110 || sess.Snapshot().Rows != 33 {
		t.Fatalf("expected mux-pty-real resized to 110x33 on subscribe")
	}

	// Input (with seq=1) writes to real OS PTY, emits InputAck(seq=1), deduplicates replay, and streams Output ONLY to ws-a.
	inputPayload := []byte("mux-live-echo-123\n")
	for range 2 { // second frame is a replay of seq=1
		if err := d.BinaryRouter().Dispatch("ws-a", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
			Opcode: rpc.TerminalOpcodeInput, StreamID: 1, Seq: 1, Payload: inputPayload,
		})); err != nil {
			t.Fatalf("dispatch input: %v", err)
		}
	}
	waitFor(cfA, func(fs []rpc.TerminalStreamFrame) bool {
		var acks int
		var sawOut bool
		for _, f := range fs {
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeInputAck && f.Seq == 1 && len(f.Payload) == 0 {
				acks++
			}
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeOutput && strings.Contains(string(f.Payload), "mux-live-echo-123") {
				sawOut = true
			}
		}
		return acks == 2 && sawOut
	}, "ws-a InputAck x2 and live OS PTY Output")

	// Ensure ws-b did NOT receive ws-a's output (strict per-connection stream isolation!).
	cfB.mu.Lock()
	for _, f := range cfB.frames {
		if f.Opcode == rpc.TerminalOpcodeOutput && strings.Contains(string(f.Payload), "mux-live-echo-123") {
			cfB.mu.Unlock()
			t.Fatal("ws-b received ws-a's PTY output (isolation breach)")
		}
	}
	cfB.mu.Unlock()

	// ClaimViewport + Resize + Ack + SetOutputCadence on stream 1.
	claimPayload, _ := json.Marshal(map[string]any{"cols": 125, "rows": 38})
	_ = d.BinaryRouter().Dispatch("ws-a", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeClaimViewport, StreamID: 1, Payload: claimPayload,
	}))
	waitFor(cfA, func(fs []rpc.TerminalStreamFrame) bool {
		for _, f := range fs {
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeResized && strings.Contains(string(f.Payload), `"cols":125`) {
				return true
			}
		}
		return false
	}, "ws-a Resized 125")

	// SetOutputPaused on ws-b via CONTROL_STREAM_ID=0 (verifies control-stream dispatch).
	pausePayload, _ := json.Marshal(map[string]any{"streamId": 1, "paused": true})
	_ = d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSetOutputPaused, StreamID: 0, Payload: pausePayload,
	}))
	callFacadeOK(t, ctx, r, "terminal.send", map[string]any{"sessionId": "mux-pty-b", "data": "while-paused\r\n"})
	callFacadeOK(t, ctx, r, "terminal.send", map[string]any{"sessionId": "mux-pty-b", "data": "while-paused-2\r\n"})
	waitFor(cfB, func(fs []rpc.TerminalStreamFrame) bool {
		drops := 0
		for _, f := range fs {
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodePausedOutputDropped {
				drops++
			}
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeOutput && strings.Contains(string(f.Payload), "while-paused") {
				t.Errorf("received output while paused: %q", f.Payload)
			}
		}
		return drops == 1
	}, "ws-b single PausedOutputDropped notice")

	// Unpause + live output with multi-byte UTF-8 maintains gap-free UTF-16 seq.
	unpausePayload, _ := json.Marshal(map[string]any{"paused": false})
	_ = d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSetOutputPaused, StreamID: 1, Payload: unpausePayload,
	}))
	callFacadeOK(t, ctx, r, "terminal.send", map[string]any{"sessionId": "mux-pty-b", "data": "✓ok"})
	waitFor(cfB, func(fs []rpc.TerminalStreamFrame) bool {
		for _, f := range fs {
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeOutput && string(f.Payload) == "✓ok" && f.Seq == 11 {
				return true
			}
		}
		return false
	}, "ws-b resumed UTF-16 seq=11 output")

	// SnapshotRequest (tagged requestId=7) includes paused bytes without resetting live outputSeq.
	snapReq, _ := json.Marshal(map[string]any{"requestId": 7, "scrollbackRows": 100})
	_ = d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSnapshotRequest, StreamID: 1, Payload: snapReq,
	}))
	waitFor(cfB, func(fs []rpc.TerminalStreamFrame) bool {
		var sawMeta, sawData bool
		for _, f := range fs {
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeSnapshotStart && strings.Contains(string(f.Payload), `"requestId":7`) {
				sawMeta = true
			}
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeSnapshotChunk && strings.Contains(string(f.Payload), "while-paused") {
				sawData = true
			}
		}
		return sawMeta && sawData
	}, "ws-b tagged SnapshotRequest response")

	// ClearBuffer clears multiplex scrollback snapshot.
	callFacadeOK(t, ctx, r, "terminal.clearBuffer", map[string]any{"sessionId": "mux-pty-b"})
	snapReq2, _ := json.Marshal(map[string]any{"requestId": 8})
	_ = d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSnapshotRequest, StreamID: 1, Payload: snapReq2,
	}))
	waitFor(cfB, func(fs []rpc.TerminalStreamFrame) bool {
		for _, f := range fs {
			if f.StreamID == 1 && f.Opcode == rpc.TerminalOpcodeSnapshotStart && strings.Contains(string(f.Payload), `"requestId":8`) && f.Seq == 0 {
				return true
			}
		}
		return false
	}, "ws-b empty SnapshotRequest after clearBuffer")

	// Replace slot 1 on ws-b with a new subscribe -> successor handler must stay intact!
	subBReplace, _ := json.Marshal(map[string]any{"streamId": 1, "terminal": "mux-pty-b"})
	_ = d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSubscribe, StreamID: 0, Payload: subBReplace,
	}))
	cadPayload, _ := json.Marshal(map[string]any{"cadence": "background"})
	_ = d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeSetOutputCadence, StreamID: 1, Payload: cadPayload,
	}))
	_ = d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeAck, StreamID: 1, Payload: []byte(`{"bytes":128}`),
	}))

	// Unsubscribe stops further Output frames on ws-b.
	_ = d.BinaryRouter().Dispatch("ws-b", rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode: rpc.TerminalOpcodeUnsubscribe, StreamID: 1,
	}))
	cfB.mu.Lock()
	before := len(cfB.frames)
	cfB.mu.Unlock()
	callFacadeOK(t, ctx, r, "terminal.send", map[string]any{"sessionId": "mux-pty-b", "data": "after-unsub\r\n"})
	time.Sleep(40 * time.Millisecond)
	cfB.mu.Lock()
	for _, f := range cfB.frames[before:] {
		if f.Opcode == rpc.TerminalOpcodeOutput && strings.Contains(string(f.Payload), "after-unsub") {
			cfB.mu.Unlock()
			t.Fatal("ws-b received Output after Unsubscribe")
		}
	}
	cfB.mu.Unlock()

	// Concurrent stress test under -race.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			connID := fmt.Sprintf("ws-race-%d", id)
			d.onWSConnectionReady(connID, rpc.DeviceIdentity{DeviceID: connID, Scope: rpc.CallerScopePaired})
			d.ensureTerminalMultiplexConn(connID, connID, func([]byte) bool { return true }, nil)
			sub, _ := json.Marshal(map[string]any{"streamId": 1, "terminal": "mux-pty-b"})
			for range 10 {
				_ = d.BinaryRouter().Dispatch(connID, rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
					Opcode: rpc.TerminalOpcodeSubscribe, StreamID: 0, Payload: sub,
				}))
				_ = d.BinaryRouter().Dispatch(connID, rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
					Opcode: rpc.TerminalOpcodeSnapshotRequest, StreamID: 1, Payload: []byte(`{}`),
				}))
				d.handlePTYOutput("mux-pty-b", 1, uint64(id+1), []byte("x"))
				_ = d.BinaryRouter().Dispatch(connID, rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
					Opcode: rpc.TerminalOpcodeUnsubscribe, StreamID: 1,
				}))
			}
			d.onWSConnectionClose(connID, rpc.DeviceIdentity{DeviceID: connID}, false)
		}(i)
	}
	wg.Wait()

	d.onWSConnectionClose("ws-a", rpc.DeviceIdentity{DeviceID: "dev-a"}, false)
	d.onWSConnectionClose("ws-b", rpc.DeviceIdentity{DeviceID: "dev-b"}, false)
}

func TestFacadeTerminalUISessionTabsContract(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	demoDir := t.TempDir()
	wt := "repo-1::" + demoDir
	selector := "id:" + wt

	// Empty worktree returns non-nil empty tabs/tabGroups and valid publicationEpoch.
	var emptyList struct {
		Worktree         string                `json:"worktree"`
		PublicationEpoch string                `json:"publicationEpoch"`
		SnapshotVersion  int64                 `json:"snapshotVersion"`
		ActiveGroupID    *string               `json:"activeGroupId"`
		ActiveTabID      *string               `json:"activeTabId"`
		ActiveTabType    *string               `json:"activeTabType"`
		TabGroups        []sessionTabGroupView `json:"tabGroups"`
		Tabs             []json.RawMessage     `json:"tabs"`
	}
	rawEmpty := callFacadeOK(t, ctx, r, "session.tabs.list", map[string]any{"worktree": selector})
	if err := json.Unmarshal(rawEmpty, &emptyList); err != nil {
		t.Fatalf("unmarshal empty list: %v (%s)", err, string(rawEmpty))
	}
	if emptyList.Worktree != wt {
		t.Fatalf("expected worktree %q, got %q", wt, emptyList.Worktree)
	}
	if emptyList.PublicationEpoch == "" || emptyList.PublicationEpoch == "none" {
		t.Fatalf("expected authoritative publicationEpoch, got %q", emptyList.PublicationEpoch)
	}
	if emptyList.SnapshotVersion != 0 {
		t.Fatalf("expected initial snapshotVersion 0, got %d", emptyList.SnapshotVersion)
	}
	if emptyList.Tabs == nil || len(emptyList.Tabs) != 0 {
		t.Fatalf("expected non-nil empty tabs, got %s", string(rawEmpty))
	}
	if emptyList.TabGroups == nil || len(emptyList.TabGroups) != 0 {
		t.Fatalf("expected non-nil empty tabGroups, got %s", string(rawEmpty))
	}
	if emptyList.ActiveGroupID != nil || emptyList.ActiveTabID != nil || emptyList.ActiveTabType != nil {
		t.Fatalf("expected null active fields on empty worktree, got %s", string(rawEmpty))
	}

	// createTerminal with id:-prefixed synthetic worktree spawns PTY in demoDir and returns full upstream contract.
	rawCreate := callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktree":      selector,
		"targetGroupId": "g1",
		"select":        true,
	})
	var createRes struct {
		Worktree         string                `json:"worktree"`
		PublicationEpoch string                `json:"publicationEpoch"`
		SnapshotVersion  int64                 `json:"snapshotVersion"`
		ActiveGroupID    *string               `json:"activeGroupId"`
		ActiveTabID      *string               `json:"activeTabId"`
		ActiveTabType    *string               `json:"activeTabType"`
		TabGroups        []sessionTabGroupView `json:"tabGroups"`
		Tabs             []map[string]any      `json:"tabs"`
		Tab              map[string]any        `json:"tab"`
		Terminal         struct {
			Handle        string `json:"handle"`
			PtyID         string `json:"ptyId"`
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			WorktreeID    string `json:"worktreeId"`
			Title         string `json:"title"`
			Cwd           string `json:"cwd"`
		} `json:"terminal"`
	}
	if err := json.Unmarshal(rawCreate, &createRes); err != nil {
		t.Fatalf("unmarshal createTerminal: %v (%s)", err, string(rawCreate))
	}
	if createRes.Worktree != wt {
		t.Fatalf("expected worktree %q, got %q", wt, createRes.Worktree)
	}
	if createRes.PublicationEpoch != emptyList.PublicationEpoch {
		t.Fatalf("expected stable publicationEpoch %q, got %q", emptyList.PublicationEpoch, createRes.PublicationEpoch)
	}
	if createRes.SnapshotVersion <= emptyList.SnapshotVersion {
		t.Fatalf("expected snapshotVersion > %d, got %d", emptyList.SnapshotVersion, createRes.SnapshotVersion)
	}
	tab := createRes.Tab
	tabID, _ := tab["id"].(string)
	leafID, _ := tab["leafId"].(string)
	ptyID, _ := tab["ptyId"].(string)
	incStr, _ := tab["incarnationId"].(string)
	if tabID == "" || leafID == "" || ptyID == "" {
		t.Fatalf("expected non-empty id/leafId/ptyId, got %+v", tab)
	}
	if tab["type"] != "terminal" || tab["kind"] != "terminal" {
		t.Fatalf("expected type/kind=terminal, got %+v", tab)
	}
	if tab["parentTabId"] != tabID {
		t.Fatalf("expected parentTabId=%q, got %v", tabID, tab["parentTabId"])
	}
	if tab["status"] != "ready" || tab["terminal"] != ptyID {
		t.Fatalf("expected status=ready and terminal=%q, got %+v", ptyID, tab)
	}
	if incStr == "" || incStr == "0" {
		t.Fatalf("expected positive string incarnationId on tab, got %#v", tab["incarnationId"])
	}
	if tab["isActive"] != true || tab["active"] != true || tab["isPinned"] != false {
		t.Fatalf("unexpected active/pinned flags: %+v", tab)
	}
	if tab["groupId"] != "g1" || tab["worktreeId"] != wt || tab["sessionId"] != ptyID {
		t.Fatalf("unexpected group/worktree/session fields: %+v", tab)
	}
	if tab["startupCwd"] != demoDir {
		t.Fatalf("expected startupCwd=%q, got %v", demoDir, tab["startupCwd"])
	}
	if createRes.ActiveGroupID == nil || *createRes.ActiveGroupID != "g1" {
		t.Fatalf("expected activeGroupId=g1, got %v", createRes.ActiveGroupID)
	}
	if createRes.ActiveTabID == nil || *createRes.ActiveTabID != tabID {
		t.Fatalf("expected activeTabId=%q, got %v", tabID, createRes.ActiveTabID)
	}
	if createRes.ActiveTabType == nil || *createRes.ActiveTabType != "terminal" {
		t.Fatalf("expected activeTabType=terminal, got %v", createRes.ActiveTabType)
	}
	if createRes.Terminal.Handle != ptyID || createRes.Terminal.PtyID != ptyID || createRes.Terminal.SessionID != ptyID {
		t.Fatalf("expected terminal handle/ptyId/sessionId=%q, got %+v", ptyID, createRes.Terminal)
	}
	if createRes.Terminal.IncarnationID == 0 || fmt.Sprintf("%d", createRes.Terminal.IncarnationID) != incStr {
		t.Fatalf("expected terminal incarnationId matching %q, got %d", incStr, createRes.Terminal.IncarnationID)
	}
	if createRes.Terminal.WorktreeID != wt || createRes.Terminal.Cwd != demoDir {
		t.Fatalf("unexpected terminal worktreeId/cwd: %+v", createRes.Terminal)
	}
	if len(createRes.Tabs) != 1 || createRes.Tabs[0]["id"] != tabID {
		t.Fatalf("expected 1 tab in createTerminal result, got %+v", createRes.Tabs)
	}
	if len(createRes.TabGroups) != 1 || createRes.TabGroups[0].ID != "g1" {
		t.Fatalf("expected 1 tabGroup g1, got %+v", createRes.TabGroups)
	}

	// Verify the spawned shell actually opened in demoDir.
	callFacadeOK(t, ctx, r, "terminal.send", map[string]any{"sessionId": ptyID, "data": "pwd\r\n"})
	var afterSeq uint64
	var out strings.Builder
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rawRead := callFacadeOK(t, ctx, r, "terminal.read", map[string]any{
			"sessionId": ptyID,
			"afterSeq":  afterSeq,
			"wait":      true,
			"timeoutMs": 200,
		})
		var readRes struct {
			Data    string `json:"data"`
			NextSeq uint64 `json:"nextSeq"`
		}
		_ = json.Unmarshal(rawRead, &readRes)
		if readRes.NextSeq > afterSeq {
			afterSeq = readRes.NextSeq
		}
		out.WriteString(readRes.Data)
		if strings.Contains(out.String(), demoDir) {
			break
		}
	}
	if !strings.Contains(out.String(), demoDir) {
		t.Fatalf("expected PTY pwd output to contain %q, got %q", demoDir, out.String())
	}

	// session.tabs.list accepts both worktree ("id:...") and worktreeId.
	for _, listParams := range []map[string]any{
		{"worktree": selector},
		{"worktreeId": wt},
		{"worktreeId": selector},
	} {
		rawList := callFacadeOK(t, ctx, r, "session.tabs.list", listParams)
		var listRes struct {
			Worktree         string           `json:"worktree"`
			PublicationEpoch string           `json:"publicationEpoch"`
			SnapshotVersion  int64            `json:"snapshotVersion"`
			ActiveGroupID    *string          `json:"activeGroupId"`
			ActiveTabID      *string          `json:"activeTabId"`
			ActiveTabType    *string          `json:"activeTabType"`
			Tabs             []map[string]any `json:"tabs"`
		}
		if err := json.Unmarshal(rawList, &listRes); err != nil {
			t.Fatalf("unmarshal list(%v): %v", listParams, err)
		}
		if listRes.Worktree != wt || listRes.PublicationEpoch != createRes.PublicationEpoch || listRes.SnapshotVersion != createRes.SnapshotVersion {
			t.Fatalf("list(%v) metadata mismatch: got %+v", listParams, listRes)
		}
		if listRes.ActiveTabID == nil || *listRes.ActiveTabID != tabID {
			t.Fatalf("list(%v) expected activeTabId=%q, got %v", listParams, tabID, listRes.ActiveTabID)
		}
		if listRes.ActiveTabType == nil || *listRes.ActiveTabType != "terminal" {
			t.Fatalf("list(%v) expected activeTabType=terminal, got %v", listParams, listRes.ActiveTabType)
		}
		if len(listRes.Tabs) != 1 || listRes.Tabs[0]["type"] != "terminal" || listRes.Tabs[0]["leafId"] != leafID || listRes.Tabs[0]["status"] != "ready" || listRes.Tabs[0]["terminal"] != ptyID {
			t.Fatalf("list(%v) unexpected tabs: %+v", listParams, listRes.Tabs)
		}
	}

	// terminal.list / terminal.show accept id:-prefixed worktree and expose handle + ptyId.
	var tlist struct {
		Terminals []struct {
			Handle        string `json:"handle"`
			PtyID         string `json:"ptyId"`
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
		} `json:"terminals"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.list", map[string]any{"worktree": selector}), &tlist)
	if len(tlist.Terminals) != 1 || tlist.Terminals[0].Handle != ptyID || tlist.Terminals[0].PtyID != ptyID || tlist.Terminals[0].IncarnationID != createRes.Terminal.IncarnationID {
		t.Fatalf("unexpected terminal.list result: %+v", tlist.Terminals)
	}
	var tshow struct {
		Handle   string `json:"handle"`
		PtyID    string `json:"ptyId"`
		Terminal struct {
			Handle        string `json:"handle"`
			PtyID         string `json:"ptyId"`
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
		} `json:"terminal"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.show", map[string]any{"sessionId": ptyID}), &tshow)
	if tshow.Handle != ptyID || tshow.PtyID != ptyID || tshow.Terminal.Handle != ptyID || tshow.Terminal.PtyID != ptyID {
		t.Fatalf("unexpected terminal.show result: %+v", tshow)
	}

	// activate:false creates a second tab without stealing focus and bumps snapshotVersion.
	prevVer := createRes.SnapshotVersion
	var create2 struct {
		SnapshotVersion int64          `json:"snapshotVersion"`
		ActiveTabID     *string        `json:"activeTabId"`
		Tab             map[string]any `json:"tab"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktree": selector,
		"activate": false,
		"inMemory": true,
	}), &create2)
	if create2.SnapshotVersion <= prevVer {
		t.Fatalf("expected snapshotVersion > %d, got %d", prevVer, create2.SnapshotVersion)
	}
	if create2.ActiveTabID == nil || *create2.ActiveTabID != tabID {
		t.Fatalf("expected activeTabId to stay %q when activate=false, got %v", tabID, create2.ActiveTabID)
	}
	tab2ID, _ := create2.Tab["id"].(string)
	prevVer = create2.SnapshotVersion

	// Sibling handlers accept id:-prefixed worktree and increment snapshotVersion consistently.
	checkVersionBump := func(method string, params map[string]any) (int64, string) {
		t.Helper()
		raw := callFacadeOK(t, ctx, r, method, params)
		var snap struct {
			Worktree        string           `json:"worktree"`
			SnapshotVersion int64            `json:"snapshotVersion"`
			ActiveTabID     *string          `json:"activeTabId"`
			Tabs            []map[string]any `json:"tabs"`
		}
		if err := json.Unmarshal(raw, &snap); err != nil {
			t.Fatalf("unmarshal %s: %v (%s)", method, err, string(raw))
		}
		if snap.Worktree != wt {
			t.Fatalf("%s: expected worktree %q, got %q", method, wt, snap.Worktree)
		}
		if snap.SnapshotVersion <= prevVer {
			t.Fatalf("%s: expected snapshotVersion > %d, got %d", method, prevVer, snap.SnapshotVersion)
		}
		prevVer = snap.SnapshotVersion
		active := ""
		if snap.ActiveTabID != nil {
			active = *snap.ActiveTabID
		}
		return snap.SnapshotVersion, active
	}
	checkVersionBump("session.tabs.openFile", map[string]any{"worktree": selector, "filePath": filepath.Join(demoDir, "README.md")})
	_, act := checkVersionBump("session.tabs.activate", map[string]any{"worktree": selector, "tabId": tab2ID})
	if act != tab2ID {
		t.Fatalf("expected activate to select %q, got %q", tab2ID, act)
	}
	checkVersionBump("session.tabs.setTabProps", map[string]any{"worktree": selector, "tabId": tab2ID, "customTitle": "Renamed", "isPinned": true})
	checkVersionBump("session.tabs.move", map[string]any{"worktree": selector, "tabId": tab2ID, "targetGroupId": "g2", "kind": "move-to-group"})
	_, actAfterClose := checkVersionBump("session.tabs.close", map[string]any{"worktree": selector, "tabId": tab2ID})
	if actAfterClose == "" || actAfterClose == tab2ID {
		t.Fatalf("expected close of active tab to promote another tab, got %q", actAfterClose)
	}
	_, actAfterReopen := checkVersionBump("session.tabs.reopenClosed", map[string]any{"worktree": selector})
	if actAfterReopen != tab2ID {
		t.Fatalf("expected reopenClosed to restore %q, got %q", tab2ID, actAfterReopen)
	}
	checkVersionBump("session.tabs.closeLifecycle", map[string]any{"worktree": selector, "tabId": tab2ID, "phase": "commit"})

	// Managed worktree ID resolves cwd via d.store.
	managedDir := t.TempDir()
	if err := d.store.UpsertRepo(ctx, store.RepoRecord{
		ID:            "repo-managed",
		Name:          "managed",
		Path:          managedDir,
		DefaultBranch: "main",
	}); err != nil {
		t.Fatalf("upsert repo: %v", err)
	}
	if err := d.store.UpsertWorktree(ctx, store.WorktreeRow{
		ID:     "wt-managed-1",
		RepoID: "repo-managed",
		Path:   managedDir,
		Branch: "main",
		Status: "active",
	}); err != nil {
		t.Fatalf("upsert worktree: %v", err)
	}
	var managedRes struct {
		Worktree string         `json:"worktree"`
		Tab      map[string]any `json:"tab"`
		Terminal struct {
			Cwd string `json:"cwd"`
		} `json:"terminal"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktree": "id:wt-managed-1",
		"inMemory": true,
	}), &managedRes)
	if managedRes.Worktree != "wt-managed-1" || managedRes.Terminal.Cwd != managedDir || managedRes.Tab["startupCwd"] != managedDir {
		t.Fatalf("expected managed worktree cwd=%q, got %+v", managedDir, managedRes)
	}

	// Synthetic nonexistent path does not fail spawn and normalizes worktree.
	var nonexistRes struct {
		Worktree string         `json:"worktree"`
		Tab      map[string]any `json:"tab"`
		Terminal struct {
			Cwd string `json:"cwd"`
		} `json:"terminal"`
	}
	_ = json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktree": "id:repo-1::/nonexistent-orca-dir-xyz",
		"inMemory": true,
	}), &nonexistRes)
	if nonexistRes.Worktree != "repo-1::/nonexistent-orca-dir-xyz" || nonexistRes.Tab["leafId"] == "" || nonexistRes.Terminal.Cwd != "" {
		t.Fatalf("unexpected nonexistent synthetic create result: %+v", nonexistRes)
	}
}

func TestFacadeTerminalUIParentLayoutAndLeafReconciliation(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	demoDir := t.TempDir()
	wt := "repo-1::" + demoDir
	selector := "id:" + wt

	assertParentLayout := func(label string, tab map[string]any, wantLeafID, wantPtyID, wantTitle string) {
		t.Helper()
		pl, ok := tab["parentLayout"].(map[string]any)
		if !ok || pl == nil {
			t.Fatalf("%s: missing parentLayout in tab: %+v", label, tab)
		}
		root, ok := pl["root"].(map[string]any)
		if !ok || root["type"] != "leaf" || root["leafId"] != wantLeafID {
			t.Fatalf("%s: expected single-leaf root for %q, got %+v", label, wantLeafID, pl["root"])
		}
		if pl["activeLeafId"] != wantLeafID {
			t.Fatalf("%s: expected activeLeafId=%q, got %v", label, wantLeafID, pl["activeLeafId"])
		}
		if _, hasExpanded := pl["expandedLeafId"]; !hasExpanded || pl["expandedLeafId"] != nil {
			t.Fatalf("%s: expected expandedLeafId=null, got %#v", label, pl["expandedLeafId"])
		}
		ptyMap, ok := pl["ptyIdsByLeafId"].(map[string]any)
		if !ok || ptyMap[wantLeafID] != wantPtyID {
			t.Fatalf("%s: expected ptyIdsByLeafId[%q]=%q, got %+v", label, wantLeafID, wantPtyID, pl["ptyIdsByLeafId"])
		}
		titleMap, ok := pl["titlesByLeafId"].(map[string]any)
		if !ok || titleMap[wantLeafID] != wantTitle {
			t.Fatalf("%s: expected titlesByLeafId[%q]=%q, got %+v", label, wantLeafID, wantTitle, pl["titlesByLeafId"])
		}
	}

	// 1. createTerminal and list must include upstream parentLayout.
	var createRes struct {
		Tab map[string]any `json:"tab"`
	}
	rawCreate := callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktree": selector,
		"title":    "Dev Shell",
		"inMemory": true,
	})
	if err := json.Unmarshal(rawCreate, &createRes); err != nil {
		t.Fatalf("unmarshal createTerminal: %v", err)
	}
	tabID, _ := createRes.Tab["id"].(string)
	oldLeafID, _ := createRes.Tab["leafId"].(string)
	ptyID, _ := createRes.Tab["ptyId"].(string)
	if tabID == "" || oldLeafID == "" || ptyID == "" {
		t.Fatalf("unexpected createTerminal tab: %+v", createRes.Tab)
	}
	assertParentLayout("createTerminal", createRes.Tab, oldLeafID, ptyID, "Dev Shell")

	var listRes struct {
		Tabs []map[string]any `json:"tabs"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.list", map[string]any{"worktree": selector}), &listRes); err != nil {
		t.Fatalf("unmarshal list: %v", err)
	}
	if len(listRes.Tabs) != 1 {
		t.Fatalf("expected 1 tab, got %d", len(listRes.Tabs))
	}
	assertParentLayout("list(initial)", listRes.Tabs[0], oldLeafID, ptyID, "Dev Shell")

	// resolvePane works with "<tabId>:<initialLeafId>" even before updatePaneLayout.
	var initResolve struct {
		Found     bool         `json:"found"`
		SessionID string       `json:"sessionId"`
		Terminal  terminalMeta `json:"terminal"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.resolvePane", map[string]any{"paneKey": tabID + ":" + oldLeafID}), &initResolve); err != nil {
		t.Fatalf("unmarshal init resolvePane: %v", err)
	}
	if !initResolve.Found || initResolve.SessionID != ptyID || initResolve.Terminal.LeafID != oldLeafID {
		t.Fatalf("unexpected init resolvePane result: %+v", initResolve)
	}

	// 2. updatePaneLayout with a new client-UUID leaf reconciles tab, parentLayout, terminalMeta, resolvePane, and activate.
	clientUUID := "11111111-2222-4333-8444-555555555555"
	var updateRes struct {
		Tab map[string]any `json:"tab"`
	}
	rawUpdate := callFacadeOK(t, ctx, r, "session.tabs.updatePaneLayout", map[string]any{
		"worktree": selector,
		"tabId":    tabID,
		"root": map[string]any{
			"type":   "leaf",
			"leafId": clientUUID,
		},
		"expandedLeafId": nil,
	})
	if err := json.Unmarshal(rawUpdate, &updateRes); err != nil {
		t.Fatalf("unmarshal updatePaneLayout: %v", err)
	}
	if updateRes.Tab["leafId"] != clientUUID {
		t.Fatalf("expected reconciled leafId=%q, got %v", clientUUID, updateRes.Tab["leafId"])
	}
	assertParentLayout("updatePaneLayout", updateRes.Tab, clientUUID, ptyID, "Dev Shell")

	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.list", map[string]any{"worktree": selector}), &listRes); err != nil {
		t.Fatalf("unmarshal list after updatePaneLayout: %v", err)
	}
	if len(listRes.Tabs) != 1 || listRes.Tabs[0]["leafId"] != clientUUID {
		t.Fatalf("expected list tab leafId=%q, got %+v", clientUUID, listRes.Tabs)
	}
	assertParentLayout("list(reconciled)", listRes.Tabs[0], clientUUID, ptyID, "Dev Shell")

	var resolved struct {
		Found     bool         `json:"found"`
		SessionID string       `json:"sessionId"`
		Terminal  terminalMeta `json:"terminal"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.resolvePane", map[string]any{"paneKey": tabID + ":" + clientUUID}), &resolved); err != nil {
		t.Fatalf("unmarshal resolvePane(new): %v", err)
	}
	if !resolved.Found || resolved.SessionID != ptyID || resolved.Terminal.LeafID != clientUUID || resolved.Terminal.PaneID != clientUUID || resolved.Terminal.PaneKey != tabID+":"+clientUUID {
		t.Fatalf("unexpected resolvePane(new): %+v", resolved)
	}

	// Old leaf paneKey must fail closed (found=false).
	var staleResolved struct {
		Found bool `json:"found"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.resolvePane", map[string]any{"paneKey": tabID + ":" + oldLeafID}), &staleResolved); err != nil {
		t.Fatalf("unmarshal resolvePane(stale): %v", err)
	}
	if staleResolved.Found {
		t.Fatalf("expected stale paneKey %q to return found=false", tabID+":"+oldLeafID)
	}

	// activate with tabId+leafId and with paneKey both return the reconciled leafId and parentLayout.
	for name, params := range map[string]map[string]any{
		"tabId+leafId": {"worktree": selector, "tabId": tabID, "leafId": clientUUID},
		"paneKey":      {"worktree": selector, "paneKey": tabID + ":" + clientUUID},
		"tabId:leafId": {"worktree": selector, "tabId": tabID + ":" + clientUUID},
	} {
		var actRes struct {
			Tab map[string]any `json:"tab"`
		}
		if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.activate", params), &actRes); err != nil {
			t.Fatalf("activate(%s) unmarshal: %v", name, err)
		}
		if actRes.Tab["leafId"] != clientUUID {
			t.Fatalf("activate(%s) expected leafId=%q, got %v", name, clientUUID, actRes.Tab["leafId"])
		}
		assertParentLayout("activate("+name+")", actRes.Tab, clientUUID, ptyID, "Dev Shell")
	}

	// 3. Multi-leaf split layout preserves root and maps every leaf cleanly.
	splitLeaf2 := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	var splitRes struct {
		Tab map[string]any `json:"tab"`
	}
	rawSplit := callFacadeOK(t, ctx, r, "session.tabs.updatePaneLayout", map[string]any{
		"worktree": selector,
		"tabId":    tabID,
		"root": map[string]any{
			"type":      "split",
			"direction": "vertical",
			"first":     map[string]any{"type": "leaf", "leafId": clientUUID},
			"second":    map[string]any{"type": "leaf", "leafId": splitLeaf2},
		},
		"titlesByLeafId": map[string]string{
			clientUUID:   "primary",
			splitLeaf2:   "secondary",
		},
	})
	if err := json.Unmarshal(rawSplit, &splitRes); err != nil {
		t.Fatalf("unmarshal split updatePaneLayout: %v", err)
	}
	pl, ok := splitRes.Tab["parentLayout"].(map[string]any)
	if !ok {
		t.Fatalf("expected parentLayout on split tab, got %+v", splitRes.Tab)
	}
	root, _ := pl["root"].(map[string]any)
	if root["type"] != "split" || root["direction"] != "vertical" {
		t.Fatalf("expected split vertical root, got %+v", pl["root"])
	}
	if pl["activeLeafId"] != clientUUID {
		t.Fatalf("expected activeLeafId=%q, got %v", clientUUID, pl["activeLeafId"])
	}
	titles, _ := pl["titlesByLeafId"].(map[string]any)
	if titles[clientUUID] != "primary" || titles[splitLeaf2] != "secondary" {
		t.Fatalf("unexpected split titlesByLeafId: %+v", titles)
	}
	ptys, _ := pl["ptyIdsByLeafId"].(map[string]any)
	if ptys[clientUUID] != ptyID {
		t.Fatalf("expected split ptyIdsByLeafId[%q]=%q, got %+v", clientUUID, ptyID, ptys)
	}

	// 4. Closing a running terminal tab via close and closeLifecycle kills its PTY and removes the tab.
	var createReal struct {
		Tab map[string]any `json:"tab"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktree": selector,
		"title":    "Real PTY",
	}), &createReal); err != nil {
		t.Fatalf("unmarshal createReal: %v", err)
	}
	realTabID, _ := createReal.Tab["id"].(string)
	realPtyID, _ := createReal.Tab["ptyId"].(string)
	if _, alive := d.ptyMux.Session(realPtyID); !alive {
		t.Fatalf("expected real PTY %q to exist in ptyMux before close", realPtyID)
	}
	callFacadeOK(t, ctx, r, "session.tabs.close", map[string]any{"worktree": selector, "tabId": realTabID})
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		sess, alive := d.ptyMux.Session(realPtyID)
		if !alive || sess.Snapshot().TermState != pty.TermAlive {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if sess, alive := d.ptyMux.Session(realPtyID); alive && sess.Snapshot().TermState == pty.TermAlive {
		t.Fatalf("expected session.tabs.close to terminate PTY %q, state=%+v", realPtyID, sess.Snapshot())
	}
	d.ptyIDsMu.Lock()
	_, realTracked := d.ptyIDs[realPtyID]
	d.ptyIDsMu.Unlock()
	if realTracked {
		t.Fatalf("expected closed PTY %q removed from d.ptyIDs", realPtyID)
	}

	callFacadeOK(t, ctx, r, "session.tabs.closeLifecycle", map[string]any{"worktree": selector, "tabId": tabID, "phase": "commit"})
	if sess, alive := d.ptyMux.Session(ptyID); alive && sess.Snapshot().TermState == pty.TermAlive {
		t.Fatalf("expected session.tabs.closeLifecycle to terminate PTY %q, state=%+v", ptyID, sess.Snapshot())
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.list", map[string]any{"worktree": selector}), &listRes); err != nil {
		t.Fatalf("unmarshal final list: %v", err)
	}
	if len(listRes.Tabs) != 0 {
		t.Fatalf("expected 0 tabs after closing both tabs, got %+v", listRes.Tabs)
	}
}

func TestFacadeTerminalUIInspectProcessAndListExcludesClosedTabs(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.Router()

	callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"sessionId":  "term-a",
		"worktreeId": "wt-1",
		"tabId":      "tab-a",
		"shell":      "/bin/bash",
		"cwd":        t.TempDir(),
		"inMemory":   true,
	})
	callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"sessionId":  "term-b",
		"worktreeId": "wt-1",
		"tabId":      "tab-b",
		"shell":      "/bin/bash",
		"cwd":        t.TempDir(),
		"inMemory":   true,
	})

	// inspectProcess accepts {"terminal": sid} and returns RuntimeTerminalProcessInspection-compatible process object.
	inspectRaw := callFacadeOK(t, ctx, r, "terminal.inspectProcess", map[string]any{
		"terminal":                      "term-a",
		"scanChildProcesses":            true,
		"includeForegroundCommandLines": true,
	})
	var inspectRes struct {
		SessionID     string         `json:"sessionId"`
		IncarnationID uint64         `json:"incarnationId"`
		Process       map[string]any `json:"process"`
	}
	if err := json.Unmarshal(inspectRaw, &inspectRes); err != nil {
		t.Fatalf("unmarshal inspectProcess: %v", err)
	}
	if inspectRes.SessionID != "term-a" {
		t.Fatalf("expected sessionId term-a, got %q", inspectRes.SessionID)
	}
	if inspectRes.Process == nil {
		t.Fatalf("expected process object in inspectProcess response: %s", inspectRaw)
	}
	if alive, _ := inspectRes.Process["alive"].(bool); !alive {
		t.Fatalf("expected process.alive=true, got %+v", inspectRes.Process)
	}
	if hasChildren, _ := inspectRes.Process["hasChildProcesses"].(bool); hasChildren {
		t.Fatalf("expected idle shell hasChildProcesses=false, got %+v", inspectRes.Process)
	}
	if inspectRes.Process["childProcessEvidence"] != "no-children" {
		t.Fatalf("expected childProcessEvidence=no-children, got %+v", inspectRes.Process["childProcessEvidence"])
	}
	if inspectRes.Process["idleShellProven"] != true {
		t.Fatalf("expected idleShellProven=true, got %+v", inspectRes.Process["idleShellProven"])
	}
	if cmdLines, ok := inspectRes.Process["foregroundCommandLines"].([]any); !ok || len(cmdLines) != 0 {
		t.Fatalf("expected empty foregroundCommandLines slice, got %#v", inspectRes.Process["foregroundCommandLines"])
	}
	evidence, ok := inspectRes.Process["foregroundProcessEvidence"].(map[string]any)
	if !ok {
		t.Fatalf("expected foregroundProcessEvidence map, got %#v", inspectRes.Process["foregroundProcessEvidence"])
	}
	if evidence["verdict"] != "live" || evidence["ptyId"] != "term-a" || evidence["ptyIncarnationId"] != "1" {
		t.Fatalf("unexpected foregroundProcessEvidence: %+v", evidence)
	}

	// Matching expectedIncarnationId (string and number) succeeds; stale fails closed.
	callFacadeOK(t, ctx, r, "terminal.inspectProcess", map[string]any{
		"terminal":              "term-a",
		"expectedIncarnationId": "1",
	})
	callFacadeOK(t, ctx, r, "terminal.inspectProcess", map[string]any{
		"terminal":              "term-a",
		"expectedIncarnationId": 1,
	})
	staleResp := callFacadeRaw(ctx, r, "terminal.inspectProcess", map[string]any{
		"terminal":              "term-a",
		"expectedIncarnationId": "99",
	})
	if staleResp.OK != nil && *staleResp.OK {
		t.Fatal("expected stale expectedIncarnationId to be rejected")
	}

	// Closing tab-b (via session.tabs.close -> closeTab, which holds activeTerm) removes term-b
	// from default terminal.list, keeps it available via includeExited:true, promotes activeTerm
	// to term-a, and keeps inspectProcess({"terminal": "term-a"}) working.
	var tabARes, tabBRes struct {
		Tab map[string]any `json:"tab"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktree":  "wt-1",
		"tabId":     "tab-a-real",
		"sessionId": "term-a-real",
		"inMemory":  true,
		"title":     "Tab A",
	}), &tabARes); err != nil {
		t.Fatalf("unmarshal tabARes: %v", err)
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktree":  "wt-1",
		"tabId":     "tab-b-real",
		"sessionId": "term-b-real",
		"inMemory":  true,
		"title":     "Tab B",
	}), &tabBRes); err != nil {
		t.Fatalf("unmarshal tabBRes: %v", err)
	}
	tabAID, _ := tabARes.Tab["id"].(string)
	tabBID, _ := tabBRes.Tab["id"].(string)
	ptyAID, _ := tabARes.Tab["ptyId"].(string)
	ptyBID, _ := tabBRes.Tab["ptyId"].(string)
	callFacadeOK(t, ctx, r, "session.tabs.close", map[string]any{
		"worktree": "wt-1",
		"tabId":    tabBID,
	})
	_ = tabAID

	var listRes struct {
		Terminals []terminalSnapshotWithHandles `json:"terminals"`
		Count     int                           `json:"count"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.list", nil), &listRes); err != nil {
		t.Fatalf("unmarshal terminal.list: %v", err)
	}
	foundA := false
	foundB := false
	for _, tm := range listRes.Terminals {
		if tm.SessionID == ptyAID {
			foundA = true
		}
		if tm.SessionID == ptyBID {
			foundB = true
		}
	}
	if !foundA || foundB {
		t.Fatalf("expected %s present and closed %s excluded in terminal.list, got %+v", ptyAID, ptyBID, listRes)
	}

	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.list", map[string]any{"includeExited": true}), &listRes); err != nil {
		t.Fatalf("unmarshal terminal.list(includeExited): %v", err)
	}
	foundBWithExited := false
	for _, tm := range listRes.Terminals {
		if tm.SessionID == ptyBID {
			foundBWithExited = true
		}
	}
	if !foundBWithExited {
		t.Fatalf("expected closed %s present in terminal.list with includeExited=true, got %+v", ptyBID, listRes)
	}

	var activeRes struct {
		Found     bool   `json:"found"`
		SessionID string `json:"sessionId"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.resolveActive", nil), &activeRes); err != nil {
		t.Fatalf("unmarshal resolveActive: %v", err)
	}
	if !activeRes.Found || activeRes.SessionID != ptyAID {
		t.Fatalf("expected active terminal promoted to %s after closing %s, got %+v", ptyAID, tabBID, activeRes)
	}

	afterCloseInspect := callFacadeOK(t, ctx, r, "terminal.inspectProcess", map[string]any{
		"terminal": ptyAID,
	})
	if err := json.Unmarshal(afterCloseInspect, &inspectRes); err != nil {
		t.Fatalf("unmarshal inspectProcess after close: %v", err)
	}
	if inspectRes.SessionID != ptyAID || inspectRes.Process == nil {
		t.Fatalf("expected inspectProcess for %s to succeed after %s closed, got %s", ptyAID, tabBID, afterCloseInspect)
	}

	// terminal.closeTab also excludes its closed terminal from default terminal.list.
	callFacadeOK(t, ctx, r, "terminal.create", map[string]any{
		"sessionId":  "term-c",
		"worktreeId": "wt-1",
		"tabId":      "tab-c",
		"shell":      "/bin/bash",
		"cwd":        t.TempDir(),
		"inMemory":   true,
	})
	callFacadeOK(t, ctx, r, "terminal.closeTab", map[string]any{"tabId": "tab-c"})
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.list", nil), &listRes); err != nil {
		t.Fatalf("unmarshal terminal.list after terminal.closeTab: %v", err)
	}
	for _, tm := range listRes.Terminals {
		if tm.SessionID == "term-c" {
			t.Fatalf("expected closed term-c excluded from terminal.list after terminal.closeTab, got %+v", listRes)
		}
	}
}

func TestFacadeTerminalUISplitAndTwoTerminalInputRouting(t *testing.T) {
	d, ctx := startTestDaemonWithTerminalUI(t)
	r := d.router

	// 1. Create initial terminal tab in worktree wt-split.
	var created struct {
		Tab struct {
			ID     string `json:"id"`
			LeafID string `json:"leafId"`
		} `json:"tab"`
		Terminal struct {
			Handle string `json:"handle"`
		} `json:"terminal"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.createTerminal", map[string]any{
		"worktreeId": "wt-split",
		"cwd":        t.TempDir(),
		"inMemory":   true,
	}), &created); err != nil {
		t.Fatalf("unmarshal createTerminal: %v", err)
	}
	term1 := created.Terminal.Handle
	tabID := created.Tab.ID
	leaf1 := created.Tab.LeafID
	if term1 == "" || tabID == "" || leaf1 == "" {
		t.Fatalf("expected handle, tabId, leafId, got %+v", created)
	}

	// 2. Split via upstream { terminal, direction: "vertical" } contract.
	var splitRes struct {
		Split struct {
			Handle        string `json:"handle"`
			TabID         string `json:"tabId"`
			PaneRuntimeID int    `json:"paneRuntimeId"`
			LeafID        string `json:"leafId"`
		} `json:"split"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.split", map[string]any{
		"terminal":  term1,
		"direction": "vertical",
	}), &splitRes); err != nil {
		t.Fatalf("unmarshal terminal.split: %v", err)
	}
	term2 := splitRes.Split.Handle
	leaf2 := splitRes.Split.LeafID
	if term2 == "" || term2 == term1 || splitRes.Split.TabID != tabID || leaf2 == "" || leaf2 == leaf1 {
		t.Fatalf("unexpected split response: %+v", splitRes)
	}

	// 3. session.tabs.list must project BOTH leaves sharing parentTabId & split parentLayout.
	var snap struct {
		Tabs []struct {
			ID           string         `json:"id"`
			ParentTabID  string         `json:"parentTabId"`
			LeafID       string         `json:"leafId"`
			PtyID        string         `json:"ptyId"`
			Terminal     string         `json:"terminal"`
			ParentLayout map[string]any `json:"parentLayout"`
		} `json:"tabs"`
		TabGroups []struct {
			TabOrder []string `json:"tabOrder"`
		} `json:"tabGroups"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.list", map[string]any{"worktreeId": "wt-split"}), &snap); err != nil {
		t.Fatalf("unmarshal session.tabs.list: %v", err)
	}
	if len(snap.Tabs) != 2 {
		t.Fatalf("expected 2 projected terminal leaves for split tab, got %d: %+v", len(snap.Tabs), snap.Tabs)
	}
	if len(snap.TabGroups) != 1 || len(snap.TabGroups[0].TabOrder) != 1 || snap.TabGroups[0].TabOrder[0] != tabID {
		t.Fatalf("expected single parent tab in tabOrder, got %+v", snap.TabGroups)
	}
	seenPtys := map[string]bool{}
	for _, tb := range snap.Tabs {
		if tb.ParentTabID != tabID {
			t.Fatalf("expected parentTabId=%s, got %+v", tabID, tb)
		}
		seenPtys[tb.Terminal] = true
		root, _ := tb.ParentLayout["root"].(map[string]any)
		if root["type"] != "split" {
			t.Fatalf("expected split root in parentLayout, got %+v", tb.ParentLayout)
		}
	}
	if !seenPtys[term1] || !seenPtys[term2] {
		t.Fatalf("expected both %s and %s in projected tabs, got %+v", term1, term2, seenPtys)
	}

	// 4. terminal.send using upstream { terminal, text, enter } targets each terminal independently.
	var sendRes struct {
		Send struct {
			Handle       string `json:"handle"`
			Accepted     bool   `json:"accepted"`
			BytesWritten int    `json:"bytesWritten"`
		} `json:"send"`
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.send", map[string]any{
		"terminal": term1,
		"text":     "FIRST_INPUT",
		"enter":    true,
	}), &sendRes); err != nil {
		t.Fatalf("unmarshal terminal.send term1: %v", err)
	}
	if !sendRes.Send.Accepted || sendRes.Send.Handle != term1 || sendRes.Send.BytesWritten != len("FIRST_INPUT\r") {
		t.Fatalf("unexpected terminal.send term1 result: %+v", sendRes)
	}
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "terminal.send", map[string]any{
		"terminal": term2,
		"text":     "SECOND_INPUT",
		"enter":    true,
	}), &sendRes); err != nil {
		t.Fatalf("unmarshal terminal.send term2: %v", err)
	}
	if !sendRes.Send.Accepted || sendRes.Send.Handle != term2 || sendRes.Send.BytesWritten != len("SECOND_INPUT\r") {
		t.Fatalf("unexpected terminal.send term2 result: %+v", sendRes)
	}

	// 5. Closing the second split pane collapses the tab cleanly back to term1.
	callFacadeOK(t, ctx, r, "terminal.close", map[string]any{"terminal": term2})
	if err := json.Unmarshal(callFacadeOK(t, ctx, r, "session.tabs.list", map[string]any{"worktreeId": "wt-split"}), &snap); err != nil {
		t.Fatalf("unmarshal session.tabs.list after close: %v", err)
	}
	if len(snap.Tabs) != 1 || snap.Tabs[0].Terminal != term1 {
		t.Fatalf("expected single surviving leaf %s after closing split pane %s, got %+v", term1, term2, snap.Tabs)
	}
}
