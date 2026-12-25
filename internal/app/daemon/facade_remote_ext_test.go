package daemon

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/runtime/plugins"
	"github.com/Code000-211/GORCA/internal/ext/runtime/skills"
	"github.com/Code000-211/GORCA/internal/rpc"
)

var remoteExtExpectedCounts = map[string]int{
	"plugins":            27,
	"mcpServers":         23,
	"skills":             18,
	"ssh":                10,
	"orcad":              8,
	"host":               8,
	"managedServer":      7,
	"managedRuntime":     4,
	"runtime":            6,
	"runtimeEnvironment": 1,
	"environment":        1,
	"mobileWeb":          5,
	"mobileRelay":        4,
	"pairedServerAsks":   4,
	"network":            2,
	"updater":            5,
}

func newRemoteExtTestDaemon(t *testing.T) (*Daemon, *rpc.Router, context.Context) {
	t.Helper()
	if !strings.HasPrefix(os.Getenv("HOME"), os.TempDir()) {
		t.Setenv("HOME", t.TempDir())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	sockDir, err := os.MkdirTemp("/tmp", "orca-rext-*")
	if err != nil {
		t.Fatalf("mkdirtemp sockdir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	webRoot := t.TempDir()
	writeTestMobileWebBundle(t, webRoot)

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.WebRoot = webRoot
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-machine-rext"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	r := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  d.runtimeID,
		SourceID:   cfg.SourceID,
		AppVersion: cfg.AppVersion,
		GraphStatus: func() string {
			return string(d.lifecycleState())
		},
	})
	for _, method := range contracts.RPCMethods {
		if method == "status.get" {
			continue
		}
		r.Register(method, notImplementedHandler(method))
	}
	d.registerRemoteExtDomainFacades(r)
	return d, r, ctx
}

func callExtOK(t *testing.T, ctx context.Context, r *rpc.Router, method string, params any) map[string]any {
	t.Helper()
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			t.Fatalf("marshal %s params: %v", method, err)
		}
		raw = b
	}
	resp := r.HandleRPC(ctx, contracts.RPCRequest{
		ID:     "rext-" + method,
		Method: method,
		Params: raw,
	})
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("rpc %s failed: %+v", method, resp.Error)
	}
	var out map[string]any
	if len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, &out); err != nil {
			t.Fatalf("unmarshal %s result: %v (%s)", method, err, string(resp.Result))
		}
	}
	return out
}

func callExtErr(t *testing.T, ctx context.Context, r *rpc.Router, method string, params any) *contracts.RPCError {
	t.Helper()
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			t.Fatalf("marshal %s params: %v", method, err)
		}
		raw = b
	}
	resp := r.HandleRPC(ctx, contracts.RPCRequest{
		ID:     "rext-err-" + method,
		Method: method,
		Params: raw,
	})
	if resp.OK != nil && *resp.OK {
		t.Fatalf("expected rpc %s to fail, got ok result: %s", method, string(resp.Result))
	}
	if resp.Error == nil {
		t.Fatalf("expected rpc %s error object", method)
	}
	if resp.Error.Code == "not_implemented" || resp.Error.Code == contracts.ErrMethodNotFound.Error() {
		t.Fatalf("rpc %s returned forbidden code %q: %+v", method, resp.Error.Code, resp.Error)
	}
	return resp.Error
}

func TestFacadeRemoteExtAll133RegisteredZeroNotImplemented(t *testing.T) {
	_, r, ctx := newRemoteExtTestDaemon(t)

	counts := make(map[string]int, len(remoteExtExpectedCounts))
	total := 0
	for _, method := range contracts.RPCMethods {
		ns, _, ok := strings.Cut(method, ".")
		if !ok {
			continue
		}
		if _, assigned := remoteExtExpectedCounts[ns]; !assigned {
			continue
		}
		counts[ns]++
		total++
		resp := r.HandleRPC(ctx, contracts.RPCRequest{
			ID:     "cov-" + method,
			Method: method,
		})
		if resp.Error != nil && resp.Error.Code == contracts.ErrMethodNotFound.Error() {
			t.Fatalf("method %q returned method_not_found", method)
		}
		if resp.Error != nil && resp.Error.Code == "not_implemented" {
			t.Fatalf("method %q still returned not_implemented: %+v", method, resp.Error)
		}
	}

	if total != 133 {
		t.Fatalf("expected 133 assigned catalog methods, got %d", total)
	}
	for ns, want := range remoteExtExpectedCounts {
		if got := counts[ns]; got != want {
			t.Fatalf("namespace %q: expected %d methods, got %d", ns, want, got)
		}
	}
}

func TestFacadeRemoteExtWorkflows(t *testing.T) {
	d, r, ctx := newRemoteExtTestDaemon(t)

	// --- plugins (27) ---
	pluginDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(pluginDir, "panel.html"), []byte("<h1>Plugin Panel</h1>"), 0o600); err != nil {
		t.Fatal(err)
	}
	callExtOK(t, ctx, r, "plugins.catalogAdd", map[string]any{"id": "demo-plug", "name": "Demo", "version": "1.0.0"})
	catRes := callExtOK(t, ctx, r, "plugins.catalogList", nil)
	if catRes["count"].(float64) != 1 {
		t.Fatalf("expected 1 catalog entry, got %+v", catRes)
	}
	callExtOK(t, ctx, r, "plugins.install", map[string]any{"pluginId": "demo-plug", "name": "Demo", "version": "1.0.0", "rootDir": pluginDir})
	callExtOK(t, ctx, r, "plugins.list", nil)
	callExtOK(t, ctx, r, "plugins.consent", map[string]any{"pluginId": "demo-plug", "capabilities": []string{"fs.read"}, "granted": true})
	callExtErr(t, ctx, r, "plugins.consent", map[string]any{"pluginId": "demo-plug", "capabilities": []string{"bogus.cap"}})
	callExtOK(t, ctx, r, "plugins.setEnabled", map[string]any{"pluginId": "demo-plug", "enabled": false})
	callExtOK(t, ctx, r, "plugins.update", map[string]any{"pluginId": "demo-plug", "version": "1.1.0"})
	callExtOK(t, ctx, r, "plugins.devLoad", map[string]any{"pluginId": "demo-dev", "rootDir": pluginDir})
	callExtOK(t, ctx, r, "plugins.devHook", map[string]any{"pluginId": "demo-dev", "hook": "onBoot"})
	callExtOK(t, ctx, r, "plugins.devEmit", map[string]any{"pluginId": "demo-dev", "event": "ready", "payload": map[string]any{"ok": true}})
	callExtOK(t, ctx, r, "plugins.devInspect", map[string]any{"pluginId": "demo-dev"})
	callExtOK(t, ctx, r, "plugins.getLogs", map[string]any{"pluginId": "demo-dev", "limit": 10})
	callExtOK(t, ctx, r, "plugins.open", map[string]any{"pluginId": "demo-plug", "panelId": "main"})
	callExtOK(t, ctx, r, "plugins.panelAction", map[string]any{"pluginId": "demo-plug", "panelId": "main", "action": "click"})
	panel := callExtOK(t, ctx, r, "plugins.readPanelEntry", map[string]any{"pluginId": "demo-plug", "entry": "panel.html"})
	if !strings.Contains(panel["content"].(string), "Plugin Panel") {
		t.Fatalf("unexpected panel entry content: %+v", panel)
	}
	callExtErr(t, ctx, r, "plugins.readPanelEntry", map[string]any{"pluginId": "demo-plug", "entry": "../secret"})
	callExtOK(t, ctx, r, "plugins.refresh", nil)
	callExtOK(t, ctx, r, "plugins.shot", map[string]any{"pluginId": "demo-plug"})
	callExtOK(t, ctx, r, "plugins.shotChrome", map[string]any{"target": "toolbar"})
	callExtOK(t, ctx, r, "plugins.shotEditor", map[string]any{"target": "main"})
	callExtOK(t, ctx, r, "plugins.shotReplay", map[string]any{"steps": []string{"open", "click"}})
	callExtOK(t, ctx, r, "plugins.setSystemEnabled", map[string]any{"enabled": true})
	callExtOK(t, ctx, r, "plugins.devUnload", map[string]any{"pluginId": "demo-dev"})
	callExtOK(t, ctx, r, "plugins.uninstall", map[string]any{"pluginId": "demo-plug"})
	callExtOK(t, ctx, r, "plugins.catalogRemove", map[string]any{"id": "demo-plug"})

	// --- mcpServers (23) ---
	callExtOK(t, ctx, r, "mcpServers.add", map[string]any{"name": "srv1", "transport": "stdio"})
	callExtOK(t, ctx, r, "mcpServers.list", nil)
	callExtOK(t, ctx, r, "mcpServers.details", map[string]any{"name": "srv1"})
	callExtOK(t, ctx, r, "mcpServers.copy", map[string]any{"name": "srv1", "targetName": "srv2"})
	callExtOK(t, ctx, r, "mcpServers.move", map[string]any{"name": "srv2", "targetName": "srv3", "workspaces": []string{"ws-a"}})
	callExtOK(t, ctx, r, "mcpServers.setAgentEnabled", map[string]any{"name": "srv1", "agent": "opencode2", "enabled": true})
	callExtOK(t, ctx, r, "mcpServers.setSharedProcess", map[string]any{"name": "srv1", "shared": true})
	callExtOK(t, ctx, r, "mcpServers.setWorkspaces", map[string]any{"name": "srv1", "workspaces": []string{"ws-1"}})
	callExtOK(t, ctx, r, "mcpServers.update", map[string]any{"name": "srv1", "disabled": false})
	callExtOK(t, ctx, r, "mcpServers.discover", nil)
	paste := callExtOK(t, ctx, r, "mcpServers.previewPaste", map[string]any{"raw": `{"mcpServers":{"srv1":{"command":"echo"}}}`})
	if valid, _ := paste["valid"].(bool); !valid {
		t.Fatalf("expected valid previewPaste, got %+v", paste)
	}
	callExtOK(t, ctx, r, "mcpServers.problems", nil)
	callExtOK(t, ctx, r, "mcpServers.cancelProblems", nil)
	callExtOK(t, ctx, r, "mcpServers.sessions.stale", nil)
	callExtOK(t, ctx, r, "mcpServers.sessions.restart", map[string]any{"name": "srv1"})
	callExtOK(t, ctx, r, "mcpServers.signIn.start", map[string]any{"name": "srv1"})
	waitRes := callExtOK(t, ctx, r, "mcpServers.signIn.wait", map[string]any{"name": "srv1"})
	if waitRes["state"] != "pending" {
		t.Fatalf("expected pending sign-in, got %+v", waitRes)
	}
	callExtOK(t, ctx, r, "mcpServers.signIn.finish", map[string]any{"name": "srv1"})
	callExtOK(t, ctx, r, "mcpServers.signIn.cancel", map[string]any{"name": "srv1"})
	callExtOK(t, ctx, r, "mcpServers.signOut", map[string]any{"name": "srv1"})
	callExtOK(t, ctx, r, "mcpServers.agentFiles.allow", map[string]any{"agent": "claude", "allow": true})
	callExtOK(t, ctx, r, "mcpServers.remove", map[string]any{"name": "srv3"})
	callExtOK(t, ctx, r, "mcpServers.remove", map[string]any{"name": "srv1"})

	// Verify upstream DTO contract for mcpServers.{add,list,discover,details,remove}.
	addedConfig := callExtOK(t, ctx, r, "mcpServers.add", map[string]any{
		"config": map[string]any{
			"name":      "upstream-srv",
			"command":   "",
			"args":      []string{},
			"env":       []map[string]any{{"key": "API_TOKEN", "value": "secret-123"}},
		},
		"workspaces": map[string]any{
			"later": false,
			"on":    []string{"repo-1"},
			"off":   []string{},
		},
	})
	srvView, ok := addedConfig["server"].(map[string]any)
	if !ok {
		t.Fatalf("expected server view object, got %+v", addedConfig)
	}
	srvID, _ := srvView["id"].(string)
	if len(srvID) < 8 || srvView["name"] != "upstream-srv" || srvView["transport"] != "command" || srvView["remote"] != false {
		t.Fatalf("unexpected McpServerView from mcpServers.add: %+v", srvView)
	}
	if _, ok := srvView["agentsOff"].([]any); !ok {
		t.Fatalf("expected agentsOff array, got %+v", srvView["agentsOff"])
	}
	wsObj, ok := srvView["workspaces"].(map[string]any)
	if !ok || wsObj["later"] != false {
		t.Fatalf("expected workspaces object, got %+v", srvView["workspaces"])
	}
	listRes := callExtOK(t, ctx, r, "mcpServers.list", nil)
	if listServers, ok := listRes["servers"].([]any); !ok || len(listServers) == 0 {
		t.Fatalf("expected non-empty McpServerView[] in mcpServers.list, got %+v", listRes["servers"])
	}
	agentFiles, ok := listRes["agentFiles"].(map[string]any)
	if !ok {
		t.Fatalf("expected agentFiles map in mcpServers.list, got %+v", listRes["agentFiles"])
	}
	for _, k := range []string{"grok", "cursor", "droid", "antigravity"} {
		if _, has := agentFiles[k].(bool); !has {
			t.Fatalf("expected boolean agentFiles[%q], got %+v", k, agentFiles)
		}
	}
	discRes := callExtOK(t, ctx, r, "mcpServers.discover", nil)
	if discServers, ok := discRes["servers"].([]any); !ok || discServers == nil {
		t.Fatalf("expected non-nil servers array in mcpServers.discover, got %+v", discRes)
	}
	detByID := callExtOK(t, ctx, r, "mcpServers.details", map[string]any{"id": srvID})
	if detByID["id"] != srvID {
		t.Fatalf("expected details id=%s, got %+v", srvID, detByID)
	}
	if ver, _ := detByID["version"].(string); len(ver) != 64 {
		t.Fatalf("expected 64-char sha256 version in details, got %q", ver)
	}
	callExtOK(t, ctx, r, "mcpServers.agentFiles.allow", map[string]any{"agent": "grok", "allowed": true})
	callExtOK(t, ctx, r, "mcpServers.setSharedProcess", map[string]any{"id": srvID, "enabled": true})
	callExtOK(t, ctx, r, "mcpServers.remove", map[string]any{"id": srvID})

	// --- skills (18) ---
	skillSrc := filepath.Join(t.TempDir(), "hello-skill")
	if err := os.MkdirAll(skillSrc, 0o700); err != nil {
		t.Fatal(err)
	}
	skillMD := "---\nname: hello-skill\ndescription: A test skill\n---\n\n# Hello\n"
	if err := os.WriteFile(filepath.Join(skillSrc, skills.SkillFilename), []byte(skillMD), 0o600); err != nil {
		t.Fatal(err)
	}
	zipPath := filepath.Join(t.TempDir(), "hello-skill.zip")
	if err := skills.CreateZip(skillSrc, zipPath); err != nil {
		t.Fatalf("CreateZip: %v", err)
	}
	zipBytes, err := os.ReadFile(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	up := callExtOK(t, ctx, r, "skills.beginUpload", map[string]any{"name": "hello-skill", "filename": "hello-skill.zip", "totalBytes": len(zipBytes)})
	upID := up["uploadId"].(string)
	callExtOK(t, ctx, r, "skills.uploadChunk", map[string]any{"uploadId": upID, "base64": base64.StdEncoding.EncodeToString(zipBytes)})
	callExtOK(t, ctx, r, "skills.commitUpload", map[string]any{"uploadId": upID, "overwrite": true})
	callExtOK(t, ctx, r, "skills.listManagedInstalls", nil)
	callExtOK(t, ctx, r, "skills.discover", nil)
	prevDel := callExtOK(t, ctx, r, "skills.previewDelete", map[string]any{"name": "hello-skill"})
	if exists, _ := prevDel["exists"].(bool); !exists {
		t.Fatalf("expected installed skill to exist in previewDelete, got %+v", prevDel)
	}
	callExtOK(t, ctx, r, "skills.share", map[string]any{"name": "hello-skill"})
	callExtOK(t, ctx, r, "skills.autoUpdateBundledOrca", map[string]any{"enabled": true})
	plan := callExtOK(t, ctx, r, "skills.planBundledOrca", map[string]any{"targetRoots": []string{t.TempDir()}})
	callExtOK(t, ctx, r, "skills.executeBundledOrca", map[string]any{"planId": plan["planId"]})
	callExtOK(t, ctx, r, "skills.previewInstall", map[string]any{"srcDir": skillSrc})
	callExtOK(t, ctx, r, "skills.getInstallProgress", nil)
	callExtOK(t, ctx, r, "skills.cancelInstall", map[string]any{"name": "hello-skill"})
	callExtOK(t, ctx, r, "skills.removeInstall", map[string]any{"name": "hello-skill"})
	callExtOK(t, ctx, r, "skills.install", map[string]any{"srcDir": skillSrc, "overwrite": true})
	callExtOK(t, ctx, r, "skills.delete", map[string]any{"name": "hello-skill"})
	callExtOK(t, ctx, r, "skills.installBundle", map[string]any{"srcDirs": []string{skillSrc}, "overwrite": true})
	callExtOK(t, ctx, r, "skills.delete", map[string]any{"name": "hello-skill"})
	up2 := callExtOK(t, ctx, r, "skills.beginUpload", map[string]any{"name": "cancel-me", "filename": "cancel.zip"})
	callExtOK(t, ctx, r, "skills.cancelUpload", map[string]any{"uploadId": up2["uploadId"]})

	// --- ssh (10) ---
	addSSH := callExtOK(t, ctx, r, "ssh.addTarget", map[string]any{"id": "box1", "label": "Dev Box", "host": "dev.example.com", "user": "root"})
	if addSSH["status"] != "disconnected" {
		t.Fatalf("unexpected ssh status: %+v", addSSH)
	}
	callExtOK(t, ctx, r, "ssh.listTargets", nil)
	callExtOK(t, ctx, r, "ssh.listEditableTargets", nil)
	callExtOK(t, ctx, r, "ssh.listTargetSummaries", nil)
	callExtOK(t, ctx, r, "ssh.getState", map[string]any{"targetId": "box1"})
	callExtOK(t, ctx, r, "ssh.updateTarget", map[string]any{"targetId": "box1", "label": "Dev Box 2"})
	callExtErr(t, ctx, r, "ssh.browseDir", map[string]any{"targetId": "box1", "path": "/tmp"})
	callExtOK(t, ctx, r, "ssh.removeTarget", map[string]any{"targetId": "box1"})
	removed := callExtOK(t, ctx, r, "ssh.listRemovedTargetLabels", nil)
	if removed["count"].(float64) != 1 {
		t.Fatalf("expected 1 removed ssh label, got %+v", removed)
	}

	// --- orcad (8) ---
	callExtOK(t, ctx, r, "orcad.terminalCensus", nil)
	mig := callExtOK(t, ctx, r, "orcad.migration.stageCatalog", map[string]any{"ref": "ref-1"})
	migID := mig["id"].(string)
	callExtOK(t, ctx, r, "orcad.migration.stageSnapshotChunk", map[string]any{"id": migID, "data": "snap"})
	callExtOK(t, ctx, r, "orcad.migration.stageBlobChunk", map[string]any{"id": migID, "blobId": "b1", "data": "blob"})
	callExtOK(t, ctx, r, "orcad.migration.catalogState", nil)
	callExtOK(t, ctx, r, "orcad.migration.commitCatalog", map[string]any{"id": migID})
	mig2 := callExtOK(t, ctx, r, "orcad.migration.stageCatalog", map[string]any{"ref": "ref-2"})
	callExtOK(t, ctx, r, "orcad.migration.abortCatalog", map[string]any{"id": mig2["id"]})
	callExtOK(t, ctx, r, "orcad.migration.stageCatalog", map[string]any{"ref": "ref-3"})
	abortRef := callExtOK(t, ctx, r, "orcad.migration.abortCatalogByReference", map[string]any{"ref": "ref-3"})
	if abortRef["aborted"].(float64) != 1 {
		t.Fatalf("expected 1 aborted migration by ref, got %+v", abortRef)
	}

	// --- host (8) ---
	callExtOK(t, ctx, r, "host.platform", nil)
	for _, m := range []string{"host.pwsh.isAvailable", "host.gitBash.isAvailable", "host.wsl.isAvailable"} {
		resp := r.HandleRPC(ctx, contracts.RPCRequest{ID: "rext-" + m, Method: m})
		if resp.OK == nil || !*resp.OK {
			t.Fatalf("rpc %s failed: %+v", m, resp.Error)
		}
		var avail bool
		if err := json.Unmarshal(resp.Result, &avail); err != nil {
			t.Fatalf("rpc %s must return bare bool, got %s (%v)", m, string(resp.Result), err)
		}
		if m == "host.wsl.isAvailable" && avail {
			t.Fatalf("expected host.wsl.isAvailable == false, got true")
		}
	}
	{
		resp := r.HandleRPC(ctx, contracts.RPCRequest{ID: "rext-host.wsl.listDistros", Method: "host.wsl.listDistros"})
		if resp.OK == nil || !*resp.OK {
			t.Fatalf("rpc host.wsl.listDistros failed: %+v", resp.Error)
		}
		if strings.TrimSpace(string(resp.Result)) != "[]" {
			t.Fatalf("expected bare [] from host.wsl.listDistros, got %s", string(resp.Result))
		}
		var distros []string
		if err := json.Unmarshal(resp.Result, &distros); err != nil || distros == nil {
			t.Fatalf("expected non-nil []string from host.wsl.listDistros, got %s (%v)", string(resp.Result), err)
		}
	}
	callExtOK(t, ctx, r, "host.peerDesktops", nil)
	callExtOK(t, ctx, r, "host.declareAccount", map[string]any{"accountId": "acc-1", "provider": "claude"})
	callExtOK(t, ctx, r, "host.declareClient", map[string]any{"clientId": "cli-1", "capabilities": []string{"v3"}})

	// --- managedServer (7) ---
	callExtOK(t, ctx, r, "managedServer.status", nil)
	callExtOK(t, ctx, r, "managedServer.forget", map[string]any{"serverId": "srv-a"})
	callExtOK(t, ctx, r, "managedServer.recover", nil)
	callExtOK(t, ctx, r, "managedServer.rollback", map[string]any{"targetVersion": "0.0.9"})
	callExtOK(t, ctx, r, "managedServer.update", map[string]any{"targetVersion": "0.2.0", "channel": "beta"})
	callExtOK(t, ctx, r, "managedServer.cancelStop", map[string]any{"receiptId": "rcpt-ext-1"})

	// --- managedRuntime (4) ---
	callExtOK(t, ctx, r, "managedRuntime.install", map[string]any{"id": "rt-1", "version": "1.0.0"})
	callExtOK(t, ctx, r, "managedRuntime.subscribe", map[string]any{"id": "rt-1"})
	callExtOK(t, ctx, r, "managedRuntime.cancel", map[string]any{"id": "rt-1"})
	callExtOK(t, ctx, r, "managedRuntime.remove", map[string]any{"id": "rt-1"})

	// --- runtime (6) ---
	callExtOK(t, ctx, r, "runtime.automaticWork.status", nil)
	callExtOK(t, ctx, r, "runtime.automaticWork.resume", map[string]any{"reason": "test"})
	callExtOK(t, ctx, r, "runtime.clientCapabilities.update", map[string]any{"capabilities": []string{"cap-a"}})
	claim1 := callExtOK(t, ctx, r, "runtime.clientEvents.claimLegacyJournalRetirement", map[string]any{"claimId": "cl-1"})
	if already, _ := claim1["alreadyClaimed"].(bool); already {
		t.Fatalf("first claim should not be alreadyClaimed")
	}
	claim2 := callExtOK(t, ctx, r, "runtime.clientEvents.claimLegacyJournalRetirement", map[string]any{"claimId": "cl-1"})
	if already, _ := claim2["alreadyClaimed"].(bool); !already {
		t.Fatalf("second claim should be alreadyClaimed")
	}
	sub := callExtOK(t, ctx, r, "runtime.clientEvents.subscribe", map[string]any{"topics": []string{"pty.event"}})
	callExtOK(t, ctx, r, "runtime.clientEvents.unsubscribe", map[string]any{"subscriptionId": sub["subscriptionId"]})

	// --- runtimeEnvironment (1) & environment (1) ---
	callExtErr(t, ctx, r, "runtimeEnvironment.wakeRecipeVm", nil)
	doc := callExtOK(t, ctx, r, "environment.doctor", nil)
	if healthy, _ := doc["healthy"].(bool); !healthy {
		t.Fatalf("expected healthy doctor report, got %+v", doc)
	}

	// --- mobileWeb (5) ---
	man := callExtOK(t, ctx, r, "mobileWeb.bundle.manifest", nil)
	manifestObj, ok := man["manifest"].(map[string]any)
	if !ok {
		t.Fatalf("expected manifest object, got %+v", man)
	}
	buildID, _ := manifestObj["buildId"].(string)
	if buildID == "" {
		t.Fatalf("expected non-empty buildId in manifest: %+v", manifestObj)
	}
	chunk := callExtOK(t, ctx, r, "mobileWeb.bundle.chunk", map[string]any{"buildId": buildID, "path": "index.html", "offset": 0})
	rawChunk, _ := base64.StdEncoding.DecodeString(chunk["dataBase64"].(string))
	if string(rawChunk) != "<html>orca-mobile</html>" {
		t.Fatalf("unexpected mobileWeb chunk: %q", string(rawChunk))
	}
	rng := callExtOK(t, ctx, r, "mobileWeb.bundle.range", map[string]any{"buildId": buildID, "path": "index.html", "offset": 0})
	if rng["encoding"] != "identity" && rng["encoding"] != "gzip" {
		t.Fatalf("expected identity or gzip encoding, got %+v", rng)
	}
	br := callExtOK(t, ctx, r, "mobileWeb.bundle.brotliRange", map[string]any{"buildId": buildID, "path": "app.js", "offset": 0})
	rawBr, _ := base64.StdEncoding.DecodeString(br["dataBase64"].(string))
	if string(rawBr) != "fake-br-bytes" {
		t.Fatalf("unexpected brotliRange payload: %q", string(rawBr))
	}
	loc := callExtOK(t, ctx, r, "mobileWeb.bundle.localeCatalog", map[string]any{"locale": "en"})
	cat, _ := loc["catalog"].(map[string]any)
	if cat["hello"] != "world" {
		t.Fatalf("expected en locale catalog, got %+v", loc)
	}
	callExtErr(t, ctx, r, "mobileWeb.bundle.chunk", map[string]any{"buildId": buildID, "path": "../etc/passwd", "offset": 0})

	// --- mobileRelay (4) ---
	callExtOK(t, ctx, r, "mobileRelay.hosts.list", nil)
	epochBefore := d.relayEpochs.Current()
	callExtOK(t, ctx, r, "mobileRelay.hosts.unwatchRows", map[string]any{"instance": "inst-1", "rowIds": []string{"r1"}})
	if d.relayEpochs.Current() <= epochBefore {
		t.Fatalf("expected relay epoch to advance on unwatchRows")
	}
	callExtOK(t, ctx, r, "mobileRelay.hosts.worktrees", nil)
	callExtOK(t, ctx, r, "mobileRelay.projectSections", nil)

	// --- pairedServerAsks (4) ---
	callExtOK(t, ctx, r, "pairedServerAsks.setServerAccess", map[string]any{"serverId": "peer-1", "access": "allow", "scopes": []string{"read"}})
	srvs := callExtOK(t, ctx, r, "pairedServerAsks.servers", nil)
	if srvs["count"].(float64) != 1 {
		t.Fatalf("expected 1 paired server, got %+v", srvs)
	}
	callExtOK(t, ctx, r, "pairedServerAsks.decide", map[string]any{"id": "ask-1", "decision": "allow", "byPerson": true})
	asks := callExtOK(t, ctx, r, "pairedServerAsks.list", nil)
	if asks["count"].(float64) != 1 {
		t.Fatalf("expected 1 ask, got %+v", asks)
	}

	// --- network (2) ---
	callExtOK(t, ctx, r, "network.portForward", map[string]any{"op": "list"})
	tun := callExtOK(t, ctx, r, "network.browserTunnel", map[string]any{"op": "open", "pageId": "p1", "targetUrl": "http://127.0.0.1:8080"})
	tunID := tun["tunnel"].(map[string]any)["id"].(string)
	callExtOK(t, ctx, r, "network.browserTunnel", map[string]any{"op": "list"})
	callExtOK(t, ctx, r, "network.browserTunnel", map[string]any{"op": "close", "id": tunID})

	// --- updater (5) ---
	callExtOK(t, ctx, r, "updater.getStatus", nil)
	callExtOK(t, ctx, r, "updater.check", map[string]any{"channel": "stable"})
	callExtOK(t, ctx, r, "updater.download", nil)
	callExtOK(t, ctx, r, "updater.install", nil)
	impact := callExtOK(t, ctx, r, "updater.restartImpact", nil)
	if safe, _ := impact["safeToRestart"].(bool); !safe {
		t.Fatalf("expected safeToRestart=true on idle daemon, got %+v", impact)
	}
}

func TestFacadeRemoteExtConcurrentSafety(t *testing.T) {
	_, r, ctx := newRemoteExtTestDaemon(t)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := "conc-" + string(rune('a'+idx))
			callExtOK(t, ctx, r, "plugins.catalogAdd", map[string]any{"id": id, "name": id})
			callExtOK(t, ctx, r, "plugins.catalogList", nil)
			callExtOK(t, ctx, r, "ssh.addTarget", map[string]any{"id": id, "host": "h.local"})
			callExtOK(t, ctx, r, "ssh.listTargets", nil)
			callExtOK(t, ctx, r, "mcpServers.add", map[string]any{"name": id})
			callExtOK(t, ctx, r, "mcpServers.list", nil)
			callExtOK(t, ctx, r, "mobileRelay.hosts.unwatchRows", map[string]any{"instance": id})
			callExtOK(t, ctx, r, "updater.restartImpact", nil)
			callExtOK(t, ctx, r, "environment.doctor", nil)
		}(i)
	}
	wg.Wait()
}

func TestFacadeRemoteExtManagedServerStopAsyncCleanReply(t *testing.T) {
	d, _, _ := newRemoteExtTestDaemon(t)

	conn, err := net.DialTimeout("unix", d.cfg.SocketPath, 2*time.Second)
	if err != nil {
		t.Fatalf("dial unix socket: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	tok := ""
	if meta := d.BootstrapMetadata(); meta.AuthToken != nil {
		tok = *meta.AuthToken
	}
	req := fmt.Sprintf(`{"id":"stop-async-1","authToken":%q,"method":"managedServer.stop","params":{"receiptId":"rcpt-async-1"}}`+"\n", tok)
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write managedServer.stop: %v", err)
	}
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		t.Fatalf("expected clean JSON reply without EOF, got err: %v", err)
	}
	var resp contracts.RPCResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		t.Fatalf("unmarshal reply %q: %v", string(line), err)
	}
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("expected ok managedServer.stop reply, got %+v (err=%+v)", resp, resp.Error)
	}

	// Daemon should stop asynchronously shortly after flushing reply.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if d.lifecycleState() == StateStopped {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected daemon to reach StateStopped after managedServer.stop, got %s", d.lifecycleState())
}

func TestFacadeRemoteExtSSHDialOptionsDefaults(t *testing.T) {
	fakeHome := t.TempDir()
	sshDir := filepath.Join(fakeHome, ".ssh")
	if err := os.MkdirAll(sshDir, 0o700); err != nil {
		t.Fatalf("mkdir .ssh: %v", err)
	}
	edKey := filepath.Join(sshDir, "id_ed25519")
	rsaKey := filepath.Join(sshDir, "id_rsa")
	defaultKH := filepath.Join(sshDir, "known_hosts")
	explicitKey := filepath.Join(sshDir, "custom_key")
	explicitKH := filepath.Join(sshDir, "custom_known_hosts")
	for _, f := range []string{edKey, rsaKey, defaultKH, explicitKey} {
		if err := os.WriteFile(f, []byte("placeholder"), 0o600); err != nil {
			t.Fatalf("write %s: %v", f, err)
		}
	}
	t.Setenv("HOME", fakeHome)
	t.Setenv("SSH_AUTH_SOCK", "/tmp/test-orca-ssh-agent.sock")

	// Defaults pick up SSH_AUTH_SOCK, existing ~/.ssh/id_ed25519, ~/.ssh/id_rsa, ~/.ssh/known_hosts.
	opts := buildSSHDialOptions("example.com", 22, "alice", "", "", 5*time.Second)
	if opts.Auth.AgentSocketPath != "/tmp/test-orca-ssh-agent.sock" {
		t.Fatalf("expected AgentSocketPath from SSH_AUTH_SOCK, got %q", opts.Auth.AgentSocketPath)
	}
	if len(opts.Auth.IdentityFiles) != 2 || opts.Auth.IdentityFiles[0] != edKey || opts.Auth.IdentityFiles[1] != rsaKey {
		t.Fatalf("unexpected default IdentityFiles: %+v", opts.Auth.IdentityFiles)
	}
	if len(opts.KnownHostsFiles) != 1 || opts.KnownHostsFiles[0] != defaultKH {
		t.Fatalf("unexpected default KnownHostsFiles: %+v", opts.KnownHostsFiles)
	}

	// Explicit identity + knownHostsFile are honored and deduplicated.
	opts2 := buildSSHDialOptions("example.com", 2222, "bob", "~/."+"ssh/custom_key", explicitKH, 5*time.Second)
	if len(opts2.Auth.IdentityFiles) != 3 || opts2.Auth.IdentityFiles[0] != explicitKey {
		t.Fatalf("expected explicit identity first, got %+v", opts2.Auth.IdentityFiles)
	}
	if len(opts2.KnownHostsFiles) != 1 || opts2.KnownHostsFiles[0] != explicitKH {
		t.Fatalf("expected explicit known_hosts, got %+v", opts2.KnownHostsFiles)
	}

	// Nonexistent explicit identity is omitted so BuildAuthMethods does not fail on missing file.
	opts3 := buildSSHDialOptions("example.com", 22, "bob", filepath.Join(sshDir, "does-not-exist"), "", 5*time.Second)
	for _, f := range opts3.Auth.IdentityFiles {
		if strings.Contains(f, "does-not-exist") {
			t.Fatalf("missing identity file should not be included: %+v", opts3.Auth.IdentityFiles)
		}
	}
}

func TestFacadeRemoteExtLocalPortForward(t *testing.T) {
	_, r, ctx := newRemoteExtTestDaemon(t)

	// Start a local echo server.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen echo: %v", err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				buf := make([]byte, 64)
				n, err := conn.Read(buf)
				if err == nil && n > 0 {
					_, _ = conn.Write(buf[:n])
				}
			}(c)
		}
	}()
	remotePort := ln.Addr().(*net.TCPAddr).Port

	started := callExtOK(t, ctx, r, "network.portForward", map[string]any{
		"op":         "start",
		"target":     "local",
		"direction":  "local",
		"remoteHost": "127.0.0.1",
		"remotePort": remotePort,
	})
	fwd := started["forward"].(map[string]any)
	fwdID := fwd["ID"].(string)
	localPort := int(fwd["LocalPort"].(float64))

	listed := callExtOK(t, ctx, r, "network.portForward", map[string]any{"op": "list"})
	if int(listed["count"].(float64)) < 1 {
		t.Fatalf("expected active forward in list, got %+v", listed)
	}

	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", localPort), 2*time.Second)
	if err != nil {
		t.Fatalf("dial forwarded port %d: %v", localPort, err)
	}
	_, _ = conn.Write([]byte("ping"))
	buf := make([]byte, 16)
	n, err := conn.Read(buf)
	_ = conn.Close()
	if err != nil || string(buf[:n]) != "ping" {
		t.Fatalf("expected echo 'ping', got %q err=%v", string(buf[:n]), err)
	}

	callExtOK(t, ctx, r, "network.portForward", map[string]any{"op": "stop", "id": fwdID})
	listedAfter := callExtOK(t, ctx, r, "network.portForward", map[string]any{"op": "list"})
	if int(listedAfter["count"].(float64)) != 0 {
		t.Fatalf("expected 0 active forwards after stop, got %+v", listedAfter)
	}
}

func TestFacadeRemoteExtPluginsSetEnabledAndCleanup(t *testing.T) {
	d, r, ctx := newRemoteExtTestDaemon(t)

	pluginDir := t.TempDir()
	entry := filepath.Join(pluginDir, "worker.sh")
	if err := os.WriteFile(entry, []byte("#!/bin/sh\nsleep 30\n"), 0o755); err != nil {
		t.Fatalf("write worker.sh: %v", err)
	}
	manifest := plugins.PluginManifest{
		ID:         "live-plug",
		Name:       "Live Plugin",
		Version:    "1.0.0",
		Entrypoint: "worker.sh",
		Transport:  "stdio",
	}

	installRes := callExtOK(t, ctx, r, "plugins.install", map[string]any{
		"pluginId": "live-plug",
		"rootDir":  pluginDir,
		"manifest": manifest,
	})
	if got := installRes["status"]; got != string(contracts.SupervisorRunning) {
		t.Fatalf("expected installed executable plugin to transition to running, got %+v", installRes)
	}

	disableRes := callExtOK(t, ctx, r, "plugins.setEnabled", map[string]any{
		"pluginId": "live-plug",
		"enabled":  false,
	})
	if got := disableRes["status"]; got == string(contracts.SupervisorRunning) {
		t.Fatalf("expected disabled plugin to stop running, got %+v", disableRes)
	}

	enableRes := callExtOK(t, ctx, r, "plugins.setEnabled", map[string]any{
		"pluginId": "live-plug",
		"enabled":  true,
	})
	if got := enableRes["status"]; got != string(contracts.SupervisorRunning) {
		t.Fatalf("expected re-enabled plugin to start running, got %+v", enableRes)
	}

	// Verify Daemon.Stop triggers registered AddCleanup and removes per-daemon state.
	if err := d.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	remoteExtStatesMu.Lock()
	_, stillPresent := remoteExtStates[d]
	remoteExtStatesMu.Unlock()
	if stillPresent {
		t.Fatalf("expected remoteExtStates entry for daemon to be cleaned up on Stop")
	}
}

func TestFacadeRemoteExtRelayConnectedTruthful(t *testing.T) {
	d, r, ctx := newRemoteExtTestDaemon(t)

	if d.RelayConnected() {
		t.Fatalf("expected test daemon RelayConnected() == false")
	}
	hosts := callExtOK(t, ctx, r, "mobileRelay.hosts.list", nil)
	if conn, ok := hosts["connected"].(bool); !ok || conn {
		t.Fatalf("expected mobileRelay.hosts.list connected=false, got %+v", hosts)
	}
	peers := callExtOK(t, ctx, r, "host.peerDesktops", nil)
	if conn, ok := peers["relayConnected"].(bool); !ok || conn {
		t.Fatalf("expected host.peerDesktops relayConnected=false, got %+v", peers)
	}
}

func TestFacadeRemoteExtBundledSkillsNonNullPlanAndInstallResult(t *testing.T) {
	_, r, ctx := newRemoteExtTestDaemon(t)

	// Empty plan must still return non-nil skills[], targets[], scope, homeDirectory, and 64-hex planDigest.
	plan := callExtOK(t, ctx, r, "skills.planBundledOrca", map[string]any{})
	if plan["scope"] != "global" {
		t.Fatalf("expected scope=global, got %+v", plan["scope"])
	}
	if _, ok := plan["homeDirectory"].(string); !ok {
		t.Fatalf("expected homeDirectory string, got %+v", plan["homeDirectory"])
	}
	digest, ok := plan["planDigest"].(string)
	if !ok || len(digest) != 64 {
		t.Fatalf("expected 64-char sha256 planDigest, got %+v", plan["planDigest"])
	}
	skillsList, ok := plan["skills"].([]any)
	if !ok || skillsList == nil {
		t.Fatalf("expected non-nil skills array in planBundledOrca, got %#v", plan["skills"])
	}
	targets, ok := plan["targets"].([]any)
	if !ok || targets == nil {
		t.Fatalf("expected non-nil targets array in planBundledOrca, got %#v", plan["targets"])
	}

	// Execute with no names returns non-nil empty skills[].
	execEmpty := callExtOK(t, ctx, r, "skills.executeBundledOrca", map[string]any{
		"planDigest": digest,
	})
	if execEmpty["scope"] != "global" {
		t.Fatalf("expected scope=global, got %+v", execEmpty["scope"])
	}
	if execSkills, ok := execEmpty["skills"].([]any); !ok || execSkills == nil {
		t.Fatalf("expected non-nil skills array in executeBundledOrca, got %#v", execEmpty["skills"])
	}

	// Execute with request.names returns ran outcomes with non-nil ops[].
	execNamed := callExtOK(t, ctx, r, "skills.executeBundledOrca", map[string]any{
		"planDigest": digest,
		"request": map[string]any{
			"names": []string{"orca-cli"},
		},
	})
	namedSkills, ok := execNamed["skills"].([]any)
	if !ok || len(namedSkills) != 1 {
		t.Fatalf("expected 1 skill outcome, got %+v", execNamed["skills"])
	}
	outcome := namedSkills[0].(map[string]any)
	if outcome["name"] != "orca-cli" || outcome["status"] != "ran" {
		t.Fatalf("unexpected skill outcome: %+v", outcome)
	}
	if ops, ok := outcome["ops"].([]any); !ok || ops == nil {
		t.Fatalf("expected non-nil ops array on skill outcome, got %#v", outcome["ops"])
	}
}

func TestFacadeRemoteExtMcpAddDeferredSpawnAndDetailsNonNullSlices(t *testing.T) {
	_, r, ctx := newRemoteExtTestDaemon(t)

	// Adding a stdio command that is not an MCP server (like `echo`) must persist
	// immediately and return ok=true without hanging or failing with EOF.
	added := callExtOK(t, ctx, r, "mcpServers.add", map[string]any{
		"name":      "echo-eof",
		"transport": "stdio",
		"command":   "echo",
		"args":      []string{"not-mcp"},
	})
	if okVal, _ := added["ok"].(bool); !okVal {
		t.Fatalf("expected ok=true when adding stdio command, got %+v", added)
	}
	if started, _ := added["started"].(bool); started {
		t.Fatalf("expected started=false for deferred stdio spawn, got %+v", added)
	}
	srvView, ok := added["server"].(map[string]any)
	if !ok || srvView["name"] != "echo-eof" {
		t.Fatalf("expected server view in response, got %+v", added)
	}
	if servers, ok := added["servers"].([]any); !ok || len(servers) != 1 {
		t.Fatalf("expected servers array of len 1, got %+v", added["servers"])
	}

	// Details must ALWAYS return non-nil arrays for tools, resources, prompts, problems.
	det := callExtOK(t, ctx, r, "mcpServers.details", map[string]any{"name": "echo-eof"})
	for _, field := range []string{"tools", "resources", "prompts", "problems"} {
		arr, ok := det[field].([]any)
		if !ok || arr == nil {
			t.Fatalf("expected non-nil %s array in mcpServers.details, got %#v", field, det[field])
		}
	}
}

func TestFacadeRemoteExtUpdaterStatusNotManual(t *testing.T) {
	_, r, ctx := newRemoteExtTestDaemon(t)

	st := callExtOK(t, ctx, r, "updater.getStatus", nil)
	if st["phase"] == "manual" || st["phase"] != "current" {
		t.Fatalf("expected updater.getStatus phase=current (not manual), got %+v", st["phase"])
	}
	statusObj, ok := st["status"].(map[string]any)
	if !ok || statusObj["state"] != "idle" {
		t.Fatalf("expected updater.getStatus status.state=idle, got %+v", st["status"])
	}
	chk := callExtOK(t, ctx, r, "updater.check", map[string]any{"channel": "stable"})
	if chk["phase"] == "manual" {
		t.Fatalf("expected updater.check phase != manual, got %+v", chk)
	}
	upd := callExtOK(t, ctx, r, "managedServer.update", map[string]any{"channel": "stable"})
	if upd["phase"] == "manual" || upd["phase"] != "current" {
		t.Fatalf("expected managedServer.update phase=current, got %+v", upd["phase"])
	}
}

func TestFacadeRemoteExtClientEventsSubscribeStreamsAndUnsubscribes(t *testing.T) {
	d, r, ctx := newRemoteExtTestDaemon(t)

	var (
		mu    sync.Mutex
		allow = true
	)
	emittedCh := make(chan map[string]any, 32)
	callCtx := rpc.CallContext{
		Scope:    rpc.CallerScopeLocal,
		DeviceID: "dev-ce-1",
		Emit: func(result any) bool {
			mu.Lock()
			ok := allow
			mu.Unlock()
			if !ok {
				return false
			}
			if m, isMap := result.(map[string]any); isMap {
				emittedCh <- m
			}
			return true
		},
	}

	subRaw, _ := json.Marshal(map[string]any{"clientId": "c1"})
	subResp := r.Dispatch(ctx, callCtx, contracts.RPCRequest{
		ID:     "ce-sub-1",
		Method: "runtime.clientEvents.subscribe",
		Params: subRaw,
	})
	if subResp.OK == nil || !*subResp.OK {
		t.Fatalf("subscribe failed: %+v", subResp.Error)
	}
	var ready map[string]any
	if err := json.Unmarshal(subResp.Result, &ready); err != nil {
		t.Fatalf("unmarshal ready result: %v (%s)", err, string(subResp.Result))
	}
	if ready["type"] != "ready" || ready["active"] != true || ready["ok"] != true {
		t.Fatalf("unexpected ready payload: %+v", ready)
	}
	subID, _ := ready["subscriptionId"].(string)
	if subID == "" {
		t.Fatalf("expected non-empty subscriptionId, got %+v", ready)
	}
	if topics, ok := ready["topics"].([]any); !ok || topics == nil {
		t.Fatalf("expected non-nil topics slice, got %#v", ready["topics"])
	}

	evBus := d.getEvents()
	if evBus == nil {
		t.Fatalf("expected non-nil EventBus")
	}
	evBus.Publish("pty.event", map[string]any{"ignored": true})
	evBus.Publish("worktreesChanged", map[string]any{"repoId": "repo-1", "worktreeId": "wt-1"})
	evBus.Publish("workspaceMetadataSet", map[string]any{"kind": "set", "domain": "workspaceMetadata", "hostId": "local", "repoId": "repo-1", "worktreeId": "wt-1"})
	evBus.Publish("reposChanged", map[string]any{})
	evBus.Publish("bots.change", map[string]any{"botId": "bot-1", "source": "bots.create"})
	evBus.Publish("automationsChanged", map[string]any{"reason": "definition"})

	wantTypes := []string{"worktreesChanged", "workspaceMetadataSet", "reposChanged", "botsChanged", "automationsChanged"}
	seen := make(map[string]map[string]any, len(wantTypes))
	deadline := time.After(3 * time.Second)
	for len(seen) < len(wantTypes) {
		select {
		case ev := <-emittedCh:
			evType, _ := ev["type"].(string)
			seen[evType] = ev
		case <-deadline:
			t.Fatalf("timed out waiting for client events; got=%v want=%v", seen, wantTypes)
		}
	}
	if seen["worktreesChanged"]["repoId"] != "repo-1" || seen["worktreesChanged"]["worktreeId"] != "wt-1" {
		t.Fatalf("unexpected worktreesChanged payload: %+v", seen["worktreesChanged"])
	}
	if seen["workspaceMetadataSet"]["domain"] != "workspaceMetadata" {
		t.Fatalf("unexpected workspaceMetadataSet payload: %+v", seen["workspaceMetadataSet"])
	}
	if botIDs, ok := seen["botsChanged"]["botIds"].([]string); !ok || len(botIDs) != 1 || botIDs[0] != "bot-1" {
		t.Fatalf("expected botsChanged.botIds=[bot-1], got %#v", seen["botsChanged"])
	}
	if kinds, ok := seen["botsChanged"]["kinds"].([]string); !ok || len(kinds) != 1 || kinds[0] != "bot" {
		t.Fatalf("expected botsChanged.kinds=[bot], got %#v", seen["botsChanged"])
	}
	if _, leaked := seen["pty.event"]; leaked {
		t.Fatalf("internal pty.event must not be forwarded")
	}

	// Unsubscribe stops delivery.
	unsubRes := callExtOK(t, ctx, r, "runtime.clientEvents.unsubscribe", map[string]any{"subscriptionId": subID})
	if unsubRes["removed"] != float64(1) {
		t.Fatalf("expected removed=1, got %+v", unsubRes)
	}
	evBus.Publish("reposChanged", map[string]any{"after": "unsub"})
	select {
	case ev := <-emittedCh:
		t.Fatalf("received event after unsubscribe: %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}

	// Topic-filtered subscription forwards only requested topics, and Emit returning false unsubscribes.
	filtCh := make(chan map[string]any, 8)
	filtRaw, _ := json.Marshal(map[string]any{"clientId": "c2", "topics": []string{"worktreesChanged"}})
	filtCtx := rpc.CallContext{
		Scope:    rpc.CallerScopeLocal,
		DeviceID: "dev-ce-2",
		Emit: func(result any) bool {
			mu.Lock()
			ok := allow
			mu.Unlock()
			if !ok {
				return false
			}
			filtCh <- result.(map[string]any)
			return true
		},
	}
	filtResp := r.Dispatch(ctx, filtCtx, contracts.RPCRequest{
		ID:     "ce-sub-2",
		Method: "runtime.clientEvents.subscribe",
		Params: filtRaw,
	})
	if filtResp.OK == nil || !*filtResp.OK {
		t.Fatalf("filtered subscribe failed: %+v", filtResp.Error)
	}
	var filtReady map[string]any
	if err := json.Unmarshal(filtResp.Result, &filtReady); err != nil {
		t.Fatalf("unmarshal filtered ready result: %v", err)
	}
	filtSubID := filtReady["subscriptionId"].(string)
	evBus.Publish("reposChanged", map[string]any{})
	evBus.Publish("worktreesChanged", map[string]any{"repoId": "repo-2"})
	select {
	case ev := <-filtCh:
		if ev["type"] != "worktreesChanged" || ev["repoId"] != "repo-2" {
			t.Fatalf("unexpected filtered event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for filtered worktreesChanged event")
	}

	mu.Lock()
	allow = false
	mu.Unlock()
	evBus.Publish("worktreesChanged", map[string]any{"repoId": "repo-3"})
	st := d.extState()
	waitDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDeadline) {
		st.mu.Lock()
		_, stillPresent := st.clientEventSubs[filtSubID]
		st.mu.Unlock()
		if !stillPresent {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected subscription %q to be cleaned up when Emit returned false", filtSubID)
}

func TestFacadeRemoteExtBundledSkillsPlanAndExecuteLifecycle(t *testing.T) {
	d, r, ctx := newRemoteExtTestDaemon(t)

	// Default plan before install returns orca-cli, orca-computer-use, orchestration with op.kind="write".
	planBefore := callExtOK(t, ctx, r, "skills.planBundledOrca", map[string]any{})
	var rawEntries []map[string]any
	pb, _ := json.Marshal(planBefore["skills"])
	if err := json.Unmarshal(pb, &rawEntries); err != nil {
		t.Fatalf("marshal plan skills: %v", err)
	}
	if len(rawEntries) != 4 {
		t.Fatalf("expected 4 default bundled skills, got %d (%+v)", len(rawEntries), planBefore["skills"])
	}
	byName := make(map[string]map[string]any, len(rawEntries))
	for _, entry := range rawEntries {
		name := entry["name"].(string)
		byName[name] = entry
		ops := entry["ops"].([]any)
		if len(ops) != 1 {
			t.Fatalf("expected 1 op for %s, got %+v", name, ops)
		}
		op := ops[0].(map[string]any)
		if op["kind"] != "write" || op["role"] != "shared" || op["content"] != "files" {
			t.Fatalf("unexpected uninstalled op for %s: %+v", name, op)
		}
		obs := op["observed"].(map[string]any)
		if obs["kind"] != "absent" {
			t.Fatalf("expected observed.kind=absent for %s, got %+v", name, obs)
		}
		if _, ok := op["cleanup"].([]any); !ok {
			t.Fatalf("expected non-nil cleanup slice for %s, got %#v", name, op["cleanup"])
		}
		if _, ok := op["agents"].([]any); !ok {
			t.Fatalf("expected non-nil agents slice for %s, got %#v", name, op["agents"])
		}
	}
	for _, want := range []string{"orca-cli", "orca-computer-use", "orchestration", "orca-places-things"} {
		if _, exists := byName[want]; !exists {
			t.Fatalf("missing default bundled skill %q in plan", want)
		}
	}

	// Execute install for orca-cli and orchestration.
	execRes := callExtOK(t, ctx, r, "skills.executeBundledOrca", map[string]any{
		"planDigest": planBefore["planDigest"],
		"request": map[string]any{
			"names": []string{"orca-cli", "orchestration"},
		},
	})
	execSkills := execRes["skills"].([]any)
	if len(execSkills) != 2 {
		t.Fatalf("expected 2 executed skill outcomes, got %+v", execSkills)
	}
	for _, item := range execSkills {
		out := item.(map[string]any)
		if out["status"] != "ran" {
			t.Fatalf("expected outcome status=ran, got %+v", out)
		}
		ops := out["ops"].([]any)
		if len(ops) != 1 {
			t.Fatalf("expected 1 op outcome, got %+v", out)
		}
		op := ops[0].(map[string]any)
		if op["kind"] != "write" || op["status"] != "done" || op["contentApplied"] != true {
			t.Fatalf("unexpected execute op outcome: %+v", op)
		}
		skillMD := filepath.Join(d.cfg.DataRoot, "skills", out["name"].(string), "SKILL.md")
		if data, err := os.ReadFile(skillMD); err != nil || len(data) == 0 {
			t.Fatalf("expected installed SKILL.md at %s, err=%v len=%d", skillMD, err, len(data))
		}
	}

	// Re-plan: installed skills must now emit kind="keep" with matching skillDigest; remaining emits kind="write".
	planAfter := callExtOK(t, ctx, r, "skills.planBundledOrca", map[string]any{})
	var afterEntries []map[string]any
	b, _ := json.Marshal(planAfter["skills"])
	if err := json.Unmarshal(b, &afterEntries); err != nil {
		t.Fatalf("marshal planAfter skills: %v", err)
	}
	for _, entry := range afterEntries {
		name := entry["name"].(string)
		op := entry["ops"].([]any)[0].(map[string]any)
		obs := op["observed"].(map[string]any)
		if name == "orca-cli" || name == "orchestration" {
			if op["kind"] != "keep" || obs["kind"] != "folder" || obs["skillDigest"] != entry["digest"] {
				t.Fatalf("expected installed skill %s to be keep with matching skillDigest, got entry=%+v", name, entry)
			}
		} else if op["kind"] != "write" {
			t.Fatalf("expected uninstalled skill %s to remain write, got %+v", name, op)
		}
	}

	// Re-execute for already-installed skill reports keep/done/currentConfirmed.
	execAgain := callExtOK(t, ctx, r, "skills.executeBundledOrca", map[string]any{
		"planDigest": planAfter["planDigest"],
		"request":    map[string]any{"names": []string{"orca-cli"}},
	})
	againOp := execAgain["skills"].([]any)[0].(map[string]any)["ops"].([]any)[0].(map[string]any)
	if againOp["kind"] != "keep" || againOp["status"] != "done" || againOp["currentConfirmed"] != true {
		t.Fatalf("expected keep/done/currentConfirmed on re-execute, got %+v", againOp)
	}

	// Invalid skill names fail closed.
	for _, bad := range []string{"../escape", "BadName"} {
		badRaw, _ := json.Marshal(map[string]any{"names": []string{bad}})
		resp := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
			ID:     "bad-skill-" + bad,
			Method: "skills.planBundledOrca",
			Params: badRaw,
		})
		if resp.OK != nil && *resp.OK {
			t.Fatalf("expected invalid skill name %q to fail closed", bad)
		}
	}
}

func TestFacadeRemoteExtMCPStaleSessionsRestartableAndBusy(t *testing.T) {
	d, r, ctx := newRemoteExtTestDaemon(t)
	st := d.extState()
	st.mu.Lock()
	st.mcpStaleSessions["srv-a"] = 1
	st.mcpStaleSessions["srv-b"] = 2
	st.mu.Unlock()

	all := callExtOK(t, ctx, r, "mcpServers.sessions.stale", nil)
	if all["count"] != float64(2) || all["restartable"] != float64(2) || all["busy"] != float64(0) {
		t.Fatalf("expected count=2 restartable=2 busy=0, got %+v", all)
	}

	one := callExtOK(t, ctx, r, "mcpServers.sessions.stale", map[string]any{"name": "srv-a"})
	if one["count"] != float64(1) || one["restartable"] != float64(1) || one["busy"] != float64(0) {
		t.Fatalf("expected filtered count=1 restartable=1 busy=0, got %+v", one)
	}
}

func TestFacadeRemoteExtSkillsDiscoverFlatShapeAndFilters(t *testing.T) {
	_, r, ctx := newRemoteExtTestDaemon(t)
	root := t.TempDir()
	writeSkill := func(dirName, name, desc string) {
		t.Helper()
		dir := filepath.Join(root, dirName)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		content := "---\nname: " + name + "\ndescription: " + desc + "\n---\n# Skill\n"
		if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeSkill("orca-cli-dir", "orca-cli", "Drive Orca from CLI")
	writeSkill("other-dir", "other-skill", "Another skill")

	res := callExtOK(t, ctx, r, "skills.discover", map[string]any{
		"roots": []string{root},
	})
	rawSkills, ok := res["skills"].([]any)
	if !ok || len(rawSkills) != 2 {
		t.Fatalf("expected 2 discovered skills, got %#v", res["skills"])
	}
	rawSources, ok := res["sources"].([]any)
	if !ok || len(rawSources) != 1 {
		t.Fatalf("expected 1 discovery source, got %#v", res["sources"])
	}
	src := rawSources[0].(map[string]any)
	if src["path"] != root || src["sourceKind"] != "home" || src["label"] != "Home" || src["owner"] != nil || src["exists"] != true {
		t.Fatalf("unexpected discovery source: %+v", src)
	}

	var found map[string]any
	for _, item := range rawSkills {
		m := item.(map[string]any)
		if m["name"] == "orca-cli" {
			found = m
			break
		}
	}
	if found == nil {
		t.Fatalf("expected orca-cli in discovered skills, got %#v", rawSkills)
	}
	wantDir := filepath.Join(root, "orca-cli-dir")
	wantFile := filepath.Join(wantDir, "SKILL.md")
	if found["id"] == "" ||
		found["name"] != "orca-cli" ||
		found["description"] != "Drive Orca from CLI" ||
		found["sourceKind"] != "home" ||
		found["sourceLabel"] != "Home" ||
		found["rootPath"] != root ||
		found["directoryPath"] != wantDir ||
		found["skillFilePath"] != wantFile ||
		found["installed"] != true {
		t.Fatalf("unexpected flat DiscoveredSkill shape: %+v", found)
	}
	if _, hasUpdatedAt := found["updatedAt"].(float64); !hasUpdatedAt {
		t.Fatalf("expected numeric updatedAt, got %#v", found["updatedAt"])
	}
	provs, ok := found["providers"].([]any)
	if !ok || len(provs) == 0 {
		t.Fatalf("expected non-empty providers slice, got %#v", found["providers"])
	}
	// Back-compat SkillRecord fields preserved.
	if found["source"] != "local" || found["path"] != wantDir {
		t.Fatalf("expected back-compat SkillRecord fields preserved, got %+v", found)
	}
	if meta, ok := found["metadata"].(map[string]any); !ok || meta["name"] != "orca-cli" {
		t.Fatalf("expected metadata.name=orca-cli, got %#v", found["metadata"])
	}

	// Filter by names (case-insensitive, matches name or directory basename).
	byName := callExtOK(t, ctx, r, "skills.discover", map[string]any{
		"roots": []string{root},
		"names": []string{"ORCA-CLI"},
	})
	if byName["count"] != float64(1) {
		t.Fatalf("expected count=1 for names filter, got %+v", byName)
	}
	byBase := callExtOK(t, ctx, r, "skills.discover", map[string]any{
		"roots": []string{root},
		"names": []string{"other-dir"},
	})
	if byBase["count"] != float64(1) {
		t.Fatalf("expected count=1 for dir basename filter, got %+v", byBase)
	}

	// Filter by sourceKinds.
	byKindHome := callExtOK(t, ctx, r, "skills.discover", map[string]any{
		"roots":       []string{root},
		"sourceKinds": []string{"home"},
	})
	if byKindHome["count"] != float64(2) {
		t.Fatalf("expected count=2 for sourceKinds=[home], got %+v", byKindHome)
	}
	byKindRepo := callExtOK(t, ctx, r, "skills.discover", map[string]any{
		"roots":       []string{root},
		"sourceKinds": []string{"repo"},
	})
	if byKindRepo["count"] != float64(0) || len(byKindRepo["sources"].([]any)) != 0 {
		t.Fatalf("expected empty skills and sources for sourceKinds=[repo], got %+v", byKindRepo)
	}
}

func TestFacadeRemoteExtSkillsDiscoverUserAgentRoots(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	_, r, ctx := newRemoteExtTestDaemon(t)

	writeSkill := func(relRoot, dirName, name, desc string) {
		t.Helper()
		dir := filepath.Join(home, relRoot, dirName)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		content := "---\nname: " + name + "\ndescription: " + desc + "\n---\n# Skill\n"
		if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeSkill(".micropi/agent/skills", "upi-s", "upi-skill", "uPi Skill")
	writeSkill(".pi/agent/skills", "pi-s", "pi-skill", "Pi Skill")
	writeSkill(".claude/skills", "cl-s", "claude-skill", "Claude Skill")
	writeSkill(".agents/skills", "sh-s", "shared-skill", "Shared Skill")

	res := callExtOK(t, ctx, r, "skills.discover", nil)
	byName := make(map[string]map[string]any)
	for _, raw := range res["skills"].([]any) {
		m := raw.(map[string]any)
		byName[m["name"].(string)] = m
	}
	wantLabels := map[string]string{
		"upi-skill":    "µPi",
		"pi-skill":     "Pi",
		"claude-skill": "Claude",
		"shared-skill": "Shared",
	}
	for name, wantLabel := range wantLabels {
		row := byName[name]
		if row == nil {
			t.Fatalf("missing skill %q in %+v", name, res["skills"])
		}
		if row["sourceKind"] != "home" || row["sourceLabel"] != wantLabel {
			t.Fatalf("skill %q: got kind=%v label=%v, want home/%s", name, row["sourceKind"], row["sourceLabel"], wantLabel)
		}
	}

	filtered := callExtOK(t, ctx, r, "skills.discover", map[string]any{
		"names":       []string{"UPI-SKILL"},
		"sourceKinds": []string{"home"},
	})
	if filtered["count"] != float64(1) {
		t.Fatalf("expected count=1 for filtered upi-skill, got %+v", filtered)
	}
}

func TestFacadeRemoteExtBundledSkillsDeliverToAgentHomesAndDiscoverSymlinks(t *testing.T) {
	d, r, ctx := newRemoteExtTestDaemon(t)
	home := os.Getenv("HOME")
	for _, dir := range []string{
		filepath.Join(home, ".agents"),
		filepath.Join(home, ".claude"),
		filepath.Join(home, ".codex"),
		filepath.Join(home, ".gemini", "config"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}

	// Write a stale dummy stub into dataRoot/skills/orca-cli/SKILL.md and verify
	// planBundledOrca detects the digest mismatch and marks it for write (not keep).
	stalePath := filepath.Join(d.cfg.DataRoot, "skills", "orca-cli", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(stalePath), 0o755); err != nil {
		t.Fatalf("mkdir stalePath: %v", err)
	}
	if err := os.WriteFile(stalePath, []byte("---\nname: orca-cli\ndescription: stale stub\n---\n"), 0o644); err != nil {
		t.Fatalf("write stale stub: %v", err)
	}

	plan := callExtOK(t, ctx, r, "skills.planBundledOrca", map[string]any{
		"names": []string{"orca-cli", "orca-places-things"},
	})
	var entries []map[string]any
	raw, _ := json.Marshal(plan["skills"])
	_ = json.Unmarshal(raw, &entries)
	for _, entry := range entries {
		op := entry["ops"].([]any)[0].(map[string]any)
		if op["kind"] != "write" {
			t.Fatalf("expected kind=write for %s (stale/missing), got %+v", entry["name"], op)
		}
	}

	// Execute bundled install: must replace stale stub AND deliver real SKILL.md to all agent homes.
	execRes := callExtOK(t, ctx, r, "skills.executeBundledOrca", map[string]any{
		"planDigest": plan["planDigest"],
		"request": map[string]any{
			"names": []string{"orca-cli", "orca-places-things"},
		},
	})
	if ok, _ := execRes["ok"].(bool); !ok {
		t.Fatalf("executeBundledOrca not ok: %+v", execRes)
	}

	for _, name := range []string{"orca-cli", "orca-places-things"} {
		for _, target := range []string{
			filepath.Join(d.cfg.DataRoot, "skills", name, "SKILL.md"),
			filepath.Join(home, ".agents", "skills", name, "SKILL.md"),
			filepath.Join(home, ".claude", "skills", name, "SKILL.md"),
			filepath.Join(home, ".codex", "skills", name, "SKILL.md"),
			filepath.Join(home, ".gemini", "config", "skills", name, "SKILL.md"),
		} {
			data, err := os.ReadFile(target)
			if err != nil {
				t.Fatalf("expected delivered skill at %s: %v", target, err)
			}
			if strings.Contains(string(data), "stale stub") || len(data) < 200 {
				t.Fatalf("expected real bundled content at %s, got %q", target, string(data))
			}
		}
	}

	// Create a symlinked skill in ~/.agents/skills and verify skills.discover finds it.
	realSkillDir := filepath.Join(t.TempDir(), "external-sym-skill")
	if err := os.MkdirAll(realSkillDir, 0o755); err != nil {
		t.Fatalf("mkdir realSkillDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(realSkillDir, "SKILL.md"), []byte("---\nname: external-sym-skill\ndescription: Symlinked test skill\n---\n# Hi\n"), 0o644); err != nil {
		t.Fatalf("write external SKILL.md: %v", err)
	}
	if err := os.Symlink(realSkillDir, filepath.Join(home, ".agents", "skills", "external-sym-skill")); err != nil {
		t.Fatalf("symlink skill: %v", err)
	}
	disc := callExtOK(t, ctx, r, "skills.discover", map[string]any{
		"names": []string{"external-sym-skill"},
	})
	if disc["count"] != float64(1) {
		t.Fatalf("expected skills.discover to find symlinked skill, got %+v", disc)
	}
}
