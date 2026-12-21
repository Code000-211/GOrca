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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	sockDir, err := os.MkdirTemp("/tmp", "orca-rext-*")
	if err != nil {
		t.Fatalf("mkdirtemp sockdir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	webRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(webRoot, "index.html"), []byte("<html>orca-mobile</html>"), 0o600); err != nil {
		t.Fatalf("write index.html: %v", err)
	}
	if err := os.WriteFile(filepath.Join(webRoot, "app.js.br"), []byte("fake-br-bytes"), 0o600); err != nil {
		t.Fatalf("write app.js.br: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(webRoot, "locales"), 0o700); err != nil {
		t.Fatalf("mkdir locales: %v", err)
	}
	if err := os.WriteFile(filepath.Join(webRoot, "locales", "en.json"), []byte(`{"hello":"world"}`), 0o600); err != nil {
		t.Fatalf("write en.json: %v", err)
	}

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
	callExtOK(t, ctx, r, "host.pwsh.isAvailable", nil)
	callExtOK(t, ctx, r, "host.gitBash.isAvailable", nil)
	callExtOK(t, ctx, r, "host.wsl.isAvailable", nil)
	callExtOK(t, ctx, r, "host.wsl.listDistros", nil)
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
	if avail, _ := man["available"].(bool); !avail {
		t.Fatalf("expected available mobileWeb manifest, got %+v", man)
	}
	chunk := callExtOK(t, ctx, r, "mobileWeb.bundle.chunk", map[string]any{"path": "index.html", "offset": 0, "length": 6})
	rawChunk, _ := base64.StdEncoding.DecodeString(chunk["data"].(string))
	if string(rawChunk) != "<html>" {
		t.Fatalf("unexpected mobileWeb chunk: %q", string(rawChunk))
	}
	callExtOK(t, ctx, r, "mobileWeb.bundle.range", map[string]any{"path": "index.html", "start": 6, "end": 17})
	br := callExtOK(t, ctx, r, "mobileWeb.bundle.brotliRange", map[string]any{"path": "app.js", "start": 0, "end": 7})
	if br["encoding"] != "br" {
		t.Fatalf("expected br encoding, got %+v", br)
	}
	loc := callExtOK(t, ctx, r, "mobileWeb.bundle.localeCatalog", map[string]any{"locale": "en"})
	if avail, _ := loc["available"].(bool); !avail {
		t.Fatalf("expected available locale catalog, got %+v", loc)
	}
	callExtErr(t, ctx, r, "mobileWeb.bundle.chunk", map[string]any{"path": "../etc/passwd"})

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
