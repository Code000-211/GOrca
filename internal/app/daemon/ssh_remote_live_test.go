package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestSSHTargetManagementContracts(t *testing.T) {
	ctx := context.Background()
	sockDir, err := os.MkdirTemp("/tmp", "orca-sshc-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.DisableLiveBrowser = true
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = d.Stop(stopCtx)
	})

	call := func(method string, params any) map[string]any {
		t.Helper()
		var raw json.RawMessage
		if params != nil {
			b, err := json.Marshal(params)
			if err != nil {
				t.Fatalf("marshal %s: %v", method, err)
			}
			raw = b
		}
		resp := d.Router().HandleRPC(ctx, contracts.RPCRequest{
			ID:     "req-" + method,
			Method: method,
			Params: raw,
		})
		if resp.OK == nil || !*resp.OK {
			t.Fatalf("%s failed: %+v", method, resp.Error)
		}
		var out map[string]any
		if err := json.Unmarshal(resp.Result, &out); err != nil {
			t.Fatalf("unmarshal %s: %v", method, err)
		}
		return out
	}

	// 1. Verify ssh.target-management.v1 capability is advertised.
	statusRes := call("status.get", nil)
	caps, _ := statusRes["capabilities"].([]any)
	foundCap := false
	for _, c := range caps {
		if s, ok := c.(string); ok && s == rpc.SSHTargetManagementCapability {
			foundCap = true
			break
		}
	}
	if !foundCap {
		t.Fatalf("missing capability %q in status.get: %v", rpc.SSHTargetManagementCapability, caps)
	}

	// 2. Upstream nested { target: { ... } } shape with username field.
	added := call("ssh.addTarget", map[string]any{
		"target": map[string]any{
			"label":        "GPU Box",
			"host":         "10.29.4.110",
			"port":         22,
			"username":     "code",
			"identityFile": "/root/.ssh/id_ed25519_iks",
		},
	})
	targetObj, ok := added["target"].(map[string]any)
	if !ok {
		t.Fatalf("expected target object, got %#v", added)
	}
	tid, _ := targetObj["id"].(string)
	if tid == "" || targetObj["username"] != "code" || targetObj["user"] != "code" {
		t.Fatalf("unexpected added target DTO: %#v", targetObj)
	}
	if _, ok := added["repoReadoptions"].([]any); !ok {
		t.Fatalf("expected repoReadoptions array, got %#v", added)
	}

	// 3. ssh.getState must return upstream-admissible state shape.
	stRes := call("ssh.getState", map[string]any{"targetId": tid})
	stateObj, ok := stRes["state"].(map[string]any)
	if !ok {
		t.Fatalf("expected state object, got %#v", stRes)
	}
	if stateObj["targetId"] != tid || stateObj["status"] != "disconnected" || stateObj["error"] != nil {
		t.Fatalf("unexpected state object: %#v", stateObj)
	}
	if _, hasAttempt := stateObj["reconnectAttempt"]; !hasAttempt {
		t.Fatalf("missing reconnectAttempt in state: %#v", stateObj)
	}

	// 4. ssh.updateTarget nested target shape.
	upd := call("ssh.updateTarget", map[string]any{
		"targetId": tid,
		"target":   map[string]any{"label": "IKS GPU", "username": "code2"},
	})
	updTarget := upd["target"].(map[string]any)
	if updTarget["label"] != "IKS GPU" || updTarget["username"] != "code2" {
		t.Fatalf("unexpected updated target: %#v", updTarget)
	}

	// 5. ssh.removeTarget + ssh.listRemovedTargetLabels returns map[string]string.
	call("ssh.removeTarget", map[string]any{"targetId": tid})
	removed := call("ssh.listRemovedTargetLabels", nil)
	labelsMap, ok := removed["labels"].(map[string]any)
	if !ok || labelsMap[tid] != "IKS GPU" {
		t.Fatalf("expected labels map containing %s=IKS GPU, got %#v", tid, removed)
	}

	// 6. sshResolveSafePath must reject traversal escapes.
	if _, err := sshResolveSafePath("/home/code/repo", "../../etc/passwd"); err == nil {
		t.Fatal("expected traversal escape error")
	}
	if got, err := sshResolveSafePath("/home/code/repo", "sub/file.go"); err != nil || got != "/home/code/repo/sub/file.go" {
		t.Fatalf("unexpected resolved safe path: got=%q err=%v", got, err)
	}
}

func TestSSHRemoteIksLive(t *testing.T) {
	if os.Getenv("ORCA_LIVE_IKS_TEST") != "1" {
		t.Skip("set ORCA_LIVE_IKS_TEST=1 to run live iks SSH integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	sockDir, err := os.MkdirTemp("/tmp", "orca-sshiks-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.DisableLiveBrowser = true
	cfg.AutoImportSSHConfig = true

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = d.Stop(stopCtx)
	})

	call := func(method string, params any) json.RawMessage {
		t.Helper()
		var raw json.RawMessage
		if params != nil {
			b, err := json.Marshal(params)
			if err != nil {
				t.Fatalf("marshal %s: %v", method, err)
			}
			raw = b
		}
		resp := d.Router().HandleRPC(ctx, contracts.RPCRequest{
			ID:     "live-" + method,
			Method: method,
			Params: raw,
		})
		if resp.OK == nil || !*resp.OK {
			t.Fatalf("%s failed: %+v", method, resp.Error)
		}
		return resp.Result
	}

	// 1. Verify iks was auto-imported from ~/.ssh/config.
	var listRes struct {
		Targets []map[string]any `json:"targets"`
	}
	if err := json.Unmarshal(call("ssh.listEditableTargets", nil), &listRes); err != nil {
		t.Fatal(err)
	}
	foundIks := false
	for _, tgt := range listRes.Targets {
		if tgt["id"] == "iks" {
			foundIks = true
		}
	}
	if !foundIks {
		t.Fatalf("expected iks auto-imported from ~/.ssh/config, got %+v", listRes.Targets)
	}

	// 2. Connect to iks.
	var connRes map[string]any
	if err := json.Unmarshal(call("ssh.connect", map[string]any{"targetId": "iks"}), &connRes); err != nil {
		t.Fatal(err)
	}
	state, _ := connRes["state"].(map[string]any)
	if state == nil || state["status"] != "connected" || state["providerEpoch"] == nil {
		t.Fatalf("unexpected ssh.connect state: %#v", connRes)
	}

	// 3. Browse ~ on iks.
	var browseRes struct {
		ResolvedPath string           `json:"resolvedPath"`
		PathFlavor   string           `json:"pathFlavor"`
		Entries      []map[string]any `json:"entries"`
	}
	if err := json.Unmarshal(call("ssh.browseDir", map[string]any{"targetId": "iks", "dirPath": "~"}), &browseRes); err != nil {
		t.Fatal(err)
	}
	if browseRes.ResolvedPath != "/home/code" || browseRes.PathFlavor != "posix" || len(browseRes.Entries) == 0 {
		t.Fatalf("unexpected ssh.browseDir response: %+v", browseRes)
	}

	// 4. Add a remote folder/repo on iks via repo.addRemote.
	remotePath := os.Getenv("ORCA_LIVE_IKS_REPO")
	kind := "git"
	if remotePath == "" {
		remotePath = "/home/code/opencast_work"
		kind = "folder"
	}
	var addRepoRes struct {
		Repo map[string]any `json:"repo"`
	}
	if err := json.Unmarshal(call("repo.addRemote", map[string]any{
		"connectionId": "iks",
		"remotePath":   remotePath,
		"kind":         kind,
	}), &addRepoRes); err != nil {
		t.Fatal(err)
	}
	repoID, _ := addRepoRes.Repo["id"].(string)
	if repoID == "" || addRepoRes.Repo["connectionId"] != "iks" {
		t.Fatalf("unexpected remote repo: %#v", addRepoRes.Repo)
	}

	// 5. Verify worktree.detectedList returns SSH worktree with hostId=ssh:iks.
	var wtList struct {
		Worktrees []map[string]any `json:"worktrees"`
	}
	if err := json.Unmarshal(call("worktree.detectedList", map[string]any{"repoId": repoID}), &wtList); err != nil {
		t.Fatal(err)
	}
	if len(wtList.Worktrees) == 0 {
		t.Fatalf("expected at least 1 worktree for remote repo %s", repoID)
	}
	wtID, _ := wtList.Worktrees[0]["id"].(string)
	if wtList.Worktrees[0]["hostId"] != "ssh:iks" {
		t.Fatalf("expected hostId=ssh:iks on worktree, got %#v", wtList.Worktrees[0])
	}

	// 6. Verify files.readDir on remote SSH worktree.
	var dirEntries []map[string]any
	if err := json.Unmarshal(call("files.readDir", map[string]any{"worktree": "id:" + wtID, "relativePath": ""}), &dirEntries); err != nil {
		t.Fatal(err)
	}
	if len(dirEntries) == 0 {
		t.Fatalf("expected non-empty remote files.readDir on %s", remotePath)
	}

	// 7. If git repo, verify git.status over SSH.
	if kind == "git" {
		var gitRes map[string]any
		if err := json.Unmarshal(call("git.status", map[string]any{"worktree": "id:" + wtID}), &gitRes); err != nil {
			t.Fatal(err)
		}
		if gitRes["branch"] == "" && gitRes["status"] == "" {
			t.Fatalf("unexpected remote git.status: %#v", gitRes)
		}
	}

	// 8. Spawn live SSH terminal on iks and verify hostname == ki01-gpu!
	var termRes struct {
		SessionID string `json:"sessionId"`
	}
	if err := json.Unmarshal(call("terminal.create", map[string]any{
		"worktreeId": wtID,
		"cols":       100,
		"rows":       30,
		"command":    "sh",
		"args":       []string{"-c", "echo IKS_HOST=$(hostname) IKS_PWD=$(pwd)"},
	}), &termRes); err != nil {
		t.Fatal(err)
	}
	if termRes.SessionID == "" {
		t.Fatal("expected terminal sessionId")
	}

	// Wait briefly for remote SSH PTY output in scrollback.
	deadline := time.Now().Add(8 * time.Second)
	var captured string
	for time.Now().Before(deadline) {
		d.ptyStreamsMu.Lock()
		captured = string(d.termScrollback[termRes.SessionID])
		d.ptyStreamsMu.Unlock()
		if strings.Contains(captured, "IKS_HOST=ki01-gpu") {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(captured, "IKS_HOST=ki01-gpu") {
		t.Fatalf("expected remote SSH terminal output containing IKS_HOST=ki01-gpu, got %q", captured)
	}
}
