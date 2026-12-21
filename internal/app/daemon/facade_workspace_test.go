package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

var workspaceDomainNamespaces = map[string]int{
	"worktree":         28,
	"git":              56,
	"files":            45,
	"repo":             26,
	"project":          7,
	"projectGroup":     9,
	"projectHostSetup": 6,
	"folderWorkspace":  6,
	"workspaceCleanup": 13,
	"workspaceSpace":   5,
	"workspacePorts":   5,
	"reference":        2,
	"markdown":         2,
}

func newTestDaemonWithWorkspaceFacades(t *testing.T) (*Daemon, *rpc.Router) {
	t.Helper()
	dataRoot := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "orca-ws-fac-*")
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
	cfg.MachineID = "ws-facade-test-machine"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}
	ctx := context.Background()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start daemon: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	r := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "ws-facade-test"})
	for _, m := range contracts.RPCMethods {
		ns, _, _ := strings.Cut(m, ".")
		if _, ok := workspaceDomainNamespaces[ns]; ok {
			r.Register(m, notImplementedHandler(m))
		}
	}
	d.registerWorkspaceDomainFacades(r)
	return d, r
}

func callWS(t *testing.T, r *rpc.Router, method string, params any) contracts.RPCResponse {
	t.Helper()
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			t.Fatalf("marshal %s: %v", method, err)
		}
		raw = b
	}
	return r.HandleRPC(context.Background(), contracts.RPCRequest{
		ID:     "test-" + method,
		Method: method,
		Params: raw,
	})
}

func callWSOK(t *testing.T, r *rpc.Router, method string, params any) map[string]any {
	t.Helper()
	resp := callWS(t, r, method, params)
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("rpc %s failed: %+v", method, resp.Error)
	}
	var out map[string]any
	if len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, &out); err != nil {
			t.Fatalf("unmarshal result %s (%s): %v", method, string(resp.Result), err)
		}
	}
	return out
}

func initTestGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v: %s", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	run("config", "user.name", "Test")
	run("config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# Hello\nworld\n"), 0o644); err != nil {
		t.Fatalf("write readme: %v", err)
	}
	run("add", "README.md")
	run("commit", "-m", "initial commit")
	return dir
}

func TestFacadeWorkspaceAll210MethodsRegistered(t *testing.T) {
	_, r := newTestDaemonWithWorkspaceFacades(t)

	counts := make(map[string]int)
	total := 0
	for _, method := range contracts.RPCMethods {
		ns, _, ok := strings.Cut(method, ".")
		if !ok {
			continue
		}
		if _, wanted := workspaceDomainNamespaces[ns]; !wanted {
			continue
		}
		counts[ns]++
		total++

		resp := callWS(t, r, method, map[string]any{})
		if resp.Error != nil && (resp.Error.Code == "not_implemented" || resp.Error.Code == "method_not_found") {
			t.Errorf("method %s fell back to %s: %s", method, resp.Error.Code, resp.Error.Message)
		}
	}

	if total != 210 {
		t.Fatalf("expected 210 total methods across 13 namespaces, got %d", total)
	}
	for ns, want := range workspaceDomainNamespaces {
		if got := counts[ns]; got != want {
			t.Errorf("namespace %s: expected %d methods, got %d", ns, want, got)
		}
	}
}

func TestFacadeWorkspaceWorktreeAndCleanup(t *testing.T) {
	d, r := newTestDaemonWithWorkspaceFacades(t)
	wtDir := t.TempDir()

	// Create, finish create, show, list, protect, sort, autoName, archive, restore, rm.
	callWSOK(t, r, "worktree.create", map[string]any{"id": "wt-1", "path": wtDir, "branch": "feat/one"})
	if _, err := d.worktrees.FinishCreate(context.Background(), "wt-1"); err != nil {
		t.Fatalf("FinishCreate wt-1: %v", err)
	}
	got := callWSOK(t, r, "worktree.show", map[string]any{"id": "wt-1"})
	if got["ID"] != "wt-1" {
		t.Fatalf("expected wt-1, got %v", got)
	}

	list := callWSOK(t, r, "worktree.list", nil)
	if len(list["worktrees"].([]any)) != 1 {
		t.Fatalf("expected 1 worktree, got %v", list)
	}

	callWSOK(t, r, "worktree.persistSortOrder", map[string]any{"order": []string{"wt-1"}})
	callWSOK(t, r, "worktree.set", map[string]any{"id": "wt-1", "isPinned": true})
	resp := callWS(t, r, "worktree.runApprovedSetup", map[string]any{"id": "wt-1", "approved": false})
	if resp.OK != nil && *resp.OK {
		t.Fatal("expected unapproved setup execution to fail closed")
	}
	callWSOK(t, r, "worktree.runApprovedSetup", map[string]any{"id": "wt-1", "approved": true})

	an := callWSOK(t, r, "worktree.autoName.retry", map[string]any{"id": "job-1", "prompt": "Fix Login Bug!"})
	if an["suggested"] != "fix-login-bug" {
		t.Fatalf("unexpected autoName slug: %v", an)
	}
	callWSOK(t, r, "worktree.autoName.wait", map[string]any{"id": "job-1"})
	callWSOK(t, r, "worktree.autoName.dismiss", map[string]any{"id": "job-1"})

	// Cleanup rules & preview (pinned worktree must be skipped).
	callWSOK(t, r, "workspaceCleanup.applyRules", map[string]any{"enabled": true, "skipDirty": true, "skipUnmerged": true})
	preview := callWSOK(t, r, "workspaceCleanup.preview", nil)
	if int(preview["skippedCount"].(float64)) != 1 {
		t.Fatalf("expected pinned worktree skipped, got %v", preview)
	}
	cached := callWSOK(t, r, "workspaceCleanup.getCachedScan", nil)
	if cached["report"] == nil {
		t.Fatalf("expected cached cleanup report")
	}

	// Space analysis.
	space := callWSOK(t, r, "workspaceSpace.analyze", map[string]any{"root": wtDir})
	aid := space["analysisId"].(string)
	page := callWSOK(t, r, "workspaceSpace.getAnalysisPage", map[string]any{"analysisId": aid, "offset": 0, "limit": 10})
	if int(page["total"].(float64)) != 1 {
		t.Fatalf("expected 1 analyzed worktree, got %v", page)
	}

	// Unpin and delete.
	callWSOK(t, r, "worktree.set", map[string]any{"id": "wt-1", "isPinned": false})
	callWSOK(t, r, "worktree.rm", map[string]any{"id": "wt-1"})
	retired := callWSOK(t, r, "worktree.listRetiredNames", nil)
	if len(retired["names"].([]any)) == 0 {
		t.Fatalf("expected retired name recorded, got %v", retired)
	}
}

func TestFacadeWorkspaceGitAndRepo(t *testing.T) {
	_, r := newTestDaemonWithWorkspaceFacades(t)
	repoDir := initTestGitRepo(t)

	// Repo CRUD + extended metadata.
	callWSOK(t, r, "repo.add", map[string]any{"id": "r1", "name": "Demo", "path": repoDir, "defaultBranch": "main"})
	callWSOK(t, r, "repo.setBaseRef", map[string]any{"id": "r1", "baseRef": "develop"})
	br := callWSOK(t, r, "repo.baseRefDefault", map[string]any{"id": "r1"})
	if br["baseRef"] != "develop" {
		t.Fatalf("expected develop baseRef, got %v", br)
	}
	callWSOK(t, r, "repo.issueCommandWrite", map[string]any{"id": "r1", "command": "gh issue list"})
	ic := callWSOK(t, r, "repo.issueCommandRead", map[string]any{"id": "r1"})
	if ic["command"] != "gh issue list" {
		t.Fatalf("unexpected issue command: %v", ic)
	}
	preset := callWSOK(t, r, "repo.saveSparsePreset", map[string]any{"repoId": "r1", "name": "docs", "patterns": []string{"docs/"}})
	callWSOK(t, r, "repo.removeSparsePreset", map[string]any{"repoId": "r1", "id": preset["id"]})

	gitAvail := callWSOK(t, r, "repo.gitAvailable", nil)
	if gitAvail["available"] != true {
		t.Fatalf("expected git available: %v", gitAvail)
	}

	// Git read/write ops.
	if err := os.WriteFile(filepath.Join(repoDir, "note.txt"), []byte("hello git\n"), 0o644); err != nil {
		t.Fatalf("write note: %v", err)
	}
	st := callWSOK(t, r, "git.status", map[string]any{"worktreePath": repoDir})
	if len(st["files"].([]any)) == 0 {
		t.Fatalf("expected dirty file in status: %v", st)
	}
	callWSOK(t, r, "git.stage", map[string]any{"worktreePath": repoDir, "filePath": "note.txt"})
	msg := callWSOK(t, r, "git.generateCommitMessage", map[string]any{"worktreePath": repoDir})
	if msg["message"] == "" {
		t.Fatalf("expected generated commit message")
	}
	callWSOK(t, r, "git.commit", map[string]any{"worktreePath": repoDir, "message": "add note"})
	hist := callWSOK(t, r, "git.history", map[string]any{"worktreePath": repoDir, "limit": 5})
	if len(hist["commits"].([]any)) != 2 {
		t.Fatalf("expected 2 commits, got %v", hist)
	}
	callWSOK(t, r, "git.createBranch", map[string]any{"worktreePath": repoDir, "branch": "feat/test", "checkout": true})
	branches := callWSOK(t, r, "git.localBranches", map[string]any{"worktreePath": repoDir})
	if branches["current"] != "feat/test" {
		t.Fatalf("expected feat/test current branch, got %v", branches)
	}
	cmp := callWSOK(t, r, "git.branchCompare", map[string]any{"worktreePath": repoDir, "base": "main", "head": "feat/test"})
	if cmp["ahead"] == nil {
		t.Fatalf("expected branchCompare result, got %v", cmp)
	}
	co := callWSOK(t, r, "git.conflictOperation", map[string]any{"worktreePath": repoDir})
	if co["inProgress"] != false {
		t.Fatalf("expected no conflict in progress: %v", co)
	}
	callWSOK(t, r, "repo.addRemote", map[string]any{"repoPath": repoDir, "name": "origin", "url": "git@github.com:org/repo.git"})
	ru := callWSOK(t, r, "git.remoteFileUrl", map[string]any{"worktreePath": repoDir, "filePath": "README.md"})
	if ru["url"] != "https://github.com/org/repo/blob/HEAD/README.md" {
		t.Fatalf("unexpected remoteFileUrl: %v", ru)
	}
}

func TestFacadeWorkspaceFilesAndSecurity(t *testing.T) {
	_, r := newTestDaemonWithWorkspaceFacades(t)
	root := t.TempDir()

	// Write / read / chunk / list / rename / copy / delete.
	callWSOK(t, r, "files.write", map[string]any{"root": root, "relPath": "docs/a.md", "content": "alpha beta gamma"})
	read := callWSOK(t, r, "files.read", map[string]any{"root": root, "relPath": "docs/a.md"})
	if read["content"] != "alpha beta gamma" {
		t.Fatalf("unexpected read content: %v", read)
	}
	chunk := callWSOK(t, r, "files.readChunk", map[string]any{"root": root, "relPath": "docs/a.md", "offset": 6, "maxBytes": 4})
	if chunk["content"] != "beta" {
		t.Fatalf("unexpected chunk content: %v", chunk)
	}
	mdList := callWSOK(t, r, "files.listMarkdownDocuments", map[string]any{"root": root})
	if len(mdList["documents"].([]any)) != 1 {
		t.Fatalf("expected 1 markdown document: %v", mdList)
	}

	// Path traversal MUST fail closed.
	esc := callWS(t, r, "files.read", map[string]any{"root": root, "relPath": "../../etc/passwd"})
	if esc.OK != nil && *esc.OK {
		t.Fatal("expected path traversal to fail closed")
	}

	// Base64 + chunked save + upload + terminal artifacts.
	callWSOK(t, r, "files.writeBase64", map[string]any{"root": root, "relPath": "bin.dat", "base64": base64.StdEncoding.EncodeToString([]byte("xyz"))})
	save := callWSOK(t, r, "files.saveBegin", map[string]any{"root": root, "relPath": "chunked.txt"})
	callWSOK(t, r, "files.saveChunk", map[string]any{"saveId": save["saveId"], "data": "hello "})
	callWSOK(t, r, "files.saveChunk", map[string]any{"saveId": save["saveId"], "data": "world"})
	callWSOK(t, r, "files.saveCommit", map[string]any{"saveId": save["saveId"]})
	chunked := callWSOK(t, r, "files.read", map[string]any{"root": root, "relPath": "chunked.txt"})
	if chunked["content"] != "hello world" {
		t.Fatalf("unexpected chunked save content: %v", chunked)
	}

	callWSOK(t, r, "files.writeTerminalArtifact", map[string]any{"name": "log.txt", "content": "artifact line"})
	art := callWSOK(t, r, "files.readTerminalArtifact", map[string]any{"name": "log.txt"})
	if art["content"] != "artifact line" {
		t.Fatalf("unexpected artifact content: %v", art)
	}

	// Search & watch/unwatch.
	sr := callWSOK(t, r, "files.search", map[string]any{"root": root, "query": "beta"})
	if int(sr["totalMatches"].(float64)) != 1 {
		t.Fatalf("expected 1 search match, got %v", sr)
	}
	w := callWSOK(t, r, "files.watch", map[string]any{"root": root})
	callWSOK(t, r, "files.unwatch", map[string]any{"id": w["id"]})

	// Copy / rename / delete.
	callWSOK(t, r, "files.copy", map[string]any{"root": root, "from": "chunked.txt", "to": "copy.txt"})
	callWSOK(t, r, "files.rename", map[string]any{"root": root, "from": "copy.txt", "to": "moved.txt"})
	callWSOK(t, r, "files.delete", map[string]any{"root": root, "relPath": "moved.txt"})
}

func TestFacadeWorkspaceProjectsGroupsFoldersPortsRefsMarkdown(t *testing.T) {
	_, r := newTestDaemonWithWorkspaceFacades(t)
	baseDir := t.TempDir()
	nestedRepo := filepath.Join(baseDir, "nested-repo")
	if err := os.MkdirAll(filepath.Join(nestedRepo, ".git"), 0o755); err != nil {
		t.Fatalf("mkdir nested git: %v", err)
	}

	// Project secrets & inline icons.
	t.Setenv("ORCA_TEST_SECRET_OK", "present")
	callWSOK(t, r, "project.setSecretBinding", map[string]any{"projectId": "p1", "name": "api", "envVar": "ORCA_TEST_SECRET_OK", "required": true})
	ready := callWSOK(t, r, "project.checkSecretsReadiness", map[string]any{"projectId": "p1"})
	if ready["ready"] != true {
		t.Fatalf("expected secrets ready, got %v", ready)
	}
	callWSOK(t, r, "project.deleteSecretBinding", map[string]any{"projectId": "p1", "name": "api"})

	// ProjectGroup + scan/import nested.
	g := callWSOK(t, r, "projectGroup.create", map[string]any{"name": "Core"})
	gid := g["id"].(string)
	callWSOK(t, r, "projectGroup.moveProject", map[string]any{"projectId": "p1", "toGroupId": gid})
	scan := callWSOK(t, r, "projectGroup.scanNested", map[string]any{"root": baseDir})
	if int(scan["count"].(float64)) != 1 {
		t.Fatalf("expected 1 nested repo, got %v", scan)
	}
	imp := callWSOK(t, r, "projectGroup.importNested", map[string]any{"root": baseDir, "groupId": gid})
	if int(imp["count"].(float64)) != 1 {
		t.Fatalf("expected 1 imported repo, got %v", imp)
	}

	// ProjectHostSetup.
	setup := callWSOK(t, r, "projectHostSetup.setupExistingFolder", map[string]any{"path": nestedRepo, "projectId": "p1"})
	callWSOK(t, r, "projectHostSetup.delete", map[string]any{"id": setup["id"]})

	// FolderWorkspace.
	fw := callWSOK(t, r, "folderWorkspace.create", map[string]any{"name": "Notes", "path": nestedRepo})
	st := callWSOK(t, r, "folderWorkspace.getPathStatus", map[string]any{"path": nestedRepo})
	if st["isGitRepo"] != true {
		t.Fatalf("expected isGitRepo=true, got %v", st)
	}
	callWSOK(t, r, "folderWorkspace.delete", map[string]any{"id": fw["id"]})

	// Reference + Markdown.
	refs := callWSOK(t, r, "reference.find", map[string]any{"query": "nested"})
	if len(refs["references"].([]any)) == 0 {
		t.Fatalf("expected matching reference, got %v", refs)
	}
	callWSOK(t, r, "markdown.saveTab", map[string]any{"id": "tab-1", "content": "# Notes"})
	tab := callWSOK(t, r, "markdown.readTab", map[string]any{"id": "tab-1"})
	if tab["content"] != "# Notes" {
		t.Fatalf("unexpected markdown tab: %v", tab)
	}

	// Ports: probe loopback test server + refuse killing protected pid.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	port, _ := strconv.Atoi(u.Port())
	probe := callWSOK(t, r, "workspacePorts.probePage", map[string]any{"port": port, "path": "/"})
	if probe["reachable"] != true || int(probe["statusCode"].(float64)) != 200 {
		t.Fatalf("unexpected probe result: %v", probe)
	}
	badKill := callWS(t, r, "workspacePorts.kill", map[string]any{"pid": 1})
	if badKill.OK != nil && *badKill.OK {
		t.Fatal("expected killing PID 1 to be refused")
	}

	// Concurrency smoke check under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			id := "tab-" + strconv.Itoa(n)
			callWSOK(t, r, "markdown.saveTab", map[string]any{"id": id, "content": "x"})
			callWSOK(t, r, "markdown.readTab", map[string]any{"id": id})
			callWSOK(t, r, "reference.list", nil)
		}(i)
	}
	wg.Wait()
}
