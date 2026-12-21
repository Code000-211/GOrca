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
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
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
	_, r := newTestDaemonWithWorkspaceFacades(t)
	wtDir := t.TempDir()

	// Create (auto-finalizes to active), show, list, protect, sort, autoName, archive, restore, rm.
	created := callWSOK(t, r, "worktree.create", map[string]any{"id": "wt-1", "path": wtDir, "branch": "feat/one"})
	createdWT, ok := created["worktree"].(map[string]any)
	if !ok || createdWT["status"] != "active" {
		t.Fatalf("expected worktree.create to return active worktree DTO, got %v", created)
	}
	got := callWSOK(t, r, "worktree.show", map[string]any{"id": "wt-1"})
	gotWT, ok := got["worktree"].(map[string]any)
	if !ok || gotWT["id"] != "wt-1" || gotWT["status"] != "active" {
		t.Fatalf("expected active wt-1 DTO, got %v", got)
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
	mdResp := callWS(t, r, "files.listMarkdownDocuments", map[string]any{"root": root})
	if mdResp.OK == nil || !*mdResp.OK {
		t.Fatalf("files.listMarkdownDocuments failed: %+v", mdResp.Error)
	}
	var mdDocs []map[string]any
	if err := json.Unmarshal(mdResp.Result, &mdDocs); err != nil || len(mdDocs) != 1 {
		t.Fatalf("expected bare 1-element markdown document array, got %s (err=%v)", string(mdResp.Result), err)
	}
	if mdDocs[0]["relativePath"] != "docs/a.md" || mdDocs[0]["basename"] != "a.md" || mdDocs[0]["name"] != "a" || mdDocs[0]["filePath"] != filepath.Join(root, "docs", "a.md") {
		t.Fatalf("unexpected markdown document entry: %#v", mdDocs[0])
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

func runGitTestCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v: %s", args, dir, err, string(out))
	}
	return string(out)
}

func TestFacadeWorkspaceRealGitWorktreeLifecycle(t *testing.T) {
	d, r := newTestDaemonWithWorkspaceFacades(t)
	repoDir := initTestGitRepo(t)
	callWSOK(t, r, "repo.add", map[string]any{"id": "repo-real", "name": "Real", "path": repoDir, "defaultBranch": "main"})

	// 1. GORCA params create a real git worktree on disk and bind RepoID.
	wt1Path := filepath.Join(t.TempDir(), "wt-real-1")
	created := callWSOK(t, r, "worktree.create", map[string]any{
		"id":         "wt-real-1",
		"repoId":     "repo-real",
		"path":       wt1Path,
		"branch":     "feat/real-one",
		"baseBranch": "main",
	})
	if created["status"] != "active" || created["worktree"].(map[string]any)["status"] != "active" {
		t.Fatalf("expected active status, got %v", created)
	}
	dotGitInfo, err := os.Lstat(filepath.Join(wt1Path, ".git"))
	if err != nil || !dotGitInfo.Mode().IsRegular() {
		t.Fatalf("expected linked worktree .git file at %s, info=%v err=%v", wt1Path, dotGitInfo, err)
	}
	if _, err := os.Stat(filepath.Join(wt1Path, "README.md")); err != nil {
		t.Fatalf("expected checked-out README.md in worktree: %v", err)
	}
	rows, err := d.store.ListWorktrees(context.Background(), "repo-real")
	if err != nil || len(rows) != 1 || rows[0].ID != "wt-real-1" {
		t.Fatalf("expected wt-real-1 persisted under repo-real, got rows=%+v err=%v", rows, err)
	}

	// Archive removes disk checkout; restore recreates it.
	arch := callWSOK(t, r, "worktree.archive", map[string]any{"worktree": "id:wt-real-1"})
	if arch["status"] != string(contracts.WorktreeArchivedCheckout) {
		t.Fatalf("expected archivedCheckout status, got %v", arch)
	}
	if _, err := os.Stat(wt1Path); !os.IsNotExist(err) {
		t.Fatalf("expected archived checkout removed from disk, err=%v", err)
	}
	rest := callWSOK(t, r, "worktree.restore", map[string]any{"worktree": "id:wt-real-1"})
	if rest["status"] != "active" {
		t.Fatalf("expected active status after restore, got %v", rest)
	}
	if _, err := os.Stat(filepath.Join(wt1Path, "README.md")); err != nil {
		t.Fatalf("expected restored README.md on disk: %v", err)
	}

	// Remove with deleteBranch deletes checkout AND branch AND finalizes state.
	removed := callWSOK(t, r, "worktree.rm", map[string]any{"worktree": "id:wt-real-1", "deleteBranch": true})
	if removed["status"] != "deleted" {
		t.Fatalf("expected deleted status after worktree.rm, got %v", removed)
	}
	if _, err := os.Stat(wt1Path); !os.IsNotExist(err) {
		t.Fatalf("expected worktree dir removed after worktree.rm, err=%v", err)
	}
	branches := runGitTestCmd(t, repoDir, "branch", "--list", "feat/real-one")
	if strings.TrimSpace(branches) != "" {
		t.Fatalf("expected branch feat/real-one deleted, got %q", branches)
	}

	// 2. Upstream params ({repo, name, baseBranch, branchNameOverride, path}).
	wt2Path := filepath.Join(t.TempDir(), "wt-upstream")
	up := callWSOK(t, r, "worktree.create", map[string]any{
		"repo":               "repo-real",
		"name":               "Upstream Task",
		"baseBranch":         "main",
		"branchNameOverride": "feat/upstream-override",
		"path":               wt2Path,
	})
	if up["status"] != "active" || up["branch"] != "feat/upstream-override" {
		t.Fatalf("unexpected upstream worktree.create result: %v", up)
	}
	if _, err := os.Stat(filepath.Join(wt2Path, "README.md")); err != nil {
		t.Fatalf("expected upstream worktree checked out on disk: %v", err)
	}
	callWSOK(t, r, "worktree.rm", map[string]any{"id": up["id"], "deleteBranch": true})
	if _, err := os.Stat(wt2Path); !os.IsNotExist(err) {
		t.Fatalf("expected upstream worktree removed from disk, err=%v", err)
	}
}

func TestFacadeWorkspaceGitCacheFreshAliasesAndSecurity(t *testing.T) {
	d, r := newTestDaemonWithWorkspaceFacades(t)
	repoDir := initTestGitRepo(t)
	callWSOK(t, r, "repo.add", map[string]any{"id": "repo-git", "name": "GitRepo", "path": repoDir, "defaultBranch": "main"})
	wtPath := filepath.Join(t.TempDir(), "wt-git-1")
	callWSOK(t, r, "worktree.create", map[string]any{
		"id":         "wt-git-1",
		"repoId":     "repo-git",
		"path":       wtPath,
		"branch":     "feat/cache",
		"baseBranch": "main",
	})

	// Modify a tracked file so diff is non-empty.
	if err := os.WriteFile(filepath.Join(wtPath, "README.md"), []byte("# Hello\nmodified\n"), 0o644); err != nil {
		t.Fatalf("write README.md: %v", err)
	}
	// Resolve linked worktree .git file and backdate index + README.md past the 2s racy-git margin
	// so the first scan marks the cache FRESH and subsequent calls MUST handle ErrCacheAlreadyFresh.
	gitDir, err := wsResolveGitDir(wtPath)
	if err != nil {
		t.Fatalf("wsResolveGitDir: %v", err)
	}
	oldTime := time.Now().Add(-10 * time.Second)
	if err := os.Chtimes(filepath.Join(wtPath, "README.md"), oldTime, oldTime); err != nil {
		t.Fatalf("chtimes README.md: %v", err)
	}
	if err := os.Chtimes(filepath.Join(gitDir, "index"), oldTime, oldTime); err != nil {
		t.Fatalf("chtimes index: %v", err)
	}

	// 2 consecutive git.status calls BOTH succeed using {worktree} selector.
	st1 := callWSOK(t, r, "git.status", map[string]any{"worktree": "wt-git-1"})
	if st1["stale"] != false || d.gitCacheFor(wtPath).Snapshot().State.Cache.Kind != gitcache.FreshnessFresh {
		t.Fatalf("expected cache FRESH after first git.status, st1=%v state=%+v", st1, d.gitCacheFor(wtPath).Snapshot().State)
	}
	st2 := callWSOK(t, r, "git.status", map[string]any{"worktree": "wt-git-1"})
	if len(st1["files"].([]any)) == 0 || len(st2["files"].([]any)) == 0 || st2["stale"] != false {
		t.Fatalf("expected dirty README.md and fresh cache in both status calls: st1=%v st2=%v", st1, st2)
	}

	// 2 consecutive git.diff calls BOTH succeed using {worktree} selector (hitting ErrCacheAlreadyFresh).
	df1 := callWSOK(t, r, "git.diff", map[string]any{"worktree": "wt-git-1"})
	df2 := callWSOK(t, r, "git.diff", map[string]any{"worktree": "wt-git-1"})
	if !strings.Contains(df1["diff"].(string), "modified") || !strings.Contains(df2["diff"].(string), "modified") {
		t.Fatalf("expected modified diff in both calls: df1=%v df2=%v", df1, df2)
	}

	// Linked worktree .git file resolution for git.conflictOperation & git.sequencerAbort.
	mergeHead := filepath.Join(gitDir, "MERGE_HEAD")
	if err := os.WriteFile(mergeHead, []byte("0000000000000000000000000000000000000000\n"), 0o644); err != nil {
		t.Fatalf("write MERGE_HEAD: %v", err)
	}
	co := callWSOK(t, r, "git.conflictOperation", map[string]any{"worktree": "wt-git-1"})
	if co["inProgress"] != true || co["operation"] != "merge" {
		t.Fatalf("expected linked worktree merge conflict detected, got %v", co)
	}
	seqResp := callWS(t, r, "git.sequencerAbort", map[string]any{"worktree": "wt-git-1"})
	if seqResp.OK == nil || !*seqResp.OK {
		if seqResp.Error == nil || strings.Contains(seqResp.Error.Message, "no active git sequencer operation") {
			t.Fatalf("expected git.sequencerAbort to resolve linked worktree MERGE_HEAD and invoke git merge --abort, got %+v", seqResp)
		}
	} else if _, statErr := os.Stat(mergeHead); !os.IsNotExist(statErr) {
		t.Fatalf("expected git.sequencerAbort to remove linked worktree MERGE_HEAD, statErr=%v", statErr)
	}
	_ = os.Remove(mergeHead)
	noSeqResp := callWS(t, r, "git.sequencerAbort", map[string]any{"worktree": "wt-git-1"})
	if noSeqResp.OK != nil && *noSeqResp.OK {
		t.Fatal("expected git.sequencerAbort without active sequencer op to fail closed")
	}

	// Flag injection guards must reject leading '-'.
	for _, tc := range []struct {
		method string
		params map[string]any
	}{
		{"git.branchCompare", map[string]any{"worktree": "wt-git-1", "base": "--help", "head": "HEAD"}},
		{"git.branchDiff", map[string]any{"worktree": "wt-git-1", "base": "main", "head": "--output=/tmp/x"}},
		{"git.commitCompare", map[string]any{"worktree": "wt-git-1", "from": "--stat", "to": "HEAD"}},
		{"git.localBaseBranchSyncStatus", map[string]any{"worktree": "wt-git-1", "baseBranch": "--all"}},
		{"git.remoteCommitUrl", map[string]any{"worktree": "wt-git-1", "sha": "HEAD", "remote": "--all"}},
		{"git.remoteFileUrl", map[string]any{"worktree": "wt-git-1", "filePath": "README.md", "remote": "--all"}},
		{"git.undoLocalBaseBranchSync", map[string]any{"worktree": "wt-git-1", "baseBranch": "-bad", "targetSha": "HEAD"}},
		{"repo.addRemote", map[string]any{"repoPath": repoDir, "name": "evil", "url": "--upload-pack=sh"}},
	} {
		resp := callWS(t, r, tc.method, tc.params)
		if resp.OK != nil && *resp.OK {
			t.Errorf("expected flag injection rejected for %s with %v", tc.method, tc.params)
		}
	}

	// Upstream alias params on files.* and repo.*.
	callWSOK(t, r, "files.writeBase64", map[string]any{
		"worktree":      "wt-git-1",
		"relativePath":  "alias.txt",
		"contentBase64": base64.StdEncoding.EncodeToString([]byte("alias-ok")),
	})
	rd := callWSOK(t, r, "files.read", map[string]any{"worktree": "wt-git-1", "relativePath": "alias.txt"})
	if rd["content"] != "alias-ok" {
		t.Fatalf("unexpected files.read alias content: %v", rd)
	}
	callWSOK(t, r, "files.rename", map[string]any{
		"worktree":        "wt-git-1",
		"oldRelativePath": "alias.txt",
		"newRelativePath": "alias-renamed.txt",
	})
	if _, err := os.Stat(filepath.Join(wtPath, "alias-renamed.txt")); err != nil {
		t.Fatalf("expected renamed alias file: %v", err)
	}

	destParent := t.TempDir()
	tgt := callWSOK(t, r, "repo.checkCloneTarget", map[string]any{"destination": destParent, "folderName": "demo-clone"})
	if tgt["available"] != true || tgt["targetPath"] != filepath.Join(destParent, "demo-clone") {
		t.Fatalf("unexpected checkCloneTarget alias result: %v", tgt)
	}
	badFolder := callWS(t, r, "repo.checkCloneTarget", map[string]any{"destination": destParent, "folderName": "../escape"})
	if badFolder.OK != nil && *badFolder.OK {
		t.Fatal("expected folderName traversal rejected")
	}
	callWSOK(t, r, "repo.reorder", map[string]any{"orderedIds": []string{"repo-git"}})

	// Read/write upper bounds (16 MiB).
	tooBigRead := callWS(t, r, "files.read", map[string]any{"worktree": "wt-git-1", "relativePath": "alias-renamed.txt", "limit": wsDefaultMaxWriteBytes + 1})
	if tooBigRead.OK != nil && *tooBigRead.OK {
		t.Fatal("expected files.read limit > 16 MiB rejected")
	}
	oversize := strings.Repeat("a", wsDefaultMaxWriteBytes+1)
	tooBigWrite := callWS(t, r, "files.write", map[string]any{"worktree": "wt-git-1", "relativePath": "big.txt", "content": oversize})
	if tooBigWrite.OK != nil && *tooBigWrite.OK {
		t.Fatal("expected files.write > 16 MiB rejected")
	}
	save := callWSOK(t, r, "files.saveBegin", map[string]any{"worktree": "wt-git-1", "relativePath": "big-save.txt"})
	halfPlus := strings.Repeat("b", (wsDefaultMaxWriteBytes/2)+1)
	callWSOK(t, r, "files.saveChunk", map[string]any{"saveId": save["saveId"], "data": halfPlus})
	tooBigChunk := callWS(t, r, "files.saveChunk", map[string]any{"saveId": save["saveId"], "data": halfPlus})
	if tooBigChunk.OK != nil && *tooBigChunk.OK {
		t.Fatal("expected cumulative saveChunk > 16 MiB rejected")
	}
	callWSOK(t, r, "files.saveAbort", map[string]any{"saveId": save["saveId"]})
	tooBigUpload := callWS(t, r, "files.uploadCommit", map[string]any{"worktree": "wt-git-1", "relativePath": "big-up.txt", "data": oversize})
	if tooBigUpload.OK != nil && *tooBigUpload.OK {
		t.Fatal("expected files.uploadCommit > 16 MiB rejected")
	}
}

func TestFacadeWorkspaceFilesWatchPersistsAndPublishes(t *testing.T) {
	d, r := newTestDaemonWithWorkspaceFacades(t)
	watchDir := t.TempDir()

	evCh, unsub := d.Events().Subscribe(64)
	defer unsub()

	// Cancel the per-RPC request context immediately after files.watch returns.
	reqCtx, reqCancel := context.WithCancel(context.Background())
	params, _ := json.Marshal(map[string]any{"subscriptionId": "sub-live-1", "root": watchDir})
	resp := r.HandleRPC(reqCtx, contracts.RPCRequest{
		ID:     "watch-live",
		Method: "files.watch",
		Params: params,
	})
	reqCancel()
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("files.watch failed: %+v", resp.Error)
	}

	genBefore := d.gitCacheFor(watchDir).Snapshot().State.CurrentGen

	// Wait briefly to confirm watcher stays alive after request ctx cancel, then mutate a file.
	time.Sleep(100 * time.Millisecond)
	target := filepath.Join(watchDir, "changed.txt")
	if err := os.WriteFile(target, []byte("hello watcher"), 0o644); err != nil {
		t.Fatalf("write changed.txt: %v", err)
	}

	deadline := time.After(3 * time.Second)
	gotEvent := false
	for !gotEvent {
		select {
		case ev := <-evCh:
			if ev.Topic == "files.changed" {
				payload, ok := ev.Payload.(map[string]any)
				if ok && payload["subscriptionId"] == "sub-live-1" {
					gotEvent = true
				}
			}
		case <-deadline:
			t.Fatal("timed out waiting for files.changed event after RPC ctx cancellation")
		}
	}

	if genAfter := d.gitCacheFor(watchDir).Snapshot().State.CurrentGen; genAfter <= genBefore {
		t.Fatalf("expected gitCache CurrentGen incremented by watcher (before=%d after=%d)", genBefore, genAfter)
	}

	un := callWSOK(t, r, "files.unwatch", map[string]any{"subscriptionId": "sub-live-1"})
	if un["removed"] != true {
		t.Fatalf("expected subscription removed on unwatch, got %v", un)
	}
}

func TestFacadeWorkspaceCleanupSkipsDirtyAndUnmerged(t *testing.T) {
	d, r := newTestDaemonWithWorkspaceFacades(t)
	repoDir := initTestGitRepo(t)
	callWSOK(t, r, "repo.add", map[string]any{"id": "repo-clean", "name": "CleanRepo", "path": repoDir, "defaultBranch": "main"})

	// 1. Dirty worktree on merged branch -> MUST be skipped (dirty_worktree).
	wtDirty := filepath.Join(t.TempDir(), "wt-dirty")
	callWSOK(t, r, "worktree.create", map[string]any{"id": "wt-dirty", "repoId": "repo-clean", "path": wtDirty, "branch": "feat/dirty", "baseBranch": "main"})
	if err := os.WriteFile(filepath.Join(wtDirty, "dirty.txt"), []byte("uncommitted"), 0o644); err != nil {
		t.Fatalf("write dirty.txt: %v", err)
	}

	// 2. Clean worktree on unmerged branch -> MUST be skipped (unmerged_branch).
	wtUnmerged := filepath.Join(t.TempDir(), "wt-unmerged")
	callWSOK(t, r, "worktree.create", map[string]any{"id": "wt-unmerged", "repoId": "repo-clean", "path": wtUnmerged, "branch": "feat/unmerged", "baseBranch": "main"})
	if err := os.WriteFile(filepath.Join(wtUnmerged, "feature.txt"), []byte("new work"), 0o644); err != nil {
		t.Fatalf("write feature.txt: %v", err)
	}
	runGitTestCmd(t, wtUnmerged, "add", "feature.txt")
	runGitTestCmd(t, wtUnmerged, "commit", "-m", "unmerged commit")

	// 3. Clean worktree on merged branch -> eligible.
	wtMerged := filepath.Join(t.TempDir(), "wt-merged")
	callWSOK(t, r, "worktree.create", map[string]any{"id": "wt-merged", "repoId": "repo-clean", "path": wtMerged, "branch": "feat/merged", "baseBranch": "main"})

	callWSOK(t, r, "workspaceCleanup.applyRules", map[string]any{
		"enabled":       true,
		"skipDirty":     true,
		"skipUnmerged":  true,
		"minAgeSeconds": 0,
	})

	rep := callWSOK(t, r, "workspaceCleanup.runNow", nil)
	if int(rep["eligibleCount"].(float64)) != 1 || int(rep["skippedCount"].(float64)) != 2 || int(rep["removed"].(float64)) != 1 {
		t.Fatalf("unexpected cleanup report counts: %v", rep)
	}

	reasons := make(map[string]string)
	sizes := make(map[string]int64)
	for _, raw := range rep["decisions"].([]any) {
		dec := raw.(map[string]any)
		id := dec["worktreeId"].(string)
		reasons[id] = dec["reason"].(string)
		sizes[id] = int64(dec["estimatedBytes"].(float64))
	}
	if reasons["wt-dirty"] != "dirty_worktree" {
		t.Fatalf("expected wt-dirty skipped as dirty_worktree, got %q", reasons["wt-dirty"])
	}
	if reasons["wt-unmerged"] != "unmerged_branch" {
		t.Fatalf("expected wt-unmerged skipped as unmerged_branch, got %q", reasons["wt-unmerged"])
	}
	if reasons["wt-merged"] != "eligible" {
		t.Fatalf("expected wt-merged eligible, got %q", reasons["wt-merged"])
	}
	if sizes["wt-merged"] <= 0 {
		t.Fatalf("expected positive estimatedBytes for wt-merged, got %d", sizes["wt-merged"])
	}

	if rec, err := d.worktrees.Get("wt-dirty"); err != nil || rec.Status != contracts.WorktreeActive {
		t.Fatalf("expected wt-dirty still active, got rec=%+v err=%v", rec, err)
	}
	if rec, err := d.worktrees.Get("wt-unmerged"); err != nil || rec.Status != contracts.WorktreeActive {
		t.Fatalf("expected wt-unmerged still active, got rec=%+v err=%v", rec, err)
	}
	if _, err := os.Stat(wtDirty); err != nil {
		t.Fatalf("expected wt-dirty directory preserved on disk: %v", err)
	}
	if _, err := os.Stat(wtUnmerged); err != nil {
		t.Fatalf("expected wt-unmerged directory preserved on disk: %v", err)
	}
	if rec, err := d.worktrees.Get("wt-merged"); err != nil || rec.Status != contracts.WorktreeDeleted {
		t.Fatalf("expected wt-merged deleted, got rec=%+v err=%v", rec, err)
	}
}

func TestFacadeWorkspaceUpstreamContractsAndSafety(t *testing.T) {
	d, r := newTestDaemonWithWorkspaceFacades(t)

	// 1. Empty repo.list, worktree.list, worktree.detectedList MUST serialize [] (never null).
	rlEmpty := callWSOK(t, r, "repo.list", nil)
	if repos, ok := rlEmpty["repos"].([]any); !ok || len(repos) != 0 {
		t.Fatalf("expected empty non-null repos array, got %#v", rlEmpty["repos"])
	}
	wlEmpty := callWSOK(t, r, "worktree.list", map[string]any{"repo": "nonexistent"})
	if wts, ok := wlEmpty["worktrees"].([]any); !ok || len(wts) != 0 {
		t.Fatalf("expected empty non-null worktrees array, got %#v", wlEmpty["worktrees"])
	}
	dlEmpty := callWSOK(t, r, "worktree.detectedList", map[string]any{"repo": "nonexistent"})
	if wts, ok := dlEmpty["worktrees"].([]any); !ok || len(wts) != 0 || dlEmpty["repoId"] != "nonexistent" || dlEmpty["authoritative"] != true || dlEmpty["source"] != "runtime" {
		t.Fatalf("unexpected empty detectedList: %#v", dlEmpty)
	}

	// 2. repo.defaultCreateParent returns both parentPath and path.
	dp := callWSOK(t, r, "repo.defaultCreateParent", nil)
	if dp["parentPath"] == "" || dp["parentPath"] != dp["path"] {
		t.Fatalf("expected parentPath and path to match, got %#v", dp)
	}

	// 3. repo.create with {parentPath, name, kind:"git"} initializes real git repo & returns {repo}.
	createParent := t.TempDir()
	rc := callWSOK(t, r, "repo.create", map[string]any{"parentPath": createParent, "name": "alpha-repo", "kind": "git"})
	createdRepo, ok := rc["repo"].(map[string]any)
	if !ok || createdRepo["id"] == "" || createdRepo["displayName"] != "alpha-repo" || createdRepo["kind"] != "git" || createdRepo["badgeColor"] == "" {
		t.Fatalf("unexpected repo.create DTO: %#v", rc)
	}
	if _, ok := createdRepo["addedAt"].(float64); !ok || createdRepo["addedAt"].(float64) <= 0 {
		t.Fatalf("expected positive numeric addedAt epoch ms, got %#v", createdRepo["addedAt"])
	}
	alphaPath := createdRepo["path"].(string)
	if !wsHasGitMarker(alphaPath) {
		t.Fatalf("expected .git initialized in %s", alphaPath)
	}

	// 4. repo.add without id/displayName auto-generates id & defaults displayName.
	repoDir := initTestGitRepo(t)
	ra := callWSOK(t, r, "repo.add", map[string]any{"path": repoDir})
	addedRepo := ra["repo"].(map[string]any)
	addedID := addedRepo["id"].(string)
	if addedID == "" || addedRepo["displayName"] != filepath.Base(repoDir) || addedRepo["kind"] != "git" {
		t.Fatalf("unexpected repo.add DTO: %#v", ra)
	}

	// 5. repo.update accepts {repo, updates} and returns {repo}.
	ru := callWSOK(t, r, "repo.update", map[string]any{
		"repo": addedID,
		"updates": map[string]any{
			"displayName": "Renamed Demo",
			"badgeColor":  "#22c55e",
		},
	})
	updatedRepo := ru["repo"].(map[string]any)
	if updatedRepo["displayName"] != "Renamed Demo" || updatedRepo["badgeColor"] != "#22c55e" {
		t.Fatalf("unexpected repo.update DTO: %#v", ru)
	}

	// 6. repo.checkCloneTarget returns {target, available, exists, targetPath} and repo.clone registers in store.
	cloneDest := t.TempDir()
	chkFree := callWSOK(t, r, "repo.checkCloneTarget", map[string]any{"url": "https://example.com/org/cloned.git", "destination": cloneDest, "folderName": "cloned"})
	tgtFree, ok := chkFree["target"].(map[string]any)
	if !ok || tgtFree["status"] != "free" || tgtFree["folderName"] != "cloned" || chkFree["available"] != true || chkFree["exists"] != false {
		t.Fatalf("unexpected free checkCloneTarget: %#v", chkFree)
	}
	cl := callWSOK(t, r, "repo.clone", map[string]any{"url": repoDir, "destination": cloneDest, "folderName": "cloned"})
	clonedRepo, ok := cl["repo"].(map[string]any)
	if !ok || cl["ok"] != true || clonedRepo["path"] != filepath.Join(cloneDest, "cloned") {
		t.Fatalf("unexpected repo.clone result: %#v", cl)
	}
	if _, found, err := d.store.GetRepo(context.Background(), clonedRepo["id"].(string)); err != nil || !found {
		t.Fatalf("expected cloned repo registered in store, found=%v err=%v", found, err)
	}
	chkTaken := callWSOK(t, r, "repo.checkCloneTarget", map[string]any{"url": repoDir, "destination": cloneDest, "folderName": "cloned"})
	tgtTaken := chkTaken["target"].(map[string]any)
	if tgtTaken["status"] != "taken" || tgtTaken["reason"] != "other-repository" || chkTaken["available"] != false || chkTaken["exists"] != true {
		t.Fatalf("unexpected taken checkCloneTarget: %#v", chkTaken)
	}

	// 7. worktree.create failure rolls back DB row (no ghost deleted row!).
	badCreate := callWS(t, r, "worktree.create", map[string]any{
		"id":         "wt-bad-base",
		"repo":       addedID,
		"path":       filepath.Join(t.TempDir(), "wt-bad"),
		"branch":     "feat/bad-base",
		"baseBranch": "refs/heads/does-not-exist",
	})
	if badCreate.OK != nil && *badCreate.OK {
		t.Fatal("expected worktree.create with invalid baseBranch to fail")
	}
	if _, exists, _ := d.store.GetWorktree(context.Background(), "wt-bad-base"); exists {
		t.Fatal("expected failed worktree.create DB row rolled back with no ghost row")
	}

	// 8. worktree.create + "id:" selector prefix + worktree.set without id + detectedList + lineageList map.
	wtPath := filepath.Join(t.TempDir(), "wt-sel")
	callWSOK(t, r, "worktree.create", map[string]any{
		"id":         "wt-sel",
		"repo":       addedID,
		"path":       wtPath,
		"branch":     "feat/selector",
		"baseBranch": "main",
	})
	setRes := callWSOK(t, r, "worktree.set", map[string]any{
		"worktree":    "id:wt-sel",
		"isPinned":    true,
		"displayName": "Pinned Selector WT",
		"comment":     "QA note",
	})
	setWT := setRes["worktree"].(map[string]any)
	if setWT["isPinned"] != true || setWT["displayName"] != "Pinned Selector WT" || setWT["comment"] != "QA note" || setWT["isMainWorktree"] != false {
		t.Fatalf("unexpected worktree.set DTO: %#v", setRes)
	}
	dl := callWSOK(t, r, "worktree.detectedList", map[string]any{"repo": addedID})
	if dl["repoId"] != addedID || dl["authoritative"] != true || dl["source"] != "runtime" {
		t.Fatalf("unexpected detectedList header: %#v", dl)
	}
	dlWTs := dl["worktrees"].([]any)
	if len(dlWTs) < 1 {
		t.Fatalf("expected detectedList entries, got %#v", dl)
	}
	firstDL := dlWTs[0].(map[string]any)
	if firstDL["ownership"] == "" || firstDL["visible"] != true {
		t.Fatalf("expected ownership & visible on detectedList row, got %#v", firstDL)
	}
	lin := callWSOK(t, r, "worktree.lineageList", nil)
	linMap, ok := lin["lineage"].(map[string]any)
	if !ok || linMap["wt-sel"] == nil {
		t.Fatalf("expected lineage to be object map keyed by worktree ID, got %#v", lin["lineage"])
	}

	// Unknown "id:" selector must fail closed and propagate through git.blame.
	blameResp := callWS(t, r, "git.blame", map[string]any{"worktree": "id:missing-wt", "filePath": "README.md"})
	if blameResp.OK != nil && *blameResp.OK {
		t.Fatal("expected git.blame on missing worktree to fail")
	}
	if !strings.Contains(blameResp.Error.Message, "unknown worktree") {
		t.Fatalf("expected git.blame to propagate wsResolveWorktreeOrDir error, got %q", blameResp.Error.Message)
	}

	// 9. files.browseServerDir (~ expansion, symlinked dir, isGitRepo).
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	linkedRepo := filepath.Join(t.TempDir(), "linked-repo")
	if err := os.MkdirAll(filepath.Join(linkedRepo, ".git"), 0o755); err != nil {
		t.Fatalf("mkdir linkedRepo: %v", err)
	}
	if err := os.Symlink(linkedRepo, filepath.Join(fakeHome, "sym-repo")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	bd := callWSOK(t, r, "files.browseServerDir", map[string]any{"path": "~"})
	if bd["resolvedPath"] != fakeHome || bd["pathFlavor"] != "posix" || bd["isGitRepo"] != false {
		t.Fatalf("unexpected browseServerDir response: %#v", bd)
	}
	foundSym := false
	for _, raw := range bd["entries"].([]any) {
		e := raw.(map[string]any)
		if e["name"] == "sym-repo" {
			foundSym = true
			if e["isDirectory"] != true || e["isSymlink"] != true || e["isGitRepo"] != true {
				t.Fatalf("expected symlinked git repo marked correctly, got %#v", e)
			}
		}
	}
	if !foundSym {
		t.Fatalf("expected sym-repo in browseServerDir entries: %#v", bd["entries"])
	}

	// 10. files.readDir returns bare DirEntry[]; files.listAll returns string[] and skips .git file in linked worktree!
	rdResp := callWS(t, r, "files.readDir", map[string]any{"worktree": "id:wt-sel", "relativePath": ""})
	if rdResp.OK == nil || !*rdResp.OK {
		t.Fatalf("files.readDir failed: %+v", rdResp.Error)
	}
	var rdEntries []map[string]any
	if err := json.Unmarshal(rdResp.Result, &rdEntries); err != nil {
		t.Fatalf("expected bare array from files.readDir, got %s: %v", string(rdResp.Result), err)
	}
	hasReadme := false
	for _, e := range rdEntries {
		if e["name"] == "README.md" {
			hasReadme = true
			if e["isDirectory"] != false || e["isSymlink"] != false {
				t.Fatalf("unexpected README.md dirEntry: %#v", e)
			}
		}
	}
	if !hasReadme {
		t.Fatalf("expected README.md in readDir: %#v", rdEntries)
	}
	laResp := callWS(t, r, "files.listAll", map[string]any{"worktree": "id:wt-sel"})
	if laResp.OK == nil || !*laResp.OK {
		t.Fatalf("files.listAll failed: %+v", laResp.Error)
	}
	var listedPaths []string
	if err := json.Unmarshal(laResp.Result, &listedPaths); err != nil {
		t.Fatalf("expected bare string[] from files.listAll, got %s: %v", string(laResp.Result), err)
	}
	for _, lp := range listedPaths {
		if lp == ".git" || lp == ".jj" {
			t.Fatalf("expected .git/.jj file skipped by files.listAll, got %v", listedPaths)
		}
	}

	// 11. files.search returns {files:[{filePath,relativePath,matches:[{line,column,matchLength,lineContent}]}],totalMatches,truncated} and singular includePattern.
	if err := os.WriteFile(filepath.Join(wtPath, "keep.go"), []byte("package main\n// needle here\n"), 0o644); err != nil {
		t.Fatalf("write keep.go: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtPath, "skip.txt"), []byte("needle here\n"), 0o644); err != nil {
		t.Fatalf("write skip.txt: %v", err)
	}
	sr := callWSOK(t, r, "files.search", map[string]any{"worktree": "id:wt-sel", "query": "needle", "includePattern": "*.go"})
	srFiles, ok := sr["files"].([]any)
	if !ok || len(srFiles) != 1 || int(sr["totalMatches"].(float64)) != 1 {
		t.Fatalf("unexpected files.search response: %#v", sr)
	}
	sf := srFiles[0].(map[string]any)
	sm := sf["matches"].([]any)[0].(map[string]any)
	if sf["relativePath"] != "keep.go" || int(sm["line"].(float64)) != 2 || int(sm["column"].(float64)) < 1 || int(sm["matchLength"].(float64)) != len("needle") {
		t.Fatalf("unexpected files.search match DTO: %#v", sf)
	}

	// 12. files.stat (isDirectory, numeric mtime, size), files.readChunk (contentBase64, length), files.copy (sourceRelativePath/destinationRelativePath), files.writeIfUnchanged (diskPrecondition).
	st := callWSOK(t, r, "files.stat", map[string]any{"worktree": "id:wt-sel", "relativePath": "keep.go"})
	if st["isDirectory"] != false || st["mtime"].(float64) <= 0 || st["size"].(float64) <= 0 {
		t.Fatalf("unexpected files.stat DTO: %#v", st)
	}
	ch := callWSOK(t, r, "files.readChunk", map[string]any{"worktree": "id:wt-sel", "relativePath": "keep.go", "offset": 0, "length": 7})
	decoded, err := base64.StdEncoding.DecodeString(ch["contentBase64"].(string))
	if err != nil || string(decoded) != "package" || int(ch["bytesRead"].(float64)) != 7 || ch["eof"] != false {
		t.Fatalf("unexpected files.readChunk DTO: %#v", ch)
	}
	callWSOK(t, r, "files.copy", map[string]any{
		"worktree":                "id:wt-sel",
		"sourceRelativePath":      "keep.go",
		"destinationRelativePath": "copied.go",
	})
	origBytes, _ := os.ReadFile(filepath.Join(wtPath, "copied.go"))
	sig := wsDiskBaselineSignature(string(origBytes))
	noopWrite := callWSOK(t, r, "files.writeIfUnchanged", map[string]any{
		"worktree":         "id:wt-sel",
		"relativePath":     "copied.go",
		"content":          string(origBytes),
		"diskPrecondition": map[string]any{"expectedSignature": sig},
	})
	if noopWrite["ok"] != true || noopWrite["unchanged"] != true {
		t.Fatalf("expected identical noop writeIfUnchanged, got %#v", noopWrite)
	}
	badWrite := callWSOK(t, r, "files.writeIfUnchanged", map[string]any{
		"worktree":         "id:wt-sel",
		"relativePath":     "copied.go",
		"content":          "new content",
		"diskPrecondition": map[string]any{"expectedSignature": "0-0-0"},
	})
	if badWrite["ok"] != false || badWrite["diskConflict"] != "changed" {
		t.Fatalf("expected diskConflict=changed, got %#v", badWrite)
	}
	missWrite := callWSOK(t, r, "files.writeIfUnchanged", map[string]any{
		"worktree":         "id:wt-sel",
		"relativePath":     "missing.go",
		"content":          "created",
		"diskPrecondition": map[string]any{"expectedSignature": "0-0-0"},
	})
	if missWrite["ok"] != false || missWrite["diskConflict"] != "missing" {
		t.Fatalf("expected diskConflict=missing, got %#v", missWrite)
	}
	goodWrite := callWSOK(t, r, "files.writeIfUnchanged", map[string]any{
		"worktree":         "id:wt-sel",
		"relativePath":     "copied.go",
		"content":          "updated content",
		"diskPrecondition": map[string]any{"expectedSignature": sig},
	})
	if goodWrite["ok"] != true {
		t.Fatalf("expected matching precondition write to succeed, got %#v", goodWrite)
	}

	// 13. git.bulkStage / git.bulkUnstage safety (empty filePaths without scope = safe no-op!) + alias params.
	callWSOK(t, r, "git.bulkStage", map[string]any{"worktree": "id:wt-sel", "filePaths": []string{}})
	stagedEmpty := runGitTestCmd(t, wtPath, "diff", "--cached", "--name-only")
	if strings.TrimSpace(stagedEmpty) != "" {
		t.Fatalf("expected empty git.bulkStage to be no-op, got staged: %q", stagedEmpty)
	}
	callWSOK(t, r, "git.bulkStage", map[string]any{"worktree": "id:wt-sel", "filePaths": []string{"keep.go"}})
	stagedOne := strings.TrimSpace(runGitTestCmd(t, wtPath, "diff", "--cached", "--name-only"))
	if stagedOne != "keep.go" {
		t.Fatalf("expected only keep.go staged, got %q", stagedOne)
	}
	callWSOK(t, r, "git.bulkUnstage", map[string]any{"worktree": "id:wt-sel", "filePaths": []string{}})
	stillStaged := strings.TrimSpace(runGitTestCmd(t, wtPath, "diff", "--cached", "--name-only"))
	if stillStaged != "keep.go" {
		t.Fatalf("expected empty git.bulkUnstage to be no-op, got %q", stillStaged)
	}
	scoped := callWSOK(t, r, "git.bulkStage", map[string]any{"worktree": "id:wt-sel", "filePaths": []string{}, "scope": "all"})
	if scoped["stagedScope"] != "all" {
		t.Fatalf("expected stagedScope=all receipt, got %#v", scoped)
	}
	callWSOK(t, r, "git.commit", map[string]any{"worktree": "id:wt-sel", "message": "selector commit"})
	bc := callWSOK(t, r, "git.branchCompare", map[string]any{"worktree": "id:wt-sel", "baseRef": "main"})
	if int(bc["ahead"].(float64)) != 1 {
		t.Fatalf("expected ahead=1 with baseRef, got %#v", bc)
	}
	headSHA := strings.TrimSpace(runGitTestCmd(t, wtPath, "rev-parse", "HEAD"))
	cc := callWSOK(t, r, "git.commitCompare", map[string]any{"worktree": "id:wt-sel", "commitId": headSHA})
	if !strings.Contains(cc["stat"].(string), "keep.go") {
		t.Fatalf("expected keep.go in commitCompare stat, got %#v", cc)
	}
	callWSOK(t, r, "repo.addRemote", map[string]any{"repoPath": wtPath, "name": "origin", "url": "git@github.com:org/sel.git"})
	rfu := callWSOK(t, r, "git.remoteFileUrl", map[string]any{"worktree": "id:wt-sel", "relativePath": "keep.go", "line": 2, "endLine": 5})
	if rfu["url"] != "https://github.com/org/sel/blob/HEAD/keep.go#L2-L5" {
		t.Fatalf("unexpected remoteFileUrl with relativePath: %#v", rfu)
	}

	// 14. folderWorkspace schema (finite Unix ms timestamps & upstream field names).
	fw := callWSOK(t, r, "folderWorkspace.create", map[string]any{
		"projectGroupId": "grp-1",
		"name":           "Docs",
		"folderPath":     wtPath,
	})
	fwObj, ok := fw["folderWorkspace"].(map[string]any)
	if !ok || fwObj["projectGroupId"] != "grp-1" || fwObj["folderPath"] != wtPath || fwObj["sortOrder"].(float64) != 0 {
		t.Fatalf("unexpected folderWorkspace DTO: %#v", fw)
	}
	for _, k := range []string{"lastActivityAt", "createdAt", "updatedAt"} {
		if v, ok := fwObj[k].(float64); !ok || v <= 0 {
			t.Fatalf("expected finite Unix ms number for folderWorkspace.%s, got %#v", k, fwObj[k])
		}
	}
	fwUp := callWSOK(t, r, "folderWorkspace.update", map[string]any{
		"folderWorkspaceId": fwObj["id"],
		"updates":           map[string]any{"name": "Docs Updated", "isPinned": true},
	})
	fwUpObj := fwUp["folderWorkspace"].(map[string]any)
	if fwUpObj["name"] != "Docs Updated" || fwUpObj["isPinned"] != true {
		t.Fatalf("unexpected folderWorkspace.update DTO: %#v", fwUp)
	}
	ps := callWSOK(t, r, "folderWorkspace.getPathStatus", map[string]any{"scope": "folder-workspace", "folderWorkspaceId": fwObj["id"]})
	psObj := ps["status"].(map[string]any)
	if psObj["exists"] != true || psObj["path"] != wtPath {
		t.Fatalf("unexpected folderWorkspace.getPathStatus DTO: %#v", ps)
	}
	callWSOK(t, r, "folderWorkspace.delete", map[string]any{"folderWorkspaceId": fwObj["id"]})
}

func TestFacadeWorkspaceRound2Fixes(t *testing.T) {
	d, r := newTestDaemonWithWorkspaceFacades(t)
	ctx := context.Background()
	repoDir := initTestGitRepo(t)
	if err := os.WriteFile(filepath.Join(repoDir, ".gitignore"), []byte("*.log\n"), 0o644); err != nil {
		t.Fatalf("write .gitignore: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "hello.txt"), []byte("needle line\n"), 0o644); err != nil {
		t.Fatalf("write hello.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "rename_me.txt"), []byte("move me\n"), 0o644); err != nil {
		t.Fatalf("write rename_me.txt: %v", err)
	}
	runGitTestCmd(t, repoDir, "add", ".gitignore", "hello.txt", "rename_me.txt")
	runGitTestCmd(t, repoDir, "commit", "-m", "round2 fixtures")

	// BUG-5: empty listRetiredNames and project.list must return non-nil JSON arrays [].
	retiredEmpty := callWSOK(t, r, "worktree.listRetiredNames", nil)
	if arr, ok := retiredEmpty["names"].([]any); !ok || len(arr) != 0 {
		t.Fatalf("expected non-nil empty [] for worktree.listRetiredNames, got %#v", retiredEmpty)
	}
	projEmpty := callWSOK(t, r, "project.list", nil)
	if arr, ok := projEmpty["projects"].([]any); !ok || len(arr) != 0 {
		t.Fatalf("expected non-nil empty [] for project.list, got %#v", projEmpty)
	}

	// Register repo & prepare synthetic primary checkout selector + external linked worktree selector.
	added := callWSOK(t, r, "repo.add", map[string]any{"id": "repo-r2", "name": "R2", "path": repoDir})
	repoID := added["repo"].(map[string]any)["id"].(string)
	synthID := repoID + "::" + repoDir
	synthSel := "id:" + synthID
	pathSel := "path:" + repoDir

	extWTDir := filepath.Join(t.TempDir(), "ext-wt")
	runGitTestCmd(t, repoDir, "worktree", "add", "-b", "feat/ext", extWTDir, "HEAD")
	extSynthSel := "id:" + repoID + "::" + extWTDir

	// BUG-1: synthetic "<repoId>::<wtPath>" and "path:" resolve across files.*, git.*, and worktree.*.
	mustReadDir := func(sel string) {
		t.Helper()
		resp := callWS(t, r, "files.readDir", map[string]any{"worktree": sel, "relativePath": ""})
		if resp.OK == nil || !*resp.OK {
			t.Fatalf("files.readDir(%q) failed: %+v", sel, resp.Error)
		}
		var entries []map[string]any
		if err := json.Unmarshal(resp.Result, &entries); err != nil || len(entries) == 0 {
			t.Fatalf("expected non-empty DirEntry[] for %q, got %s (err=%v)", sel, string(resp.Result), err)
		}
	}
	mustReadDir(synthSel)
	mustReadDir(extSynthSel)
	mustReadDir(pathSel)

	laResp := callWS(t, r, "files.listAll", map[string]any{"worktree": synthSel})
	if laResp.OK == nil || !*laResp.OK {
		t.Fatalf("files.listAll failed: %+v", laResp.Error)
	}
	var laPaths []string
	if err := json.Unmarshal(laResp.Result, &laPaths); err != nil || len(laPaths) == 0 {
		t.Fatalf("expected string[] from files.listAll via synthetic selector, got %s (err=%v)", string(laResp.Result), err)
	}
	sr := callWSOK(t, r, "files.search", map[string]any{"worktree": synthSel, "query": "needle"})
	if len(sr["files"].([]any)) == 0 {
		t.Fatalf("expected files from files.search via synthetic selector, got %#v", sr)
	}
	sp := callWSOK(t, r, "files.searchPaths", map[string]any{"worktree": synthSel, "query": "hello"})
	if len(sp["paths"].([]any)) == 0 {
		t.Fatalf("expected paths from files.searchPaths via synthetic selector, got %#v", sp)
	}
	rp := callWSOK(t, r, "files.readPreview", map[string]any{"worktree": synthSel, "relativePath": "hello.txt"})
	if !strings.Contains(rp["content"].(string), "needle") {
		t.Fatalf("unexpected files.readPreview via synthetic selector: %#v", rp)
	}
	callWSOK(t, r, "files.write", map[string]any{"worktree": synthSel, "relativePath": "hello.txt", "content": "needle updated\n"})
	w := callWSOK(t, r, "files.watch", map[string]any{"worktree": synthSel})
	callWSOK(t, r, "files.unwatch", map[string]any{"subscriptionId": w["subscriptionId"]})

	callWSOK(t, r, "git.upstreamStatus", map[string]any{"worktree": synthSel})
	callWSOK(t, r, "git.diff", map[string]any{"worktree": synthSel})
	callWSOK(t, r, "git.stage", map[string]any{"worktree": synthSel, "filePath": "hello.txt"})
	callWSOK(t, r, "git.bulkStage", map[string]any{"worktree": synthSel, "filePaths": []string{"hello.txt"}})
	callWSOK(t, r, "git.commit", map[string]any{"worktree": synthSel, "message": "update via synthetic"})

	// Fail closed on bogus synthetic IDs, unrelated directories, and nonexistent path: selectors.
	unrelatedDir := t.TempDir()
	for _, bad := range []string{
		"id:nonexistent-repo::" + repoDir,
		"id:" + repoID + "::" + unrelatedDir,
		"id:" + repoID + "::" + filepath.Join(t.TempDir(), "missing"),
		"path:" + filepath.Join(t.TempDir(), "missing"),
		"path:   ",
	} {
		resp := callWS(t, r, "files.readDir", map[string]any{"worktree": bad, "relativePath": ""})
		if resp.OK != nil && *resp.OK {
			t.Fatalf("expected %q to fail closed, got %s", bad, string(resp.Result))
		}
	}

	// BUG-2: worktree.activate succeeds on active managed, deleteFailed managed, and external synthetic worktrees.
	actExt := callWSOK(t, r, "worktree.activate", map[string]any{"worktree": synthSel})
	if actExt["ok"] != true {
		t.Fatalf("expected ok=true for external activate, got %#v", actExt)
	}
	extDTO := actExt["worktree"].(map[string]any)
	if extDTO["id"] != synthID || extDTO["repoId"] != repoID || extDTO["isMainWorktree"] != true {
		t.Fatalf("unexpected external worktree DTO: %#v", extDTO)
	}

	managedDir := filepath.Join(t.TempDir(), "wt-act")
	callWSOK(t, r, "worktree.create", map[string]any{
		"id":         "wt-act",
		"repo":       repoID,
		"path":       managedDir,
		"branch":     "feat/act",
		"baseBranch": "main",
	})
	actActive := callWSOK(t, r, "worktree.activate", map[string]any{"worktree": "id:wt-act"})
	if actActive["ok"] != true || actActive["worktree"].(map[string]any)["id"] != "wt-act" {
		t.Fatalf("expected idempotent activate on active managed worktree, got %#v", actActive)
	}
	if _, err := d.worktrees.RequestDelete(ctx, contracts.WorktreeDeleteRequest{WorktreeID: "wt-act", Force: true}); err != nil {
		t.Fatalf("RequestDelete: %v", err)
	}
	if err := d.worktrees.FinalizeDeleteFail(ctx, "wt-act"); err != nil {
		t.Fatalf("FinalizeDeleteFail: %v", err)
	}
	actRecovered := callWSOK(t, r, "worktree.activate", map[string]any{"worktree": "id:wt-act"})
	if actRecovered["ok"] != true || actRecovered["worktree"].(map[string]any)["status"] != string(contracts.WorktreeActive) {
		t.Fatalf("expected activate to recover deleteFailed worktree, got %#v", actRecovered)
	}
	// Archived worktree must still fail closed on worktree.activate.
	callWSOK(t, r, "worktree.archive", map[string]any{"worktree": "id:wt-act"})
	if resp := callWS(t, r, "worktree.activate", map[string]any{"worktree": "id:wt-act"}); resp.OK != nil && *resp.OK {
		t.Fatalf("expected activate on archived worktree to fail closed, got %s", string(resp.Result))
	}

	// BUG-3A: git.checkIgnored returns bare JSON []string (NOT {"ignored": []}).
	ciEmptyResp := callWS(t, r, "git.checkIgnored", map[string]any{"worktree": synthSel, "paths": []string{"hello.txt"}})
	if ciEmptyResp.OK == nil || !*ciEmptyResp.OK {
		t.Fatalf("git.checkIgnored empty failed: %+v", ciEmptyResp.Error)
	}
	var ciEmpty []string
	if err := json.Unmarshal(ciEmptyResp.Result, &ciEmpty); err != nil || ciEmpty == nil || len(ciEmpty) != 0 {
		t.Fatalf("expected bare JSON [] from git.checkIgnored, got %s (err=%v)", string(ciEmptyResp.Result), err)
	}
	ciResp := callWS(t, r, "git.checkIgnored", map[string]any{"worktree": synthSel, "paths": []string{"hello.txt", "debug.log"}})
	if ciResp.OK == nil || !*ciResp.OK {
		t.Fatalf("git.checkIgnored failed: %+v", ciResp.Error)
	}
	var ciList []string
	if err := json.Unmarshal(ciResp.Result, &ciList); err != nil || len(ciList) != 1 || ciList[0] != "debug.log" {
		t.Fatalf("expected bare JSON [\"debug.log\"], got %s (err=%v)", string(ciResp.Result), err)
	}

	// BUG-3B: git.status returns upstream entries[] + conflictOperation ("unknown" when idle, "merge" when MERGE_HEAD exists).
	if err := os.WriteFile(filepath.Join(repoDir, "hello.txt"), []byte("staged change\n"), 0o644); err != nil {
		t.Fatalf("write staged: %v", err)
	}
	runGitTestCmd(t, repoDir, "add", "hello.txt")
	if err := os.WriteFile(filepath.Join(repoDir, "hello.txt"), []byte("unstaged too\n"), 0o644); err != nil {
		t.Fatalf("write unstaged: %v", err)
	}
	runGitTestCmd(t, repoDir, "mv", "rename_me.txt", "renamed.txt")
	if err := os.WriteFile(filepath.Join(repoDir, "new_untracked.txt"), []byte("u\n"), 0o644); err != nil {
		t.Fatalf("write untracked: %v", err)
	}
	st := callWSOK(t, r, "git.status", map[string]any{"worktree": pathSel})
	if st["conflictOperation"] != "unknown" {
		t.Fatalf("expected conflictOperation=unknown when idle, got %#v", st["conflictOperation"])
	}
	entries := st["entries"].([]any)
	var sawStagedMod, sawUnstagedMod, sawRenamed, sawUntracked bool
	for _, raw := range entries {
		e := raw.(map[string]any)
		if e["path"] == "hello.txt" && e["status"] == "modified" && e["area"] == "staged" {
			sawStagedMod = true
		}
		if e["path"] == "hello.txt" && e["status"] == "modified" && e["area"] == "unstaged" {
			sawUnstagedMod = true
		}
		if e["path"] == "renamed.txt" && e["status"] == "renamed" && e["area"] == "staged" && e["oldPath"] == "rename_me.txt" {
			sawRenamed = true
		}
		if e["path"] == "new_untracked.txt" && e["status"] == "untracked" && e["area"] == "untracked" {
			sawUntracked = true
		}
	}
	if !sawStagedMod || !sawUnstagedMod || !sawRenamed || !sawUntracked {
		t.Fatalf("missing expected git.status entries: %#v", entries)
	}
	if _, ok := st["files"].([]any); !ok {
		t.Fatalf("expected backwards-compatible files slice in git.status, got %#v", st)
	}
	// Verify unit parser handles UU conflicts directly.
	conflictEntries := wsParseGitStatusEntries("UU conflict.txt\n")
	if len(conflictEntries) != 1 || conflictEntries[0]["conflictKind"] != "both_modified" || conflictEntries[0]["conflictStatus"] != "unresolved" || conflictEntries[0]["area"] != "unstaged" {
		t.Fatalf("unexpected conflict entry parse: %#v", conflictEntries)
	}
	// Verify conflictOperation reports "merge" when MERGE_HEAD exists.
	mergeHead := filepath.Join(repoDir, ".git", "MERGE_HEAD")
	if err := os.WriteFile(mergeHead, []byte("0000000000000000000000000000000000000000\n"), 0o644); err != nil {
		t.Fatalf("write MERGE_HEAD: %v", err)
	}
	stMerge := callWSOK(t, r, "git.status", map[string]any{"worktree": pathSel})
	_ = os.Remove(mergeHead)
	if stMerge["conflictOperation"] != "merge" {
		t.Fatalf("expected conflictOperation=merge with MERGE_HEAD, got %#v", stMerge["conflictOperation"])
	}

	// BUG-4: worktree.set on external primary checkout renames, pins, emits worktreesChanged, and shows in detectedList.
	evCh, unsub := d.Events().Subscribe(64)
	defer unsub()
	setExt := callWSOK(t, r, "worktree.set", map[string]any{
		"worktree":    synthSel,
		"displayName": "Primary Checkout",
		"isPinned":    true,
	})
	setExtWT := setExt["worktree"].(map[string]any)
	if setExtWT["displayName"] != "Primary Checkout" || setExtWT["displayNameMode"] != "fixed" || setExtWT["isPinned"] != true {
		t.Fatalf("unexpected external worktree.set DTO: %#v", setExt)
	}
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-evCh:
			if ev.Topic != "worktreesChanged" {
				continue
			}
			payload, _ := ev.Payload.(map[string]any)
			if payload["repoId"] != repoID || payload["type"] != "worktreesChanged" {
				t.Fatalf("unexpected worktree.set event: %#v", ev)
			}
			goto sawEvent
		case <-deadline:
			t.Fatal("timed out waiting for worktreesChanged event from worktree.set")
		}
	}
sawEvent:
	dl := callWSOK(t, r, "worktree.detectedList", map[string]any{"repo": repoID})
	foundRenamedPrimary := false
	for _, raw := range dl["worktrees"].([]any) {
		wt := raw.(map[string]any)
		if wt["id"] == synthID && wt["displayName"] == "Primary Checkout" && wt["isPinned"] == true {
			foundRenamedPrimary = true
		}
	}
	if !foundRenamedPrimary {
		t.Fatalf("expected renamed & pinned primary checkout in detectedList, got %#v", dl["worktrees"])
	}

	// BUG-5: projectGroup.scanNested accepts "path" alias; worktree.prefetchCreateBase accepts "repo" & "baseBranch".
	baseDir := t.TempDir()
	nestedRepo := filepath.Join(baseDir, "nested-a")
	if err := os.MkdirAll(filepath.Join(nestedRepo, ".git"), 0o755); err != nil {
		t.Fatalf("mkdir nested .git: %v", err)
	}
	scan := callWSOK(t, r, "projectGroup.scanNested", map[string]any{"path": baseDir})
	if int(scan["count"].(float64)) != 1 {
		t.Fatalf("expected 1 repo via projectGroup.scanNested path alias, got %#v", scan)
	}
	pf := callWSOK(t, r, "worktree.prefetchCreateBase", map[string]any{"repo": repoID, "baseBranch": "main"})
	if pf["ok"] != true || pf["baseRef"] != "main" || pf["commit"] == "" {
		t.Fatalf("unexpected worktree.prefetchCreateBase via repo: %#v", pf)
	}
	if resp := callWS(t, r, "worktree.prefetchCreateBase", map[string]any{"repo": "missing-repo"}); resp.OK != nil && *resp.OK {
		t.Fatalf("expected unknown repo prefetchCreateBase to fail closed, got %s", string(resp.Result))
	}
}

func TestFacadeWorkspaceFixRound3(t *testing.T) {
	ctx := context.Background()
	d, r := newTestDaemonWithWorkspaceFacades(t)

	// --- BUG-1: git.diff content sides, binary probe, unborn HEAD, rename, path traversal ---
	repoDir := t.TempDir()
	runGitTestCmd(t, repoDir, "init", "-b", "main")
	runGitTestCmd(t, repoDir, "config", "user.name", "Test")
	runGitTestCmd(t, repoDir, "config", "user.email", "test@example.com")

	// Unborn repo staged new file.
	if err := os.WriteFile(filepath.Join(repoDir, "first.txt"), []byte("unborn-staged\n"), 0o644); err != nil {
		t.Fatalf("write first.txt: %v", err)
	}
	runGitTestCmd(t, repoDir, "add", "first.txt")
	unbornDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree": "path:" + repoDir,
		"filePath": "first.txt",
		"staged":   true,
	})
	if unbornDiff["kind"] != "text" || unbornDiff["originalContent"] != "" || unbornDiff["modifiedContent"] != "unborn-staged\n" || unbornDiff["originalIsBinary"] != false || unbornDiff["modifiedIsBinary"] != false || unbornDiff["staged"] != true || unbornDiff["filePath"] != "first.txt" {
		t.Fatalf("unexpected unborn staged diff: %#v", unbornDiff)
	}

	// Commit baseline with text, delete target, rename target, and binary target.
	if err := os.WriteFile(filepath.Join(repoDir, "del.txt"), []byte("to-delete\n"), 0o644); err != nil {
		t.Fatalf("write del.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "old.txt"), []byte("before-rename\n"), 0o644); err != nil {
		t.Fatalf("write old.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "blob.bin"), []byte("ok\x00bin"), 0o644); err != nil {
		t.Fatalf("write blob.bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "late-nul.txt"), []byte(strings.Repeat("a", 8200)+"\x00"), 0o644); err != nil {
		t.Fatalf("write late-nul.txt: %v", err)
	}
	runGitTestCmd(t, repoDir, "add", ".")
	runGitTestCmd(t, repoDir, "commit", "-m", "initial")

	// Three distinct versions: HEAD -> index -> working tree.
	if err := os.WriteFile(filepath.Join(repoDir, "first.txt"), []byte("index-v2\n"), 0o644); err != nil {
		t.Fatalf("write index first.txt: %v", err)
	}
	runGitTestCmd(t, repoDir, "add", "first.txt")
	if err := os.WriteFile(filepath.Join(repoDir, "first.txt"), []byte("worktree-v3\n"), 0o644); err != nil {
		t.Fatalf("write worktree first.txt: %v", err)
	}

	// Staged: HEAD vs index.
	stagedDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree": "path:" + repoDir,
		"filePath": "first.txt",
		"staged":   true,
	})
	if stagedDiff["kind"] != "text" || stagedDiff["originalContent"] != "unborn-staged\n" || stagedDiff["modifiedContent"] != "index-v2\n" {
		t.Fatalf("unexpected staged diff: %#v", stagedDiff)
	}
	// Unstaged (default): index vs working tree.
	unstagedDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree": "path:" + repoDir,
		"filePath": "first.txt",
		"staged":   false,
	})
	if unstagedDiff["kind"] != "text" || unstagedDiff["originalContent"] != "index-v2\n" || unstagedDiff["modifiedContent"] != "worktree-v3\n" {
		t.Fatalf("unexpected unstaged diff: %#v", unstagedDiff)
	}
	// Unstaged compareAgainstHead: HEAD vs working tree.
	headDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree":           "path:" + repoDir,
		"filePath":           "first.txt",
		"staged":             false,
		"compareAgainstHead": true,
	})
	if headDiff["kind"] != "text" || headDiff["originalContent"] != "unborn-staged\n" || headDiff["modifiedContent"] != "worktree-v3\n" {
		t.Fatalf("unexpected compareAgainstHead diff: %#v", headDiff)
	}
	// Untracked file: empty original, working tree modified.
	if err := os.WriteFile(filepath.Join(repoDir, "untracked.txt"), []byte("hello-new\n"), 0o644); err != nil {
		t.Fatalf("write untracked.txt: %v", err)
	}
	untrackedDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree": "path:" + repoDir,
		"filePath": "untracked.txt",
		"staged":   false,
	})
	if untrackedDiff["kind"] != "text" || untrackedDiff["originalContent"] != "" || untrackedDiff["modifiedContent"] != "hello-new\n" {
		t.Fatalf("unexpected untracked diff: %#v", untrackedDiff)
	}
	// Deleted file: index original, empty modified.
	if err := os.Remove(filepath.Join(repoDir, "del.txt")); err != nil {
		t.Fatalf("remove del.txt: %v", err)
	}
	delDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree": "path:" + repoDir,
		"filePath": "del.txt",
		"staged":   false,
	})
	if delDiff["kind"] != "text" || delDiff["originalContent"] != "to-delete\n" || delDiff["modifiedContent"] != "" {
		t.Fatalf("unexpected deleted diff: %#v", delDiff)
	}
	// Staged rename with oldPath.
	runGitTestCmd(t, repoDir, "mv", "old.txt", "renamed.txt")
	renameDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree": "path:" + repoDir,
		"filePath": "renamed.txt",
		"oldPath":  "old.txt",
		"staged":   true,
	})
	if renameDiff["kind"] != "text" || renameDiff["originalContent"] != "before-rename\n" || renameDiff["modifiedContent"] != "before-rename\n" {
		t.Fatalf("unexpected staged rename diff: %#v", renameDiff)
	}
	// Binary detection (NUL in first 8 KiB) vs late NUL past 8 KiB.
	if err := os.WriteFile(filepath.Join(repoDir, "blob.bin"), []byte("changed-text"), 0o644); err != nil {
		t.Fatalf("write blob.bin: %v", err)
	}
	binDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree": "path:" + repoDir,
		"filePath": "blob.bin",
		"staged":   false,
	})
	if binDiff["kind"] != "binary" || binDiff["isBinary"] != true || binDiff["originalIsBinary"] != true || binDiff["modifiedIsBinary"] != false || binDiff["originalContent"] != "" || binDiff["modifiedContent"] != "" {
		t.Fatalf("unexpected binary diff: %#v", binDiff)
	}
	lateNulDiff := callWSOK(t, r, "git.diff", map[string]any{
		"worktree": "path:" + repoDir,
		"filePath": "late-nul.txt",
		"staged":   false,
	})
	if lateNulDiff["kind"] != "text" || lateNulDiff["originalIsBinary"] != false || lateNulDiff["modifiedIsBinary"] != false {
		t.Fatalf("expected NUL past 8 KiB to remain text, got %#v", lateNulDiff)
	}
	// Path traversal fails closed.
	if resp := callWS(t, r, "git.diff", map[string]any{"worktree": "path:" + repoDir, "filePath": "../../etc/passwd"}); resp.OK != nil && *resp.OK {
		t.Fatalf("expected git.diff path traversal to fail closed, got %s", string(resp.Result))
	}

	// --- BUG-2: files.listMarkdownDocuments returns bare non-nil []{filePath, relativePath, basename, name} ---
	emptyDir := t.TempDir()
	emptyMDResp := callWS(t, r, "files.listMarkdownDocuments", map[string]any{"root": emptyDir})
	if emptyMDResp.OK == nil || !*emptyMDResp.OK || strings.TrimSpace(string(emptyMDResp.Result)) != "[]" {
		t.Fatalf("expected bare [] for empty dir, got %s (err=%+v)", string(emptyMDResp.Result), emptyMDResp.Error)
	}
	docsDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(docsDir, "nested"), 0o755); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(docsDir, "node_modules", "pkg"), 0o755); err != nil {
		t.Fatalf("mkdir node_modules: %v", err)
	}
	_ = os.WriteFile(filepath.Join(docsDir, "README.md"), []byte("# root"), 0o644)
	_ = os.WriteFile(filepath.Join(docsDir, "nested", "guide.mdx"), []byte("# guide"), 0o644)
	_ = os.WriteFile(filepath.Join(docsDir, "notes.markdown"), []byte("# notes"), 0o644)
	_ = os.WriteFile(filepath.Join(docsDir, "node_modules", "pkg", "skip.md"), []byte("# skip"), 0o644)
	mdResp := callWS(t, r, "files.listMarkdownDocuments", map[string]any{"root": docsDir})
	if mdResp.OK == nil || !*mdResp.OK {
		t.Fatalf("files.listMarkdownDocuments failed: %+v", mdResp.Error)
	}
	var mdDocs []map[string]any
	if err := json.Unmarshal(mdResp.Result, &mdDocs); err != nil || len(mdDocs) != 3 {
		t.Fatalf("expected 3 bare markdown docs, got %s (err=%v)", string(mdResp.Result), err)
	}
	if mdDocs[0]["relativePath"] != "README.md" || mdDocs[0]["basename"] != "README.md" || mdDocs[0]["name"] != "README" || mdDocs[0]["filePath"] != filepath.Join(docsDir, "README.md") {
		t.Fatalf("unexpected doc[0]: %#v", mdDocs[0])
	}
	if mdDocs[1]["relativePath"] != "nested/guide.mdx" || mdDocs[1]["name"] != "guide" {
		t.Fatalf("unexpected doc[1]: %#v", mdDocs[1])
	}
	if mdDocs[2]["relativePath"] != "notes.markdown" || mdDocs[2]["name"] != "notes" {
		t.Fatalf("unexpected doc[2]: %#v", mdDocs[2])
	}

	// --- BUG-3: files.searchPaths decodes limit/includeIgnored/followSymlinks/mode and returns upstream shape ---
	if err := os.WriteFile(filepath.Join(repoDir, ".gitignore"), []byte("ignored.txt\n"), 0o644); err != nil {
		t.Fatalf("write .gitignore: %v", err)
	}
	_ = os.WriteFile(filepath.Join(repoDir, "ignored.txt"), []byte("secret"), 0o644)
	_ = os.WriteFile(filepath.Join(repoDir, "match-1.txt"), []byte("1"), 0o644)
	_ = os.WriteFile(filepath.Join(repoDir, "match-2.png"), []byte("png"), 0o644)
	_ = os.WriteFile(filepath.Join(repoDir, "match-3.txt"), []byte("3"), 0o644)
	_ = os.WriteFile(filepath.Join(repoDir, "match-ignored.txt"), []byte("ig"), 0o644)
	_ = os.WriteFile(filepath.Join(repoDir, ".gitignore"), []byte("ignored.txt\nmatch-ignored.txt\n"), 0o644)

	spLimited := callWSOK(t, r, "files.searchPaths", map[string]any{
		"worktree":       "path:" + repoDir,
		"query":          "match-",
		"limit":          2,
		"maxResults":     50,
		"includeIgnored": false,
		"followSymlinks": false,
		"mode":           "quick-open",
	})
	if int(spLimited["quickOpenSearchVersion"].(float64)) != 1 {
		t.Fatalf("expected quickOpenSearchVersion=1, got %#v", spLimited)
	}
	if spLimited["rootPath"] != repoDir || spLimited["truncated"] != true || int(spLimited["totalCount"].(float64)) != 3 {
		t.Fatalf("expected totalCount=3 truncated=true rootPath=%s (excluding match-ignored.txt), got %#v", repoDir, spLimited)
	}
	spFiles := spLimited["files"].([]any)
	spPaths := spLimited["paths"].([]any)
	if len(spFiles) != 2 || len(spPaths) != 2 {
		t.Fatalf("expected limit=2 files & paths, got %#v", spLimited)
	}
	sawBinaryPNG := false
	for _, raw := range spFiles {
		entry := raw.(map[string]any)
		if entry["relativePath"] == "match-2.png" && entry["basename"] == "match-2.png" && entry["kind"] == "binary" {
			sawBinaryPNG = true
		}
		if entry["relativePath"] == "match-1.txt" && entry["kind"] != "text" {
			t.Fatalf("expected text kind for match-1.txt, got %#v", entry)
		}
	}
	if !sawBinaryPNG {
		// Check unfiltered to assert binary classification directly.
		spAll := callWSOK(t, r, "files.searchPaths", map[string]any{
			"worktree":       "path:" + repoDir,
			"query":          "match-2.png",
			"includeIgnored": false,
		})
		e := spAll["files"].([]any)[0].(map[string]any)
		if e["kind"] != "binary" || e["basename"] != "match-2.png" {
			t.Fatalf("expected binary png entry, got %#v", e)
		}
	}
	// Empty match returns non-nil files: [] and paths: [].
	spEmpty := callWSOK(t, r, "files.searchPaths", map[string]any{
		"worktree": "path:" + repoDir,
		"query":    "no-such-file-xyz",
		"limit":    10,
	})
	if spEmpty["files"] == nil || len(spEmpty["files"].([]any)) != 0 || spEmpty["truncated"] != false || int(spEmpty["totalCount"].(float64)) != 0 {
		t.Fatalf("expected empty non-nil files slice, got %#v", spEmpty)
	}

	// --- BUG-4: files.watch emits ready + changed frames via call.Emit and cancels when emit returns false ---
	watchDir := t.TempDir()
	var (
		emitMu      sync.Mutex
		emitted     []map[string]any
		emitReturns = true
		emitCh      = make(chan map[string]any, 16)
	)
	evCh, unsub := d.Events().Subscribe(64)
	defer unsub()

	watchParams, _ := json.Marshal(map[string]any{"subscriptionId": "sub-emit-1", "root": watchDir})
	watchResp := r.Dispatch(ctx, rpc.CallContext{
		Scope: rpc.CallerScopeLocal,
		Emit: func(result any) bool {
			m, _ := result.(map[string]any)
			emitMu.Lock()
			emitted = append(emitted, m)
			ret := emitReturns
			emitMu.Unlock()
			select {
			case emitCh <- m:
			default:
			}
			return ret
		},
	}, contracts.RPCRequest{
		ID:     "watch-emit-req",
		Method: "files.watch",
		Params: watchParams,
	})
	if watchResp.OK == nil || !*watchResp.OK {
		t.Fatalf("files.watch failed: %+v", watchResp.Error)
	}
	var ready map[string]any
	if err := json.Unmarshal(watchResp.Result, &ready); err != nil {
		t.Fatalf("unmarshal files.watch ready: %v", err)
	}
	if ready["type"] != "ready" || ready["subscriptionId"] != "sub-emit-1" || ready["ok"] != true || ready["id"] != "sub-emit-1" || ready["root"] != watchDir {
		t.Fatalf("unexpected files.watch ready payload: %#v", ready)
	}

	createdFile := filepath.Join(watchDir, "live.txt")
	if err := os.WriteFile(createdFile, []byte("hello"), 0o644); err != nil {
		t.Fatalf("write live.txt: %v", err)
	}
	deadline := time.After(3 * time.Second)
	var sawEmitChanged, sawBusChanged bool
	for !sawEmitChanged || !sawBusChanged {
		select {
		case frame := <-emitCh:
			if frame["type"] == "changed" && frame["subscriptionId"] == "sub-emit-1" {
				events := frame["events"].([]map[string]any)
				for _, ev := range events {
					if ev["relativePath"] == "live.txt" && ev["path"] == createdFile && ev["absolutePath"] == createdFile && ev["kind"] == "create" {
						sawEmitChanged = true
					}
				}
			}
		case ev := <-evCh:
			if ev.Topic == "files.changed" {
				if p, ok := ev.Payload.(map[string]any); ok && p["subscriptionId"] == "sub-emit-1" {
					sawBusChanged = true
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for files.watch emit+bus (sawEmit=%v sawBus=%v)", sawEmitChanged, sawBusChanged)
		}
	}

	// Now return false from emit and verify the watcher cancels cleanly.
	emitMu.Lock()
	emitReturns = false
	beforeCount := len(emitted)
	emitMu.Unlock()
	if err := os.WriteFile(filepath.Join(watchDir, "stop.txt"), []byte("stop"), 0o644); err != nil {
		t.Fatalf("write stop.txt: %v", err)
	}
	waitDeadline := time.After(3 * time.Second)
	for {
		emitMu.Lock()
		gotStop := len(emitted) > beforeCount
		emitMu.Unlock()
		if gotStop {
			break
		}
		select {
		case <-waitDeadline:
			t.Fatal("timed out waiting for emit returning false")
		case <-time.After(20 * time.Millisecond):
		}
	}
	wsAny, ok := wsStatesByDaemon.Load(d)
	if !ok {
		t.Fatal("expected daemon registered in wsStatesByDaemon")
	}
	wsState := wsAny.(*workspaceDomainState)
	cleanDeadline := time.After(2 * time.Second)
	for {
		wsState.mu.Lock()
		_, stillRegistered := wsState.watches["sub-emit-1"]
		wsState.mu.Unlock()
		if !stillRegistered {
			break
		}
		select {
		case <-cleanDeadline:
			t.Fatal("expected watcher removed after emit returned false")
		case <-time.After(20 * time.Millisecond):
		}
	}

	// --- BUG-5: folder:<id> resolution & unborn HEAD worktree.prefetchCreateBase ---
	fwDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(fwDir, "README.md"), []byte("# folder"), 0o644)
	fw := callWSOK(t, r, "folderWorkspace.create", map[string]any{
		"id":         "fw-r3-1",
		"name":       "Folder R3",
		"folderPath": fwDir,
	})
	if fw["id"] != "fw-r3-1" {
		t.Fatalf("unexpected folderWorkspace.create result: %#v", fw)
	}
	for _, sel := range []string{"folder:fw-r3-1", "id:folder:fw-r3-1", "folder:folder:fw-r3-1", "id:folder:folder:fw-r3-1"} {
		resolvedDir, rerr := d.wsResolveWorktreeOrDir(ctx, "", sel, "missing")
		if rerr != nil || resolvedDir != fwDir {
			t.Fatalf("wsResolveWorktreeOrDir(%q) = (%q, %v), want %q", sel, resolvedDir, rerr, fwDir)
		}
		if gotID := d.wsResolveWorktreeID(ctx, sel); gotID != "folder:fw-r3-1" {
			t.Fatalf("wsResolveWorktreeID(%q) = %q, want folder:fw-r3-1", sel, gotID)
		}
		spFolder := callWSOK(t, r, "files.searchPaths", map[string]any{"worktree": sel, "query": "README"})
		if int(spFolder["totalCount"].(float64)) != 1 || spFolder["rootPath"] != fwDir {
			t.Fatalf("files.searchPaths(%q) unexpected: %#v", sel, spFolder)
		}
	}
	for _, bad := range []string{"folder:missing", "folder:", "id:folder:missing"} {
		if _, err := d.wsResolveWorktreeOrDir(ctx, "", bad, "missing"); err == nil {
			t.Fatalf("expected %q to fail closed", bad)
		}
	}
	// Verify direct store fallback when wsStatesByDaemon does not hold the daemon.
	d2 := &Daemon{store: d.store}
	if resolvedDir, rerr := d2.wsResolveWorktreeOrDir(ctx, "", "folder:fw-r3-1", "missing"); rerr != nil || resolvedDir != fwDir {
		t.Fatalf("store fallback wsResolveWorktreeOrDir failed: (%q, %v)", resolvedDir, rerr)
	}

	// Unborn HEAD repo: worktree.prefetchCreateBase returns ok:true with JSON null result.
	unbornRepoDir := t.TempDir()
	runGitTestCmd(t, unbornRepoDir, "init", "-b", "main")
	reg := callWSOK(t, r, "repo.add", map[string]any{"id": "repo-unborn", "path": unbornRepoDir, "name": "Unborn"})
	if regRepo, ok := reg["repo"].(map[string]any); !ok || regRepo["id"] != "repo-unborn" {
		t.Fatalf("unexpected repo.add result: %#v", reg)
	}
	for _, ref := range []string{"HEAD", "main"} {
		pfResp := callWS(t, r, "worktree.prefetchCreateBase", map[string]any{"repo": "repo-unborn", "baseBranch": ref})
		if pfResp.OK == nil || !*pfResp.OK || strings.TrimSpace(string(pfResp.Result)) != "null" {
			t.Fatalf("expected unborn HEAD prefetchCreateBase(%q) to return null, got ok=%v result=%s err=%+v", ref, pfResp.OK, string(pfResp.Result), pfResp.Error)
		}
	}
	// Non-empty repo with missing ref must still fail closed.
	callWSOK(t, r, "repo.add", map[string]any{"id": "repo-seeded", "path": repoDir, "name": "Seeded"})
	if resp := callWS(t, r, "worktree.prefetchCreateBase", map[string]any{"repo": "repo-seeded", "baseBranch": "does-not-exist"}); resp.OK != nil && *resp.OK {
		t.Fatalf("expected missing ref in non-empty repo to fail closed, got %s", string(resp.Result))
	}
}

func TestFacadeWorkspaceGitMutationSuccessField(t *testing.T) {
	_, r := newTestDaemonWithWorkspaceFacades(t)
	bareDir := t.TempDir()
	runGitTestCmd(t, bareDir, "init", "--bare", "-b", "main")

	repoDir := t.TempDir()
	runGitTestCmd(t, repoDir, "init", "-b", "main")
	runGitTestCmd(t, repoDir, "config", "user.name", "Test")
	runGitTestCmd(t, repoDir, "config", "user.email", "test@example.com")
	runGitTestCmd(t, repoDir, "remote", "add", "origin", bareDir)

	if err := os.WriteFile(filepath.Join(repoDir, "hello.txt"), []byte("hi\n"), 0o644); err != nil {
		t.Fatalf("write hello.txt: %v", err)
	}
	runGitTestCmd(t, repoDir, "add", "hello.txt")

	commitRes := callWSOK(t, r, "git.commit", map[string]any{"worktreePath": repoDir, "message": "initial commit"})
	if commitRes["success"] != true || commitRes["ok"] != true {
		t.Fatalf("git.commit expected success=true and ok=true, got %#v", commitRes)
	}
	pushRes := callWSOK(t, r, "git.push", map[string]any{"worktreePath": repoDir, "remote": "origin", "branch": "main", "setUpstream": true})
	if pushRes["success"] != true || pushRes["ok"] != true {
		t.Fatalf("git.push expected success=true and ok=true, got %#v", pushRes)
	}
	fetchRes := callWSOK(t, r, "git.fetch", map[string]any{"worktreePath": repoDir})
	if fetchRes["success"] != true || fetchRes["ok"] != true {
		t.Fatalf("git.fetch expected success=true and ok=true, got %#v", fetchRes)
	}
	pullRes := callWSOK(t, r, "git.pull", map[string]any{"worktreePath": repoDir})
	if pullRes["success"] != true || pullRes["ok"] != true {
		t.Fatalf("git.pull expected success=true and ok=true, got %#v", pullRes)
	}
}
