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
	if created["Status"] != "active" {
		t.Fatalf("expected worktree.create to transition to active, got %v", created)
	}
	got := callWSOK(t, r, "worktree.show", map[string]any{"id": "wt-1"})
	if got["ID"] != "wt-1" || got["Status"] != "active" {
		t.Fatalf("expected active wt-1, got %v", got)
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
	if created["Status"] != "active" {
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
	arch := callWSOK(t, r, "worktree.archive", map[string]any{"worktree": "wt-real-1"})
	if arch["Status"] != string(contracts.WorktreeArchivedCheckout) {
		t.Fatalf("expected archivedCheckout status, got %v", arch)
	}
	if _, err := os.Stat(wt1Path); !os.IsNotExist(err) {
		t.Fatalf("expected archived checkout removed from disk, err=%v", err)
	}
	rest := callWSOK(t, r, "worktree.restore", map[string]any{"worktree": "wt-real-1"})
	if rest["Status"] != "active" {
		t.Fatalf("expected active status after restore, got %v", rest)
	}
	if _, err := os.Stat(filepath.Join(wt1Path, "README.md")); err != nil {
		t.Fatalf("expected restored README.md on disk: %v", err)
	}

	// Remove with deleteBranch deletes checkout AND branch AND finalizes state.
	removed := callWSOK(t, r, "worktree.rm", map[string]any{"worktree": "wt-real-1", "deleteBranch": true})
	if removed["Status"] != "deleted" {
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
	if up["Status"] != "active" || up["Branch"] != "feat/upstream-override" {
		t.Fatalf("unexpected upstream worktree.create result: %v", up)
	}
	if _, err := os.Stat(filepath.Join(wt2Path, "README.md")); err != nil {
		t.Fatalf("expected upstream worktree checked out on disk: %v", err)
	}
	callWSOK(t, r, "worktree.rm", map[string]any{"id": up["ID"], "deleteBranch": true})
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
