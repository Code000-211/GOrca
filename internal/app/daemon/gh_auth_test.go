package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/store"
)

func TestParseGhAuthStatus(t *testing.T) {
	sample := `github.com
  ✓ Logged in to github.com account Code000-211 (/root/.config/gh/hosts.yml)
  - Active account: true
  - Git operations protocol: https
  - Token: gho_****
  - Token scopes: 'gist', 'read:org', 'repo', 'workflow'

  ✓ Logged in to github.com account work-bot (GH_TOKEN)
  - Active account: false
  - Token scopes: 'repo'

ghe.example.com
  ✓ Logged in to ghe.example.com account alice (keyring)
  - Active account: true
  - Token scopes: 'repo', 'project'
`
	accounts := parseGhAuthStatus(sample)
	if len(accounts) != 3 {
		t.Fatalf("expected 3 parsed accounts, got %d: %+v", len(accounts), accounts)
	}
	if accounts[0].Host != "github.com" || accounts[0].User != "Code000-211" || !accounts[0].Active || accounts[0].Source != "keyring" || accounts[0].EnvToken != nil {
		t.Fatalf("unexpected account[0]: %+v", accounts[0])
	}
	if len(accounts[0].Scopes) != 4 || accounts[0].Scopes[0] != "gist" || accounts[0].Scopes[3] != "workflow" {
		t.Fatalf("unexpected account[0] scopes: %+v", accounts[0].Scopes)
	}
	if accounts[1].User != "work-bot" || accounts[1].Active || accounts[1].Source != "env" || accounts[1].EnvToken == nil || *accounts[1].EnvToken != "GH_TOKEN" {
		t.Fatalf("unexpected account[1]: %+v", accounts[1])
	}
	if accounts[2].Host != "ghe.example.com" || accounts[2].User != "alice" || !accounts[2].Active || accounts[2].Source != "keyring" {
		t.Fatalf("unexpected account[2]: %+v", accounts[2])
	}
}

func TestPreflightAndGitHubCLIFallbackWithMemoryKeyring(t *testing.T) {
	resetHostedCLIProbeCache()
	t.Cleanup(resetHostedCLIProbeCache)

	// Create a fake `gh` CLI that reports authenticated status, version >= 2.40, and a token.
	binDir := t.TempDir()
	fakeGH := filepath.Join(binDir, "gh")
	script := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "gh version 2.103.3 (2026-10-26)"
  exit 0
fi
if [ "$1" = "auth" ] && [ "$2" = "status" ]; then
  cat <<'EOF'
github.com
  ✓ Logged in to github.com account Code000-211 (/root/.config/gh/hosts.yml)
  - Active account: true
  - Git operations protocol: https
  - Token: gho_****
  - Token scopes: 'gist', 'read:org', 'repo', 'workflow'
EOF
  exit 0
fi
if [ "$1" = "auth" ] && [ "$2" = "token" ]; then
  echo "gho_live_cli_token_123"
  exit 0
fi
exit 1
`
	if err := os.WriteFile(fakeGH, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake gh: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("GH_TOKEN", "")
	t.Setenv("GITHUB_TOKEN", "")

	// Mock GitHub API server verifying Authorization header from `gh auth token`.
	var gotAuth string
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/rate_limit":
			_, _ = w.Write([]byte(`{
				"resources": {
					"core": {"limit": 5000, "remaining": 4990, "reset": 1900000000},
					"search": {"limit": 30, "remaining": 29, "reset": 1900000060},
					"graphql": {"limit": 5000, "remaining": 4999, "reset": 1900000120}
				}
			}`))
		case "/repos/Code000-211/GORCA/issues":
			_, _ = w.Write([]byte(`[
				{"number": 42, "title": "Fix GitHub login", "state": "open", "html_url": "https://github.com/Code000-211/GORCA/issues/42", "updated_at": "2026-12-21T10:00:00Z", "created_at": "2026-12-21T09:00:00Z", "user": {"login": "Code000-211", "avatar_url": "https://avatars.githubusercontent.com/u/1"}, "labels": [{"name": "bug", "color": "d73a4a"}], "comments": 2}
			]`))
		case "/search/issues":
			_, _ = w.Write([]byte(`{"total_count": 7, "items": []}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ghSrv.Close()

	// Create a local git repo with a GitHub origin remote.
	repoDir := t.TempDir()
	for _, args := range [][]string{
		{"init"},
		{"remote", "add", "origin", "https://github.com/Code000-211/GORCA.git"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, string(out))
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	sockDir, err := os.MkdirTemp("/tmp", "orca-ghauth-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true // Production Linux headless flag: gh CLI fallback MUST still work!
	cfg.CheckLockOrder = true

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start daemon: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	// Point GitHub base URL to mock server and register local repo in store.
	if err := d.store.SetSetting(ctx, settingKeyGitHubBaseURL, `"`+ghSrv.URL+`"`); err != nil {
		t.Fatalf("set github base url: %v", err)
	}
	if err := d.store.UpsertRepo(ctx, store.RepoRecord{
		ID:   "repo-gorca",
		Path: repoDir,
		Name: "GORCA",
	}); err != nil {
		t.Fatalf("upsert repo: %v", err)
	}

	// 1. preflight.check must report gh.installed=true AND gh.authenticated=true!
	pfResp := d.Router().HandleRPC(ctx, contracts.RPCRequest{
		ID:     "pf-1",
		Method: "preflight.check",
		Params: json.RawMessage(`{"force":true}`),
	})
	if pfResp.OK == nil || !*pfResp.OK {
		t.Fatalf("preflight.check failed: %+v", pfResp.Error)
	}
	var pf map[string]any
	if err := json.Unmarshal(pfResp.Result, &pf); err != nil {
		t.Fatalf("unmarshal preflight: %v", err)
	}
	ghMap, _ := pf["gh"].(map[string]any)
	if ghMap["installed"] != true || ghMap["authenticated"] != true {
		t.Fatalf("expected gh installed=true authenticated=true, got %+v", ghMap)
	}

	// 2. github.rateLimit must return {ok: true, snapshot: {core, search, graphql, fetchedAt}}!
	rl := mustIntegrationOK(t, ctx, d, "github.rateLimit", nil)
	if rl["ok"] != true {
		t.Fatalf("expected github.rateLimit ok=true, got %+v", rl)
	}
	snap, _ := rl["snapshot"].(map[string]any)
	core, _ := snap["core"].(map[string]any)
	if core["limit"] != float64(5000) || core["remaining"] != float64(4990) || core["resetAt"] != float64(1900000000) {
		t.Fatalf("unexpected rateLimit core bucket: %+v", core)
	}
	if !strings.Contains(gotAuth, "gho_live_cli_token_123") {
		t.Fatalf("expected GitHub request to use gh CLI token fallback, got Auth=%q", gotAuth)
	}

	// 3. github.listBindableAccounts must return capability="supported" and Code000-211 account!
	accts := mustIntegrationOK(t, ctx, d, "github.listBindableAccounts", map[string]any{"repo": "id:repo-gorca", "refreshCapability": true})
	if accts["capability"] != "supported" || accts["configured"] != true {
		t.Fatalf("unexpected listBindableAccounts: %+v", accts)
	}
	acctList, _ := accts["accounts"].([]any)
	if len(acctList) == 0 {
		t.Fatalf("expected at least 1 bindable account, got %+v", accts)
	}
	firstAcct, _ := acctList[0].(map[string]any)
	if firstAcct["host"] != "github.com" || firstAcct["user"] != "Code000-211" || firstAcct["source"] != "keyring" {
		t.Fatalf("unexpected first bindable account: %+v", firstAcct)
	}

	// 4. github.validateAccountBinding with upstream {repo, host, user} must return {ok: true, binding: {host, user}}!
	val := mustIntegrationOK(t, ctx, d, "github.validateAccountBinding", map[string]any{
		"repo": "id:repo-gorca",
		"host": "github.com",
		"user": "Code000-211",
	})
	if val["ok"] != true || val["valid"] != true {
		t.Fatalf("expected validateAccountBinding ok=true, got %+v", val)
	}

	// 5. github.repoSlug with `repo: "id:repo-gorca"` must resolve git remote origin -> Code000-211/GORCA!
	slug := mustIntegrationOK(t, ctx, d, "github.repoSlug", map[string]any{"repo": "id:repo-gorca"})
	if slug["owner"] != "Code000-211" || slug["repo"] != "GORCA" || slug["host"] != "github.com" {
		t.Fatalf("unexpected resolved repoSlug: %+v", slug)
	}

	// 6. github.listWorkItems with `repo: "id:repo-gorca"` must return formatted items + sources!
	wi := mustIntegrationOK(t, ctx, d, "github.listWorkItems", map[string]any{"repo": "id:repo-gorca"})
	items, _ := wi["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("expected 1 work item, got %+v", wi)
	}
	item0, _ := items[0].(map[string]any)
	if item0["number"] != float64(42) || item0["title"] != "Fix GitHub login" || item0["author"] != "Code000-211" {
		t.Fatalf("unexpected formatted work item: %+v", item0)
	}

	// 7. github.countWorkItems with `repo: "id:repo-gorca"` must return integer total_count!
	cntResp := callIntegrationRPC(ctx, d, "github.countWorkItems", map[string]any{"repo": "id:repo-gorca"})
	if cntResp.OK == nil || !*cntResp.OK {
		t.Fatalf("github.countWorkItems failed: %+v", cntResp.Error)
	}
	var cnt int
	if err := json.Unmarshal(cntResp.Result, &cnt); err != nil || cnt != 7 {
		t.Fatalf("expected github.countWorkItems=7, got %s (err=%v)", string(cntResp.Result), err)
	}
}
