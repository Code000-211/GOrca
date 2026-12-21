package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/integrations"
	"github.com/Code000-211/GORCA/internal/integrations/webhooks"
)

var assignedIntegrationNamespaces = map[string]int{
	"github":       55,
	"gitlab":       22,
	"bitbucket":    3,
	"hostedReview": 5,
	"linear":       43,
	"jira":         28,
	"google":       44,
	"webhooks":     11,
	"linkPreview":  2,
	"connector":    9,
}

func newTestIntegrationsDaemon(t *testing.T) (context.Context, *Daemon) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	sockDir, err := os.MkdirTemp("/tmp", "orca-int-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.DisableCLITokenFallback = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-integrations-machine"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start daemon: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	d.registerIntegrationsDomainFacades(d.Router())
	return ctx, d
}

func callIntegrationRPC(ctx context.Context, d *Daemon, method string, params any) contracts.RPCResponse {
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			panic(err)
		}
		raw = b
	}
	return d.Router().HandleRPC(ctx, contracts.RPCRequest{
		ID:     "int-" + method,
		Method: method,
		Params: raw,
	})
}

func mustIntegrationOK(t *testing.T, ctx context.Context, d *Daemon, method string, params any) map[string]any {
	t.Helper()
	resp := callIntegrationRPC(ctx, d, method, params)
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("rpc %s failed unexpectedly: %+v", method, resp.Error)
	}
	var out map[string]any
	if len(resp.Result) > 0 {
		_ = json.Unmarshal(resp.Result, &out)
	}
	return out
}

func TestFacadeIntegrationsAll222MethodsRegisteredNoNotImplemented(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)

	counts := make(map[string]int)
	total := 0
	for _, method := range contracts.RPCMethods {
		ns := strings.SplitN(method, ".", 2)[0]
		if _, ok := assignedIntegrationNamespaces[ns]; !ok {
			continue
		}
		counts[ns]++
		total++

		resp := callIntegrationRPC(ctx, d, method, json.RawMessage(`{}`))
		if resp.OK == nil || !*resp.OK {
			if resp.Error == nil {
				t.Fatalf("method %s failed with nil error", method)
			}
			if resp.Error.Code == "not_implemented" || resp.Error.Code == "method_not_found" {
				t.Fatalf("method %s returned forbidden error code %q: %s", method, resp.Error.Code, resp.Error.Message)
			}
		}
	}

	if total != 222 {
		t.Fatalf("expected 222 assigned methods, found %d", total)
	}
	for ns, want := range assignedIntegrationNamespaces {
		if got := counts[ns]; got != want {
			t.Fatalf("namespace %s: got %d methods, want %d", ns, got, want)
		}
	}
}

func TestFacadeIntegrationsBitbucketAndHostedReview(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)

	st := mustIntegrationOK(t, ctx, d, "bitbucket.status", nil)
	if st["connected"] != false {
		t.Fatalf("expected bitbucket disconnected initially, got %+v", st)
	}

	mustIntegrationOK(t, ctx, d, "bitbucket.connect", map[string]any{
		"token":     "bb-secret-token",
		"username":  "alice",
		"workspace": "acme",
	})
	st = mustIntegrationOK(t, ctx, d, "bitbucket.status", nil)
	if st["connected"] != true || st["hasToken"] != true || st["workspace"] != "acme" {
		t.Fatalf("unexpected bitbucket status after connect: %+v", st)
	}
	if _, leaked := st["token"]; leaked {
		t.Fatal("bitbucket.status leaked secret token")
	}

	mustIntegrationOK(t, ctx, d, "bitbucket.disconnect", nil)
	st = mustIntegrationOK(t, ctx, d, "bitbucket.status", nil)
	if st["connected"] != false || st["hasToken"] != false {
		t.Fatalf("expected bitbucket disconnected after disconnect, got %+v", st)
	}

	cases := []struct {
		url  string
		want string
	}{
		{"git@github.com:org/repo.git", "github"},
		{"https://gitlab.com/group/sub/repo.git", "gitlab"},
		{"https://bitbucket.org/team/repo.git", "bitbucket"},
		{"https://gitea.com/user/repo.git", "gitea"},
		{"https://dev.azure.com/org/proj/_git/repo", "azure-devops"},
	}
	for _, tc := range cases {
		res := mustIntegrationOK(t, ctx, d, "hostedReview.detectProvider", map[string]any{"remoteUrl": tc.url})
		if res["provider"] != tc.want {
			t.Fatalf("detectProvider(%s): got %v, want %s", tc.url, res["provider"], tc.want)
		}
	}

	elig := mustIntegrationOK(t, ctx, d, "hostedReview.getCreationEligibility", map[string]any{
		"branch":  "feat/x",
		"isDirty": true,
	})
	if elig["eligible"] != false || elig["reason"] != "dirty_worktree" {
		t.Fatalf("expected dirty_worktree ineligibility with camelCase keys, got %+v", elig)
	}
	if _, hasPascal := elig["Eligible"]; hasPascal {
		t.Fatalf("expected no PascalCase Eligible key, got %+v", elig)
	}
	elig = mustIntegrationOK(t, ctx, d, "hostedReview.getCreationEligibility", map[string]any{
		"branch":             "feat/x",
		"hasUnpushedCommits": true,
	})
	if elig["eligible"] != false || elig["reason"] != "unpushed_commits" {
		t.Fatalf("expected unpushed_commits ineligibility with camelCase keys, got %+v", elig)
	}
	elig = mustIntegrationOK(t, ctx, d, "hostedReview.getCreationEligibility", map[string]any{"branch": ""})
	if elig["eligible"] != false || elig["reason"] != "detached_head" {
		t.Fatalf("expected detached_head ineligibility with camelCase keys, got %+v", elig)
	}
}

func TestFacadeIntegrationsGitHubAndGitLabLocalAndAuthRequired(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)

	slug := mustIntegrationOK(t, ctx, d, "github.repoSlug", map[string]any{"remoteUrl": "git@github.com:Code000-211/GORCA.git"})
	if slug["slug"] != "Code000-211/GORCA" {
		t.Fatalf("unexpected github.repoSlug: %+v", slug)
	}

	mustIntegrationOK(t, ctx, d, "github.repoUpstream", map[string]any{"slug": "Code000-211/GORCA", "upstream": "upstream/GORCA"})
	up := mustIntegrationOK(t, ctx, d, "github.repoUpstream", map[string]any{"slug": "Code000-211/GORCA"})
	if up["upstream"] != "upstream/GORCA" {
		t.Fatalf("expected persisted upstream, got %+v", up)
	}

	mustIntegrationOK(t, ctx, d, "github.repoIssueSource", map[string]any{"repoPath": "/repo", "source": "linear", "slug": "ENG"})
	src := mustIntegrationOK(t, ctx, d, "github.repoIssueSource", map[string]any{"repoPath": "/repo"})
	if src["source"] != "linear" || src["slug"] != "ENG" {
		t.Fatalf("unexpected repoIssueSource: %+v", src)
	}

	accts := mustIntegrationOK(t, ctx, d, "github.listBindableAccounts", nil)
	if accts["configured"] != false {
		t.Fatalf("expected unconfigured github accounts initially: %+v", accts)
	}

	val := mustIntegrationOK(t, ctx, d, "github.validateAccountBinding", map[string]any{"repoSlug": "o/r", "accountId": "a1"})
	if val["valid"] != false || val["reason"] != "auth_required" {
		t.Fatalf("expected auth_required validation result, got %+v", val)
	}

	resp := callIntegrationRPC(ctx, d, "github.listIssues", map[string]any{"owner": "o", "repo": "r"})
	if resp.OK != nil && *resp.OK {
		t.Fatal("expected github.listIssues to fail with auth_required without token")
	}
	if resp.Error == nil || resp.Error.Code != "auth_required" {
		t.Fatalf("expected auth_required error, got %+v", resp.Error)
	}

	diag := mustIntegrationOK(t, ctx, d, "gitlab.diagnoseAuth", nil)
	if diag["configured"] != false || diag["status"] != "auth_required" {
		t.Fatalf("unexpected gitlab.diagnoseAuth: %+v", diag)
	}
}

func TestFacadeIntegrationsLinearAndJiraWithMockServer(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)

	linSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var body struct {
			Query string `json:"query"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch {
		case strings.Contains(body.Query, "viewer"):
			_, _ = w.Write([]byte(`{"data":{"viewer":{"id":"u1","name":"Alice"}}}`))
		case strings.Contains(body.Query, "teams"):
			_, _ = w.Write([]byte(`{"data":{"teams":{"nodes":[{"id":"t1","key":"ENG","name":"Engineering"}]}}}`))
		default:
			_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[],"pageInfo":{"hasNextPage":false,"endCursor":""}}}}`))
		}
	}))
	defer linSrv.Close()

	mustIntegrationOK(t, ctx, d, "linear.connect", map[string]any{
		"token":         "lin-tok",
		"baseUrl":       linSrv.URL,
		"workspaceId":   "ws-1",
		"workspaceName": "Acme",
	})
	mustIntegrationOK(t, ctx, d, "linear.selectWorkspace", map[string]any{"teamId": "t1"})
	lst := mustIntegrationOK(t, ctx, d, "linear.status", nil)
	if lst["connected"] != true || lst["selectedTeamId"] != "t1" {
		t.Fatalf("unexpected linear status: %+v", lst)
	}
	teams := mustIntegrationOK(t, ctx, d, "linear.listTeams", nil)
	if _, ok := teams["teams"]; !ok {
		t.Fatalf("expected teams in response: %+v", teams)
	}
	tc := mustIntegrationOK(t, ctx, d, "linear.testConnection", nil)
	if tc["ok"] != true {
		t.Fatalf("linear.testConnection failed: %+v", tc)
	}
	mustIntegrationOK(t, ctx, d, "linear.disconnect", nil)

	jiraSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/myself"):
			_, _ = w.Write([]byte(`{"accountId":"acc1","displayName":"Bob"}`))
		case strings.Contains(r.URL.Path, "/issue/ENG-1"):
			_, _ = w.Write([]byte(`{"id":"1","key":"ENG-1","fields":{"summary":"Fix bug","status":{"name":"In Progress"},"issuetype":{"name":"Bug"}}}`))
		default:
			_, _ = w.Write([]byte(`{"startAt":0,"maxResults":50,"total":0,"issues":[]}`))
		}
	}))
	defer jiraSrv.Close()

	mustIntegrationOK(t, ctx, d, "jira.connect", map[string]any{
		"token":   "jira-tok",
		"baseUrl": jiraSrv.URL,
		"email":   "bob@example.com",
	})
	sum := mustIntegrationOK(t, ctx, d, "jira.generateIssueSummary", map[string]any{"key": "ENG-1"})
	if !strings.Contains(sum["summary"].(string), "ENG-1") {
		t.Fatalf("unexpected jira summary: %+v", sum)
	}
	look := mustIntegrationOK(t, ctx, d, "jira.lookupIssueSummary", map[string]any{"key": "ENG-1"})
	if look["found"] != true {
		t.Fatalf("expected cached jira summary: %+v", look)
	}
	mustIntegrationOK(t, ctx, d, "jira.cancelGenerateIssueSummary", map[string]any{"key": "ENG-1"})
	mustIntegrationOK(t, ctx, d, "jira.disconnect", nil)
}

func TestFacadeIntegrationsGoogleWebhooksLinkPreviewAndConnector(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)

	// Google sign-in flow + state mismatch guard
	si := mustIntegrationOK(t, ctx, d, "google.signIn.start", map[string]any{"scopes": []string{"drive.readonly"}})
	state := si["state"].(string)
	badResp := callIntegrationRPC(ctx, d, "google.finishSignIn", map[string]any{"token": "gt", "state": "wrong"})
	if badResp.OK != nil && *badResp.OK {
		t.Fatal("expected oauth state mismatch to fail")
	}
	mustIntegrationOK(t, ctx, d, "google.finishSignIn", map[string]any{"token": "gt", "state": state, "account": "alice@example.com"})
	gst := mustIntegrationOK(t, ctx, d, "google.status", nil)
	if gst["connected"] != true || gst["defaultAccount"] != "alice@example.com" {
		t.Fatalf("unexpected google status: %+v", gst)
	}
	mustIntegrationOK(t, ctx, d, "google.bot.set", map[string]any{"connected": true, "config": map[string]any{"mode": "auto"}})
	bst := mustIntegrationOK(t, ctx, d, "google.bot.connected", nil)
	if bst["connected"] != true {
		t.Fatalf("expected bot connected: %+v", bst)
	}
	mustIntegrationOK(t, ctx, d, "google.client.import", map[string]any{"clientConfig": map[string]any{"clientId": "cid"}})
	exp := mustIntegrationOK(t, ctx, d, "google.client.export", nil)
	if exp["clientConfig"] == nil {
		t.Fatalf("expected exported clientConfig: %+v", exp)
	}
	mustIntegrationOK(t, ctx, d, "google.disconnect", nil)

	// Webhooks secret lifecycle & SSRF check
	mustIntegrationOK(t, ctx, d, "webhooks.rotate", map[string]any{"id": "wh-1"})
	secInfo := mustIntegrationOK(t, ctx, d, "webhooks.secret", map[string]any{"id": "wh-1"})
	if secInfo["configured"] != true {
		t.Fatalf("expected configured webhook secret: %+v", secInfo)
	}
	revealed := mustIntegrationOK(t, ctx, d, "webhooks.reveal", map[string]any{"id": "wh-1"})
	secret := revealed["secret"].(string)
	sample := mustIntegrationOK(t, ctx, d, "webhooks.sample", map[string]any{"id": "wh-1", "event": "push"})
	payloadBytes, _ := json.Marshal(sample["payload"])
	if err := webhooks.VerifySignature(secret, payloadBytes, sample["signature"].(string)); err != nil {
		t.Fatalf("sample signature failed verification: %v", err)
	}
	chk := mustIntegrationOK(t, ctx, d, "webhooks.check", map[string]any{"url": "http://127.0.0.1:8080/hook"})
	if chk["urlValid"] != false {
		t.Fatalf("expected loopback webhook URL rejected by SSRF guard: %+v", chk)
	}
	mustIntegrationOK(t, ctx, d, "webhooks.delete", map[string]any{"id": "wh-1"})

	// Link preview SSRF guard
	for _, method := range []string{"linkPreview.get", "linkPreview.image"} {
		resp := callIntegrationRPC(ctx, d, method, map[string]any{"url": "http://169.254.169.254/latest/meta-data/"})
		if resp.OK != nil && *resp.OK {
			t.Fatalf("expected %s to block metadata IP", method)
		}
		if resp.Error == nil || resp.Error.Code != "ssrf_blocked" {
			t.Fatalf("expected ssrf_blocked from %s, got %+v", method, resp.Error)
		}
	}

	// Connector Slack mirror SSRF guard + thread operations
	badSlack := callIntegrationRPC(ctx, d, "connector.slackMirror.set", map[string]any{
		"enabled":    true,
		"webhookUrl": "http://127.0.0.1/slack",
	})
	if badSlack.Error == nil || badSlack.Error.Code != "ssrf_blocked" {
		t.Fatalf("expected ssrf_blocked for loopback slack webhook, got %+v", badSlack.Error)
	}
	mustIntegrationOK(t, ctx, d, "connector.postOwner", map[string]any{"threadId": "th-1", "owner": "alice", "channel": "C1"})
	mustIntegrationOK(t, ctx, d, "connector.reply", map[string]any{"threadId": "th-1", "text": "hello"})
	mustIntegrationOK(t, ctx, d, "connector.react", map[string]any{"threadId": "th-1", "emoji": "thumbsup"})
	mustIntegrationOK(t, ctx, d, "connector.act", map[string]any{"threadId": "th-1", "action": "ack"})
	mustIntegrationOK(t, ctx, d, "connector.wakeReplyPlace", map[string]any{"threadId": "th-1", "place": "pane-1"})
	mustIntegrationOK(t, ctx, d, "connector.leaveThread", map[string]any{"threadId": "th-1"})

	// Concurrent race check
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = callIntegrationRPC(ctx, d, "google.status", nil)
			_ = callIntegrationRPC(ctx, d, "webhooks.list", nil)
			_ = callIntegrationRPC(ctx, d, "connector.slackMirror.status", nil)
			_ = callIntegrationRPC(ctx, d, "github.listBindableAccounts", nil)
			_ = callIntegrationRPC(ctx, d, "hostedReview.detectProvider", map[string]any{"remoteUrl": "https://github.com/a/b.git"})
		}()
	}
	wg.Wait()
}

func TestFacadeIntegrationsGoogleServiceHostsAndOverride(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)
	f := newIntegrationsFacade(d)
	if err := f.setSecret("google:token", "gtok-test"); err != nil {
		t.Fatalf("setSecret: %v", err)
	}

	// Default production hosts when no custom BaseURL is configured.
	docsClient, err := f.newGoogleServiceClient(ctx, googleDocsBaseURL)
	if err != nil {
		t.Fatalf("newGoogleServiceClient(docs): %v", err)
	}
	if docsClient.BaseURL() != "https://docs.googleapis.com" {
		t.Fatalf("docs base URL = %q, want https://docs.googleapis.com", docsClient.BaseURL())
	}
	sheetsClient, err := f.newGoogleServiceClient(ctx, googleSheetsBaseURL)
	if err != nil {
		t.Fatalf("newGoogleServiceClient(sheets): %v", err)
	}
	if sheetsClient.BaseURL() != "https://sheets.googleapis.com" {
		t.Fatalf("sheets base URL = %q, want https://sheets.googleapis.com", sheetsClient.BaseURL())
	}
	contactsClient, err := f.newGoogleServiceClient(ctx, googleContactsBaseURL)
	if err != nil {
		t.Fatalf("newGoogleServiceClient(contacts): %v", err)
	}
	if contactsClient.BaseURL() != "https://people.googleapis.com" {
		t.Fatalf("contacts base URL = %q, want https://people.googleapis.com", contactsClient.BaseURL())
	}
	_, coreClient, err := f.newGoogleClient(ctx)
	if err != nil {
		t.Fatalf("newGoogleClient: %v", err)
	}
	if coreClient.BaseURL() != "https://www.googleapis.com" {
		t.Fatalf("core google base URL = %q, want https://www.googleapis.com", coreClient.BaseURL())
	}

	// Mock httptest.Server override is honored across contacts, docs, sheets, and docs.comment.
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	if err := f.saveJSONSetting(ctx, settingKeyGoogle, googleConfig{Connected: true, BaseURL: srv.URL}); err != nil {
		t.Fatalf("saveJSONSetting: %v", err)
	}
	si := mustIntegrationOK(t, ctx, d, "google.signIn.start", map[string]any{"scopes": []string{"drive"}})
	mustIntegrationOK(t, ctx, d, "google.finishSignIn", map[string]any{
		"token":   "gtok-test",
		"state":   si["state"].(string),
		"account": "alice@example.com",
	})

	mustIntegrationOK(t, ctx, d, "google.contacts.find", map[string]any{"query": "alice"})
	mustIntegrationOK(t, ctx, d, "google.docs.create", map[string]any{"title": "Spec"})
	mustIntegrationOK(t, ctx, d, "google.docs.read", map[string]any{"documentId": "doc1"})
	mustIntegrationOK(t, ctx, d, "google.docs.comment", map[string]any{"documentId": "doc1", "content": "LGTM"})
	mustIntegrationOK(t, ctx, d, "google.sheets.create", map[string]any{"title": "Budget"})
	mustIntegrationOK(t, ctx, d, "google.sheets.read", map[string]any{"spreadsheetId": "sh1", "range": "A1:B2"})

	wantPaths := map[string]bool{
		"GET /v1/people:searchContacts":         true,
		"POST /v1/documents":                    true,
		"GET /v1/documents/doc1":                true,
		"POST /drive/v3/files/doc1/comments":    true,
		"POST /v4/spreadsheets":                 true,
		"GET /v4/spreadsheets/sh1/values/A1:B2": true,
	}
	mu.Lock()
	gotPaths := make(map[string]bool, len(paths))
	for _, p := range paths {
		gotPaths[p] = true
	}
	mu.Unlock()
	for wp := range wantPaths {
		if !gotPaths[wp] {
			t.Fatalf("expected request %q, got %v", wp, paths)
		}
	}
}

func TestFacadeIntegrationsJiraBasicAuthVsBearerJWT(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)

	var mu sync.Mutex
	var gotAuth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accountId":"a1","displayName":"Bob"}`))
	}))
	defer srv.Close()

	// 1. Email + API token -> Basic auth.
	mustIntegrationOK(t, ctx, d, "jira.connect", map[string]any{
		"token":   "ATATT3x_api_token_123",
		"baseUrl": srv.URL,
		"email":   "bob@example.com",
	})
	mustIntegrationOK(t, ctx, d, "jira.testConnection", nil)

	wantBasic := "Basic " + base64.StdEncoding.EncodeToString([]byte("bob@example.com:ATATT3x_api_token_123"))
	mu.Lock()
	if len(gotAuth) == 0 || gotAuth[0] != wantBasic {
		mu.Unlock()
		t.Fatalf("expected Jira Basic auth %q, got %v", wantBasic, gotAuth)
	}
	gotAuth = nil
	mu.Unlock()

	// 2. Email + OAuth JWT -> stays Bearer.
	fakeJWT := "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1MSJ9.sig123"
	mustIntegrationOK(t, ctx, d, "jira.connect", map[string]any{
		"token":   fakeJWT,
		"baseUrl": srv.URL,
		"email":   "bob@example.com",
	})
	mustIntegrationOK(t, ctx, d, "jira.testConnection", nil)

	wantBearer := "Bearer " + fakeJWT
	mu.Lock()
	if len(gotAuth) == 0 || gotAuth[0] != wantBearer {
		mu.Unlock()
		t.Fatalf("expected Jira OAuth JWT Bearer auth %q, got %v", wantBearer, gotAuth)
	}
	mu.Unlock()
}

func TestFacadeIntegrationsGitHubCLIFallbackAndHostedReviewBaseURLs(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)

	// Fake `gh` binary on PATH verifies ghCLITokenFallback works.
	binDir := t.TempDir()
	fakeGH := filepath.Join(binDir, "gh")
	if err := os.WriteFile(fakeGH, []byte("#!/bin/sh\necho gho_fake_cli_token_xyz\n"), 0o755); err != nil {
		t.Fatalf("write fake gh: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	tok, err := ghCLITokenFallback(ctx)
	if err != nil {
		t.Fatalf("ghCLITokenFallback: %v", err)
	}
	if tok != "gho_fake_cli_token_xyz" {
		t.Fatalf("got token %q, want gho_fake_cli_token_xyz", tok)
	}

	// Verify newGitHubClient uses ghCLITokenFallback when configured and keyring is empty.
	f := newIntegrationsFacade(d)
	f.ghCLITokenFallback = ghCLITokenFallback
	gc, _, err := f.newGitHubClient(ctx)
	if err != nil {
		t.Fatalf("newGitHubClient with CLI fallback: %v", err)
	}
	if gc == nil {
		t.Fatal("expected non-nil GitHub client from CLI fallback")
	}

	// Verify hostedReview respects configured gitea/azuredevops base URLs.
	var gtHit, azHit bool
	gtSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gtHit = true
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	defer gtSrv.Close()
	azSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		azHit = true
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"value":[]}`))
	}))
	defer azSrv.Close()

	if err := f.saveJSONSetting(ctx, settingKeyGiteaBaseURL, gtSrv.URL); err != nil {
		t.Fatalf("save gitea baseUrl: %v", err)
	}
	if err := f.saveJSONSetting(ctx, settingKeyAzureDevOpsBaseURL, azSrv.URL); err != nil {
		t.Fatalf("save azuredevops baseUrl: %v", err)
	}
	svc := f.newHostedReviewService(ctx)
	_, _ = svc.LookupBranchPR(ctx, "gitea-scope", integrations.RepoRef{Host: "gitea.com", Owner: "org", Repo: "repo"}, "feat/a", true)
	_, _ = svc.LookupBranchPR(ctx, "az-scope", integrations.RepoRef{Host: "dev.azure.com", Owner: "org", Project: "proj", Repo: "repo"}, "feat/a", true)
	if !gtHit {
		t.Fatal("expected hostedReview gitea call to hit configured base URL")
	}
	if !azHit {
		t.Fatal("expected hostedReview azuredevops call to hit configured base URL")
	}

	// Verify cleanup runs cleanly without panic.
	f.mu.Lock()
	f.jiraSummaries["ENG-1"] = "cached"
	f.mu.Unlock()
	f.close()
	f.mu.Lock()
	if len(f.jiraSummaries) != 0 {
		f.mu.Unlock()
		t.Fatal("expected f.close() to clear cached jiraSummaries")
	}
	f.mu.Unlock()
}

func TestFacadeIntegrationsLocalRepoNoRemoteGracefulResponses(t *testing.T) {
	ctx, d := newTestIntegrationsDaemon(t)

	// hostedReview.forBranch with no remote / empty host returns null when reportReadOutcome is false/omitted,
	// and {review: null, readOutcome: "cached"} when reportReadOutcome is true (never {provider, pullRequest}).
	for _, params := range []map[string]any{
		{"repoPath": "/tmp/local-no-remote", "branch": "main"},
		{"repoPath": "/tmp/local-no-remote", "branch": "main", "reportReadOutcome": false},
		{"repo": "local-repo-id", "branch": "main"},
	} {
		fbResp := callIntegrationRPC(ctx, d, "hostedReview.forBranch", params)
		if fbResp.OK == nil || !*fbResp.OK {
			t.Fatalf("hostedReview.forBranch(%+v) failed unexpectedly: %+v", params, fbResp.Error)
		}
		if strings.TrimSpace(string(fbResp.Result)) != "null" {
			t.Fatalf("hostedReview.forBranch(%+v): expected null, got %s", params, string(fbResp.Result))
		}
	}
	forBranchOutcome := mustIntegrationOK(t, ctx, d, "hostedReview.forBranch", map[string]any{
		"repoPath":          "/tmp/local-no-remote",
		"branch":            "main",
		"reportReadOutcome": true,
	})
	if forBranchOutcome["review"] != nil || forBranchOutcome["readOutcome"] != "cached" || len(forBranchOutcome) != 2 {
		t.Fatalf("unexpected hostedReview.forBranch outcome for local repo: %+v", forBranchOutcome)
	}
	// Explicit unsupported host still returns unsupported_provider error.
	resp := callIntegrationRPC(ctx, d, "hostedReview.forBranch", map[string]any{
		"host":   "unknown.example.com",
		"branch": "main",
	})
	if resp.OK != nil && *resp.OK {
		t.Fatal("expected hostedReview.forBranch with explicit unsupported host to fail")
	}
	if resp.Error == nil || resp.Error.Code != "unsupported_provider" {
		t.Fatalf("expected unsupported_provider error, got %+v", resp.Error)
	}
	// Explicit host with empty branch still returns invalid_params.
	resp = callIntegrationRPC(ctx, d, "hostedReview.forBranch", map[string]any{
		"host":   "github.com",
		"branch": "",
	})
	if resp.OK != nil && *resp.OK {
		t.Fatal("expected hostedReview.forBranch with explicit host and empty branch to fail")
	}
	if resp.Error == nil || resp.Error.Code != "invalid_params" {
		t.Fatalf("expected invalid_params error, got %+v", resp.Error)
	}

	// hostedReview.getCreationEligibility with no remote / empty host returns ineligible instead of RPC error.
	elig := mustIntegrationOK(t, ctx, d, "hostedReview.getCreationEligibility", map[string]any{
		"repoPath": "/tmp/local-no-remote",
		"branch":   "main",
	})
	if elig["eligible"] != false || elig["reason"] != "unsupported_provider" {
		t.Fatalf("unexpected hostedReview.getCreationEligibility for local repo: %+v", elig)
	}
	if _, hasPascal := elig["Eligible"]; hasPascal {
		t.Fatalf("expected no PascalCase Eligible key, got %+v", elig)
	}
	// Explicit unsupported host still returns unsupported_provider error.
	resp = callIntegrationRPC(ctx, d, "hostedReview.getCreationEligibility", map[string]any{
		"host":   "unknown.example.com",
		"branch": "main",
	})
	if resp.OK != nil && *resp.OK {
		t.Fatal("expected hostedReview.getCreationEligibility with explicit unsupported host to fail")
	}
	if resp.Error == nil || resp.Error.Code != "unsupported_provider" {
		t.Fatalf("expected unsupported_provider error, got %+v", resp.Error)
	}

	// github.repoSlug with no remote returns JSON null.
	for _, params := range []map[string]any{
		{},
		{"repoPath": "/tmp/local-no-remote"},
		{"repo": "local-repo-id"},
	} {
		slugResp := callIntegrationRPC(ctx, d, "github.repoSlug", params)
		if slugResp.OK == nil || !*slugResp.OK {
			t.Fatalf("github.repoSlug(%+v) failed unexpectedly: %+v", params, slugResp.Error)
		}
		if strings.TrimSpace(string(slugResp.Result)) != "null" {
			t.Fatalf("github.repoSlug(%+v): expected null, got %s", params, string(slugResp.Result))
		}
	}
	// Incomplete explicit owner/repo still returns invalid_params.
	for _, params := range []map[string]any{
		{"owner": "acme"},
		{"host": "github.com", "repo": "onlyrepo"},
	} {
		badResp := callIntegrationRPC(ctx, d, "github.repoSlug", params)
		if badResp.OK != nil && *badResp.OK {
			t.Fatalf("expected github.repoSlug(%+v) to fail", params)
		}
		if badResp.Error == nil || badResp.Error.Code != "invalid_params" {
			t.Fatalf("expected invalid_params for github.repoSlug(%+v), got %+v", params, badResp.Error)
		}
	}
	// Invalid explicit remoteUrl still returns an error.
	badResp := callIntegrationRPC(ctx, d, "github.repoSlug", map[string]any{"remoteUrl": "not-a-remote"})
	if badResp.OK != nil && *badResp.OK {
		t.Fatal("expected github.repoSlug with invalid remoteUrl to fail")
	}

	// github.prForBranch with no remote returns JSON null (not {pullRequest: null},
	// which upstream pull-request-for-branch-outcome.ts and web-github-api.ts mistake for a found PRInfo).
	for _, params := range []map[string]any{
		{"branch": "main"},
		{"repoPath": "/tmp/local-no-remote", "branch": "main"},
		{"repo": "local-repo-id", "branch": "main"},
	} {
		prResp := callIntegrationRPC(ctx, d, "github.prForBranch", params)
		if prResp.OK == nil || !*prResp.OK {
			t.Fatalf("github.prForBranch(%+v) failed unexpectedly: %+v", params, prResp.Error)
		}
		if strings.TrimSpace(string(prResp.Result)) != "null" {
			t.Fatalf("github.prForBranch(%+v): expected null, got %s", params, string(prResp.Result))
		}
	}
	badResp = callIntegrationRPC(ctx, d, "github.prForBranch", map[string]any{"owner": "acme", "branch": "main"})
	if badResp.OK != nil && *badResp.OK {
		t.Fatal("expected github.prForBranch with partial owner to fail")
	}
	if badResp.Error == nil || badResp.Error.Code != "invalid_params" {
		t.Fatalf("expected invalid_params, got %+v", badResp.Error)
	}

	// github.listWorkItems with no remote returns empty items + ineligible source (including when query is set on a local repo).
	for _, params := range []map[string]any{
		{},
		{"repoPath": "/tmp/local-no-remote"},
		{"repoPath": "/tmp/local-no-remote", "query": "bug"},
		{"repoId": "local-repo-id", "query": "bug"},
		{"repo": "local-repo-id"},
		{"repo": "local-repo-id", "query": "bug"},
	} {
		wi := mustIntegrationOK(t, ctx, d, "github.listWorkItems", params)
		items, ok := wi["items"].([]any)
		if !ok || len(items) != 0 {
			t.Fatalf("github.listWorkItems(%+v): expected empty items slice, got %+v", params, wi)
		}
		sources, ok := wi["sources"].(map[string]any)
		if !ok || sources["ineligible"] != true || sources["issues"] != nil || sources["prs"] != nil {
			t.Fatalf("github.listWorkItems(%+v): unexpected sources %+v", params, wi["sources"])
		}
	}
	// Standalone search without local repo and explicit remote owner/repo still require auth.
	for _, params := range []map[string]any{
		{"query": "is:open"},
		{"owner": "acme", "repo": "widgets"},
		{"owner": "acme", "repo": "widgets", "query": "bug"},
	} {
		authResp := callIntegrationRPC(ctx, d, "github.listWorkItems", params)
		if authResp.OK != nil && *authResp.OK {
			t.Fatalf("expected github.listWorkItems(%+v) to require auth", params)
		}
		if authResp.Error == nil || authResp.Error.Code != "auth_required" {
			t.Fatalf("expected auth_required for github.listWorkItems(%+v), got %+v", params, authResp.Error)
		}
	}
	badResp = callIntegrationRPC(ctx, d, "github.listWorkItems", map[string]any{"owner": "acme"})
	if badResp.OK != nil && *badResp.OK {
		t.Fatal("expected github.listWorkItems with partial owner to fail")
	}
	if badResp.Error == nil || badResp.Error.Code != "invalid_params" {
		t.Fatalf("expected invalid_params, got %+v", badResp.Error)
	}

	// gitlab.listWorkItems with no remote returns empty items + ineligible source instead of auth_required.
	for _, params := range []map[string]any{
		{},
		{"repoPath": "/tmp/local-no-remote"},
		{"repoId": "local-repo-id"},
		{"repo": "local-repo-id"},
	} {
		wi := mustIntegrationOK(t, ctx, d, "gitlab.listWorkItems", params)
		items, ok := wi["items"].([]any)
		if !ok || len(items) != 0 {
			t.Fatalf("gitlab.listWorkItems(%+v): expected empty items slice, got %+v", params, wi)
		}
		sources, ok := wi["sources"].(map[string]any)
		if !ok || sources["ineligible"] != true || sources["issues"] != nil || sources["prs"] != nil {
			t.Fatalf("gitlab.listWorkItems(%+v): unexpected sources %+v", params, wi["sources"])
		}
	}
	// Explicit GitLab remote/project still requires auth.
	for _, params := range []map[string]any{
		{"owner": "acme", "repo": "widgets"},
		{"project": "acme/widgets"},
	} {
		authResp := callIntegrationRPC(ctx, d, "gitlab.listWorkItems", params)
		if authResp.OK != nil && *authResp.OK {
			t.Fatalf("expected gitlab.listWorkItems(%+v) to require auth", params)
		}
		if authResp.Error == nil || authResp.Error.Code != "auth_required" {
			t.Fatalf("expected auth_required for gitlab.listWorkItems(%+v), got %+v", params, authResp.Error)
		}
	}
}
