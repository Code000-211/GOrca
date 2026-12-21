package integrations_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Code000-211/GORCA/internal/integrations"
	"github.com/Code000-211/GORCA/internal/integrations/azuredevops"
	"github.com/Code000-211/GORCA/internal/integrations/bitbucket"
	"github.com/Code000-211/GORCA/internal/integrations/gh"
	"github.com/Code000-211/GORCA/internal/integrations/gitea"
	"github.com/Code000-211/GORCA/internal/integrations/gl"
)

func TestGitHubAdapter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/orca":
			_, _ = w.Write([]byte(`{"name":"orca","full_name":"acme/orca","default_branch":"main","owner":{"login":"acme"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/orca/pulls":
			_, _ = w.Write([]byte(`[{"number":7,"title":"feat: auth","state":"open","head":{"ref":"feat/auth","sha":"abc"},"base":{"ref":"main"},"user":{"login":"alice"}}]`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/orca/pulls":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if !strings.Contains(body["body"].(string), "Stacked on #7") {
				t.Errorf("expected stacked metadata in body, got %q", body["body"])
			}
			_, _ = w.Write([]byte(`{"number":8,"title":"feat: ui","state":"open","head":{"ref":"feat/ui","sha":"def"},"base":{"ref":"feat/auth"},"user":{"login":"alice"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/orca/pulls/7":
			_, _ = w.Write([]byte(`{"number":7,"head":{"sha":"abc"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/orca/commits/abc/check-runs":
			_, _ = w.Write([]byte(`{"check_runs":[{"name":"test","status":"completed","conclusion":"success"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/orca/pulls/7/comments":
			_, _ = w.Write([]byte(`[{"id":1,"body":"LGTM","user":{"login":"bob"}}]`))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/orca/issues":
			_, _ = w.Write([]byte(`[{"id":10,"number":10,"title":"bug","state":"open","user":{"login":"carol"}},{"id":7,"number":7,"title":"pr","pull_request":{}}]`))
		case r.Method == http.MethodPost && r.URL.Path == "/graphql":
			_, _ = w.Write([]byte(`{"data":{"viewer":{"login":"alice"}}}`))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := gh.New(gh.Config{BaseURL: srv.URL})
	ref := integrations.RepoRef{Host: "github.com", Owner: "acme", Repo: "orca"}
	ctx := context.Background()

	repo, err := c.GetRepo(ctx, ref)
	if err != nil || repo.DefaultBranch != "main" {
		t.Fatalf("GetRepo = (%+v, %v)", repo, err)
	}
	pr, err := c.FindPullRequestByBranch(ctx, ref, "feat/auth")
	if err != nil || pr == nil || pr.Number != 7 {
		t.Fatalf("FindPullRequestByBranch = (%+v, %v)", pr, err)
	}
	created, err := c.CreatePullRequest(ctx, ref, integrations.CreatePRInput{
		Title: "feat: ui", HeadBranch: "feat/ui", BaseBranch: "feat/auth", StackParent: 7,
	})
	if err != nil || created.Number != 8 || created.StackParent != 7 {
		t.Fatalf("CreatePullRequest = (%+v, %v)", created, err)
	}
	checks, err := c.ListCheckRuns(ctx, ref, 7)
	if err != nil || len(checks) != 1 || checks[0].Conclusion != "success" {
		t.Fatalf("ListCheckRuns = (%+v, %v)", checks, err)
	}
	comments, err := c.ListComments(ctx, ref, 7)
	if err != nil || len(comments) != 1 {
		t.Fatalf("ListComments = (%+v, %v)", comments, err)
	}
	issues, err := c.ListIssues(ctx, ref, "open", 1)
	if err != nil || len(issues) != 1 || issues[0].Number != 10 {
		t.Fatalf("ListIssues = (%+v, %v)", issues, err)
	}
	var viewer struct{ Viewer struct{ Login string } }
	if err := c.GraphQL(ctx, `query{viewer{login}}`, nil, &viewer); err != nil || viewer.Viewer.Login != "alice" {
		t.Fatalf("GraphQL = (%+v, %v)", viewer, err)
	}
}

func TestGitLabAdapter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("PRIVATE-TOKEN"); got != "glpat-123" {
			t.Errorf("expected PRIVATE-TOKEN glpat-123, got %q", got)
		}
		switch {
		case r.Method == http.MethodGet && r.URL.RawPath == "/projects/acme%2Forca/merge_requests":
			_, _ = w.Write([]byte(`[{"iid":42,"title":"mr","state":"opened","source_branch":"feat/x","target_branch":"main","author":{"username":"dev"}}]`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pipelines"):
			_, _ = w.Write([]byte(`[{"id":9,"status":"success"}]`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/notes"):
			_, _ = w.Write([]byte(`[{"id":3,"body":"nice","author":{"username":"rev"}}]`))
		default:
			_, _ = w.Write([]byte(`{"name":"orca","path_with_namespace":"acme/orca","default_branch":"main","visibility":"private","namespace":{"full_path":"acme"}}`))
		}
	}))
	defer srv.Close()

	auth := integrations.NewAuthBridge(nil, "", "glpat-123", nil)
	c := gl.New(gl.Config{BaseURL: srv.URL, Auth: auth, UsePrivateToken: true})
	ref := integrations.RepoRef{Host: "gitlab.com", Owner: "acme", Repo: "orca"}
	ctx := context.Background()

	if _, err := c.GetRepo(ctx, ref); err != nil {
		t.Fatalf("GetRepo: %v", err)
	}
	pr, err := c.FindPullRequestByBranch(ctx, ref, "feat/x")
	if err != nil || pr == nil || pr.Number != 42 || pr.State != "open" {
		t.Fatalf("FindPullRequestByBranch = (%+v, %v)", pr, err)
	}
	checks, err := c.ListCheckRuns(ctx, ref, 42)
	if err != nil || len(checks) != 1 || checks[0].Conclusion != "success" {
		t.Fatalf("ListCheckRuns = (%+v, %v)", checks, err)
	}
	comments, err := c.ListComments(ctx, ref, 42)
	if err != nil || len(comments) != 1 {
		t.Fatalf("ListComments = (%+v, %v)", comments, err)
	}
}

func TestBitbucketGiteaAzureAdapters(t *testing.T) {
	ctx := context.Background()

	bbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/pullrequests"):
			_, _ = w.Write([]byte(`{"values":[{"id":5,"title":"bb-pr","state":"OPEN","source":{"branch":{"name":"b1"}},"destination":{"branch":{"name":"main"}}}]}`))
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			_, _ = w.Write([]byte(`{"values":[{"name":"ci","state":"SUCCESSFUL"}]}`))
		default:
			_, _ = w.Write([]byte(`{"name":"orca","full_name":"acme/orca","mainbranch":{"name":"main"}}`))
		}
	}))
	defer bbSrv.Close()
	bb := bitbucket.New(bitbucket.Config{BaseURL: bbSrv.URL})
	bbRef := integrations.RepoRef{Host: "bitbucket.org", Owner: "acme", Repo: "orca"}
	if pr, err := bb.FindPullRequestByBranch(ctx, bbRef, "b1"); err != nil || pr == nil || pr.Number != 5 {
		t.Fatalf("bitbucket FindPullRequestByBranch = (%+v, %v)", pr, err)
	}
	if checks, err := bb.ListCheckRuns(ctx, bbRef, 5); err != nil || len(checks) != 1 || checks[0].Conclusion != "success" {
		t.Fatalf("bitbucket ListCheckRuns = (%+v, %v)", checks, err)
	}

	gtSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/pulls"):
			_, _ = w.Write([]byte(`[{"number":3,"title":"gt-pr","state":"open","head":{"ref":"g1","sha":"s1"},"base":{"ref":"main"}}]`))
		case strings.HasSuffix(r.URL.Path, "/pulls/3"):
			_, _ = w.Write([]byte(`{"number":3,"head":{"sha":"s1"}}`))
		case strings.HasSuffix(r.URL.Path, "/status"):
			_, _ = w.Write([]byte(`{"statuses":[{"context":"build","status":"success"}]}`))
		default:
			_, _ = w.Write([]byte(`{"name":"orca","default_branch":"main","owner":{"login":"acme"}}`))
		}
	}))
	defer gtSrv.Close()
	gt := gitea.New(gitea.Config{BaseURL: gtSrv.URL, AdditionalHosts: []string{"git.example.org"}})
	if !gt.SupportsHost("git.example.org") {
		t.Fatalf("expected custom gitea host supported")
	}
	gtRef := integrations.RepoRef{Host: "git.example.org", Owner: "acme", Repo: "orca"}
	if pr, err := gt.FindPullRequestByBranch(ctx, gtRef, "g1"); err != nil || pr == nil || pr.Number != 3 {
		t.Fatalf("gitea FindPullRequestByBranch = (%+v, %v)", pr, err)
	}
	if checks, err := gt.ListCheckRuns(ctx, gtRef, 3); err != nil || len(checks) != 1 {
		t.Fatalf("gitea ListCheckRuns = (%+v, %v)", checks, err)
	}

	adoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/pullrequests"):
			_, _ = w.Write([]byte(`{"value":[{"pullRequestId":11,"title":"ado-pr","status":"active","sourceRefName":"refs/heads/a1","targetRefName":"refs/heads/main"}]}`))
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			_, _ = w.Write([]byte(`{"value":[{"state":"succeeded","context":{"name":"ado-ci"}}]}`))
		case strings.HasSuffix(r.URL.Path, "/wiql"):
			_, _ = w.Write([]byte(`{"workItems":[{"id":101}]}`))
		case strings.HasSuffix(r.URL.Path, "/workitems"):
			_, _ = w.Write([]byte(`{"value":[{"id":101,"fields":{"System.Title":"item","System.State":"Active"}}]}`))
		default:
			_, _ = w.Write([]byte(`{"name":"orca","defaultBranch":"refs/heads/main","project":{"name":"proj","visibility":"private"}}`))
		}
	}))
	defer adoSrv.Close()
	ado := azuredevops.New(azuredevops.Config{BaseURL: adoSrv.URL})
	adoRef := integrations.RepoRef{Host: "dev.azure.com", Owner: "org", Project: "proj", Repo: "orca"}
	if pr, err := ado.FindPullRequestByBranch(ctx, adoRef, "a1"); err != nil || pr == nil || pr.Number != 11 {
		t.Fatalf("ado FindPullRequestByBranch = (%+v, %v)", pr, err)
	}
	if checks, err := ado.ListCheckRuns(ctx, adoRef, 11); err != nil || len(checks) != 1 || checks[0].Conclusion != "success" {
		t.Fatalf("ado ListCheckRuns = (%+v, %v)", checks, err)
	}
	if issues, err := ado.ListIssues(ctx, adoRef, "open", 1); err != nil || len(issues) != 1 || issues[0].Number != 101 {
		t.Fatalf("ado ListIssues = (%+v, %v)", issues, err)
	}
}
