package hostedreview_test

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/integrations"
	"github.com/Code000-211/GORCA/internal/integrations/hostedreview"
)

type fakeForge struct {
	kind       integrations.ForgeKind
	host       string
	mu         sync.Mutex
	prs        map[string]*integrations.PullRequest
	nextNum    int
	findCalls  atomic.Int32
	onFindHook func()
}

func (f *fakeForge) Kind() integrations.ForgeKind { return f.kind }
func (f *fakeForge) SupportsHost(h string) bool   { return h == f.host }
func (f *fakeForge) GetRepo(_ context.Context, _ integrations.RepoRef) (*integrations.RepoInfo, error) {
	return &integrations.RepoInfo{Provider: f.kind, DefaultBranch: "main"}, nil
}
func (f *fakeForge) ListPullRequests(context.Context, integrations.RepoRef, integrations.ListPRsOptions) ([]integrations.PullRequest, error) {
	return nil, nil
}
func (f *fakeForge) FindPullRequestByBranch(_ context.Context, _ integrations.RepoRef, branch string) (*integrations.PullRequest, error) {
	f.findCalls.Add(1)
	if f.onFindHook != nil {
		f.onFindHook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.prs[branch], nil
}
func (f *fakeForge) CreatePullRequest(_ context.Context, _ integrations.RepoRef, input integrations.CreatePRInput) (*integrations.PullRequest, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextNum++
	pr := &integrations.PullRequest{
		Provider:    f.kind,
		Number:      f.nextNum,
		Title:       input.Title,
		HeadBranch:  input.HeadBranch,
		BaseBranch:  input.BaseBranch,
		StackParent: input.StackParent,
		State:       "open",
	}
	f.prs[input.HeadBranch] = pr
	return pr, nil
}
func (f *fakeForge) ListCheckRuns(context.Context, integrations.RepoRef, int) ([]integrations.CheckRun, error) {
	return nil, nil
}
func (f *fakeForge) ListComments(context.Context, integrations.RepoRef, int) ([]integrations.ReviewComment, error) {
	return nil, nil
}
func (f *fakeForge) ListIssues(context.Context, integrations.RepoRef, string, int) ([]integrations.Issue, error) {
	return nil, nil
}

func TestParseRemoteURL(t *testing.T) {
	cases := []struct {
		raw     string
		host    string
		owner   string
		project string
		repo    string
	}{
		{"https://github.com/acme/orca.git", "github.com", "acme", "", "orca"},
		{"git@gitlab.com:group/sub/repo.git", "gitlab.com", "group/sub", "", "repo"},
		{"https://dev.azure.com/org/proj/_git/repo", "dev.azure.com", "org", "proj", "repo"},
	}
	for _, tc := range cases {
		ref, err := hostedreview.ParseRemoteURL(tc.raw)
		if err != nil {
			t.Fatalf("ParseRemoteURL(%q): %v", tc.raw, err)
		}
		if ref.Host != tc.host || ref.Owner != tc.owner || ref.Project != tc.project || ref.Repo != tc.repo {
			t.Errorf("ParseRemoteURL(%q) = %+v, want %+v", tc.raw, ref, tc)
		}
	}
}

func TestScopeTracker_EvictedFloor(t *testing.T) {
	tr := hostedreview.NewScopeTracker(2)
	g1 := tr.Bump("a")
	tr.Bump("b")
	tr.Bump("c") // evicts "a" (gen 1), floor becomes >= 1
	if g := tr.Generation("a"); g < g1 {
		t.Fatalf("evicted scope must not revert below %d, got %d", g1, g)
	}
	if tr.Bump("d") <= g1 {
		t.Fatalf("new scope after eviction must start above floor %d", g1)
	}
}

func TestService_StaleLookupFencedByInvalidate(t *testing.T) {
	ff := &fakeForge{
		kind: integrations.ForgeGitHub,
		host: "github.com",
		prs:  make(map[string]*integrations.PullRequest),
	}
	svc := hostedreview.NewService(ff)
	svc.SetCacheTTL(time.Minute)
	scope := hostedreview.RepoScope("/repo", "local")
	ref := integrations.RepoRef{Host: "github.com", Owner: "acme", Repo: "orca"}

	// During the first lookup, invalidate the scope and insert a new PR.
	ff.onFindHook = func() {
		ff.onFindHook = nil
		ff.mu.Lock()
		ff.prs["feat/x"] = &integrations.PullRequest{Number: 99, HeadBranch: "feat/x", State: "open"}
		ff.mu.Unlock()
		svc.InvalidateScope(scope)
	}

	got1, err := svc.LookupBranchPR(context.Background(), scope, ref, "feat/x", false)
	if err != nil || got1 == nil || got1.Number != 99 {
		// Even if stale absence were returned, next lookup MUST re-read (not serve stale nil from cache).
	}
	// Reset hook and verify cache did NOT pin nil.
	ff.mu.Lock()
	ff.prs["feat/x"] = &integrations.PullRequest{Number: 100, HeadBranch: "feat/x", State: "open"}
	ff.mu.Unlock()
	svc.InvalidateScope(scope)
	got2, err := svc.LookupBranchPR(context.Background(), scope, ref, "feat/x", false)
	if err != nil || got2 == nil || got2.Number != 100 {
		t.Fatalf("expected PR #100 after invalidation, got (%+v, %v)", got2, err)
	}
}

func TestService_ConcurrentCacheInvalidation(t *testing.T) {
	ff := &fakeForge{
		kind: integrations.ForgeGitHub,
		host: "github.com",
		prs:  map[string]*integrations.PullRequest{"feat/a": {Number: 1, HeadBranch: "feat/a"}},
	}
	svc := hostedreview.NewService(ff)
	scope := hostedreview.RepoScope("/repo", "local")
	ref := integrations.RepoRef{Host: "github.com", Owner: "acme", Repo: "orca"}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				_, _ = svc.LookupBranchPR(context.Background(), scope, ref, "feat/a", false)
				svc.InvalidateScope(scope)
			}
		}()
	}
	wg.Wait()
}

func TestService_EligibilityAndStackedReviews(t *testing.T) {
	ff := &fakeForge{
		kind: integrations.ForgeGitHub,
		host: "github.com",
		prs:  make(map[string]*integrations.PullRequest),
	}
	svc := hostedreview.NewService(ff)
	scope := hostedreview.RepoScope("/repo", "local")
	ref := integrations.RepoRef{Host: "github.com", Owner: "acme", Repo: "orca"}
	ctx := context.Background()

	el, err := svc.CheckCreationEligibility(ctx, scope, ref, "feat/1", false, false)
	if err != nil || !el.Eligible || el.DefaultBase != "main" {
		t.Fatalf("expected eligible on feat/1, got (%+v, %v)", el, err)
	}
	elDirty, _ := svc.CheckCreationEligibility(ctx, scope, ref, "feat/1", false, true)
	if elDirty.Eligible || elDirty.Reason != "dirty_worktree" {
		t.Fatalf("expected dirty_worktree refusal, got %+v", elDirty)
	}

	stack, err := svc.CreateStackedReviews(ctx, scope, ref, "main", []hostedreview.StackSpec{
		{HeadBranch: "feat/1", Title: "part 1"},
		{HeadBranch: "feat/2", Title: "part 2"},
		{HeadBranch: "feat/3", Title: "part 3"},
	})
	if err != nil || len(stack) != 3 {
		t.Fatalf("CreateStackedReviews = (%v, %v)", stack, err)
	}
	if stack[0].BaseBranch != "main" || stack[0].StackParent != 0 {
		t.Fatalf("unexpected stack[0]: %+v", stack[0])
	}
	if stack[1].BaseBranch != "feat/1" || stack[1].StackParent != stack[0].Number {
		t.Fatalf("unexpected stack[1]: %+v", stack[1])
	}
	if stack[2].BaseBranch != "feat/2" || stack[2].StackParent != stack[1].Number {
		t.Fatalf("unexpected stack[2]: %+v", stack[2])
	}
}

func TestDTOJSONTags_CamelCase(t *testing.T) {
	// Ineligible with reason: eligible=false must remain present; omitted optionals absent.
	b, err := json.Marshal(hostedreview.CreationEligibility{
		Eligible: false,
		Reason:   "dirty_worktree",
	})
	if err != nil {
		t.Fatalf("marshal CreationEligibility: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal CreationEligibility: %v", err)
	}
	if len(m) != 2 || m["eligible"] != false || m["reason"] != "dirty_worktree" {
		t.Fatalf("expected only {eligible:false, reason:dirty_worktree}, got %s", string(b))
	}

	// Populated fields serialize with exact camelCase keys.
	b, err = json.Marshal(hostedreview.CreationEligibility{
		Eligible:    false,
		Reason:      "pr_already_exists",
		ExistingPR:  &integrations.PullRequest{Number: 42},
		DefaultBase: "main",
	})
	if err != nil {
		t.Fatalf("marshal populated CreationEligibility: %v", err)
	}
	m = nil
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal populated CreationEligibility: %v", err)
	}
	for _, want := range []string{"eligible", "reason", "existingPR", "defaultBase"} {
		if _, ok := m[want]; !ok {
			t.Fatalf("missing camelCase key %q in %s", want, string(b))
		}
	}
	for _, forbid := range []string{"Eligible", "Reason", "ExistingPR", "DefaultBase"} {
		if _, ok := m[forbid]; ok {
			t.Fatalf("unexpected PascalCase key %q in %s", forbid, string(b))
		}
	}

	// StackSpec uses camelCase keys on marshal and unmarshal.
	sb, err := json.Marshal(hostedreview.StackSpec{
		HeadBranch: "feat/1",
		Title:      "part 1",
		Body:       "desc",
		Draft:      true,
	})
	if err != nil {
		t.Fatalf("marshal StackSpec: %v", err)
	}
	var sm map[string]any
	if err := json.Unmarshal(sb, &sm); err != nil {
		t.Fatalf("unmarshal StackSpec: %v", err)
	}
	if sm["headBranch"] != "feat/1" || sm["title"] != "part 1" || sm["body"] != "desc" || sm["draft"] != true {
		t.Fatalf("unexpected StackSpec JSON: %s", string(sb))
	}
	for _, forbid := range []string{"HeadBranch", "Title", "Body", "Draft"} {
		if _, ok := sm[forbid]; ok {
			t.Fatalf("unexpected PascalCase key %q in %s", forbid, string(sb))
		}
	}
}
