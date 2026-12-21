package integrations_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/integrations"
	"github.com/Code000-211/GORCA/internal/integrations/composio"
	"github.com/Code000-211/GORCA/internal/integrations/google"
	"github.com/Code000-211/GORCA/internal/integrations/jira"
	"github.com/Code000-211/GORCA/internal/integrations/linear"
)

type memStore struct {
	mu   sync.Mutex
	muts []contracts.Mutation
	ver  uint64
}

func (s *memStore) EnqueueMutation(_ context.Context, m contracts.Mutation) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ver++
	s.muts = append(s.muts, m)
	return s.ver, nil
}
func (s *memStore) Flush(context.Context) (uint64, error) { return s.ver, nil }
func (s *memStore) NeedsReconciliation() bool             { return false }
func (s *memStore) ReconcileFromDisk(context.Context) error {
	return nil
}
func (s *memStore) Checkpoint(_ context.Context, mode contracts.WALCheckpointMode) (contracts.WALCheckpointMode, error) {
	return mode, nil
}
func (s *memStore) Close() error { return nil }

func TestLinearClient_PaginationAndQueries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch {
		case strings.Contains(req.Query, "issues("):
			if req.Variables["after"] == nil {
				_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[{"id":"1","identifier":"ENG-1","title":"first"}],"pageInfo":{"hasNextPage":true,"endCursor":"c1"}}}}`))
			} else {
				_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[{"id":"2","identifier":"ENG-2","title":"second"}],"pageInfo":{"hasNextPage":false,"endCursor":""}}}}`))
			}
		case strings.Contains(req.Query, "teams"):
			_, _ = w.Write([]byte(`{"data":{"teams":{"nodes":[{"id":"t1","key":"ENG","name":"Engineering"}]}}}`))
		case strings.Contains(req.Query, "states"):
			_, _ = w.Write([]byte(`{"data":{"team":{"states":{"nodes":[{"id":"s1","name":"Todo","type":"unstarted"}]}}}}`))
		case strings.Contains(req.Query, "cycles"):
			_, _ = w.Write([]byte(`{"data":{"team":{"cycles":{"nodes":[{"id":"cy1","number":4,"name":"Sprint 4"}]}}}}`))
		case strings.Contains(req.Query, "comments"):
			_, _ = w.Write([]byte(`{"data":{"issue":{"comments":{"nodes":[{"id":"cm1","body":"looks good","user":{"name":"Alice"}}]}}}}`))
		}
	}))
	defer srv.Close()

	c := linear.New(linear.Config{BaseURL: srv.URL})
	ctx := context.Background()

	issues, err := c.ListAllIssues(ctx, "ENG", 1, 5)
	if err != nil || len(issues) != 2 || issues[1].Identifier != "ENG-2" {
		t.Fatalf("ListAllIssues = (%+v, %v)", issues, err)
	}
	if teams, err := c.ListTeams(ctx); err != nil || len(teams) != 1 {
		t.Fatalf("ListTeams = (%+v, %v)", teams, err)
	}
	if states, err := c.ListStates(ctx, "t1"); err != nil || len(states) != 1 {
		t.Fatalf("ListStates = (%+v, %v)", states, err)
	}
	if cycles, err := c.ListCycles(ctx, "t1"); err != nil || len(cycles) != 1 {
		t.Fatalf("ListCycles = (%+v, %v)", cycles, err)
	}
	if comments, err := c.ListComments(ctx, "1"); err != nil || len(comments) != 1 {
		t.Fatalf("ListComments = (%+v, %v)", comments, err)
	}
}

func TestJiraClient_FiltersAndAttachments(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/rest/api/3/issue/ORCA-1":
			_, _ = w.Write([]byte(`{"id":"1","key":"ORCA-1","fields":{"summary":"Fix bug","status":{"name":"Open"},"attachment":[{"id":"a1","filename":"shot.png","mimeType":"image/png"}]}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/rest/api/3/search":
			_, _ = w.Write([]byte(`{"startAt":0,"maxResults":50,"total":1,"issues":[{"id":"1","key":"ORCA-1","fields":{"summary":"Fix bug"}}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/rest/api/3/issue/ORCA-1/transitions":
			_, _ = w.Write([]byte(`{"transitions":[{"id":"21","name":"Done"}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/rest/api/3/issue/ORCA-1/transitions":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/img/ok.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write([]byte{0x89, 0x50, 0x4e, 0x47})
		case r.Method == http.MethodGet && r.URL.Path == "/img/bad.html":
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<script>alert(1)</script>"))
		}
	}))
	defer srv.Close()

	st := &memStore{}
	c := jira.New(jira.Config{BaseURL: srv.URL, Store: st})
	ctx := context.Background()

	issue, err := c.GetIssue(ctx, "ORCA-1")
	if err != nil || issue.Key != "ORCA-1" || len(issue.Attachments) != 1 {
		t.Fatalf("GetIssue = (%+v, %v)", issue, err)
	}
	res, err := c.SearchJQL(ctx, "project=ORCA", 0, 50)
	if err != nil || res.Total != 1 || len(res.Issues) != 1 {
		t.Fatalf("SearchJQL = (%+v, %v)", res, err)
	}
	tr, err := c.ListTransitions(ctx, "ORCA-1")
	if err != nil || len(tr) != 1 || tr[0].ID != "21" {
		t.Fatalf("ListTransitions = (%+v, %v)", tr, err)
	}
	if err := c.TransitionIssue(ctx, "ORCA-1", "21"); err != nil {
		t.Fatalf("TransitionIssue: %v", err)
	}
	if data, ct, err := c.FetchAttachmentImage(ctx, srv.URL+"/img/ok.png"); err != nil || len(data) != 4 || ct != "image/png" {
		t.Fatalf("FetchAttachmentImage = (%d, %q, %v)", len(data), ct, err)
	}
	if _, _, err := c.FetchAttachmentImage(ctx, srv.URL+"/img/bad.html"); !errors.Is(err, integrations.ErrInvalidContentType) {
		t.Fatalf("expected ErrInvalidContentType, got %v", err)
	}

	if err := c.SaveFilter(ctx, jira.SavedFilter{ID: "f1", Name: "My Open", JQL: "assignee = currentUser()"}); err != nil {
		t.Fatalf("SaveFilter: %v", err)
	}
	if len(c.ListFilters()) != 1 || len(st.muts) != 1 {
		t.Fatalf("expected 1 persisted filter, got %d / %d", len(c.ListFilters()), len(st.muts))
	}
	if err := c.DeleteFilter(ctx, "f1"); err != nil {
		t.Fatalf("DeleteFilter: %v", err)
	}
	if len(c.ListFilters()) != 0 || len(st.muts) != 2 {
		t.Fatalf("expected filter deleted and persisted")
	}
}

func TestGoogleAndComposioClients(t *testing.T) {
	ctx := context.Background()

	gSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/drive/v3/files":
			_, _ = w.Write([]byte(`{"files":[{"id":"d1","name":"Spec.md"}]}`))
		case "/calendar/v3/calendars/primary/events":
			_, _ = w.Write([]byte(`{"items":[{"id":"e1","summary":"Standup"}]}`))
		case "/gmail/v1/users/me/messages":
			_, _ = w.Write([]byte(`{"messages":[{"id":"m1"}]}`))
		}
	}))
	defer gSrv.Close()
	g := google.New(google.Config{BaseURL: gSrv.URL})
	if files, err := g.ListDriveFiles(ctx, "", 25); err != nil || len(files) != 1 {
		t.Fatalf("ListDriveFiles = (%+v, %v)", files, err)
	}
	if evs, err := g.ListCalendarEvents(ctx, ""); err != nil || len(evs) != 1 {
		t.Fatalf("ListCalendarEvents = (%+v, %v)", evs, err)
	}
	if ids, err := g.ListGmailMessageIDs(ctx, "is:unread"); err != nil || len(ids) != 1 {
		t.Fatalf("ListGmailMessageIDs = (%+v, %v)", ids, err)
	}

	cSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "ck-123" {
			t.Errorf("missing X-API-Key header")
		}
		switch r.URL.Path {
		case "/connectedAccounts":
			_, _ = w.Write([]byte(`{"items":[{"id":"ca1","appName":"slack","status":"ACTIVE"}]}`))
		case "/actions":
			_, _ = w.Write([]byte(`{"items":[{"name":"SLACK_POST","appName":"slack"}]}`))
		case "/actions/SLACK_POST/execute":
			_, _ = w.Write([]byte(`{"successful":true,"data":{"ok":true}}`))
		}
	}))
	defer cSrv.Close()
	comp := composio.New(composio.Config{BaseURL: cSrv.URL, APIKey: "ck-123"})
	if accs, err := comp.ListConnectedAccounts(ctx, "slack"); err != nil || len(accs) != 1 {
		t.Fatalf("ListConnectedAccounts = (%+v, %v)", accs, err)
	}
	if acts, err := comp.ListActions(ctx, "slack"); err != nil || len(acts) != 1 {
		t.Fatalf("ListActions = (%+v, %v)", acts, err)
	}
	if execRes, err := comp.ExecuteAction(ctx, "SLACK_POST", "ca1", map[string]any{"text": "hi"}); err != nil || !execRes.Successful {
		t.Fatalf("ExecuteAction = (%+v, %v)", execRes, err)
	}
}
