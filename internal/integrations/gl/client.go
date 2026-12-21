// Package gl implements the GitLab REST v4 forge adapter.
package gl

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Code000-211/GORCA/internal/integrations"
)

// DefaultBaseURL is the public GitLab REST v4 API base URL.
const DefaultBaseURL = "https://gitlab.com/api/v4"

// Client implements integrations.ForgeProvider for GitLab (including self-hosted).
type Client struct {
	httpClient *integrations.Client
	hosts      map[string]bool
}

var _ integrations.ForgeProvider = (*Client)(nil)

// Config configures a GitLab Client.
type Config struct {
	BaseURL         string
	HTTP            integrations.HTTPDoer
	Auth            *integrations.AuthBridge
	Retry           integrations.RetryPolicy
	UsePrivateToken bool // Sends PRIVATE-TOKEN header instead of Bearer.
	AdditionalHosts []string
}

// New creates a GitLab REST v4 client.
func New(cfg Config) *Client {
	base := cfg.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	hosts := map[string]bool{"gitlab.com": true}
	for _, h := range cfg.AdditionalHosts {
		if nh := strings.ToLower(strings.TrimSpace(h)); nh != "" {
			hosts[nh] = true
		}
	}
	authHeader := "Authorization"
	if cfg.UsePrivateToken {
		authHeader = "PRIVATE-TOKEN"
	}
	c := integrations.NewClient(integrations.ClientConfig{
		Provider:   string(integrations.ForgeGitLab),
		BaseURL:    base,
		HTTP:       cfg.HTTP,
		Auth:       cfg.Auth,
		AuthHeader: authHeader,
		Retry:      cfg.Retry,
	})
	return &Client{httpClient: c, hosts: hosts}
}

func (c *Client) Kind() integrations.ForgeKind { return integrations.ForgeGitLab }

func (c *Client) SupportsHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return c.hosts[h] || strings.Contains(h, "gitlab")
}

func projectPath(ref integrations.RepoRef, suffix string) string {
	id := url.PathEscape(ref.Owner + "/" + ref.Repo)
	return fmt.Sprintf("/projects/%s%s", id, suffix)
}

func (c *Client) GetRepo(ctx context.Context, ref integrations.RepoRef) (*integrations.RepoInfo, error) {
	var raw struct {
		Name              string `json:"name"`
		PathWithNamespace string `json:"path_with_namespace"`
		DefaultBranch     string `json:"default_branch"`
		Visibility        string `json:"visibility"`
		WebURL            string `json:"web_url"`
		Description       string `json:"description"`
		Namespace         struct {
			FullPath string `json:"full_path"`
		} `json:"namespace"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, projectPath(ref, ""), nil, &raw); err != nil {
		return nil, err
	}
	return &integrations.RepoInfo{
		Provider:      integrations.ForgeGitLab,
		Owner:         raw.Namespace.FullPath,
		Name:          raw.Name,
		FullName:      raw.PathWithNamespace,
		DefaultBranch: raw.DefaultBranch,
		Private:       raw.Visibility != "public",
		WebURL:        raw.WebURL,
		Description:   raw.Description,
	}, nil
}

type glMR struct {
	IID          int       `json:"iid"`
	Title        string    `json:"title"`
	Description  string    `json:"description"`
	State        string    `json:"state"`
	Draft        bool      `json:"draft"`
	SourceBranch string    `json:"source_branch"`
	TargetBranch string    `json:"target_branch"`
	SHA          string    `json:"sha"`
	WebURL       string    `json:"web_url"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
	Author       struct {
		Username string `json:"username"`
	} `json:"author"`
}

func (m glMR) toNormalized() integrations.PullRequest {
	state := m.State
	if state == "opened" {
		state = "open"
	}
	return integrations.PullRequest{
		Provider:   integrations.ForgeGitLab,
		Number:     m.IID,
		Title:      m.Title,
		Body:       m.Description,
		State:      state,
		Draft:      m.Draft,
		HeadBranch: m.SourceBranch,
		BaseBranch: m.TargetBranch,
		Author:     m.Author.Username,
		WebURL:     m.WebURL,
		HeadSHA:    m.SHA,
		CreatedAt:  m.CreatedAt,
		UpdatedAt:  m.UpdatedAt,
	}
}

func (c *Client) ListPullRequests(ctx context.Context, ref integrations.RepoRef, opts integrations.ListPRsOptions) ([]integrations.PullRequest, error) {
	q := url.Values{}
	switch opts.State {
	case "open":
		q.Set("state", "opened")
	case "closed", "merged", "all":
		q.Set("state", opts.State)
	}
	if opts.HeadBranch != "" {
		q.Set("source_branch", opts.HeadBranch)
	}
	if opts.BaseBranch != "" {
		q.Set("target_branch", opts.BaseBranch)
	}
	if opts.Page > 0 {
		q.Set("page", strconv.Itoa(opts.Page))
	}
	if opts.PerPage > 0 {
		q.Set("per_page", strconv.Itoa(opts.PerPage))
	}
	path := projectPath(ref, "/merge_requests")
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw []glMR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.PullRequest, len(raw))
	for i, m := range raw {
		out[i] = m.toNormalized()
	}
	return out, nil
}

func (c *Client) FindPullRequestByBranch(ctx context.Context, ref integrations.RepoRef, branch string) (*integrations.PullRequest, error) {
	prs, err := c.ListPullRequests(ctx, ref, integrations.ListPRsOptions{
		State:      "open",
		HeadBranch: branch,
		PerPage:    10,
	})
	if err != nil {
		return nil, err
	}
	for i := range prs {
		if prs[i].HeadBranch == branch {
			return &prs[i], nil
		}
	}
	return nil, nil
}

func (c *Client) CreatePullRequest(ctx context.Context, ref integrations.RepoRef, input integrations.CreatePRInput) (*integrations.PullRequest, error) {
	title := input.Title
	if input.Draft && !strings.HasPrefix(title, "Draft: ") {
		title = "Draft: " + title
	}
	payload := map[string]any{
		"title":         title,
		"description":   input.Body,
		"source_branch": input.HeadBranch,
		"target_branch": input.BaseBranch,
	}
	var raw glMR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, projectPath(ref, "/merge_requests"), payload, &raw); err != nil {
		return nil, err
	}
	pr := raw.toNormalized()
	pr.StackParent = input.StackParent
	return &pr, nil
}

func (c *Client) ListCheckRuns(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.CheckRun, error) {
	var raw []struct {
		ID     int64  `json:"id"`
		Status string `json:"status"`
		Ref    string `json:"ref"`
		WebURL string `json:"web_url"`
	}
	path := projectPath(ref, fmt.Sprintf("/merge_requests/%d/pipelines", prNumber))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.CheckRun, len(raw))
	for i, p := range raw {
		status, conclusion := mapPipelineStatus(p.Status)
		out[i] = integrations.CheckRun{
			Name:       fmt.Sprintf("pipeline-%d", p.ID),
			Status:     status,
			Conclusion: conclusion,
			DetailsURL: p.WebURL,
		}
	}
	return out, nil
}

func mapPipelineStatus(s string) (status, conclusion string) {
	switch s {
	case "success":
		return "completed", "success"
	case "failed":
		return "completed", "failure"
	case "canceled":
		return "completed", "cancelled"
	case "skipped":
		return "completed", "skipped"
	case "running":
		return "in_progress", ""
	default:
		return "queued", ""
	}
}

func (c *Client) ListComments(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.ReviewComment, error) {
	var raw []struct {
		ID        int64     `json:"id"`
		Body      string    `json:"body"`
		CreatedAt time.Time `json:"created_at"`
		Author    struct {
			Username string `json:"username"`
		} `json:"author"`
	}
	path := projectPath(ref, fmt.Sprintf("/merge_requests/%d/notes", prNumber))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.ReviewComment, len(raw))
	for i, n := range raw {
		out[i] = integrations.ReviewComment{
			ID:        strconv.FormatInt(n.ID, 10),
			Author:    n.Author.Username,
			Body:      n.Body,
			CreatedAt: n.CreatedAt,
		}
	}
	return out, nil
}

func (c *Client) ListIssues(ctx context.Context, ref integrations.RepoRef, state string, page int) ([]integrations.Issue, error) {
	q := url.Values{}
	if state == "open" {
		q.Set("state", "opened")
	} else if state != "" {
		q.Set("state", state)
	}
	if page > 0 {
		q.Set("page", strconv.Itoa(page))
	}
	path := projectPath(ref, "/issues")
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw []struct {
		ID          int64     `json:"id"`
		IID         int       `json:"iid"`
		Title       string    `json:"title"`
		Description string    `json:"description"`
		State       string    `json:"state"`
		Labels      []string  `json:"labels"`
		WebURL      string    `json:"web_url"`
		UpdatedAt   time.Time `json:"updated_at"`
		Author      struct {
			Username string `json:"username"`
		} `json:"author"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.Issue, len(raw))
	for i, it := range raw {
		out[i] = integrations.Issue{
			ID:        strconv.FormatInt(it.ID, 10),
			Number:    it.IID,
			Title:     it.Title,
			Body:      it.Description,
			State:     it.State,
			Author:    it.Author.Username,
			Labels:    it.Labels,
			WebURL:    it.WebURL,
			UpdatedAt: it.UpdatedAt,
		}
	}
	return out, nil
}
