// Package gh implements the GitHub REST v3 / GraphQL forge adapter.
package gh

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

// DefaultBaseURL is the public GitHub REST API base URL.
const DefaultBaseURL = "https://api.github.com"

// Client implements integrations.ForgeProvider for GitHub (including GHES).
type Client struct {
	httpClient *integrations.Client
	hosts      map[string]bool
}

var _ integrations.ForgeProvider = (*Client)(nil)

// Config configures a GitHub Client.
type Config struct {
	BaseURL        string
	HTTP           integrations.HTTPDoer
	Auth           *integrations.AuthBridge
	Retry          integrations.RetryPolicy
	AdditionalHost []string
	// CLITokenFallback is invoked when Auth has no cached token (e.g. `gh auth token`).
	CLITokenFallback func(ctx context.Context) (string, error)
}

// New creates a GitHub forge client.
func New(cfg Config) *Client {
	base := cfg.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	if cfg.Auth != nil && cfg.CLITokenFallback != nil {
		cfg.Auth.SetFallback(cfg.CLITokenFallback)
	}
	hosts := map[string]bool{"github.com": true, "api.github.com": true}
	for _, h := range cfg.AdditionalHost {
		if nh := strings.ToLower(strings.TrimSpace(h)); nh != "" {
			hosts[nh] = true
		}
	}
	c := integrations.NewClient(integrations.ClientConfig{
		Provider: string(integrations.ForgeGitHub),
		BaseURL:  base,
		HTTP:     cfg.HTTP,
		Auth:     cfg.Auth,
		Retry:    cfg.Retry,
		DefaultHeaders: map[string]string{
			"Accept":               "application/vnd.github+json",
			"X-GitHub-Api-Version": "2022-11-28",
		},
	})
	return &Client{httpClient: c, hosts: hosts}
}

func (c *Client) Kind() integrations.ForgeKind { return integrations.ForgeGitHub }

func (c *Client) SupportsHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return c.hosts[h] || strings.HasSuffix(h, ".github.com")
}

func (c *Client) repoPath(ref integrations.RepoRef, suffix string) string {
	return fmt.Sprintf("/repos/%s/%s%s", url.PathEscape(ref.Owner), url.PathEscape(ref.Repo), suffix)
}

// GetRepo returns normalized repository metadata.
func (c *Client) GetRepo(ctx context.Context, ref integrations.RepoRef) (*integrations.RepoInfo, error) {
	var raw struct {
		Name          string `json:"name"`
		FullName      string `json:"full_name"`
		DefaultBranch string `json:"default_branch"`
		Private       bool   `json:"private"`
		HTMLURL       string `json:"html_url"`
		Description   string `json:"description"`
		Owner         struct {
			Login string `json:"login"`
		} `json:"owner"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, c.repoPath(ref, ""), nil, &raw); err != nil {
		return nil, err
	}
	return &integrations.RepoInfo{
		Provider:      integrations.ForgeGitHub,
		Owner:         raw.Owner.Login,
		Name:          raw.Name,
		FullName:      raw.FullName,
		DefaultBranch: raw.DefaultBranch,
		Private:       raw.Private,
		WebURL:        raw.HTMLURL,
		Description:   raw.Description,
	}, nil
}

type ghPR struct {
	Number    int       `json:"number"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	State     string    `json:"state"`
	Draft     bool      `json:"draft"`
	HTMLURL   string    `json:"html_url"`
	Mergeable *bool     `json:"mergeable"`
	MergedAt  *string   `json:"merged_at"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	User      struct {
		Login string `json:"login"`
	} `json:"user"`
	Head struct {
		Ref string `json:"ref"`
		SHA string `json:"sha"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

func (p ghPR) toNormalized() integrations.PullRequest {
	state := p.State
	if p.MergedAt != nil && *p.MergedAt != "" {
		state = "merged"
	}
	return integrations.PullRequest{
		Provider:   integrations.ForgeGitHub,
		Number:     p.Number,
		Title:      p.Title,
		Body:       p.Body,
		State:      state,
		Draft:      p.Draft,
		HeadBranch: p.Head.Ref,
		BaseBranch: p.Base.Ref,
		Author:     p.User.Login,
		WebURL:     p.HTMLURL,
		HeadSHA:    p.Head.SHA,
		Mergeable:  p.Mergeable,
		CreatedAt:  p.CreatedAt,
		UpdatedAt:  p.UpdatedAt,
	}
}

// ListPullRequests lists GitHub PRs with state, branch, and page filtering.
func (c *Client) ListPullRequests(ctx context.Context, ref integrations.RepoRef, opts integrations.ListPRsOptions) ([]integrations.PullRequest, error) {
	q := url.Values{}
	if opts.State != "" {
		q.Set("state", opts.State)
	}
	if opts.HeadBranch != "" {
		head := opts.HeadBranch
		if !strings.Contains(head, ":") {
			head = ref.Owner + ":" + head
		}
		q.Set("head", head)
	}
	if opts.BaseBranch != "" {
		q.Set("base", opts.BaseBranch)
	}
	if opts.Page > 0 {
		q.Set("page", strconv.Itoa(opts.Page))
	}
	if opts.PerPage > 0 {
		q.Set("per_page", strconv.Itoa(opts.PerPage))
	}
	path := c.repoPath(ref, "/pulls")
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw []ghPR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.PullRequest, len(raw))
	for i, p := range raw {
		out[i] = p.toNormalized()
	}
	return out, nil
}

// FindPullRequestByBranch returns the first open PR for branch, or nil if none exists.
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

// CreatePullRequest opens a GitHub PR (adding stacked-PR metadata to body if StackParent > 0).
func (c *Client) CreatePullRequest(ctx context.Context, ref integrations.RepoRef, input integrations.CreatePRInput) (*integrations.PullRequest, error) {
	body := input.Body
	if input.StackParent > 0 && !strings.Contains(body, fmt.Sprintf("#%d", input.StackParent)) {
		prefix := fmt.Sprintf("Stacked on #%d\n\n", input.StackParent)
		body = prefix + body
	}
	payload := map[string]any{
		"title": input.Title,
		"body":  body,
		"head":  input.HeadBranch,
		"base":  input.BaseBranch,
		"draft": input.Draft,
	}
	var raw ghPR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, c.repoPath(ref, "/pulls"), payload, &raw); err != nil {
		return nil, err
	}
	pr := raw.toNormalized()
	pr.StackParent = input.StackParent
	return &pr, nil
}

// ListCheckRuns fetches check runs for the head commit of prNumber.
func (c *Client) ListCheckRuns(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.CheckRun, error) {
	var pr ghPR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, c.repoPath(ref, fmt.Sprintf("/pulls/%d", prNumber)), nil, &pr); err != nil {
		return nil, err
	}
	sha := pr.Head.SHA
	if sha == "" {
		return nil, nil
	}
	var raw struct {
		CheckRuns []struct {
			Name       string `json:"name"`
			Status     string `json:"status"`
			Conclusion string `json:"conclusion"`
			DetailsURL string `json:"details_url"`
		} `json:"check_runs"`
	}
	path := c.repoPath(ref, fmt.Sprintf("/commits/%s/check-runs", url.PathEscape(sha)))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.CheckRun, len(raw.CheckRuns))
	for i, cr := range raw.CheckRuns {
		out[i] = integrations.CheckRun{
			Name:       cr.Name,
			Status:     cr.Status,
			Conclusion: cr.Conclusion,
			DetailsURL: cr.DetailsURL,
		}
	}
	return out, nil
}

// ListComments returns review comments on a GitHub PR.
func (c *Client) ListComments(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.ReviewComment, error) {
	var raw []struct {
		ID        int64     `json:"id"`
		Body      string    `json:"body"`
		Path      string    `json:"path"`
		Line      int       `json:"line"`
		HTMLURL   string    `json:"html_url"`
		CreatedAt time.Time `json:"created_at"`
		User      struct {
			Login string `json:"login"`
		} `json:"user"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, c.repoPath(ref, fmt.Sprintf("/pulls/%d/comments", prNumber)), nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.ReviewComment, len(raw))
	for i, cm := range raw {
		out[i] = integrations.ReviewComment{
			ID:        strconv.FormatInt(cm.ID, 10),
			Author:    cm.User.Login,
			Body:      cm.Body,
			Path:      cm.Path,
			Line:      cm.Line,
			WebURL:    cm.HTMLURL,
			CreatedAt: cm.CreatedAt,
		}
	}
	return out, nil
}

// ListIssues returns GitHub issues (excluding pull requests).
func (c *Client) ListIssues(ctx context.Context, ref integrations.RepoRef, state string, page int) ([]integrations.Issue, error) {
	q := url.Values{}
	if state != "" {
		q.Set("state", state)
	}
	if page > 0 {
		q.Set("page", strconv.Itoa(page))
	}
	path := c.repoPath(ref, "/issues")
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw []struct {
		ID        int64     `json:"id"`
		Number    int       `json:"number"`
		Title     string    `json:"title"`
		Body      string    `json:"body"`
		State     string    `json:"state"`
		HTMLURL   string    `json:"html_url"`
		UpdatedAt time.Time `json:"updated_at"`
		User      struct {
			Login string `json:"login"`
		} `json:"user"`
		Labels []struct {
			Name string `json:"name"`
		} `json:"labels"`
		PullRequest *struct{} `json:"pull_request,omitempty"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.Issue, 0, len(raw))
	for _, it := range raw {
		if it.PullRequest != nil {
			continue
		}
		labels := make([]string, len(it.Labels))
		for i, l := range it.Labels {
			labels[i] = l.Name
		}
		out = append(out, integrations.Issue{
			ID:        strconv.FormatInt(it.ID, 10),
			Number:    it.Number,
			Title:     it.Title,
			Body:      it.Body,
			State:     it.State,
			Author:    it.User.Login,
			Labels:    labels,
			WebURL:    it.HTMLURL,
			UpdatedAt: it.UpdatedAt,
		})
	}
	return out, nil
}

// GraphQL executes a GitHub GraphQL query and decodes data into out.
func (c *Client) GraphQL(ctx context.Context, query string, variables map[string]any, out any) error {
	payload := map[string]any{
		"query":     query,
		"variables": variables,
	}
	var resp struct {
		Data   any `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	resp.Data = out
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, "/graphql", payload, &resp); err != nil {
		return err
	}
	if len(resp.Errors) > 0 {
		return &integrations.APIError{
			Provider:   string(integrations.ForgeGitHub),
			StatusCode: http.StatusOK,
			Code:       "graphql_error",
			Message:    resp.Errors[0].Message,
		}
	}
	return nil
}
