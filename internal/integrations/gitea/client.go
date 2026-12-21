// Package gitea implements the Gitea / Forgejo REST v1 forge adapter.
package gitea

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

// DefaultBaseURL is the public Gitea REST v1 API base URL.
const DefaultBaseURL = "https://gitea.com/api/v1"

// Client implements integrations.ForgeProvider for Gitea and Forgejo instances.
type Client struct {
	httpClient *integrations.Client
	hosts      map[string]bool
}

var _ integrations.ForgeProvider = (*Client)(nil)

// Config configures a Gitea Client.
type Config struct {
	BaseURL         string
	HTTP            integrations.HTTPDoer
	Auth            *integrations.AuthBridge
	Retry           integrations.RetryPolicy
	AdditionalHosts []string
}

// New creates a Gitea/Forgejo forge client.
func New(cfg Config) *Client {
	base := cfg.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	hosts := map[string]bool{"gitea.com": true, "codeberg.org": true}
	for _, h := range cfg.AdditionalHosts {
		if nh := strings.ToLower(strings.TrimSpace(h)); nh != "" {
			hosts[nh] = true
		}
	}
	c := integrations.NewClient(integrations.ClientConfig{
		Provider:   string(integrations.ForgeGitea),
		BaseURL:    base,
		HTTP:       cfg.HTTP,
		Auth:       cfg.Auth,
		AuthScheme: "token",
		Retry:      cfg.Retry,
	})
	return &Client{httpClient: c, hosts: hosts}
}

func (c *Client) Kind() integrations.ForgeKind { return integrations.ForgeGitea }

func (c *Client) SupportsHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return c.hosts[h] || strings.Contains(h, "gitea") || strings.Contains(h, "forgejo")
}

func repoPath(ref integrations.RepoRef, suffix string) string {
	return fmt.Sprintf("/repos/%s/%s%s", url.PathEscape(ref.Owner), url.PathEscape(ref.Repo), suffix)
}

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
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, repoPath(ref, ""), nil, &raw); err != nil {
		return nil, err
	}
	return &integrations.RepoInfo{
		Provider:      integrations.ForgeGitea,
		Owner:         raw.Owner.Login,
		Name:          raw.Name,
		FullName:      raw.FullName,
		DefaultBranch: raw.DefaultBranch,
		Private:       raw.Private,
		WebURL:        raw.HTMLURL,
		Description:   raw.Description,
	}, nil
}

type gtPR struct {
	Number    int       `json:"number"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	State     string    `json:"state"`
	Merged    bool      `json:"merged"`
	HTMLURL   string    `json:"html_url"`
	Mergeable *bool     `json:"mergeable"`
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

func (p gtPR) toNormalized() integrations.PullRequest {
	state := p.State
	if p.Merged {
		state = "merged"
	}
	return integrations.PullRequest{
		Provider:   integrations.ForgeGitea,
		Number:     p.Number,
		Title:      p.Title,
		Body:       p.Body,
		State:      state,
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

func (c *Client) ListPullRequests(ctx context.Context, ref integrations.RepoRef, opts integrations.ListPRsOptions) ([]integrations.PullRequest, error) {
	q := url.Values{}
	if opts.State != "" {
		q.Set("state", opts.State)
	}
	if opts.Page > 0 {
		q.Set("page", strconv.Itoa(opts.Page))
	}
	if opts.PerPage > 0 {
		q.Set("limit", strconv.Itoa(opts.PerPage))
	}
	path := repoPath(ref, "/pulls")
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw []gtPR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.PullRequest, 0, len(raw))
	for _, p := range raw {
		np := p.toNormalized()
		if opts.HeadBranch != "" && np.HeadBranch != opts.HeadBranch {
			continue
		}
		if opts.BaseBranch != "" && np.BaseBranch != opts.BaseBranch {
			continue
		}
		out = append(out, np)
	}
	return out, nil
}

func (c *Client) FindPullRequestByBranch(ctx context.Context, ref integrations.RepoRef, branch string) (*integrations.PullRequest, error) {
	prs, err := c.ListPullRequests(ctx, ref, integrations.ListPRsOptions{
		State:      "open",
		HeadBranch: branch,
	})
	if err != nil {
		return nil, err
	}
	if len(prs) == 0 {
		return nil, nil
	}
	return &prs[0], nil
}

func (c *Client) CreatePullRequest(ctx context.Context, ref integrations.RepoRef, input integrations.CreatePRInput) (*integrations.PullRequest, error) {
	payload := map[string]any{
		"title": input.Title,
		"body":  input.Body,
		"head":  input.HeadBranch,
		"base":  input.BaseBranch,
	}
	var raw gtPR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, repoPath(ref, "/pulls"), payload, &raw); err != nil {
		return nil, err
	}
	pr := raw.toNormalized()
	pr.StackParent = input.StackParent
	return &pr, nil
}

func (c *Client) ListCheckRuns(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.CheckRun, error) {
	var pr gtPR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, repoPath(ref, fmt.Sprintf("/pulls/%d", prNumber)), nil, &pr); err != nil {
		return nil, err
	}
	if pr.Head.SHA == "" {
		return nil, nil
	}
	var raw struct {
		Statuses []struct {
			Context   string `json:"context"`
			Status    string `json:"status"`
			TargetURL string `json:"target_url"`
		} `json:"statuses"`
	}
	path := repoPath(ref, fmt.Sprintf("/commits/%s/status", url.PathEscape(pr.Head.SHA)))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.CheckRun, len(raw.Statuses))
	for i, s := range raw.Statuses {
		status, conclusion := "completed", s.Status
		if s.Status == "pending" {
			status, conclusion = "in_progress", ""
		}
		out[i] = integrations.CheckRun{
			Name:       s.Context,
			Status:     status,
			Conclusion: conclusion,
			DetailsURL: s.TargetURL,
		}
	}
	return out, nil
}

func (c *Client) ListComments(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.ReviewComment, error) {
	var raw []struct {
		ID        int64     `json:"id"`
		Body      string    `json:"body"`
		HTMLURL   string    `json:"html_url"`
		CreatedAt time.Time `json:"created_at"`
		User      struct {
			Login string `json:"login"`
		} `json:"user"`
	}
	path := repoPath(ref, fmt.Sprintf("/issues/%d/comments", prNumber))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.ReviewComment, len(raw))
	for i, cm := range raw {
		out[i] = integrations.ReviewComment{
			ID:        strconv.FormatInt(cm.ID, 10),
			Author:    cm.User.Login,
			Body:      cm.Body,
			WebURL:    cm.HTMLURL,
			CreatedAt: cm.CreatedAt,
		}
	}
	return out, nil
}

func (c *Client) ListIssues(ctx context.Context, ref integrations.RepoRef, state string, page int) ([]integrations.Issue, error) {
	q := url.Values{}
	q.Set("type", "issues")
	if state != "" {
		q.Set("state", state)
	}
	if page > 0 {
		q.Set("page", strconv.Itoa(page))
	}
	path := repoPath(ref, "/issues") + "?" + q.Encode()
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
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.Issue, len(raw))
	for i, it := range raw {
		labels := make([]string, len(it.Labels))
		for j, l := range it.Labels {
			labels[j] = l.Name
		}
		out[i] = integrations.Issue{
			ID:        strconv.FormatInt(it.ID, 10),
			Number:    it.Number,
			Title:     it.Title,
			Body:      it.Body,
			State:     it.State,
			Author:    it.User.Login,
			Labels:    labels,
			WebURL:    it.HTMLURL,
			UpdatedAt: it.UpdatedAt,
		}
	}
	return out, nil
}
