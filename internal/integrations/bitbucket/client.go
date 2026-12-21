// Package bitbucket implements the Bitbucket Cloud REST v2 forge adapter.
package bitbucket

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

// DefaultBaseURL is the Bitbucket Cloud REST v2 API base URL.
const DefaultBaseURL = "https://api.bitbucket.org/2.0"

// Client implements integrations.ForgeProvider for Bitbucket.
type Client struct {
	httpClient *integrations.Client
	hosts      map[string]bool
}

var _ integrations.ForgeProvider = (*Client)(nil)

// Config configures a Bitbucket Client.
type Config struct {
	BaseURL         string
	HTTP            integrations.HTTPDoer
	Auth            *integrations.AuthBridge
	Retry           integrations.RetryPolicy
	AdditionalHosts []string
}

// New creates a Bitbucket forge client.
func New(cfg Config) *Client {
	base := cfg.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	hosts := map[string]bool{"bitbucket.org": true, "api.bitbucket.org": true}
	for _, h := range cfg.AdditionalHosts {
		if nh := strings.ToLower(strings.TrimSpace(h)); nh != "" {
			hosts[nh] = true
		}
	}
	c := integrations.NewClient(integrations.ClientConfig{
		Provider: string(integrations.ForgeBitbucket),
		BaseURL:  base,
		HTTP:     cfg.HTTP,
		Auth:     cfg.Auth,
		Retry:    cfg.Retry,
	})
	return &Client{httpClient: c, hosts: hosts}
}

func (c *Client) Kind() integrations.ForgeKind { return integrations.ForgeBitbucket }

func (c *Client) SupportsHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return c.hosts[h] || strings.Contains(h, "bitbucket")
}

func repoPath(ref integrations.RepoRef, suffix string) string {
	return fmt.Sprintf("/repositories/%s/%s%s", url.PathEscape(ref.Owner), url.PathEscape(ref.Repo), suffix)
}

func (c *Client) GetRepo(ctx context.Context, ref integrations.RepoRef) (*integrations.RepoInfo, error) {
	var raw struct {
		Name        string `json:"name"`
		FullName    string `json:"full_name"`
		IsPrivate   bool   `json:"is_private"`
		Description string `json:"description"`
		MainBranch  struct {
			Name string `json:"name"`
		} `json:"mainbranch"`
		Links struct {
			HTML struct {
				Href string `json:"href"`
			} `json:"html"`
		} `json:"links"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, repoPath(ref, ""), nil, &raw); err != nil {
		return nil, err
	}
	return &integrations.RepoInfo{
		Provider:      integrations.ForgeBitbucket,
		Owner:         ref.Owner,
		Name:          raw.Name,
		FullName:      raw.FullName,
		DefaultBranch: raw.MainBranch.Name,
		Private:       raw.IsPrivate,
		WebURL:        raw.Links.HTML.Href,
		Description:   raw.Description,
	}, nil
}

type bbPR struct {
	ID          int       `json:"id"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	State       string    `json:"state"`
	CreatedOn   time.Time `json:"created_on"`
	UpdatedOn   time.Time `json:"updated_on"`
	Author      struct {
		DisplayName string `json:"display_name"`
	} `json:"author"`
	Source struct {
		Branch struct {
			Name string `json:"name"`
		} `json:"branch"`
		Commit struct {
			Hash string `json:"hash"`
		} `json:"commit"`
	} `json:"source"`
	Destination struct {
		Branch struct {
			Name string `json:"name"`
		} `json:"branch"`
	} `json:"destination"`
	Links struct {
		HTML struct {
			Href string `json:"href"`
		} `json:"html"`
	} `json:"links"`
}

func (p bbPR) toNormalized() integrations.PullRequest {
	return integrations.PullRequest{
		Provider:   integrations.ForgeBitbucket,
		Number:     p.ID,
		Title:      p.Title,
		Body:       p.Description,
		State:      strings.ToLower(p.State),
		HeadBranch: p.Source.Branch.Name,
		BaseBranch: p.Destination.Branch.Name,
		Author:     p.Author.DisplayName,
		WebURL:     p.Links.HTML.Href,
		HeadSHA:    p.Source.Commit.Hash,
		CreatedAt:  p.CreatedOn,
		UpdatedAt:  p.UpdatedOn,
	}
}

func (c *Client) ListPullRequests(ctx context.Context, ref integrations.RepoRef, opts integrations.ListPRsOptions) ([]integrations.PullRequest, error) {
	q := url.Values{}
	if opts.State != "" && opts.State != "all" {
		q.Set("state", strings.ToUpper(opts.State))
	}
	if opts.Page > 0 {
		q.Set("page", strconv.Itoa(opts.Page))
	}
	if opts.PerPage > 0 {
		q.Set("pagelen", strconv.Itoa(opts.PerPage))
	}
	path := repoPath(ref, "/pullrequests")
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw struct {
		Values []bbPR `json:"values"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.PullRequest, 0, len(raw.Values))
	for _, p := range raw.Values {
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
		"title":       input.Title,
		"description": input.Body,
		"source":      map[string]any{"branch": map[string]string{"name": input.HeadBranch}},
		"destination": map[string]any{"branch": map[string]string{"name": input.BaseBranch}},
	}
	var raw bbPR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, repoPath(ref, "/pullrequests"), payload, &raw); err != nil {
		return nil, err
	}
	pr := raw.toNormalized()
	pr.StackParent = input.StackParent
	return &pr, nil
}

func (c *Client) ListCheckRuns(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.CheckRun, error) {
	var raw struct {
		Values []struct {
			Name  string `json:"name"`
			State string `json:"state"`
			URL   string `json:"url"`
		} `json:"values"`
	}
	path := repoPath(ref, fmt.Sprintf("/pullrequests/%d/statuses", prNumber))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.CheckRun, len(raw.Values))
	for i, s := range raw.Values {
		status, conclusion := "completed", strings.ToLower(s.State)
		switch s.State {
		case "SUCCESSFUL":
			conclusion = "success"
		case "FAILED":
			conclusion = "failure"
		case "STOPPED":
			conclusion = "cancelled"
		case "INPROGRESS":
			status, conclusion = "in_progress", ""
		}
		out[i] = integrations.CheckRun{
			Name:       s.Name,
			Status:     status,
			Conclusion: conclusion,
			DetailsURL: s.URL,
		}
	}
	return out, nil
}

func (c *Client) ListComments(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.ReviewComment, error) {
	var raw struct {
		Values []struct {
			ID      int64 `json:"id"`
			Content struct {
				Raw string `json:"raw"`
			} `json:"content"`
			User struct {
				DisplayName string `json:"display_name"`
			} `json:"user"`
			CreatedOn time.Time `json:"created_on"`
		} `json:"values"`
	}
	path := repoPath(ref, fmt.Sprintf("/pullrequests/%d/comments", prNumber))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.ReviewComment, len(raw.Values))
	for i, cm := range raw.Values {
		out[i] = integrations.ReviewComment{
			ID:        strconv.FormatInt(cm.ID, 10),
			Author:    cm.User.DisplayName,
			Body:      cm.Content.Raw,
			CreatedAt: cm.CreatedOn,
		}
	}
	return out, nil
}

func (c *Client) ListIssues(ctx context.Context, ref integrations.RepoRef, state string, page int) ([]integrations.Issue, error) {
	q := url.Values{}
	if page > 0 {
		q.Set("page", strconv.Itoa(page))
	}
	path := repoPath(ref, "/issues")
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw struct {
		Values []struct {
			ID      int    `json:"id"`
			Title   string `json:"title"`
			State   string `json:"state"`
			Content struct {
				Raw string `json:"raw"`
			} `json:"content"`
			Reporter struct {
				DisplayName string `json:"display_name"`
			} `json:"reporter"`
			UpdatedOn time.Time `json:"updated_on"`
		} `json:"values"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.Issue, 0, len(raw.Values))
	for _, it := range raw.Values {
		if state != "" && state != "all" && !strings.EqualFold(it.State, state) {
			continue
		}
		out = append(out, integrations.Issue{
			ID:        strconv.Itoa(it.ID),
			Number:    it.ID,
			Title:     it.Title,
			Body:      it.Content.Raw,
			State:     it.State,
			Author:    it.Reporter.DisplayName,
			UpdatedAt: it.UpdatedOn,
		})
	}
	return out, nil
}
