// Package azuredevops implements the Azure DevOps REST v7 forge adapter.
package azuredevops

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

// DefaultBaseURL is the public Azure DevOps base URL.
const DefaultBaseURL = "https://dev.azure.com"

// Client implements integrations.ForgeProvider for Azure DevOps.
type Client struct {
	httpClient *integrations.Client
	hosts      map[string]bool
}

var _ integrations.ForgeProvider = (*Client)(nil)

// Config configures an Azure DevOps Client.
type Config struct {
	BaseURL         string
	HTTP            integrations.HTTPDoer
	Auth            *integrations.AuthBridge
	Retry           integrations.RetryPolicy
	AdditionalHosts []string
}

// New creates an Azure DevOps forge client.
func New(cfg Config) *Client {
	base := cfg.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	hosts := map[string]bool{"dev.azure.com": true}
	for _, h := range cfg.AdditionalHosts {
		if nh := strings.ToLower(strings.TrimSpace(h)); nh != "" {
			hosts[nh] = true
		}
	}
	c := integrations.NewClient(integrations.ClientConfig{
		Provider: string(integrations.ForgeAzureDevOps),
		BaseURL:  base,
		HTTP:     cfg.HTTP,
		Auth:     cfg.Auth,
		Retry:    cfg.Retry,
	})
	return &Client{httpClient: c, hosts: hosts}
}

func (c *Client) Kind() integrations.ForgeKind { return integrations.ForgeAzureDevOps }

func (c *Client) SupportsHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return c.hosts[h] || strings.HasSuffix(h, ".visualstudio.com")
}

func repoPath(ref integrations.RepoRef, suffix string) string {
	project := ref.Project
	if project == "" {
		project = ref.Repo
	}
	return fmt.Sprintf("/%s/%s/_apis/git/repositories/%s%s",
		url.PathEscape(ref.Owner), url.PathEscape(project), url.PathEscape(ref.Repo), suffix)
}

func (c *Client) GetRepo(ctx context.Context, ref integrations.RepoRef) (*integrations.RepoInfo, error) {
	var raw struct {
		Name          string `json:"name"`
		DefaultBranch string `json:"defaultBranch"`
		WebURL        string `json:"webUrl"`
		Project       struct {
			Name        string `json:"name"`
			Description string `json:"description"`
			Visibility  string `json:"visibility"`
		} `json:"project"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, repoPath(ref, "?api-version=7.1"), nil, &raw); err != nil {
		return nil, err
	}
	return &integrations.RepoInfo{
		Provider:      integrations.ForgeAzureDevOps,
		Owner:         ref.Owner,
		Name:          raw.Name,
		FullName:      ref.Owner + "/" + raw.Project.Name + "/" + raw.Name,
		DefaultBranch: strings.TrimPrefix(raw.DefaultBranch, "refs/heads/"),
		Private:       raw.Project.Visibility != "public",
		WebURL:        raw.WebURL,
		Description:   raw.Project.Description,
	}, nil
}

type adoPR struct {
	PullRequestID int       `json:"pullRequestId"`
	Title         string    `json:"title"`
	Description   string    `json:"description"`
	Status        string    `json:"status"`
	IsDraft       bool      `json:"isDraft"`
	SourceRefName string    `json:"sourceRefName"`
	TargetRefName string    `json:"targetRefName"`
	URL           string    `json:"url"`
	CreationDate  time.Time `json:"creationDate"`
	CreatedBy     struct {
		DisplayName string `json:"displayName"`
	} `json:"createdBy"`
	LastMergeSourceCommit struct {
		CommitID string `json:"commitId"`
	} `json:"lastMergeSourceCommit"`
}

func (p adoPR) toNormalized() integrations.PullRequest {
	state := p.Status
	switch state {
	case "active":
		state = "open"
	case "completed":
		state = "merged"
	case "abandoned":
		state = "closed"
	}
	return integrations.PullRequest{
		Provider:   integrations.ForgeAzureDevOps,
		Number:     p.PullRequestID,
		Title:      p.Title,
		Body:       p.Description,
		State:      state,
		Draft:      p.IsDraft,
		HeadBranch: strings.TrimPrefix(p.SourceRefName, "refs/heads/"),
		BaseBranch: strings.TrimPrefix(p.TargetRefName, "refs/heads/"),
		Author:     p.CreatedBy.DisplayName,
		WebURL:     p.URL,
		HeadSHA:    p.LastMergeSourceCommit.CommitID,
		CreatedAt:  p.CreationDate,
	}
}

func (c *Client) ListPullRequests(ctx context.Context, ref integrations.RepoRef, opts integrations.ListPRsOptions) ([]integrations.PullRequest, error) {
	q := url.Values{}
	q.Set("api-version", "7.1")
	switch opts.State {
	case "open":
		q.Set("searchCriteria.status", "active")
	case "closed":
		q.Set("searchCriteria.status", "abandoned")
	case "all":
		q.Set("searchCriteria.status", "all")
	}
	if opts.HeadBranch != "" {
		q.Set("searchCriteria.sourceRefName", "refs/heads/"+strings.TrimPrefix(opts.HeadBranch, "refs/heads/"))
	}
	if opts.BaseBranch != "" {
		q.Set("searchCriteria.targetRefName", "refs/heads/"+strings.TrimPrefix(opts.BaseBranch, "refs/heads/"))
	}
	var raw struct {
		Value []adoPR `json:"value"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, repoPath(ref, "/pullrequests?"+q.Encode()), nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.PullRequest, len(raw.Value))
	for i, p := range raw.Value {
		out[i] = p.toNormalized()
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
		"title":         input.Title,
		"description":   input.Body,
		"sourceRefName": "refs/heads/" + strings.TrimPrefix(input.HeadBranch, "refs/heads/"),
		"targetRefName": "refs/heads/" + strings.TrimPrefix(input.BaseBranch, "refs/heads/"),
		"isDraft":       input.Draft,
	}
	var raw adoPR
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, repoPath(ref, "/pullrequests?api-version=7.1"), payload, &raw); err != nil {
		return nil, err
	}
	pr := raw.toNormalized()
	pr.StackParent = input.StackParent
	return &pr, nil
}

func (c *Client) ListCheckRuns(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.CheckRun, error) {
	var raw struct {
		Value []struct {
			State   string `json:"state"`
			Context struct {
				Name string `json:"name"`
			} `json:"context"`
			TargetURL string `json:"targetUrl"`
		} `json:"value"`
	}
	path := repoPath(ref, fmt.Sprintf("/pullrequests/%d/statuses?api-version=7.1", prNumber))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]integrations.CheckRun, len(raw.Value))
	for i, s := range raw.Value {
		status, conclusion := "completed", s.State
		switch s.State {
		case "succeeded":
			conclusion = "success"
		case "failed", "error":
			conclusion = "failure"
		case "pending":
			status, conclusion = "in_progress", ""
		}
		out[i] = integrations.CheckRun{
			Name:       s.Context.Name,
			Status:     status,
			Conclusion: conclusion,
			DetailsURL: s.TargetURL,
		}
	}
	return out, nil
}

func (c *Client) ListComments(ctx context.Context, ref integrations.RepoRef, prNumber int) ([]integrations.ReviewComment, error) {
	var raw struct {
		Value []struct {
			Comments []struct {
				ID            int       `json:"id"`
				Content       string    `json:"content"`
				PublishedDate time.Time `json:"publishedDate"`
				Author        struct {
					DisplayName string `json:"displayName"`
				} `json:"author"`
			} `json:"comments"`
		} `json:"value"`
	}
	path := repoPath(ref, fmt.Sprintf("/pullrequests/%d/threads?api-version=7.1", prNumber))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	var out []integrations.ReviewComment
	for _, t := range raw.Value {
		for _, cm := range t.Comments {
			out = append(out, integrations.ReviewComment{
				ID:        strconv.Itoa(cm.ID),
				Author:    cm.Author.DisplayName,
				Body:      cm.Content,
				CreatedAt: cm.PublishedDate,
			})
		}
	}
	return out, nil
}

func (c *Client) ListIssues(ctx context.Context, ref integrations.RepoRef, state string, page int) ([]integrations.Issue, error) {
	project := ref.Project
	if project == "" {
		project = ref.Repo
	}
	wiql := fmt.Sprintf("SELECT [System.Id] FROM WorkItems WHERE [System.TeamProject] = '%s'", strings.ReplaceAll(project, "'", "''"))
	if state == "open" {
		wiql += " AND [System.State] <> 'Closed'"
	}
	var wiqlResp struct {
		WorkItems []struct {
			ID int `json:"id"`
		} `json:"workItems"`
	}
	wiqlPath := fmt.Sprintf("/%s/%s/_apis/wit/wiql?api-version=7.1", url.PathEscape(ref.Owner), url.PathEscape(project))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, wiqlPath, map[string]string{"query": wiql}, &wiqlResp); err != nil {
		return nil, err
	}
	if len(wiqlResp.WorkItems) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(wiqlResp.WorkItems))
	for _, wi := range wiqlResp.WorkItems {
		ids = append(ids, strconv.Itoa(wi.ID))
	}
	var itemsResp struct {
		Value []struct {
			ID     int            `json:"id"`
			URL    string         `json:"url"`
			Fields map[string]any `json:"fields"`
		} `json:"value"`
	}
	batchPath := fmt.Sprintf("/%s/%s/_apis/wit/workitems?ids=%s&api-version=7.1",
		url.PathEscape(ref.Owner), url.PathEscape(project), strings.Join(ids, ","))
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, batchPath, nil, &itemsResp); err != nil {
		return nil, err
	}
	out := make([]integrations.Issue, len(itemsResp.Value))
	for i, it := range itemsResp.Value {
		title, _ := it.Fields["System.Title"].(string)
		st, _ := it.Fields["System.State"].(string)
		desc, _ := it.Fields["System.Description"].(string)
		out[i] = integrations.Issue{
			ID:     strconv.Itoa(it.ID),
			Number: it.ID,
			Title:  title,
			Body:   desc,
			State:  st,
			WebURL: it.URL,
		}
	}
	return out, nil
}
