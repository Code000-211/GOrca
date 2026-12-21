// Package jira implements the Jira REST v2/v3 issue-tracker connector,
// including saved/quick filter persistence via contracts.Store (T-02) and
// bounded attachment/image fetching for orca-jira-image: URLs.
package jira

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/integrations"
)

// DefaultMaxImageBytes caps fetched Jira attachment images at 8 MiB.
const DefaultMaxImageBytes int64 = 8 << 20

const filtersStoreKey = "integrations.jira.saved_filters"

// Issue represents a normalized Jira issue.
type Issue struct {
	ID          string       `json:"id"`
	Key         string       `json:"key"`
	Summary     string       `json:"summary"`
	Status      string       `json:"status"`
	IssueType   string       `json:"issueType"`
	Assignee    string       `json:"assignee"`
	Attachments []Attachment `json:"attachments,omitempty"`
}

// Attachment holds Jira attachment metadata (backing orca-jira-image:).
type Attachment struct {
	ID       string `json:"id"`
	Filename string `json:"filename"`
	MimeType string `json:"mimeType"`
	Size     int64  `json:"size"`
	Content  string `json:"content"`
}

// Transition represents an available Jira workflow transition.
type Transition struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// SearchResult holds a paginated JQL search result.
type SearchResult struct {
	StartAt    int
	MaxResults int
	Total      int
	Issues     []Issue
}

// SavedFilter persists a user's saved/quick JQL filter.
type SavedFilter struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	JQL  string `json:"jql"`
}

// Client is a Jira REST v2/v3 client.
type Client struct {
	httpClient *integrations.Client
	apiVersion string
	store      contracts.Store
	maxImg     int64

	mu      sync.RWMutex
	filters []SavedFilter
}

// Config configures a Jira Client.
type Config struct {
	BaseURL       string
	APIVersion    string // "2" or "3" (defaults to "3")
	HTTP          integrations.HTTPDoer
	Auth          *integrations.AuthBridge
	Retry         integrations.RetryPolicy
	Store         contracts.Store // Optional T-02 store for saved filter persistence.
	MaxImageBytes int64
}

// New creates a Jira REST client.
func New(cfg Config) *Client {
	ver := cfg.APIVersion
	if ver == "" {
		ver = "3"
	}
	maxImg := cfg.MaxImageBytes
	if maxImg <= 0 {
		maxImg = DefaultMaxImageBytes
	}
	return &Client{
		httpClient: integrations.NewClient(integrations.ClientConfig{
			Provider:         "jira",
			BaseURL:          cfg.BaseURL,
			HTTP:             cfg.HTTP,
			Auth:             cfg.Auth,
			Retry:            cfg.Retry,
			MaxResponseBytes: maxImg,
		}),
		apiVersion: ver,
		store:      cfg.Store,
		maxImg:     maxImg,
	}
}

func (c *Client) apiPath(suffix string) string {
	return "/rest/api/" + c.apiVersion + suffix
}

type rawJiraIssue struct {
	ID     string `json:"id"`
	Key    string `json:"key"`
	Fields struct {
		Summary string `json:"summary"`
		Status  struct {
			Name string `json:"name"`
		} `json:"status"`
		IssueType struct {
			Name string `json:"name"`
		} `json:"issuetype"`
		Assignee struct {
			DisplayName string `json:"displayName"`
		} `json:"assignee"`
		Attachment []Attachment `json:"attachment"`
	} `json:"fields"`
}

func (r rawJiraIssue) toNormalized() Issue {
	return Issue{
		ID:          r.ID,
		Key:         r.Key,
		Summary:     r.Fields.Summary,
		Status:      r.Fields.Status.Name,
		IssueType:   r.Fields.IssueType.Name,
		Assignee:    r.Fields.Assignee.DisplayName,
		Attachments: r.Fields.Attachment,
	}
}

// GetIssue fetches a single Jira issue by key or ID.
func (c *Client) GetIssue(ctx context.Context, key string) (*Issue, error) {
	var raw rawJiraIssue
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, c.apiPath("/issue/"+url.PathEscape(key)), nil, &raw); err != nil {
		return nil, err
	}
	it := raw.toNormalized()
	return &it, nil
}

// SearchJQL executes a paginated JQL query.
func (c *Client) SearchJQL(ctx context.Context, jql string, startAt, maxResults int) (SearchResult, error) {
	if maxResults <= 0 {
		maxResults = 50
	}
	q := url.Values{}
	q.Set("jql", jql)
	q.Set("startAt", fmt.Sprintf("%d", startAt))
	q.Set("maxResults", fmt.Sprintf("%d", maxResults))
	var raw struct {
		StartAt    int            `json:"startAt"`
		MaxResults int            `json:"maxResults"`
		Total      int            `json:"total"`
		Issues     []rawJiraIssue `json:"issues"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, c.apiPath("/search?"+q.Encode()), nil, &raw); err != nil {
		return SearchResult{}, err
	}
	issues := make([]Issue, len(raw.Issues))
	for i, ri := range raw.Issues {
		issues[i] = ri.toNormalized()
	}
	return SearchResult{
		StartAt:    raw.StartAt,
		MaxResults: raw.MaxResults,
		Total:      raw.Total,
		Issues:     issues,
	}, nil
}

// ListTransitions fetches available workflow transitions for an issue.
func (c *Client) ListTransitions(ctx context.Context, key string) ([]Transition, error) {
	var raw struct {
		Transitions []Transition `json:"transitions"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, c.apiPath("/issue/"+url.PathEscape(key)+"/transitions"), nil, &raw); err != nil {
		return nil, err
	}
	return raw.Transitions, nil
}

// TransitionIssue applies a workflow transition to an issue.
func (c *Client) TransitionIssue(ctx context.Context, key, transitionID string) error {
	payload := map[string]any{
		"transition": map[string]string{"id": transitionID},
	}
	_, err := c.httpClient.DoJSON(ctx, http.MethodPost, c.apiPath("/issue/"+url.PathEscape(key)+"/transitions"), payload, nil)
	return err
}

// FetchAttachmentImage downloads a Jira attachment image with content-type guard
// and response-size cap, supporting the orca-jira-image: custom protocol handler.
func (c *Client) FetchAttachmentImage(ctx context.Context, contentURL string) ([]byte, string, error) {
	data, hdr, err := c.httpClient.DoRaw(ctx, http.MethodGet, contentURL, nil, "")
	if err != nil {
		return nil, "", err
	}
	ct := strings.ToLower(strings.TrimSpace(hdr.Get("Content-Type")))
	if ct != "" && !strings.HasPrefix(ct, "image/") {
		return nil, ct, fmt.Errorf("%w: expected image/*, got %q", integrations.ErrInvalidContentType, ct)
	}
	return data, ct, nil
}

// SaveFilter stores or updates a saved/quick filter and persists it via T-02 Store if configured.
func (c *Client) SaveFilter(ctx context.Context, filter SavedFilter) error {
	if filter.ID == "" || filter.Name == "" {
		return fmt.Errorf("%w: filter id and name are required", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	updated := false
	for i := range c.filters {
		if c.filters[i].ID == filter.ID {
			c.filters[i] = filter
			updated = true
			break
		}
	}
	if !updated {
		c.filters = append(c.filters, filter)
	}
	snapshot := make([]SavedFilter, len(c.filters))
	copy(snapshot, c.filters)
	c.mu.Unlock()

	if c.store == nil {
		return nil
	}
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	_, err = c.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     filtersStoreKey,
		Payload: payload,
	})
	return err
}

// ListFilters returns a snapshot of saved/quick filters.
func (c *Client) ListFilters() []SavedFilter {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]SavedFilter, len(c.filters))
	copy(out, c.filters)
	return out
}

// DeleteFilter removes a saved filter by ID and persists the update via T-02 Store if configured.
func (c *Client) DeleteFilter(ctx context.Context, id string) error {
	c.mu.Lock()
	next := c.filters[:0]
	for _, f := range c.filters {
		if f.ID != id {
			next = append(next, f)
		}
	}
	c.filters = next
	snapshot := make([]SavedFilter, len(c.filters))
	copy(snapshot, c.filters)
	c.mu.Unlock()

	if c.store == nil {
		return nil
	}
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	_, err = c.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     filtersStoreKey,
		Payload: payload,
	})
	return err
}
