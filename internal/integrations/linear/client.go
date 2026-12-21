// Package linear implements the Linear GraphQL issue-tracker connector.
package linear

import (
	"context"
	"net/http"

	"github.com/Code000-211/GORCA/internal/integrations"
)

// DefaultBaseURL is the public Linear GraphQL endpoint.
const DefaultBaseURL = "https://api.linear.app/graphql"

// Team represents a Linear team.
type Team struct {
	ID   string `json:"id"`
	Key  string `json:"key"`
	Name string `json:"name"`
}

// WorkflowState represents a Linear issue workflow state.
type WorkflowState struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Type string `json:"type"`
}

// Cycle represents a Linear sprint cycle.
type Cycle struct {
	ID     string `json:"id"`
	Number int    `json:"number"`
	Name   string `json:"name"`
}

// Comment represents a comment on a Linear issue.
type Comment struct {
	ID        string `json:"id"`
	Body      string `json:"body"`
	CreatedAt string `json:"createdAt"`
	User      struct {
		Name string `json:"name"`
	} `json:"user"`
}

// Issue represents a Linear issue.
type Issue struct {
	ID          string        `json:"id"`
	Identifier  string        `json:"identifier"`
	Title       string        `json:"title"`
	Description string        `json:"description"`
	Priority    int           `json:"priority"`
	URL         string        `json:"url"`
	State       WorkflowState `json:"state"`
	Team        Team          `json:"team"`
}

// PageInfo holds Relay-style cursor pagination metadata.
type PageInfo struct {
	HasNextPage bool   `json:"hasNextPage"`
	EndCursor   string `json:"endCursor"`
}

// IssuePage is a paginated list of Linear issues.
type IssuePage struct {
	Issues   []Issue
	PageInfo PageInfo
}

// Client is a Linear GraphQL client.
type Client struct {
	httpClient *integrations.Client
}

// Config configures a Linear Client.
type Config struct {
	BaseURL string
	HTTP    integrations.HTTPDoer
	Auth    *integrations.AuthBridge
	Retry   integrations.RetryPolicy
}

// New creates a Linear GraphQL client.
func New(cfg Config) *Client {
	base := cfg.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	return &Client{
		httpClient: integrations.NewClient(integrations.ClientConfig{
			Provider: "linear",
			BaseURL:  base,
			HTTP:     cfg.HTTP,
			Auth:     cfg.Auth,
			Retry:    cfg.Retry,
		}),
	}
}

// DoGraphQL executes a GraphQL query against Linear and unmarshals data into out.
func (c *Client) DoGraphQL(ctx context.Context, query string, variables map[string]any, out any) error {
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
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, c.httpClient.BaseURL(), payload, &resp); err != nil {
		return err
	}
	if len(resp.Errors) > 0 {
		return &integrations.APIError{
			Provider:   "linear",
			StatusCode: http.StatusOK,
			Code:       "graphql_error",
			Message:    resp.Errors[0].Message,
		}
	}
	return nil
}

// ListIssues fetches a single cursor-paginated page of issues.
func (c *Client) ListIssues(ctx context.Context, teamKey string, first int, after string) (IssuePage, error) {
	if first <= 0 {
		first = 50
	}
	const q = `query($first: Int!, $after: String, $teamKey: String) {
		issues(first: $first, after: $after, filter: { team: { key: { eq: $teamKey } } }) {
			nodes { id identifier title description priority url state { id name type } team { id key name } }
			pageInfo { hasNextPage endCursor }
		}
	}`
	vars := map[string]any{"first": first}
	if after != "" {
		vars["after"] = after
	}
	if teamKey != "" {
		vars["teamKey"] = teamKey
	}
	var data struct {
		Issues struct {
			Nodes    []Issue  `json:"nodes"`
			PageInfo PageInfo `json:"pageInfo"`
		} `json:"issues"`
	}
	if err := c.DoGraphQL(ctx, q, vars, &data); err != nil {
		return IssuePage{}, err
	}
	return IssuePage{
		Issues:   data.Issues.Nodes,
		PageInfo: data.Issues.PageInfo,
	}, nil
}

// ListAllIssues walks cursor pagination until HasNextPage is false or maxPages is reached.
func (c *Client) ListAllIssues(ctx context.Context, teamKey string, pageSize, maxPages int) ([]Issue, error) {
	if maxPages <= 0 {
		maxPages = 10
	}
	var all []Issue
	cursor := ""
	for range maxPages {
		page, err := c.ListIssues(ctx, teamKey, pageSize, cursor)
		if err != nil {
			return all, err
		}
		all = append(all, page.Issues...)
		if !page.PageInfo.HasNextPage || page.PageInfo.EndCursor == "" {
			break
		}
		cursor = page.PageInfo.EndCursor
	}
	return all, nil
}

// ListTeams fetches Linear teams.
func (c *Client) ListTeams(ctx context.Context) ([]Team, error) {
	const q = `query { teams { nodes { id key name } } }`
	var data struct {
		Teams struct {
			Nodes []Team `json:"nodes"`
		} `json:"teams"`
	}
	if err := c.DoGraphQL(ctx, q, nil, &data); err != nil {
		return nil, err
	}
	return data.Teams.Nodes, nil
}

// ListStates fetches workflow states for a team.
func (c *Client) ListStates(ctx context.Context, teamID string) ([]WorkflowState, error) {
	const q = `query($teamId: String!) { team(id: $teamId) { states { nodes { id name type } } } }`
	var data struct {
		Team struct {
			States struct {
				Nodes []WorkflowState `json:"nodes"`
			} `json:"states"`
		} `json:"team"`
	}
	if err := c.DoGraphQL(ctx, q, map[string]any{"teamId": teamID}, &data); err != nil {
		return nil, err
	}
	return data.Team.States.Nodes, nil
}

// ListCycles fetches cycles for a team.
func (c *Client) ListCycles(ctx context.Context, teamID string) ([]Cycle, error) {
	const q = `query($teamId: String!) { team(id: $teamId) { cycles { nodes { id number name } } } }`
	var data struct {
		Team struct {
			Cycles struct {
				Nodes []Cycle `json:"nodes"`
			} `json:"cycles"`
		} `json:"team"`
	}
	if err := c.DoGraphQL(ctx, q, map[string]any{"teamId": teamID}, &data); err != nil {
		return nil, err
	}
	return data.Team.Cycles.Nodes, nil
}

// ListComments fetches comments for an issue.
func (c *Client) ListComments(ctx context.Context, issueID string) ([]Comment, error) {
	const q = `query($id: String!) { issue(id: $id) { comments { nodes { id body createdAt user { name } } } } }`
	var data struct {
		Issue struct {
			Comments struct {
				Nodes []Comment `json:"nodes"`
			} `json:"comments"`
		} `json:"issue"`
	}
	if err := c.DoGraphQL(ctx, q, map[string]any{"id": issueID}, &data); err != nil {
		return nil, err
	}
	return data.Issue.Comments.Nodes, nil
}
