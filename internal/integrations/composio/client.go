// Package composio implements the Composio tool-connector API client
// (connected accounts, action catalog, and tool execution proxy).
package composio

import (
	"context"
	"net/http"
	"net/url"

	"github.com/Code000-211/GORCA/internal/integrations"
)

// DefaultBaseURL is the public Composio API base URL.
const DefaultBaseURL = "https://backend.composio.dev/api/v2"

// ConnectedAccount represents a user's linked external connector account.
type ConnectedAccount struct {
	ID        string `json:"id"`
	AppName   string `json:"appName"`
	Status    string `json:"status"`
	EntityID  string `json:"entityId"`
	CreatedAt string `json:"createdAt"`
}

// Action represents an executable tool action in the Composio catalog.
type Action struct {
	Name        string `json:"name"`
	AppName     string `json:"appName"`
	Description string `json:"description"`
}

// ExecuteResult is the response returned from a Composio tool execution call.
type ExecuteResult struct {
	Successful bool           `json:"successful"`
	Error      string         `json:"error,omitempty"`
	Data       map[string]any `json:"data,omitempty"`
}

// Client is a Composio REST client.
type Client struct {
	httpClient *integrations.Client
}

// Config configures a Composio Client.
type Config struct {
	BaseURL string
	APIKey  string
	HTTP    integrations.HTTPDoer
	Auth    *integrations.AuthBridge
	Retry   integrations.RetryPolicy
}

// New creates a Composio API client.
func New(cfg Config) *Client {
	base := cfg.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	headers := map[string]string{}
	if cfg.APIKey != "" {
		headers["X-API-Key"] = cfg.APIKey
	}
	return &Client{
		httpClient: integrations.NewClient(integrations.ClientConfig{
			Provider:       "composio",
			BaseURL:        base,
			HTTP:           cfg.HTTP,
			Auth:           cfg.Auth,
			Retry:          cfg.Retry,
			DefaultHeaders: headers,
		}),
	}
}

// ListConnectedAccounts lists connected accounts, optionally filtered by appName.
func (c *Client) ListConnectedAccounts(ctx context.Context, appName string) ([]ConnectedAccount, error) {
	q := url.Values{}
	if appName != "" {
		q.Set("appNames", appName)
	}
	path := "/connectedAccounts"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw struct {
		Items []ConnectedAccount `json:"items"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	return raw.Items, nil
}

// ListActions returns available actions from the catalog for an app.
func (c *Client) ListActions(ctx context.Context, appName string) ([]Action, error) {
	q := url.Values{}
	if appName != "" {
		q.Set("apps", appName)
	}
	path := "/actions"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw struct {
		Items []Action `json:"items"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	return raw.Items, nil
}

// ExecuteAction invokes a Composio tool action on behalf of connectedAccountID.
func (c *Client) ExecuteAction(ctx context.Context, actionName, connectedAccountID string, params map[string]any) (*ExecuteResult, error) {
	payload := map[string]any{
		"connectedAccountId": connectedAccountID,
		"input":              params,
	}
	var out ExecuteResult
	path := "/actions/" + url.PathEscape(actionName) + "/execute"
	if _, err := c.httpClient.DoJSON(ctx, http.MethodPost, path, payload, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
