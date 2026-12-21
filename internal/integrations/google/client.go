// Package google implements the Google Workspace connector facade
// (Docs, Drive, Calendar, Gmail), delegating OAuth token refresh to T-10.
package google

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/Code000-211/GORCA/internal/integrations"
)

// DefaultBaseURL is the Google APIs root endpoint.
const DefaultBaseURL = "https://www.googleapis.com"

// Common Google Workspace OAuth scopes.
const (
	ScopeDriveReadOnly    = "https://www.googleapis.com/auth/drive.readonly"
	ScopeDocsReadOnly     = "https://www.googleapis.com/auth/documents.readonly"
	ScopeCalendarReadOnly = "https://www.googleapis.com/auth/calendar.readonly"
	ScopeGmailReadOnly    = "https://www.googleapis.com/auth/gmail.readonly"
)

// DriveFile represents a minimal Google Drive file summary.
type DriveFile struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	MimeType string `json:"mimeType"`
	WebLink  string `json:"webViewLink"`
}

// CalendarEvent represents a minimal Google Calendar event summary.
type CalendarEvent struct {
	ID      string `json:"id"`
	Summary string `json:"summary"`
	HTMLURL string `json:"htmlLink"`
}

// Client provides Google Workspace API access backed by T-10 AuthBridge.
type Client struct {
	httpClient *integrations.Client
}

// Config configures a Google Workspace Client.
type Config struct {
	BaseURL string
	HTTP    integrations.HTTPDoer
	Auth    *integrations.AuthBridge
	Retry   integrations.RetryPolicy
}

// New creates a Google Workspace client.
func New(cfg Config) *Client {
	base := cfg.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	return &Client{
		httpClient: integrations.NewClient(integrations.ClientConfig{
			Provider: "google",
			BaseURL:  base,
			HTTP:     cfg.HTTP,
			Auth:     cfg.Auth,
			Retry:    cfg.Retry,
		}),
	}
}

// ListDriveFiles lists Drive files matching an optional Drive query string.
func (c *Client) ListDriveFiles(ctx context.Context, query string, pageSize int) ([]DriveFile, error) {
	q := url.Values{}
	q.Set("fields", "files(id,name,mimeType,webViewLink)")
	if query != "" {
		q.Set("q", query)
	}
	if pageSize > 0 {
		q.Set("pageSize", strconv.Itoa(pageSize))
	}
	var raw struct {
		Files []DriveFile `json:"files"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, "/drive/v3/files?"+q.Encode(), nil, &raw); err != nil {
		return nil, err
	}
	return raw.Files, nil
}

// ListCalendarEvents lists upcoming events from the given calendar ID (defaults to "primary").
func (c *Client) ListCalendarEvents(ctx context.Context, calendarID string) ([]CalendarEvent, error) {
	if calendarID == "" {
		calendarID = "primary"
	}
	var raw struct {
		Items []CalendarEvent `json:"items"`
	}
	path := "/calendar/v3/calendars/" + url.PathEscape(calendarID) + "/events"
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	return raw.Items, nil
}

// ListGmailMessageIDs lists message IDs matching an optional Gmail search query.
func (c *Client) ListGmailMessageIDs(ctx context.Context, query string) ([]string, error) {
	q := url.Values{}
	if query != "" {
		q.Set("q", query)
	}
	path := "/gmail/v1/users/me/messages"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var raw struct {
		Messages []struct {
			ID string `json:"id"`
		} `json:"messages"`
	}
	if _, err := c.httpClient.DoJSON(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	out := make([]string, len(raw.Messages))
	for i, m := range raw.Messages {
		out[i] = m.ID
	}
	return out, nil
}
