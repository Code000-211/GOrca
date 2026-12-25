package daemon

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/registry"
	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/integrations"
	"github.com/Code000-211/GORCA/internal/integrations/avatars"
	"github.com/Code000-211/GORCA/internal/integrations/azuredevops"
	"github.com/Code000-211/GORCA/internal/integrations/bitbucket"
	"github.com/Code000-211/GORCA/internal/integrations/composio"
	"github.com/Code000-211/GORCA/internal/integrations/gh"
	"github.com/Code000-211/GORCA/internal/integrations/gitea"
	"github.com/Code000-211/GORCA/internal/integrations/gl"
	"github.com/Code000-211/GORCA/internal/integrations/google"
	"github.com/Code000-211/GORCA/internal/integrations/hostedreview"
	"github.com/Code000-211/GORCA/internal/integrations/jira"
	"github.com/Code000-211/GORCA/internal/integrations/linear"
	"github.com/Code000-211/GORCA/internal/integrations/linkpreview"
	"github.com/Code000-211/GORCA/internal/integrations/repoicons"
	"github.com/Code000-211/GORCA/internal/integrations/webhooks"
	"github.com/Code000-211/GORCA/internal/rpc"
)

const (
	integrationKeyringService = auth.KeyringServicePrefix + ":integrations"

	settingKeyGitHubBindings     = "integrations.github.bindings"
	settingKeyGitHubSources      = "integrations.github.issue_sources"
	settingKeyGitHubUpstream     = "integrations.github.upstreams"
	settingKeyGitHubBaseURL      = "integrations.github.base_url"
	settingKeyGitLabBaseURL      = "integrations.gitlab.base_url"
	settingKeyGiteaBaseURL       = "integrations.gitea.base_url"
	settingKeyAzureDevOpsBaseURL = "integrations.azuredevops.base_url"
	settingKeyBitbucket          = "integrations.bitbucket.config"
	settingKeyLinear             = "integrations.linear.config"
	settingKeyJira               = "integrations.jira.config"
	settingKeyGoogle             = "integrations.google.config"

	googleDocsBaseURL       = "https://docs.googleapis.com"
	googleSheetsBaseURL     = "https://sheets.googleapis.com"
	googleContactsBaseURL   = "https://people.googleapis.com"
	settingKeyWebhooksMeta  = "integrations.webhooks.meta"
	settingKeyWebhooksHooks = "integrations.webhooks.hooks"
	settingKeySlackMirror   = "integrations.connector.slack_mirror"
	settingKeyConnectorMeta = "integrations.connector.threads"
	settingKeyComposio      = "integrations.composio.config"

	maxWebhookCallLogEntries = 100
	maxLinkPreviewImageBytes = 4 << 20 // 4 MiB
)

var errIntegrationAuthRequired = errors.New("auth_required")

func authRequiredError(provider, detail string) error {
	msg := fmt.Sprintf("%s credentials are not configured", provider)
	if detail != "" {
		msg = msg + ": " + detail
	}
	return contracts.NewCodedError(
		"auth_required",
		msg,
		map[string]string{"provider": provider},
		errIntegrationAuthRequired,
	)
}

func mapIntegrationErr(err error) error {
	if err == nil {
		return nil
	}
	var ae *integrations.APIError
	if errors.As(err, &ae) {
		return ae.ToCodedError()
	}
	switch {
	case errors.Is(err, integrations.ErrSSRFBlocked):
		return contracts.NewCodedError("ssrf_blocked", err.Error(), nil, err)
	case errors.Is(err, integrations.ErrInvalidSignature):
		return contracts.NewCodedError("invalid_signature", err.Error(), nil, err)
	case errors.Is(err, integrations.ErrDuplicateDelivery):
		return contracts.NewCodedError("duplicate_delivery", err.Error(), nil, err)
	case errors.Is(err, integrations.ErrInvalidContentType):
		return contracts.NewCodedError("invalid_content_type", err.Error(), nil, err)
	case errors.Is(err, integrations.ErrResponseTooLarge):
		return contracts.NewCodedError("response_too_large", err.Error(), nil, err)
	case errors.Is(err, integrations.ErrUnsupportedProvider):
		return contracts.NewCodedError("unsupported_provider", err.Error(), nil, err)
	case errors.Is(err, integrations.ErrNotFound):
		return contracts.NewCodedError("not_found", err.Error(), nil, err)
	case errors.Is(err, integrations.ErrAuthFailed):
		return contracts.NewCodedError("auth_required", err.Error(), nil, errIntegrationAuthRequired)
	case errors.Is(err, integrations.ErrRateLimited):
		return contracts.NewCodedError("rate_limited", err.Error(), nil, err)
	default:
		return err
	}
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// --- Persisted non-secret config structs ---

type bitbucketConfig struct {
	Connected bool   `json:"connected"`
	BaseURL   string `json:"baseUrl,omitempty"`
	Username  string `json:"username,omitempty"`
	Workspace string `json:"workspace,omitempty"`
	UpdatedAt string `json:"updatedAt,omitempty"`
}

type linearConfig struct {
	Connected         bool   `json:"connected"`
	BaseURL           string `json:"baseUrl,omitempty"`
	WorkspaceID       string `json:"workspaceId,omitempty"`
	WorkspaceName     string `json:"workspaceName,omitempty"`
	SelectedTeamID    string `json:"selectedTeamId,omitempty"`
	UpdatedAt         string `json:"updatedAt,omitempty"`
	DefaultProjectIDs string `json:"defaultProjectIds,omitempty"`
}

type jiraConfig struct {
	Connected   bool     `json:"connected"`
	BaseURL     string   `json:"baseUrl,omitempty"`
	SiteID      string   `json:"siteId,omitempty"`
	SiteURL     string   `json:"siteUrl,omitempty"`
	SiteName    string   `json:"siteName,omitempty"`
	CloudID     string   `json:"cloudId,omitempty"`
	Email       string   `json:"email,omitempty"`
	APIVersion  string   `json:"apiVersion,omitempty"`
	UpdatedAt   string   `json:"updatedAt,omitempty"`
	StatusOrder []string `json:"statusOrder,omitempty"`
}

type googleConfig struct {
	Connected      bool           `json:"connected"`
	DefaultAccount string         `json:"defaultAccount,omitempty"`
	Accounts       []string       `json:"accounts,omitempty"`
	BotConnected   bool           `json:"botConnected"`
	BotConfig      map[string]any `json:"botConfig,omitempty"`
	ClientConfig   map[string]any `json:"clientConfig,omitempty"`
	BaseURL        string         `json:"baseUrl,omitempty"`
	UpdatedAt      string         `json:"updatedAt,omitempty"`
}

type googleSignInState struct {
	Active    bool   `json:"active"`
	State     string `json:"state,omitempty"`
	AuthURL   string `json:"authUrl,omitempty"`
	Status    string `json:"status"` // "idle", "pending", "completed", "cancelled"
	StartedAt string `json:"startedAt,omitempty"`
}

type webhookCallRecord struct {
	ID         string `json:"id"`
	Event      string `json:"event,omitempty"`
	Direction  string `json:"direction"` // "outbound" or "inbound"
	StatusCode int    `json:"statusCode"`
	OK         bool   `json:"ok"`
	Error      string `json:"error,omitempty"`
	Timestamp  string `json:"timestamp"`
}

type webhookMetaEntry struct {
	Paused      bool                `json:"paused"`
	CallCount   int                 `json:"callCount"`
	LastStatus  int                 `json:"lastStatus,omitempty"`
	LastCallAt  string              `json:"lastCallAt,omitempty"`
	RotatedAt   string              `json:"rotatedAt,omitempty"`
	Description string              `json:"description,omitempty"`
	Calls       []webhookCallRecord `json:"calls,omitempty"`
}

type slackMirrorConfig struct {
	Enabled    bool   `json:"enabled"`
	Channel    string `json:"channel,omitempty"`
	Workspace  string `json:"workspace,omitempty"`
	WebhookURL string `json:"webhookUrl,omitempty"`
	UpdatedAt  string `json:"updatedAt,omitempty"`
}

type connectorThreadState struct {
	ThreadID  string           `json:"threadId"`
	Channel   string           `json:"channel,omitempty"`
	Owner     string           `json:"owner,omitempty"`
	WakePlace string           `json:"wakePlace,omitempty"`
	Left      bool             `json:"left"`
	Replies   []map[string]any `json:"replies,omitempty"`
	Reactions []map[string]any `json:"reactions,omitempty"`
	Actions   []map[string]any `json:"actions,omitempty"`
	UpdatedAt string           `json:"updatedAt,omitempty"`
}

type githubAccountBinding struct {
	RepoSlug  string `json:"repoSlug"`
	AccountID string `json:"accountId"`
	Login     string `json:"login,omitempty"`
	UpdatedAt string `json:"updatedAt,omitempty"`
}

type integrationsFacade struct {
	d                  *Daemon
	keyring            auth.Keyring
	httpClient         *http.Client
	retry              integrations.RetryPolicy
	webhooksSvc        *webhooks.Service
	linkFetcher        *linkpreview.Fetcher
	avatarStore        *avatars.Store
	repoIconCache      *repoicons.Cache
	ghCLITokenFallback func(context.Context) (string, error)

	// Leaf mutex protecting local caches/state only. NEVER held across network or disk I/O.
	mu                 sync.Mutex
	hydrated           bool
	webhookMeta        map[string]*webhookMetaEntry
	jiraSummaries      map[string]string
	jiraSummaryCancels map[string]context.CancelFunc
	googleSignIn       googleSignInState
	linkPreviewCache   map[string]*linkpreview.Metadata
	slackMirror        slackMirrorConfig
	connectorThreads   map[string]*connectorThreadState
}

func newIntegrationsFacade(d *Daemon) *integrationsFacade {
	var kr auth.Keyring
	if d.cfg.UseMemoryKeyring {
		kr = auth.NewMemoryKeyring()
	} else {
		kr = auth.NewOSKeyring()
	}
	var st contracts.Store
	if d.store != nil {
		st = d.store
	}
	var cliFallback func(context.Context) (string, error)
	if !d.cfg.DisableCLITokenFallback {
		cliFallback = ghCLITokenFallback
	}
	f := &integrationsFacade{
		d:       d,
		keyring: kr,
		httpClient: &http.Client{
			Timeout: integrations.DefaultTimeout,
		},
		retry: integrations.RetryPolicy{
			MaxRetries:  1,
			BaseBackoff: 20 * time.Millisecond,
			MaxBackoff:  200 * time.Millisecond,
		},
		webhooksSvc:        webhooks.New(webhooks.Config{Store: st}),
		linkFetcher:        linkpreview.New(linkpreview.Config{}),
		avatarStore:        avatars.NewStore(),
		repoIconCache:      repoicons.NewCache(),
		ghCLITokenFallback: cliFallback,
		webhookMeta:        make(map[string]*webhookMetaEntry),
		jiraSummaries:      make(map[string]string),
		jiraSummaryCancels: make(map[string]context.CancelFunc),
		googleSignIn:       googleSignInState{Status: "idle"},
		linkPreviewCache:   make(map[string]*linkpreview.Metadata),
		connectorThreads:   make(map[string]*connectorThreadState),
	}
	d.AddCleanup(func() { f.close() })
	return f
}

func (f *integrationsFacade) close() {
	f.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(f.jiraSummaryCancels))
	for k, cancel := range f.jiraSummaryCancels {
		if cancel != nil {
			cancels = append(cancels, cancel)
		}
		delete(f.jiraSummaryCancels, k)
	}
	clear(f.webhookMeta)
	clear(f.jiraSummaries)
	clear(f.linkPreviewCache)
	clear(f.connectorThreads)
	f.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func ghCLITokenFallback(ctx context.Context) (string, error) {
	if _, envTok := activeGHEnvToken(); envTok != "" {
		return envTok, nil
	}
	bin, err := registry.LookPathUser("gh")
	if err != nil {
		return "", err
	}
	tok, err := readGHStoredToken(ctx, bin)
	if err != nil {
		return "", err
	}
	if tok == "" {
		return "", errors.New("gh auth token returned empty output")
	}
	return tok, nil
}

func looksLikeJWT(tok string) bool {
	parts := strings.Split(tok, ".")
	return len(parts) == 3 && parts[0] != "" && parts[1] != "" && parts[2] != "" && strings.HasPrefix(parts[0], "eyJ")
}

type jiraBasicAuthDoer struct {
	base  integrations.HTTPDoer
	email string
}

func (d jiraBasicAuthDoer) Do(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	if authVal := clone.Header.Get("Authorization"); strings.HasPrefix(authVal, "Bearer ") {
		tok := strings.TrimPrefix(authVal, "Bearer ")
		if !looksLikeJWT(tok) {
			encoded := base64.StdEncoding.EncodeToString([]byte(d.email + ":" + tok))
			clone.Header.Set("Authorization", "Basic "+encoded)
		}
	}
	return d.base.Do(clone)
}

func (f *integrationsFacade) hydrate(ctx context.Context) {
	f.mu.Lock()
	if f.hydrated {
		f.mu.Unlock()
		return
	}
	f.hydrated = true
	f.mu.Unlock()

	if f.d.store == nil {
		return
	}

	var hooks []webhooks.Webhook
	if ok, err := f.loadJSONSetting(ctx, settingKeyWebhooksHooks, &hooks); err == nil && ok {
		for _, h := range hooks {
			if sec, err := f.getSecret("webhook:" + h.ID); err == nil && sec != "" {
				h.Secret = sec
			}
			_ = f.webhooksSvc.Register(ctx, h)
		}
	}
	meta := make(map[string]*webhookMetaEntry)
	if ok, err := f.loadJSONSetting(ctx, settingKeyWebhooksMeta, &meta); err == nil && ok {
		f.mu.Lock()
		for k, v := range meta {
			f.webhookMeta[k] = v
		}
		f.mu.Unlock()
	}
	var sm slackMirrorConfig
	if ok, err := f.loadJSONSetting(ctx, settingKeySlackMirror, &sm); err == nil && ok {
		f.mu.Lock()
		f.slackMirror = sm
		f.mu.Unlock()
	}
	threads := make(map[string]*connectorThreadState)
	if ok, err := f.loadJSONSetting(ctx, settingKeyConnectorMeta, &threads); err == nil && ok {
		f.mu.Lock()
		for k, v := range threads {
			f.connectorThreads[k] = v
		}
		f.mu.Unlock()
	}
}

func (f *integrationsFacade) getSecret(key string) (string, error) {
	v, err := f.keyring.Get(integrationKeyringService, key)
	if err != nil {
		if errors.Is(err, auth.ErrSecretNotFound) {
			return "", nil
		}
		return "", err
	}
	return v, nil
}

func (f *integrationsFacade) setSecret(key, val string) error {
	if val == "" {
		return f.deleteSecret(key)
	}
	return f.keyring.Set(integrationKeyringService, key, val)
}

func (f *integrationsFacade) deleteSecret(key string) error {
	err := f.keyring.Delete(integrationKeyringService, key)
	if errors.Is(err, auth.ErrSecretNotFound) {
		return nil
	}
	return err
}

func (f *integrationsFacade) loadJSONSetting(ctx context.Context, key string, out any) (bool, error) {
	if f.d.store == nil {
		return false, nil
	}
	rec, ok, err := f.d.store.GetSetting(ctx, key)
	if err != nil || !ok || strings.TrimSpace(rec.ValueJSON) == "" {
		return false, err
	}
	if err := json.Unmarshal([]byte(rec.ValueJSON), out); err != nil {
		return false, err
	}
	return true, nil
}

func (f *integrationsFacade) saveJSONSetting(ctx context.Context, key string, val any) error {
	if f.d.store == nil {
		return nil
	}
	b, err := json.Marshal(val)
	if err != nil {
		return err
	}
	return f.d.store.SetSetting(ctx, key, string(b))
}

func (f *integrationsFacade) authBridge(provider, token string) *integrations.AuthBridge {
	return integrations.NewAuthBridge(f.d.authManager, "integration:"+provider, token, nil)
}

func (f *integrationsFacade) requireToken(provider, secretKey string) (string, error) {
	tok, err := f.getSecret(secretKey)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(tok) == "" {
		return "", authRequiredError(provider, "no access token stored in keyring")
	}
	return tok, nil
}

func (f *integrationsFacade) loadBaseURL(ctx context.Context, settingKey, fallback string) string {
	var raw string
	if ok, err := f.loadJSONSetting(ctx, settingKey, &raw); err == nil && ok && strings.TrimSpace(raw) != "" {
		return strings.TrimRight(strings.TrimSpace(raw), "/")
	}
	return fallback
}

func (f *integrationsFacade) newGitHubClient(ctx context.Context) (*gh.Client, *integrations.Client, error) {
	tok, err := f.getSecret("github:token")
	if err != nil {
		return nil, nil, err
	}
	if strings.TrimSpace(tok) == "" && f.ghCLITokenFallback != nil {
		if fbTok, fbErr := f.ghCLITokenFallback(ctx); fbErr == nil && strings.TrimSpace(fbTok) != "" {
			tok = strings.TrimSpace(fbTok)
		}
	}
	if strings.TrimSpace(tok) == "" {
		return nil, nil, authRequiredError("github", "no access token stored in keyring")
	}
	base := f.loadBaseURL(ctx, settingKeyGitHubBaseURL, gh.DefaultBaseURL)
	br := f.authBridge("github", tok)
	gc := gh.New(gh.Config{
		BaseURL:          base,
		HTTP:             f.httpClient,
		Auth:             br,
		Retry:            f.retry,
		CLITokenFallback: f.ghCLITokenFallback,
	})
	raw := integrations.NewClient(integrations.ClientConfig{
		Provider: string(integrations.ForgeGitHub),
		BaseURL:  base,
		HTTP:     f.httpClient,
		Auth:     br,
		Retry:    f.retry,
		DefaultHeaders: map[string]string{
			"Accept":               "application/vnd.github+json",
			"X-GitHub-Api-Version": "2022-11-28",
		},
	})
	return gc, raw, nil
}

func (f *integrationsFacade) newGitLabClient(ctx context.Context) (*gl.Client, *integrations.Client, error) {
	tok, err := f.requireToken("gitlab", "gitlab:token")
	if err != nil {
		return nil, nil, err
	}
	base := f.loadBaseURL(ctx, settingKeyGitLabBaseURL, gl.DefaultBaseURL)
	br := f.authBridge("gitlab", tok)
	gc := gl.New(gl.Config{BaseURL: base, HTTP: f.httpClient, Auth: br, Retry: f.retry})
	raw := integrations.NewClient(integrations.ClientConfig{
		Provider: string(integrations.ForgeGitLab),
		BaseURL:  base,
		HTTP:     f.httpClient,
		Auth:     br,
		Retry:    f.retry,
	})
	return gc, raw, nil
}

func (f *integrationsFacade) newLinearClient(ctx context.Context) (*linear.Client, error) {
	tok, err := f.requireToken("linear", "linear:token")
	if err != nil {
		return nil, err
	}
	var cfg linearConfig
	_, _ = f.loadJSONSetting(ctx, settingKeyLinear, &cfg)
	base := cfg.BaseURL
	if base == "" {
		base = linear.DefaultBaseURL
	}
	return linear.New(linear.Config{
		BaseURL: base,
		HTTP:    f.httpClient,
		Auth:    f.authBridge("linear", tok),
		Retry:   f.retry,
	}), nil
}

func (f *integrationsFacade) newJiraClient(ctx context.Context) (*jira.Client, *integrations.Client, jiraConfig, error) {
	var cfg jiraConfig
	_, _ = f.loadJSONSetting(ctx, settingKeyJira, &cfg)
	tok, err := f.requireToken("jira", "jira:token")
	if err != nil {
		return nil, nil, cfg, err
	}
	base := cfg.BaseURL
	if base == "" {
		base = cfg.SiteURL
	}
	if base == "" {
		return nil, nil, cfg, authRequiredError("jira", "no Jira site URL configured")
	}
	ver := cfg.APIVersion
	if ver == "" {
		ver = "3"
	}
	br := f.authBridge("jira", tok)
	var httpDoer integrations.HTTPDoer = f.httpClient
	if email := strings.TrimSpace(cfg.Email); email != "" && !looksLikeJWT(tok) {
		httpDoer = jiraBasicAuthDoer{base: f.httpClient, email: email}
	}
	var st contracts.Store
	if f.d.store != nil {
		st = f.d.store
	}
	jc := jira.New(jira.Config{
		BaseURL:    base,
		APIVersion: ver,
		HTTP:       httpDoer,
		Auth:       br,
		Retry:      f.retry,
		Store:      st,
	})
	raw := integrations.NewClient(integrations.ClientConfig{
		Provider: "jira",
		BaseURL:  base,
		HTTP:     httpDoer,
		Auth:     br,
		Retry:    f.retry,
	})
	return jc, raw, cfg, nil
}

func (f *integrationsFacade) newGoogleClient(ctx context.Context) (*google.Client, *integrations.Client, error) {
	tok, err := f.requireToken("google", "google:token")
	if err != nil {
		return nil, nil, err
	}
	var cfg googleConfig
	_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
	base := cfg.BaseURL
	if base == "" {
		base = google.DefaultBaseURL
	}
	br := f.authBridge("google", tok)
	gc := google.New(google.Config{BaseURL: base, HTTP: f.httpClient, Auth: br, Retry: f.retry})
	raw := integrations.NewClient(integrations.ClientConfig{
		Provider: "google",
		BaseURL:  base,
		HTTP:     f.httpClient,
		Auth:     br,
		Retry:    f.retry,
	})
	return gc, raw, nil
}

func (f *integrationsFacade) newGoogleServiceClient(ctx context.Context, defaultBase string) (*integrations.Client, error) {
	tok, err := f.requireToken("google", "google:token")
	if err != nil {
		return nil, err
	}
	var cfg googleConfig
	_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		base = defaultBase
	}
	br := f.authBridge("google", tok)
	return integrations.NewClient(integrations.ClientConfig{
		Provider: "google",
		BaseURL:  base,
		HTTP:     f.httpClient,
		Auth:     br,
		Retry:    f.retry,
	}), nil
}

func (f *integrationsFacade) newHostedReviewService(ctx context.Context) *hostedreview.Service {
	ghTok, _ := f.getSecret("github:token")
	if strings.TrimSpace(ghTok) == "" && f.ghCLITokenFallback != nil {
		if fbTok, fbErr := f.ghCLITokenFallback(ctx); fbErr == nil && strings.TrimSpace(fbTok) != "" {
			ghTok = strings.TrimSpace(fbTok)
		}
	}
	glTok, _ := f.getSecret("gitlab:token")
	bbTok, _ := f.getSecret("bitbucket:token")
	gtTok, _ := f.getSecret("gitea:token")
	azTok, _ := f.getSecret("azuredevops:token")

	ghBase := f.loadBaseURL(ctx, settingKeyGitHubBaseURL, gh.DefaultBaseURL)
	glBase := f.loadBaseURL(ctx, settingKeyGitLabBaseURL, gl.DefaultBaseURL)
	gtBase := f.loadBaseURL(ctx, settingKeyGiteaBaseURL, gitea.DefaultBaseURL)
	azBase := f.loadBaseURL(ctx, settingKeyAzureDevOpsBaseURL, azuredevops.DefaultBaseURL)
	var bbCfg bitbucketConfig
	_, _ = f.loadJSONSetting(ctx, settingKeyBitbucket, &bbCfg)
	bbBase := bbCfg.BaseURL
	if bbBase == "" {
		bbBase = bitbucket.DefaultBaseURL
	}

	return hostedreview.NewService(
		gh.New(gh.Config{BaseURL: ghBase, HTTP: f.httpClient, Auth: f.authBridge("github", ghTok), Retry: f.retry, CLITokenFallback: f.ghCLITokenFallback}),
		gl.New(gl.Config{BaseURL: glBase, HTTP: f.httpClient, Auth: f.authBridge("gitlab", glTok), Retry: f.retry}),
		bitbucket.New(bitbucket.Config{BaseURL: bbBase, HTTP: f.httpClient, Auth: f.authBridge("bitbucket", bbTok), Retry: f.retry}),
		gitea.New(gitea.Config{BaseURL: gtBase, HTTP: f.httpClient, Auth: f.authBridge("gitea", gtTok), Retry: f.retry}),
		azuredevops.New(azuredevops.Config{BaseURL: azBase, HTTP: f.httpClient, Auth: f.authBridge("azuredevops", azTok), Retry: f.retry}),
	)
}

func (f *integrationsFacade) newComposioClient(ctx context.Context) (*composio.Client, error) {
	apiKey, err := f.requireToken("composio", "composio:api_key")
	if err != nil {
		return nil, err
	}
	var cfg struct {
		BaseURL string `json:"baseUrl"`
	}
	_, _ = f.loadJSONSetting(ctx, settingKeyComposio, &cfg)
	return composio.New(composio.Config{
		BaseURL: cfg.BaseURL,
		APIKey:  apiKey,
		HTTP:    f.httpClient,
		Retry:   f.retry,
	}), nil
}

func (f *integrationsFacade) providerTokenKey(kind integrations.ForgeKind) (string, string) {
	switch kind {
	case integrations.ForgeGitHub:
		return "github", "github:token"
	case integrations.ForgeGitLab:
		return "gitlab", "gitlab:token"
	case integrations.ForgeBitbucket:
		return "bitbucket", "bitbucket:token"
	case integrations.ForgeGitea:
		return "gitea", "gitea:token"
	case integrations.ForgeAzureDevOps:
		return "azuredevops", "azuredevops:token"
	default:
		return string(kind), string(kind) + ":token"
	}
}

func (f *integrationsFacade) persistWebhooks(ctx context.Context) error {
	hooks := f.webhooksSvc.List()
	scrubbed := make([]webhooks.Webhook, len(hooks))
	for i, h := range hooks {
		h.Secret = "" // secrets live exclusively in keyring
		scrubbed[i] = h
	}
	if err := f.saveJSONSetting(ctx, settingKeyWebhooksHooks, scrubbed); err != nil {
		return err
	}
	f.mu.Lock()
	metaSnap := make(map[string]*webhookMetaEntry, len(f.webhookMeta))
	for k, v := range f.webhookMeta {
		cp := *v
		if len(v.Calls) > 0 {
			cp.Calls = append([]webhookCallRecord(nil), v.Calls...)
		}
		metaSnap[k] = &cp
	}
	f.mu.Unlock()
	return f.saveJSONSetting(ctx, settingKeyWebhooksMeta, metaSnap)
}

func (f *integrationsFacade) recordWebhookCall(ctx context.Context, hookID string, rec webhookCallRecord) {
	f.mu.Lock()
	entry, ok := f.webhookMeta[hookID]
	if !ok {
		entry = &webhookMetaEntry{}
		f.webhookMeta[hookID] = entry
	}
	entry.CallCount++
	entry.LastStatus = rec.StatusCode
	entry.LastCallAt = rec.Timestamp
	entry.Calls = append(entry.Calls, rec)
	if len(entry.Calls) > maxWebhookCallLogEntries {
		entry.Calls = append([]webhookCallRecord(nil), entry.Calls[len(entry.Calls)-maxWebhookCallLogEntries:]...)
	}
	f.mu.Unlock()
	_ = f.persistWebhooks(ctx)
}

func (f *integrationsFacade) persistConnectorThreads(ctx context.Context) error {
	f.mu.Lock()
	snap := make(map[string]*connectorThreadState, len(f.connectorThreads))
	for k, v := range f.connectorThreads {
		cp := *v
		snap[k] = &cp
	}
	f.mu.Unlock()
	return f.saveJSONSetting(ctx, settingKeyConnectorMeta, snap)
}

func parseRepoRefParams(raw json.RawMessage) (integrations.RepoRef, error) {
	var p struct {
		Host      string `json:"host"`
		Owner     string `json:"owner"`
		Repo      string `json:"repo"`
		Slug      string `json:"slug"`
		Project   string `json:"project"`
		RemoteURL string `json:"remoteUrl"`
		RepoURL   string `json:"repoUrl"`
	}
	if err := decodeParams(raw, &p); err != nil {
		return integrations.RepoRef{}, err
	}
	if p.RemoteURL != "" {
		return hostedreview.ParseRemoteURL(p.RemoteURL)
	}
	if p.RepoURL != "" {
		return hostedreview.ParseRemoteURL(p.RepoURL)
	}
	if p.Slug != "" && (p.Owner == "" || p.Repo == "") {
		parts := strings.SplitN(strings.Trim(p.Slug, "/"), "/", 2)
		if len(parts) == 2 {
			if p.Owner == "" {
				p.Owner = parts[0]
			}
			if p.Repo == "" {
				p.Repo = parts[1]
			}
		}
	}
	return integrations.RepoRef{Host: p.Host, Owner: p.Owner, Repo: p.Repo, Project: p.Project}, nil
}

// resolveRepoRefParams extends parseRepoRefParams by resolving Orca web/desktop local repo selectors
// (`repo: "id:<uuid>"`, `repoId`, `repoPath`, or local path) to the repository's git `origin` remote.
func (f *integrationsFacade) resolveRepoRefParams(ctx context.Context, raw json.RawMessage) (integrations.RepoRef, error) {
	ref, err := parseRepoRefParams(raw)
	if err != nil {
		return integrations.RepoRef{}, err
	}
	if strings.TrimSpace(ref.Host) != "" || strings.TrimSpace(ref.Owner) != "" {
		return ref, nil
	}
	var p struct {
		RepoID   string `json:"repoId"`
		RepoPath string `json:"repoPath"`
		Repo     string `json:"repo"`
	}
	if err := decodeParams(raw, &p); err != nil {
		return ref, nil
	}
	localPath := ""
	lookupRepoID := func(id string) string {
		id = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(id), "id:"))
		if id == "" || f.d == nil || f.d.store == nil {
			return ""
		}
		if rec, ok, err := f.d.store.GetRepo(ctx, id); err == nil && ok && strings.TrimSpace(rec.Path) != "" {
			return rec.Path
		}
		return ""
	}
	if p.RepoID != "" {
		localPath = lookupRepoID(p.RepoID)
	}
	if localPath == "" && strings.HasPrefix(strings.TrimSpace(p.Repo), "id:") {
		localPath = lookupRepoID(p.Repo)
	}
	if localPath == "" && strings.HasPrefix(strings.TrimSpace(p.Repo), "path:") {
		localPath = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(p.Repo), "path:"))
	}
	if localPath == "" && strings.TrimSpace(p.RepoPath) != "" {
		localPath = strings.TrimSpace(p.RepoPath)
	}
	if localPath == "" && strings.TrimSpace(p.Repo) != "" {
		if path := lookupRepoID(p.Repo); path != "" {
			localPath = path
		} else if filepath.IsAbs(strings.TrimSpace(p.Repo)) {
			localPath = strings.TrimSpace(p.Repo)
		}
	}
	if localPath == "" {
		return ref, nil
	}
	if st, statErr := os.Stat(localPath); statErr != nil || !st.IsDir() {
		return integrations.RepoRef{}, nil
	}
	gitBin, gitErr := registry.LookPathUser("git")
	if gitErr != nil {
		return integrations.RepoRef{}, nil
	}
	tctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(tctx, gitBin, "-C", localPath, "remote", "get-url", "origin")
	out, cmdErr := cmd.Output()
	if cmdErr != nil {
		return integrations.RepoRef{}, nil
	}
	remoteURL := strings.TrimSpace(string(out))
	if remoteURL == "" {
		return integrations.RepoRef{}, nil
	}
	parsed, parseErr := hostedreview.ParseRemoteURL(remoteURL)
	if parseErr != nil {
		return integrations.RepoRef{}, nil
	}
	return parsed, nil
}

func formatGitHubWorkItemFromREST(raw map[string]any, host string) map[string]any {
	num := 0
	if n, ok := raw["number"].(float64); ok {
		num = int(n)
	}
	title, _ := raw["title"].(string)
	htmlURL, _ := raw["html_url"].(string)
	state, _ := raw["state"].(string)
	updatedAt, _ := raw["updated_at"].(string)
	createdAt, _ := raw["created_at"].(string)
	isPR := raw["pull_request"] != nil
	itemType := "issue"
	if isPR {
		itemType = "pr"
		if draft, ok := raw["draft"].(bool); ok && draft && state == "open" {
			state = "draft"
		}
	}
	labels := make([]string, 0)
	labelColors := make(map[string]string)
	if rawLabels, ok := raw["labels"].([]any); ok {
		for _, rl := range rawLabels {
			lm, ok := rl.(map[string]any)
			if !ok {
				continue
			}
			name, _ := lm["name"].(string)
			if name == "" {
				continue
			}
			labels = append(labels, name)
			if color, ok := lm["color"].(string); ok && color != "" {
				labelColors[name] = color
			}
		}
	}
	var author any
	authorAvatar := ""
	if user, ok := raw["user"].(map[string]any); ok {
		if login, ok := user["login"].(string); ok && login != "" {
			author = login
		}
		authorAvatar, _ = user["avatar_url"].(string)
	}
	assignees := make([]map[string]any, 0)
	if rawAssignees, ok := raw["assignees"].([]any); ok {
		for _, ra := range rawAssignees {
			am, ok := ra.(map[string]any)
			if !ok {
				continue
			}
			login, _ := am["login"].(string)
			avatar, _ := am["avatar_url"].(string)
			if login != "" {
				assignees = append(assignees, map[string]any{
					"login":     login,
					"name":      nil,
					"avatarUrl": avatar,
				})
			}
		}
	}
	commentCount := 0
	if c, ok := raw["comments"].(float64); ok {
		commentCount = int(c)
	}
	item := map[string]any{
		"id":           fmt.Sprintf("%s#%d", itemType, num),
		"type":         itemType,
		"number":       num,
		"title":        title,
		"state":        state,
		"url":          htmlURL,
		"labels":       labels,
		"labelColors":  labelColors,
		"updatedAt":    updatedAt,
		"createdAt":    createdAt,
		"author":       author,
		"assignees":    assignees,
		"commentCount": commentCount,
	}
	if authorAvatar != "" {
		item["authorAvatarUrl"] = authorAvatar
	}
	if host != "" && host != "github.com" {
		item["apiHost"] = host
	}
	return item
}

func formatGitHubPRInfo(pr *integrations.PullRequest) map[string]any {
	state := pr.State
	if pr.Draft && state == "open" {
		state = "draft"
	}
	mergeable := "UNKNOWN"
	if pr.Mergeable != nil {
		if *pr.Mergeable {
			mergeable = "MERGEABLE"
		} else {
			mergeable = "CONFLICTING"
		}
	}
	updatedAt := ""
	if !pr.UpdatedAt.IsZero() {
		updatedAt = pr.UpdatedAt.UTC().Format(time.RFC3339)
	}
	return map[string]any{
		"number":       pr.Number,
		"title":        pr.Title,
		"state":        state,
		"url":          pr.WebURL,
		"checksStatus": "neutral",
		"updatedAt":    updatedAt,
		"mergeable":    mergeable,
		"headRefName":  pr.HeadBranch,
		"baseRefName":  pr.BaseBranch,
		"headSha":      pr.HeadSHA,
	}
}

func ghRepoPath(ref integrations.RepoRef, suffix string) string {
	return fmt.Sprintf("/repos/%s/%s%s", url.PathEscape(ref.Owner), url.PathEscape(ref.Repo), suffix)
}

func glProjectPath(ref integrations.RepoRef, suffix string) string {
	id := ref.Project
	if id == "" && ref.Owner != "" && ref.Repo != "" {
		id = ref.Owner + "/" + ref.Repo
	}
	return fmt.Sprintf("/projects/%s%s", url.PathEscape(id), suffix)
}

func hasNoRemoteRef(ref integrations.RepoRef) bool {
	return strings.TrimSpace(ref.Host) == "" && strings.TrimSpace(ref.Owner) == ""
}

func emptyWorkItemsResponse() map[string]any {
	return map[string]any{
		"items": []any{},
		"sources": map[string]any{
			"issues":            nil,
			"prs":               nil,
			"originCandidate":   nil,
			"upstreamCandidate": nil,
			"ineligible":        true,
		},
	}
}

func requireOwnerRepo(ref integrations.RepoRef) error {
	if strings.TrimSpace(ref.Owner) == "" || strings.TrimSpace(ref.Repo) == "" {
		return fmt.Errorf("%w: owner and repo (or slug/remoteUrl) are required", contracts.ErrInvalidParams)
	}
	return nil
}

func requireParam(name, val string) error {
	if strings.TrimSpace(val) == "" {
		return fmt.Errorf("%w: %s is required", contracts.ErrInvalidParams, name)
	}
	return nil
}

func nowRFC3339() string {
	return time.Now().UTC().Format(time.RFC3339)
}

// registerIntegrationsDomainFacades registers 100% of the 222 RPC methods across
// github (55), gitlab (22), bitbucket (3), hostedReview (5), linear (43), jira (28),
// google (44), webhooks (11), linkPreview (2), and connector (9).
func (d *Daemon) registerIntegrationsDomainFacades(r *rpc.Router) {
	f := newIntegrationsFacade(d)
	f.registerGitHub(r)
	f.registerGitLab(r)
	f.registerBitbucket(r)
	f.registerHostedReview(r)
	f.registerLinear(r)
	f.registerJira(r)
	f.registerGoogle(r)
	f.registerWebhooks(r)
	f.registerLinkPreview(r)
	f.registerConnector(r)
}

// ============================================================================
// github (55 methods)
// ============================================================================

func (f *integrationsFacade) registerGitHub(r *rpc.Router) {
	ghREST := func(ctx context.Context, method, path string, body any) (any, error) {
		_, raw, err := f.newGitHubClient(ctx)
		if err != nil {
			return nil, err
		}
		var out any
		if _, err := raw.DoJSON(ctx, method, path, body, &out); err != nil {
			return nil, mapIntegrationErr(err)
		}
		return out, nil
	}
	ghGQL := func(ctx context.Context, query string, vars map[string]any) (any, error) {
		gc, _, err := f.newGitHubClient(ctx)
		if err != nil {
			return nil, err
		}
		var out any
		if err := gc.GraphQL(ctx, query, vars, &out); err != nil {
			return nil, mapIntegrationErr(err)
		}
		return out, nil
	}

	r.Register("github.rateLimit", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		_, raw, err := f.newGitHubClient(ctx)
		if err != nil {
			return map[string]any{"ok": false, "error": err.Error()}, nil
		}
		var payload struct {
			Resources struct {
				Core struct {
					Limit     int   `json:"limit"`
					Remaining int   `json:"remaining"`
					Reset     int64 `json:"reset"`
				} `json:"core"`
				Search struct {
					Limit     int   `json:"limit"`
					Remaining int   `json:"remaining"`
					Reset     int64 `json:"reset"`
				} `json:"search"`
				GraphQL struct {
					Limit     int   `json:"limit"`
					Remaining int   `json:"remaining"`
					Reset     int64 `json:"reset"`
				} `json:"graphql"`
			} `json:"resources"`
		}
		if _, err := raw.DoJSON(ctx, http.MethodGet, "/rate_limit", nil, &payload); err != nil {
			return map[string]any{"ok": false, "error": mapIntegrationErr(err).Error()}, nil
		}
		nowSec := time.Now().Unix()
		bucket := func(limit, remaining int, reset int64) map[string]any {
			if reset == 0 {
				reset = nowSec
			}
			return map[string]any{
				"limit":     limit,
				"remaining": remaining,
				"resetAt":   reset,
			}
		}
		return map[string]any{
			"ok": true,
			"snapshot": map[string]any{
				"core":      bucket(payload.Resources.Core.Limit, payload.Resources.Core.Remaining, payload.Resources.Core.Reset),
				"search":    bucket(payload.Resources.Search.Limit, payload.Resources.Search.Remaining, payload.Resources.Search.Reset),
				"graphql":   bucket(payload.Resources.GraphQL.Limit, payload.Resources.GraphQL.Remaining, payload.Resources.GraphQL.Reset),
				"fetchedAt": time.Now().UnixMilli(),
			},
		}, nil
	})

	r.Register("github.repoSlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if hasNoRemoteRef(ref) {
			return nil, nil
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		slug := ref.Owner + "/" + ref.Repo
		if ref.Host == "" {
			ref.Host = "github.com"
		}
		return map[string]any{
			"host":  ref.Host,
			"owner": ref.Owner,
			"repo":  ref.Repo,
			"slug":  slug,
			"icon":  f.avatarStore.GetConnectorAvatar("github", 32).Key,
		}, nil
	})

	r.Register("github.repoUpstream", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RepoPath string `json:"repoPath"`
			Slug     string `json:"slug"`
			Upstream string `json:"upstream"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		upstreams := map[string]string{}
		_, _ = f.loadJSONSetting(ctx, settingKeyGitHubUpstream, &upstreams)
		key := p.RepoPath
		if key == "" {
			key = p.Slug
		}
		if p.Upstream != "" && key != "" {
			upstreams[key] = p.Upstream
			if err := f.saveJSONSetting(ctx, settingKeyGitHubUpstream, upstreams); err != nil {
				return nil, err
			}
		}
		return map[string]any{"key": key, "upstream": upstreams[key]}, nil
	})

	r.Register("github.repoIssueSource", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RepoPath string `json:"repoPath"`
			Source   string `json:"source"`
			Slug     string `json:"slug"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sources := map[string]map[string]string{}
		_, _ = f.loadJSONSetting(ctx, settingKeyGitHubSources, &sources)
		if p.RepoPath != "" && (p.Source != "" || p.Slug != "") {
			sources[p.RepoPath] = map[string]string{"source": p.Source, "slug": p.Slug}
			if err := f.saveJSONSetting(ctx, settingKeyGitHubSources, sources); err != nil {
				return nil, err
			}
		}
		src := sources[p.RepoPath]
		if src == nil {
			src = map[string]string{"source": "github"}
		}
		return src, nil
	})

	r.Register("github.listBindableAccounts", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RefreshCapability bool `json:"refreshCapability"`
		}
		if len(params) > 0 {
			_ = decodeParams(params, &p)
		}
		bindings := []githubAccountBinding{}
		_, _ = f.loadJSONSetting(ctx, settingKeyGitHubBindings, &bindings)
		tok, _ := f.getSecret("github:token")

		accounts := make([]map[string]any, 0, len(bindings)+2)
		seen := make(map[string]struct{})
		capability := "unknown"
		configured := tok != ""

		if !f.d.cfg.DisableCLITokenFallback {
			ghProbe := probeGHCLIAuth(ctx, p.RefreshCapability)
			capability = probeGHMultiAccountCapability(ctx, p.RefreshCapability)
			if ghProbe.Authenticated {
				configured = true
			}
			for _, acc := range ghProbe.Accounts {
				key := strings.ToLower(acc.Host + "\x00" + acc.User)
				seen[key] = struct{}{}
				var envTok any
				if acc.EnvToken != nil {
					envTok = *acc.EnvToken
				}
				accounts = append(accounts, map[string]any{
					"host":     acc.Host,
					"user":     acc.User,
					"active":   acc.Active,
					"envToken": envTok,
					"source":   acc.Source,
					"scopes":   acc.Scopes,
					"id":       acc.Host + ":" + acc.User,
					"login":    acc.User,
					"provider": "github",
					"hasToken": true,
				})
			}
		}

		if tok != "" && len(accounts) == 0 {
			accounts = append(accounts, map[string]any{
				"host":     "github.com",
				"user":     "default",
				"active":   true,
				"envToken": nil,
				"source":   "keyring",
				"scopes":   []string{},
				"id":       "github:default",
				"provider": "github",
				"hasToken": true,
			})
		}
		for _, b := range bindings {
			key := strings.ToLower("github.com\x00" + b.Login)
			if _, ok := seen[key]; ok {
				continue
			}
			accounts = append(accounts, map[string]any{
				"host":      "github.com",
				"user":      b.Login,
				"active":    false,
				"envToken":  nil,
				"source":    "keyring",
				"scopes":    []string{},
				"id":        b.AccountID,
				"login":     b.Login,
				"repoSlug":  b.RepoSlug,
				"provider":  "github",
				"updatedAt": b.UpdatedAt,
			})
		}
		if f.d.accounts != nil {
			if recs, err := f.d.accounts.List(auth.ProviderCopilotAccounts); err == nil {
				for _, rec := range recs {
					accounts = append(accounts, map[string]any{
						"host":     "github.com",
						"user":     rec.DisplayName,
						"active":   false,
						"envToken": nil,
						"source":   "keyring",
						"scopes":   []string{},
						"id":       rec.ID,
						"login":    rec.DisplayName,
						"email":    rec.Email,
						"provider": string(rec.Provider),
						"hasToken": rec.HasCredential,
					})
				}
			}
		}
		return map[string]any{
			"capability": capability,
			"accounts":   accounts,
			"configured": configured,
		}, nil
	})

	r.Register("github.validateAccountBinding", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RepoSlug  string `json:"repoSlug"`
			Repo      string `json:"repo"`
			RepoID    string `json:"repoId"`
			RepoPath  string `json:"repoPath"`
			AccountID string `json:"accountId"`
			Login     string `json:"login"`
			Host      string `json:"host"`
			User      string `json:"user"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}

		// Upstream flow: `{ repo, host, user }` -> `GhAccountBindingValidationResult`.
		if strings.TrimSpace(p.Host) != "" && strings.TrimSpace(p.User) != "" {
			host := strings.TrimSpace(p.Host)
			user := strings.TrimSpace(p.User)
			if !f.d.cfg.DisableCLITokenFallback {
				capVal := probeGHMultiAccountCapability(ctx, false)
				if capVal == "unsupported" {
					return map[string]any{"ok": false, "valid": false, "error": "gh_multi_account_unsupported", "reason": "gh_multi_account_unsupported"}, nil
				}
				ghProbe := probeGHCLIAuth(ctx, false)
				for _, acc := range ghProbe.Accounts {
					if strings.EqualFold(acc.Host, host) && strings.EqualFold(acc.User, user) {
						if acc.Source != "keyring" {
							return map[string]any{"ok": false, "valid": false, "error": "gh_bound_account_not_keyring", "reason": "gh_bound_account_not_keyring"}, nil
						}
						binding := map[string]any{"host": acc.Host, "user": acc.User}
						return map[string]any{"ok": true, "valid": true, "binding": binding}, nil
					}
				}
			}
			return map[string]any{"ok": false, "valid": false, "error": "gh_bound_account_unavailable", "reason": "auth_required"}, nil
		}

		if err := requireParam("repoSlug", p.RepoSlug); err != nil {
			return nil, err
		}
		tok, err := f.getSecret("github:token")
		if err != nil {
			return nil, err
		}
		if tok == "" && f.ghCLITokenFallback != nil {
			if fbTok, fbErr := f.ghCLITokenFallback(ctx); fbErr == nil && strings.TrimSpace(fbTok) != "" {
				tok = strings.TrimSpace(fbTok)
			}
		}
		if tok == "" {
			return map[string]any{"ok": false, "valid": false, "error": "gh_bound_account_unavailable", "reason": "auth_required", "repoSlug": p.RepoSlug, "accountId": p.AccountID}, nil
		}
		if p.AccountID != "" {
			bindings := []githubAccountBinding{}
			_, _ = f.loadJSONSetting(ctx, settingKeyGitHubBindings, &bindings)
			found := false
			for i := range bindings {
				if bindings[i].RepoSlug == p.RepoSlug {
					bindings[i].AccountID = p.AccountID
					bindings[i].Login = p.Login
					bindings[i].UpdatedAt = nowRFC3339()
					found = true
				}
			}
			if !found {
				bindings = append(bindings, githubAccountBinding{
					RepoSlug:  p.RepoSlug,
					AccountID: p.AccountID,
					Login:     p.Login,
					UpdatedAt: nowRFC3339(),
				})
			}
			_ = f.saveJSONSetting(ctx, settingKeyGitHubBindings, bindings)
		}
		return map[string]any{
			"ok":        true,
			"valid":     true,
			"repoSlug":  p.RepoSlug,
			"accountId": p.AccountID,
			"binding":   map[string]any{"host": "github.com", "user": p.Login},
		}, nil
	})

	r.Register("github.listIssues", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			State string `json:"state"`
			Page  int    `json:"page"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		gc, _, err := f.newGitHubClient(ctx)
		if err != nil {
			return nil, err
		}
		issues, err := gc.ListIssues(ctx, ref, p.State, p.Page)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"issues": issues}, nil
	})

	r.Register("github.issue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int `json:"number"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodGet, ghRepoPath(ref, fmt.Sprintf("/issues/%d", p.Number)), nil)
	})

	r.Register("github.createIssue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Title     string   `json:"title"`
			Body      string   `json:"body"`
			Labels    []string `json:"labels"`
			Assignees []string `json:"assignees"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		if err := requireParam("title", p.Title); err != nil {
			return nil, err
		}
		body := map[string]any{"title": p.Title, "body": p.Body}
		if len(p.Labels) > 0 {
			body["labels"] = p.Labels
		}
		if len(p.Assignees) > 0 {
			body["assignees"] = p.Assignees
		}
		return ghREST(ctx, http.MethodPost, ghRepoPath(ref, "/issues"), body)
	})

	r.Register("github.updateIssue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number    int      `json:"number"`
			Title     *string  `json:"title"`
			Body      *string  `json:"body"`
			State     *string  `json:"state"`
			Labels    []string `json:"labels"`
			Assignees []string `json:"assignees"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		patch := map[string]any{}
		if p.Title != nil {
			patch["title"] = *p.Title
		}
		if p.Body != nil {
			patch["body"] = *p.Body
		}
		if p.State != nil {
			patch["state"] = *p.State
		}
		if p.Labels != nil {
			patch["labels"] = p.Labels
		}
		if p.Assignees != nil {
			patch["assignees"] = p.Assignees
		}
		return ghREST(ctx, http.MethodPatch, ghRepoPath(ref, fmt.Sprintf("/issues/%d", p.Number)), patch)
	})

	r.Register("github.addIssueComment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int    `json:"number"`
			Body   string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		if err := requireParam("body", p.Body); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPost, ghRepoPath(ref, fmt.Sprintf("/issues/%d/comments", p.Number)), map[string]any{"body": p.Body})
	})

	r.Register("github.listLabels", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodGet, ghRepoPath(ref, "/labels?per_page=100"), nil)
	})

	r.Register("github.listAssignableUsers", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodGet, ghRepoPath(ref, "/assignees?per_page=100"), nil)
	})

	r.Register("github.listWorkItems", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query    string `json:"query"`
			State    string `json:"state"`
			Page     int    `json:"page"`
			Limit    int    `json:"limit"`
			RepoID   string `json:"repoId"`
			RepoPath string `json:"repoPath"`
			Repo     string `json:"repo"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		hasLocalRepo := strings.TrimSpace(p.RepoID) != "" || strings.TrimSpace(p.RepoPath) != "" || strings.TrimSpace(p.Repo) != ""
		if hasNoRemoteRef(ref) && (hasLocalRepo || p.Query == "") {
			return emptyWorkItemsResponse(), nil
		}
		if p.Query != "" && !hasLocalRepo {
			q := url.Values{}
			q.Set("q", p.Query)
			if p.Page > 0 {
				q.Set("page", strconv.Itoa(p.Page))
			}
			return ghREST(ctx, http.MethodGet, "/search/issues?"+q.Encode(), nil)
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		q := url.Values{}
		if p.State != "" {
			q.Set("state", p.State)
		}
		if p.Page > 0 {
			q.Set("page", strconv.Itoa(p.Page))
		}
		if p.Limit > 0 && p.Limit <= 100 {
			q.Set("per_page", strconv.Itoa(p.Limit))
		}
		var rawItems []map[string]any
		if p.Query != "" {
			sq := url.Values{}
			sq.Set("q", fmt.Sprintf("repo:%s/%s %s", ref.Owner, ref.Repo, p.Query))
			if p.Page > 0 {
				sq.Set("page", strconv.Itoa(p.Page))
			}
			_, raw, err := f.newGitHubClient(ctx)
			if err != nil {
				return nil, err
			}
			var searchOut struct {
				Items []map[string]any `json:"items"`
			}
			if _, err := raw.DoJSON(ctx, http.MethodGet, "/search/issues?"+sq.Encode(), nil, &searchOut); err != nil {
				return nil, mapIntegrationErr(err)
			}
			rawItems = searchOut.Items
		} else {
			path := ghRepoPath(ref, "/issues")
			if enc := q.Encode(); enc != "" {
				path += "?" + enc
			}
			_, raw, err := f.newGitHubClient(ctx)
			if err != nil {
				return nil, err
			}
			if _, err := raw.DoJSON(ctx, http.MethodGet, path, nil, &rawItems); err != nil {
				return nil, mapIntegrationErr(err)
			}
		}
		host := ref.Host
		if host == "" {
			host = "github.com"
		}
		items := make([]map[string]any, 0, len(rawItems))
		for _, ri := range rawItems {
			items = append(items, formatGitHubWorkItemFromREST(ri, host))
		}
		repoIdentity := map[string]any{"owner": ref.Owner, "repo": ref.Repo, "host": host}
		return map[string]any{
			"items": items,
			"sources": map[string]any{
				"issues":            repoIdentity,
				"prs":               repoIdentity,
				"originCandidate":   repoIdentity,
				"upstreamCandidate": nil,
			},
		}, nil
	})

	r.Register("github.countWorkItems", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query    string `json:"query"`
			RepoID   string `json:"repoId"`
			RepoPath string `json:"repoPath"`
			Repo     string `json:"repo"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		hasLocalRepo := strings.TrimSpace(p.RepoID) != "" || strings.TrimSpace(p.RepoPath) != "" || strings.TrimSpace(p.Repo) != ""
		if hasNoRemoteRef(ref) && hasLocalRepo {
			return 0, nil
		}
		q := p.Query
		if q == "" {
			if err := requireOwnerRepo(ref); err != nil {
				return nil, err
			}
			q = "repo:" + ref.Owner + "/" + ref.Repo + " is:open"
		} else if !hasNoRemoteRef(ref) && ref.Owner != "" && ref.Repo != "" {
			q = fmt.Sprintf("repo:%s/%s %s", ref.Owner, ref.Repo, q)
		}
		_, raw, err := f.newGitHubClient(ctx)
		if err != nil {
			return nil, err
		}
		var out struct {
			TotalCount int `json:"total_count"`
		}
		if _, err := raw.DoJSON(ctx, http.MethodGet, "/search/issues?per_page=1&q="+url.QueryEscape(q), nil, &out); err != nil {
			return nil, mapIntegrationErr(err)
		}
		return out.TotalCount, nil
	})

	for _, name := range []string{"github.workItem", "github.workItemByOwnerRepo", "github.workItemDetails"} {
		r.Register(name, func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
			var p struct {
				Number int `json:"number"`
			}
			if err := decodeParams(params, &p); err != nil {
				return nil, err
			}
			ref, err := f.resolveRepoRefParams(ctx, params)
			if err != nil {
				return nil, err
			}
			if err := requireOwnerRepo(ref); err != nil {
				return nil, err
			}
			return ghREST(ctx, http.MethodGet, ghRepoPath(ref, fmt.Sprintf("/issues/%d", p.Number)), nil)
		})
	}

	r.Register("github.prForBranch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Branch string `json:"branch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if hasNoRemoteRef(ref) {
			return nil, nil
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		gc, _, err := f.newGitHubClient(ctx)
		if err != nil {
			return nil, err
		}
		pr, err := gc.FindPullRequestByBranch(ctx, ref, p.Branch)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if pr == nil {
			return nil, nil
		}
		return formatGitHubPRInfo(pr), nil
	})

	r.Register("github.prChecks", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number   int `json:"number"`
			PRNumber int `json:"prNumber"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		num := p.Number
		if num == 0 {
			num = p.PRNumber
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		gc, _, err := f.newGitHubClient(ctx)
		if err != nil {
			return nil, err
		}
		checks, err := gc.ListCheckRuns(ctx, ref, num)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"checks": checks}, nil
	})

	r.Register("github.prCheckDetails", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CheckRunID int64 `json:"checkRunId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodGet, ghRepoPath(ref, fmt.Sprintf("/check-runs/%d", p.CheckRunID)), nil)
	})

	r.Register("github.rerunPRChecks", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RunID  int64 `json:"runId"`
			Failed bool  `json:"failedOnly"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		suffix := fmt.Sprintf("/actions/runs/%d/rerun", p.RunID)
		if p.Failed {
			suffix = fmt.Sprintf("/actions/runs/%d/rerun-failed-jobs", p.RunID)
		}
		return ghREST(ctx, http.MethodPost, ghRepoPath(ref, suffix), nil)
	})

	r.Register("github.prComments", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int `json:"number"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		gc, _, err := f.newGitHubClient(ctx)
		if err != nil {
			return nil, err
		}
		comments, err := gc.ListComments(ctx, ref, p.Number)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"comments": comments}, nil
	})

	r.Register("github.prFileContents", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Path string `json:"path"`
			Ref  string `json:"ref"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		path := ghRepoPath(ref, "/contents/"+strings.TrimPrefix(p.Path, "/"))
		if p.Ref != "" {
			path += "?ref=" + url.QueryEscape(p.Ref)
		}
		return ghREST(ctx, http.MethodGet, path, nil)
	})

	r.Register("github.addPRReviewComment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number   int    `json:"number"`
			Body     string `json:"body"`
			CommitID string `json:"commitId"`
			Path     string `json:"path"`
			Line     int    `json:"line"`
			Side     string `json:"side"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		payload := map[string]any{"body": p.Body, "commit_id": p.CommitID, "path": p.Path, "line": p.Line}
		if p.Side != "" {
			payload["side"] = p.Side
		}
		return ghREST(ctx, http.MethodPost, ghRepoPath(ref, fmt.Sprintf("/pulls/%d/comments", p.Number)), payload)
	})

	r.Register("github.addPRReviewCommentReply", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number    int    `json:"number"`
			CommentID int64  `json:"commentId"`
			Body      string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPost, ghRepoPath(ref, fmt.Sprintf("/pulls/%d/comments/%d/replies", p.Number, p.CommentID)), map[string]any{"body": p.Body})
	})

	r.Register("github.setPRCommentReaction", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CommentID int64  `json:"commentId"`
			Content   string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPost, ghRepoPath(ref, fmt.Sprintf("/pulls/comments/%d/reactions", p.CommentID)), map[string]any{"content": p.Content})
	})

	r.Register("github.resolveReviewThread", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ThreadID string `json:"threadId"`
			Resolve  *bool  `json:"resolve"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("threadId", p.ThreadID); err != nil {
			return nil, err
		}
		resolve := true
		if p.Resolve != nil {
			resolve = *p.Resolve
		}
		q := `mutation($id:ID!){resolveReviewThread(input:{threadId:$id}){thread{id isResolved}}}`
		if !resolve {
			q = `mutation($id:ID!){unresolveReviewThread(input:{threadId:$id}){thread{id isResolved}}}`
		}
		return ghGQL(ctx, q, map[string]any{"id": p.ThreadID})
	})

	r.Register("github.setPRFileViewed", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PullRequestID string `json:"pullRequestId"`
			Path          string `json:"path"`
			Viewed        *bool  `json:"viewed"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		viewed := true
		if p.Viewed != nil {
			viewed = *p.Viewed
		}
		q := `mutation($pr:ID!,$path:String!){markFileAsViewed(input:{pullRequestId:$pr,path:$path}){pullRequest{id}}}`
		if !viewed {
			q = `mutation($pr:ID!,$path:String!){unmarkFileAsViewed(input:{pullRequestId:$pr,path:$path}){pullRequest{id}}}`
		}
		return ghGQL(ctx, q, map[string]any{"pr": p.PullRequestID, "path": p.Path})
	})

	r.Register("github.markPRDraft", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PullRequestID string `json:"pullRequestId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ghGQL(ctx, `mutation($id:ID!){convertPullRequestToDraft(input:{pullRequestId:$id}){pullRequest{id isDraft}}}`, map[string]any{"id": p.PullRequestID})
	})

	r.Register("github.markPRReadyForReview", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PullRequestID string `json:"pullRequestId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ghGQL(ctx, `mutation($id:ID!){markPullRequestReadyForReview(input:{pullRequestId:$id}){pullRequest{id isDraft}}}`, map[string]any{"id": p.PullRequestID})
	})

	r.Register("github.setPRAutoMerge", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PullRequestID string `json:"pullRequestId"`
			Enabled       *bool  `json:"enabled"`
			MergeMethod   string `json:"mergeMethod"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		enabled := true
		if p.Enabled != nil {
			enabled = *p.Enabled
		}
		if !enabled {
			return ghGQL(ctx, `mutation($id:ID!){disablePullRequestAutoMerge(input:{pullRequestId:$id}){pullRequest{id}}}`, map[string]any{"id": p.PullRequestID})
		}
		method := strings.ToUpper(p.MergeMethod)
		if method == "" {
			method = "SQUASH"
		}
		return ghGQL(ctx, `mutation($id:ID!,$m:PullRequestMergeMethod){enablePullRequestAutoMerge(input:{pullRequestId:$id,mergeMethod:$m}){pullRequest{id}}}`, map[string]any{"id": p.PullRequestID, "m": method})
	})

	r.Register("github.mergePR", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number      int    `json:"number"`
			MergeMethod string `json:"mergeMethod"`
			CommitTitle string `json:"commitTitle"`
			SHA         string `json:"sha"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		body := map[string]any{}
		if p.MergeMethod != "" {
			body["merge_method"] = p.MergeMethod
		}
		if p.CommitTitle != "" {
			body["commit_title"] = p.CommitTitle
		}
		if p.SHA != "" {
			body["sha"] = p.SHA
		}
		return ghREST(ctx, http.MethodPut, ghRepoPath(ref, fmt.Sprintf("/pulls/%d/merge", p.Number)), body)
	})

	r.Register("github.requestPRReviewers", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number        int      `json:"number"`
			Reviewers     []string `json:"reviewers"`
			TeamReviewers []string `json:"teamReviewers"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPost, ghRepoPath(ref, fmt.Sprintf("/pulls/%d/requested_reviewers", p.Number)), map[string]any{
			"reviewers":      p.Reviewers,
			"team_reviewers": p.TeamReviewers,
		})
	})

	r.Register("github.removePRReviewers", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number        int      `json:"number"`
			Reviewers     []string `json:"reviewers"`
			TeamReviewers []string `json:"teamReviewers"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodDelete, ghRepoPath(ref, fmt.Sprintf("/pulls/%d/requested_reviewers", p.Number)), map[string]any{
			"reviewers":      p.Reviewers,
			"team_reviewers": p.TeamReviewers,
		})
	})

	r.Register("github.updatePR", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int     `json:"number"`
			Title  *string `json:"title"`
			Body   *string `json:"body"`
			State  *string `json:"state"`
			Base   *string `json:"base"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		patch := map[string]any{}
		if p.Title != nil {
			patch["title"] = *p.Title
		}
		if p.Body != nil {
			patch["body"] = *p.Body
		}
		if p.State != nil {
			patch["state"] = *p.State
		}
		if p.Base != nil {
			patch["base"] = *p.Base
		}
		return ghREST(ctx, http.MethodPatch, ghRepoPath(ref, fmt.Sprintf("/pulls/%d", p.Number)), patch)
	})

	r.Register("github.updatePRState", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int    `json:"number"`
			State  string `json:"state"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPatch, ghRepoPath(ref, fmt.Sprintf("/pulls/%d", p.Number)), map[string]any{"state": p.State})
	})

	r.Register("github.updatePRTitle", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int    `json:"number"`
			Title  string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPatch, ghRepoPath(ref, fmt.Sprintf("/pulls/%d", p.Number)), map[string]any{"title": p.Title})
	})

	r.Register("github.uploadAttachment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		if _, _, err := f.newGitHubClient(ctx); err != nil {
			return nil, err
		}
		var p struct {
			Filename    string `json:"filename"`
			ContentType string `json:"contentType"`
			DataBase64  string `json:"dataBase64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("filename", p.Filename); err != nil {
			return nil, err
		}
		return nil, contracts.NewCodedError("unsupported_operation", "GitHub user attachment upload requires web session credentials", map[string]string{"provider": "github"}, contracts.ErrUnavailable)
	})

	// GitHub Projects v2 & slug-based helpers (16 methods)
	r.Register("github.project.listAccessible", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return ghGQL(ctx, `query{viewer{projectsV2(first:50){nodes{id number title url}}}}`, nil)
	})
	r.Register("github.project.resolveRef", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Owner  string `json:"owner"`
			Number int    `json:"number"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ghGQL(ctx, `query($owner:String!,$num:Int!){organization(login:$owner){projectV2(number:$num){id number title url}}}`, map[string]any{"owner": p.Owner, "num": p.Number})
	})
	r.Register("github.project.listViews", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ProjectID string `json:"projectId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ghGQL(ctx, `query($id:ID!){node(id:$id){...on ProjectV2{views(first:50){nodes{id name number layout}}}}}`, map[string]any{"id": p.ProjectID})
	})
	r.Register("github.project.viewTable", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ProjectID string `json:"projectId"`
			First     int    `json:"first"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.First <= 0 {
			p.First = 50
		}
		return ghGQL(ctx, `query($id:ID!,$first:Int!){node(id:$id){...on ProjectV2{items(first:$first){nodes{id content{...on Issue{number title state url}...on PullRequest{number title state url}}}}}}}`, map[string]any{"id": p.ProjectID, "first": p.First})
	})
	r.Register("github.project.updateItemField", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ProjectID string         `json:"projectId"`
			ItemID    string         `json:"itemId"`
			FieldID   string         `json:"fieldId"`
			Value     map[string]any `json:"value"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ghGQL(ctx, `mutation($project:ID!,$item:ID!,$field:ID!,$val:ProjectV2FieldValue!){updateProjectV2ItemFieldValue(input:{projectId:$project,itemId:$item,fieldId:$field,value:$val}){projectV2Item{id}}}`, map[string]any{"project": p.ProjectID, "item": p.ItemID, "field": p.FieldID, "val": p.Value})
	})
	r.Register("github.project.clearItemField", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ProjectID string `json:"projectId"`
			ItemID    string `json:"itemId"`
			FieldID   string `json:"fieldId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ghGQL(ctx, `mutation($project:ID!,$item:ID!,$field:ID!){clearProjectV2ItemFieldValue(input:{projectId:$project,itemId:$item,fieldId:$field}){projectV2Item{id}}}`, map[string]any{"project": p.ProjectID, "item": p.ItemID, "field": p.FieldID})
	})
	r.Register("github.project.addIssueCommentBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int    `json:"number"`
			Body   string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPost, ghRepoPath(ref, fmt.Sprintf("/issues/%d/comments", p.Number)), map[string]any{"body": p.Body})
	})
	r.Register("github.project.updateIssueCommentBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CommentID int64  `json:"commentId"`
			Body      string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPatch, ghRepoPath(ref, fmt.Sprintf("/issues/comments/%d", p.CommentID)), map[string]any{"body": p.Body})
	})
	r.Register("github.project.deleteIssueCommentBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CommentID int64 `json:"commentId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodDelete, ghRepoPath(ref, fmt.Sprintf("/issues/comments/%d", p.CommentID)), nil)
	})
	r.Register("github.project.listAssignableUsersBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodGet, ghRepoPath(ref, "/assignees?per_page=100"), nil)
	})
	r.Register("github.project.listLabelsBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodGet, ghRepoPath(ref, "/labels?per_page=100"), nil)
	})
	r.Register("github.project.listIssueTypesBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireParam("owner", ref.Owner); err != nil {
			return nil, err
		}
		return ghGQL(ctx, `query($owner:String!){organization(login:$owner){issueTypes(first:50){nodes{id name description}}}}`, map[string]any{"owner": ref.Owner})
	})
	r.Register("github.project.updateIssueBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int            `json:"number"`
			Patch  map[string]any `json:"patch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPatch, ghRepoPath(ref, fmt.Sprintf("/issues/%d", p.Number)), p.Patch)
	})
	r.Register("github.project.updateIssueTypeBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IssueID     string `json:"issueId"`
			IssueTypeID string `json:"issueTypeId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ghGQL(ctx, `mutation($issueId:ID!,$typeId:ID){updateIssueIssueType(input:{issueId:$issueId,issueTypeId:$typeId}){issue{id}}}`, map[string]any{"issueId": p.IssueID, "typeId": p.IssueTypeID})
	})
	r.Register("github.project.updatePullRequestBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int            `json:"number"`
			Patch  map[string]any `json:"patch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodPatch, ghRepoPath(ref, fmt.Sprintf("/pulls/%d", p.Number)), p.Patch)
	})
	r.Register("github.project.workItemDetailsBySlug", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Number int `json:"number"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if err := requireOwnerRepo(ref); err != nil {
			return nil, err
		}
		return ghREST(ctx, http.MethodGet, ghRepoPath(ref, fmt.Sprintf("/issues/%d", p.Number)), nil)
	})
}

// ============================================================================
// gitlab (22 methods)
// ============================================================================

func (f *integrationsFacade) registerGitLab(r *rpc.Router) {
	glREST := func(ctx context.Context, method, path string, body any) (any, error) {
		_, raw, err := f.newGitLabClient(ctx)
		if err != nil {
			return nil, err
		}
		var out any
		if _, err := raw.DoJSON(ctx, method, path, body, &out); err != nil {
			return nil, mapIntegrationErr(err)
		}
		return out, nil
	}

	r.Register("gitlab.diagnoseAuth", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		tok, err := f.getSecret("gitlab:token")
		if err != nil {
			return nil, err
		}
		base := f.loadBaseURL(ctx, settingKeyGitLabBaseURL, gl.DefaultBaseURL)
		if tok == "" {
			return map[string]any{"configured": false, "baseUrl": base, "status": "auth_required"}, nil
		}
		user, err := glREST(ctx, http.MethodGet, "/user", nil)
		if err != nil {
			return map[string]any{"configured": true, "baseUrl": base, "status": "error", "error": err.Error()}, nil
		}
		return map[string]any{"configured": true, "baseUrl": base, "status": "ok", "user": user}, nil
	})

	r.Register("gitlab.rateLimit", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		_, raw, err := f.newGitLabClient(ctx)
		if err != nil {
			return nil, err
		}
		hdr, err := raw.DoJSON(ctx, http.MethodGet, "/version", nil, nil)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		rl := integrations.ParseRateLimitHeaders(hdr)
		return map[string]any{"limit": rl.Limit, "remaining": rl.Remaining, "hasRemaining": rl.HasRemain, "resetAt": rl.ResetAt}, nil
	})

	r.Register("gitlab.todos", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return glREST(ctx, http.MethodGet, "/todos", nil)
	})

	r.Register("gitlab.listIssues", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			State string `json:"state"`
			Page  int    `json:"page"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		gc, _, err := f.newGitLabClient(ctx)
		if err != nil {
			return nil, err
		}
		issues, err := gc.ListIssues(ctx, ref, p.State, p.Page)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"issues": issues}, nil
	})

	r.Register("gitlab.listWorkItems", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		if hasNoRemoteRef(ref) && strings.TrimSpace(ref.Project) == "" {
			return emptyWorkItemsResponse(), nil
		}
		return glREST(ctx, http.MethodGet, glProjectPath(ref, "/issues"), nil)
	})

	for _, name := range []string{"gitlab.workItemByPath", "gitlab.workItemDetails"} {
		r.Register(name, func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
			var p struct {
				IID int `json:"iid"`
			}
			if err := decodeParams(params, &p); err != nil {
				return nil, err
			}
			ref, err := parseRepoRefParams(params)
			if err != nil {
				return nil, err
			}
			return glREST(ctx, http.MethodGet, glProjectPath(ref, fmt.Sprintf("/issues/%d", p.IID)), nil)
		})
	}

	r.Register("gitlab.createIssue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Title       string   `json:"title"`
			Description string   `json:"description"`
			Labels      []string `json:"labels"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		body := map[string]any{"title": p.Title, "description": p.Description}
		if len(p.Labels) > 0 {
			body["labels"] = strings.Join(p.Labels, ",")
		}
		return glREST(ctx, http.MethodPost, glProjectPath(ref, "/issues"), body)
	})

	r.Register("gitlab.updateIssue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID         int            `json:"iid"`
			Patch       map[string]any `json:"patch"`
			Title       *string        `json:"title"`
			Description *string        `json:"description"`
			StateEvent  *string        `json:"stateEvent"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		body := map[string]any{}
		for k, v := range p.Patch {
			body[k] = v
		}
		if p.Title != nil {
			body["title"] = *p.Title
		}
		if p.Description != nil {
			body["description"] = *p.Description
		}
		if p.StateEvent != nil {
			body["state_event"] = *p.StateEvent
		}
		return glREST(ctx, http.MethodPut, glProjectPath(ref, fmt.Sprintf("/issues/%d", p.IID)), body)
	})

	r.Register("gitlab.addIssueComment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID  int    `json:"iid"`
			Body string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodPost, glProjectPath(ref, fmt.Sprintf("/issues/%d/notes", p.IID)), map[string]any{"body": p.Body})
	})

	r.Register("gitlab.listLabels", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodGet, glProjectPath(ref, "/labels"), nil)
	})

	r.Register("gitlab.listAssignableUsers", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodGet, glProjectPath(ref, "/members/all"), nil)
	})

	r.Register("gitlab.listMRs", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			State      string `json:"state"`
			HeadBranch string `json:"headBranch"`
			BaseBranch string `json:"baseBranch"`
			Page       int    `json:"page"`
			PerPage    int    `json:"perPage"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		gc, _, err := f.newGitLabClient(ctx)
		if err != nil {
			return nil, err
		}
		prs, err := gc.ListPullRequests(ctx, ref, integrations.ListPRsOptions{
			State: p.State, HeadBranch: p.HeadBranch, BaseBranch: p.BaseBranch, Page: p.Page, PerPage: p.PerPage,
		})
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"mergeRequests": prs}, nil
	})

	r.Register("gitlab.addMRComment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID  int    `json:"iid"`
			Body string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodPost, glProjectPath(ref, fmt.Sprintf("/merge_requests/%d/notes", p.IID)), map[string]any{"body": p.Body})
	})

	r.Register("gitlab.addMRInlineComment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID      int            `json:"iid"`
			Body     string         `json:"body"`
			Position map[string]any `json:"position"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodPost, glProjectPath(ref, fmt.Sprintf("/merge_requests/%d/discussions", p.IID)), map[string]any{"body": p.Body, "position": p.Position})
	})

	r.Register("gitlab.resolveMRDiscussion", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID          int    `json:"iid"`
			DiscussionID string `json:"discussionId"`
			Resolved     *bool  `json:"resolved"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		resolved := true
		if p.Resolved != nil {
			resolved = *p.Resolved
		}
		return glREST(ctx, http.MethodPut, glProjectPath(ref, fmt.Sprintf("/merge_requests/%d/discussions/%s", p.IID, url.PathEscape(p.DiscussionID))), map[string]any{"resolved": resolved})
	})

	r.Register("gitlab.mergeMR", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID                int  `json:"iid"`
			Squash             bool `json:"squash"`
			ShouldRemoveSource bool `json:"shouldRemoveSourceBranch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodPut, glProjectPath(ref, fmt.Sprintf("/merge_requests/%d/merge", p.IID)), map[string]any{
			"squash":                      p.Squash,
			"should_remove_source_branch": p.ShouldRemoveSource,
		})
	})

	r.Register("gitlab.updateMR", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID   int            `json:"iid"`
			Patch map[string]any `json:"patch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodPut, glProjectPath(ref, fmt.Sprintf("/merge_requests/%d", p.IID)), p.Patch)
	})

	r.Register("gitlab.updateMRState", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID        int    `json:"iid"`
			StateEvent string `json:"stateEvent"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodPut, glProjectPath(ref, fmt.Sprintf("/merge_requests/%d", p.IID)), map[string]any{"state_event": p.StateEvent})
	})

	r.Register("gitlab.updateMRReviewers", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IID         int   `json:"iid"`
			ReviewerIDs []int `json:"reviewerIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodPut, glProjectPath(ref, fmt.Sprintf("/merge_requests/%d", p.IID)), map[string]any{"reviewer_ids": p.ReviewerIDs})
	})

	r.Register("gitlab.jobTrace", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			JobID int64 `json:"jobId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		_, raw, err := f.newGitLabClient(ctx)
		if err != nil {
			return nil, err
		}
		data, _, err := raw.DoRaw(ctx, http.MethodGet, glProjectPath(ref, fmt.Sprintf("/jobs/%d/trace", p.JobID)), nil, "")
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"jobId": p.JobID, "trace": string(data)}, nil
	})

	r.Register("gitlab.retryJob", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			JobID int64 `json:"jobId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := parseRepoRefParams(params)
		if err != nil {
			return nil, err
		}
		return glREST(ctx, http.MethodPost, glProjectPath(ref, fmt.Sprintf("/jobs/%d/retry", p.JobID)), nil)
	})
}

// ============================================================================
// bitbucket (3 methods)
// ============================================================================

func (f *integrationsFacade) registerBitbucket(r *rpc.Router) {
	r.Register("bitbucket.status", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var cfg bitbucketConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyBitbucket, &cfg)
		tok, _ := f.getSecret("bitbucket:token")
		return map[string]any{
			"connected": cfg.Connected && tok != "",
			"hasToken":  tok != "",
			"baseUrl":   cfg.BaseURL,
			"username":  cfg.Username,
			"workspace": cfg.Workspace,
			"updatedAt": cfg.UpdatedAt,
		}, nil
	})

	r.Register("bitbucket.connect", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Token     string `json:"token"`
			AppPass   string `json:"appPassword"`
			BaseURL   string `json:"baseUrl"`
			Username  string `json:"username"`
			Workspace string `json:"workspace"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		secret := p.Token
		if secret == "" {
			secret = p.AppPass
		}
		if err := requireParam("token", secret); err != nil {
			return nil, err
		}
		if err := f.setSecret("bitbucket:token", secret); err != nil {
			return nil, err
		}
		base := p.BaseURL
		if base == "" {
			base = bitbucket.DefaultBaseURL
		}
		cfg := bitbucketConfig{
			Connected: true,
			BaseURL:   strings.TrimRight(base, "/"),
			Username:  p.Username,
			Workspace: p.Workspace,
			UpdatedAt: nowRFC3339(),
		}
		if err := f.saveJSONSetting(ctx, settingKeyBitbucket, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"connected": true, "baseUrl": cfg.BaseURL, "username": cfg.Username, "workspace": cfg.Workspace}, nil
	})

	r.Register("bitbucket.disconnect", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if err := f.deleteSecret("bitbucket:token"); err != nil {
			return nil, err
		}
		cfg := bitbucketConfig{Connected: false, UpdatedAt: nowRFC3339()}
		if err := f.saveJSONSetting(ctx, settingKeyBitbucket, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"connected": false}, nil
	})
}

// ============================================================================
// hostedReview (5 methods)
// ============================================================================

func (f *integrationsFacade) requireProviderToken(ctx context.Context, kind integrations.ForgeKind) (string, error) {
	pn, tk := f.providerTokenKey(kind)
	tok, err := f.getSecret(tk)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(tok) == "" && kind == integrations.ForgeGitHub && f.ghCLITokenFallback != nil {
		if fbTok, fbErr := f.ghCLITokenFallback(ctx); fbErr == nil && strings.TrimSpace(fbTok) != "" {
			tok = strings.TrimSpace(fbTok)
		}
	}
	if strings.TrimSpace(tok) == "" {
		return "", authRequiredError(pn, "no access token stored in keyring")
	}
	return tok, nil
}

func (f *integrationsFacade) registerHostedReview(r *rpc.Router) {
	r.Register("hostedReview.detectProvider", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if err := requireParam("host", ref.Host); err != nil {
			return nil, err
		}
		svc := f.newHostedReviewService(ctx)
		prov, err := svc.ProviderForHost(ref.Host)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{
			"provider": string(prov.Kind()),
			"host":     ref.Host,
			"owner":    ref.Owner,
			"repo":     ref.Repo,
			"project":  ref.Project,
		}, nil
	})

	r.Register("hostedReview.forBranch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Branch            string `json:"branch"`
			RepoPath          string `json:"repoPath"`
			ForceRefresh      bool   `json:"forceRefresh"`
			ReportReadOutcome bool   `json:"reportReadOutcome"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		emptyReply := func() any {
			if p.ReportReadOutcome {
				return map[string]any{"review": nil, "readOutcome": "cached"}
			}
			return nil
		}
		if hasNoRemoteRef(ref) || strings.TrimSpace(ref.Host) == "" {
			return emptyReply(), nil
		}
		if err := requireParam("branch", p.Branch); err != nil {
			return nil, err
		}
		svc := f.newHostedReviewService(ctx)
		prov, err := svc.ProviderForHost(ref.Host)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if _, err := f.requireProviderToken(ctx, prov.Kind()); err != nil {
			return nil, err
		}
		scope := hostedreview.RepoScope(p.RepoPath, f.d.cfg.HostID)
		pr, err := svc.LookupBranchPR(ctx, scope, ref, p.Branch, p.ForceRefresh)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if pr == nil {
			return emptyReply(), nil
		}
		if p.ReportReadOutcome {
			return map[string]any{"review": formatGitHubPRInfo(pr), "readOutcome": "fetched"}, nil
		}
		return map[string]any{"provider": string(prov.Kind()), "pullRequest": pr}, nil
	})

	r.Register("hostedReview.getCreationEligibility", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Branch             string `json:"branch"`
			RepoPath           string `json:"repoPath"`
			HasUnpushedCommits bool   `json:"hasUnpushedCommits"`
			IsDirty            bool   `json:"isDirty"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Branch == "" || p.IsDirty || p.HasUnpushedCommits {
			svc := f.newHostedReviewService(ctx)
			elig, err := svc.CheckCreationEligibility(ctx, "", integrations.RepoRef{}, p.Branch, p.HasUnpushedCommits, p.IsDirty)
			if err != nil {
				return nil, mapIntegrationErr(err)
			}
			return elig, nil
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if strings.TrimSpace(ref.Host) == "" {
			return hostedreview.CreationEligibility{Eligible: false, Reason: "unsupported_provider"}, nil
		}
		svc := f.newHostedReviewService(ctx)
		prov, err := svc.ProviderForHost(ref.Host)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if _, err := f.requireProviderToken(ctx, prov.Kind()); err != nil {
			return nil, err
		}
		scope := hostedreview.RepoScope(p.RepoPath, f.d.cfg.HostID)
		elig, err := svc.CheckCreationEligibility(ctx, scope, ref, p.Branch, p.HasUnpushedCommits, p.IsDirty)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return elig, nil
	})

	r.Register("hostedReview.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Title       string `json:"title"`
			Body        string `json:"body"`
			HeadBranch  string `json:"headBranch"`
			BaseBranch  string `json:"baseBranch"`
			Draft       bool   `json:"draft"`
			StackParent int    `json:"stackParent"`
			RepoPath    string `json:"repoPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if err := requireParam("title", p.Title); err != nil {
			return nil, err
		}
		if err := requireParam("headBranch", p.HeadBranch); err != nil {
			return nil, err
		}
		svc := f.newHostedReviewService(ctx)
		prov, err := svc.ProviderForHost(ref.Host)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if _, err := f.requireProviderToken(ctx, prov.Kind()); err != nil {
			return nil, err
		}
		scope := hostedreview.RepoScope(p.RepoPath, f.d.cfg.HostID)
		svc.InvalidateScope(scope)
		pr, err := prov.CreatePullRequest(ctx, ref, integrations.CreatePRInput{
			Title: p.Title, Body: p.Body, HeadBranch: p.HeadBranch, BaseBranch: p.BaseBranch, Draft: p.Draft, StackParent: p.StackParent,
		})
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		svc.InvalidateScope(scope)
		return pr, nil
	})

	r.Register("hostedReview.createStacked", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BaseBranch string                   `json:"baseBranch"`
			RepoPath   string                   `json:"repoPath"`
			Stack      []hostedreview.StackSpec `json:"stack"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref, err := f.resolveRepoRefParams(ctx, params)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		svc := f.newHostedReviewService(ctx)
		prov, err := svc.ProviderForHost(ref.Host)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		if _, err := f.requireProviderToken(ctx, prov.Kind()); err != nil {
			return nil, err
		}
		scope := hostedreview.RepoScope(p.RepoPath, f.d.cfg.HostID)
		created, err := svc.CreateStackedReviews(ctx, scope, ref, p.BaseBranch, p.Stack)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"pullRequests": created}, nil
	})
}

// ============================================================================
// linear (43 methods)
// ============================================================================

func (f *integrationsFacade) registerLinear(r *rpc.Router) {
	linGQL := func(ctx context.Context, query string, vars map[string]any) (any, error) {
		lc, err := f.newLinearClient(ctx)
		if err != nil {
			return nil, err
		}
		var out any
		if err := lc.DoGraphQL(ctx, query, vars, &out); err != nil {
			return nil, mapIntegrationErr(err)
		}
		return out, nil
	}

	r.Register("linear.status", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var cfg linearConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyLinear, &cfg)
		tok, _ := f.getSecret("linear:token")
		return map[string]any{
			"connected":      cfg.Connected && tok != "",
			"hasToken":       tok != "",
			"workspaceId":    cfg.WorkspaceID,
			"workspaceName":  cfg.WorkspaceName,
			"selectedTeamId": cfg.SelectedTeamID,
			"baseUrl":        cfg.BaseURL,
			"updatedAt":      cfg.UpdatedAt,
		}, nil
	})

	r.Register("linear.connect", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			APIKey        string `json:"apiKey"`
			Token         string `json:"token"`
			BaseURL       string `json:"baseUrl"`
			WorkspaceID   string `json:"workspaceId"`
			WorkspaceName string `json:"workspaceName"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		tok := p.Token
		if tok == "" {
			tok = p.APIKey
		}
		if err := requireParam("token", tok); err != nil {
			return nil, err
		}
		if err := f.setSecret("linear:token", tok); err != nil {
			return nil, err
		}
		base := p.BaseURL
		if base == "" {
			base = linear.DefaultBaseURL
		}
		cfg := linearConfig{
			Connected:     true,
			BaseURL:       base,
			WorkspaceID:   p.WorkspaceID,
			WorkspaceName: p.WorkspaceName,
			UpdatedAt:     nowRFC3339(),
		}
		if err := f.saveJSONSetting(ctx, settingKeyLinear, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"connected": true, "workspaceId": cfg.WorkspaceID, "workspaceName": cfg.WorkspaceName}, nil
	})

	r.Register("linear.disconnect", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if err := f.deleteSecret("linear:token"); err != nil {
			return nil, err
		}
		cfg := linearConfig{Connected: false, UpdatedAt: nowRFC3339()}
		if err := f.saveJSONSetting(ctx, settingKeyLinear, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"connected": false}, nil
	})

	r.Register("linear.selectWorkspace", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorkspaceID   string `json:"workspaceId"`
			WorkspaceName string `json:"workspaceName"`
			TeamID        string `json:"teamId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var cfg linearConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyLinear, &cfg)
		if p.WorkspaceID != "" {
			cfg.WorkspaceID = p.WorkspaceID
		}
		if p.WorkspaceName != "" {
			cfg.WorkspaceName = p.WorkspaceName
		}
		if p.TeamID != "" {
			cfg.SelectedTeamID = p.TeamID
		}
		cfg.UpdatedAt = nowRFC3339()
		if err := f.saveJSONSetting(ctx, settingKeyLinear, cfg); err != nil {
			return nil, err
		}
		return cfg, nil
	})

	r.Register("linear.testConnection", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		data, err := linGQL(ctx, `query{viewer{id name email}}`, nil)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "viewer": data}, nil
	})

	listTeamsHandler := func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		lc, err := f.newLinearClient(ctx)
		if err != nil {
			return nil, err
		}
		teams, err := lc.ListTeams(ctx)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"teams": teams}, nil
	}
	r.Register("linear.listTeams", listTeamsHandler)
	r.Register("linear.agentTeamList", listTeamsHandler)

	teamStatesHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TeamID string `json:"teamId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		lc, err := f.newLinearClient(ctx)
		if err != nil {
			return nil, err
		}
		states, err := lc.ListStates(ctx, p.TeamID)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"states": states}, nil
	}
	r.Register("linear.teamStates", teamStatesHandler)
	r.Register("linear.agentTeamStates", teamStatesHandler)

	teamLabelsHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TeamID string `json:"teamId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `query($id:String!){team(id:$id){labels{nodes{id name color}}}}`, map[string]any{"id": p.TeamID})
	}
	r.Register("linear.teamLabels", teamLabelsHandler)
	r.Register("linear.agentTeamLabels", teamLabelsHandler)

	teamMembersHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TeamID string `json:"teamId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `query($id:String!){team(id:$id){members{nodes{id name email}}}}`, map[string]any{"id": p.TeamID})
	}
	r.Register("linear.teamMembers", teamMembersHandler)
	r.Register("linear.agentTeamMembers", teamMembersHandler)

	listIssuesHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TeamKey string `json:"teamKey"`
			First   int    `json:"first"`
			After   string `json:"after"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		lc, err := f.newLinearClient(ctx)
		if err != nil {
			return nil, err
		}
		page, err := lc.ListIssues(ctx, p.TeamKey, p.First, p.After)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"issues": page.Issues, "pageInfo": page.PageInfo}, nil
	}
	r.Register("linear.listIssues", listIssuesHandler)
	r.Register("linear.agentIssueList", listIssuesHandler)
	r.Register("linear.mcpListIssues", listIssuesHandler)

	searchIssuesHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query string `json:"query"`
			First int    `json:"first"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.First <= 0 {
			p.First = 25
		}
		return linGQL(ctx, `query($term:String!,$first:Int!){searchIssues(term:$term,first:$first){nodes{id identifier title url state{id name type}}}}`, map[string]any{"term": p.Query, "first": p.First})
	}
	r.Register("linear.searchIssues", searchIssuesHandler)
	r.Register("linear.agentSearchIssues", searchIssuesHandler)

	getIssueHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string `json:"id"`
			Identifier string `json:"identifier"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := p.ID
		if id == "" {
			id = p.Identifier
		}
		if err := requireParam("id", id); err != nil {
			return nil, err
		}
		return linGQL(ctx, `query($id:String!){issue(id:$id){id identifier title description priority url state{id name type} team{id key name} comments{nodes{id body createdAt user{name}}}}}`, map[string]any{"id": id})
	}
	r.Register("linear.getIssue", getIssueHandler)
	r.Register("linear.issueContext", getIssueHandler)
	r.Register("linear.resolveCurrentIssue", getIssueHandler)

	createIssueHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TeamID      string   `json:"teamId"`
			Title       string   `json:"title"`
			Description string   `json:"description"`
			StateID     string   `json:"stateId"`
			Priority    int      `json:"priority"`
			LabelIDs    []string `json:"labelIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		input := map[string]any{"teamId": p.TeamID, "title": p.Title, "description": p.Description}
		if p.StateID != "" {
			input["stateId"] = p.StateID
		}
		if p.Priority > 0 {
			input["priority"] = p.Priority
		}
		if len(p.LabelIDs) > 0 {
			input["labelIds"] = p.LabelIDs
		}
		return linGQL(ctx, `mutation($input:IssueCreateInput!){issueCreate(input:$input){success issue{id identifier title url}}}`, map[string]any{"input": input})
	}
	r.Register("linear.createIssue", createIssueHandler)
	r.Register("linear.issueCreate", createIssueHandler)

	updateIssueHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string         `json:"id"`
			Input map[string]any `json:"input"`
			Title *string        `json:"title"`
			State string         `json:"stateId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		input := map[string]any{}
		for k, v := range p.Input {
			input[k] = v
		}
		if p.Title != nil {
			input["title"] = *p.Title
		}
		if p.State != "" {
			input["stateId"] = p.State
		}
		return linGQL(ctx, `mutation($id:String!,$input:IssueUpdateInput!){issueUpdate(id:$id,input:$input){success issue{id identifier title url}}}`, map[string]any{"id": p.ID, "input": input})
	}
	r.Register("linear.updateIssue", updateIssueHandler)
	r.Register("linear.saveIssue", updateIssueHandler)
	r.Register("linear.issueUpdateTask", updateIssueHandler)

	r.Register("linear.issueSetState", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID      string `json:"id"`
			StateID string `json:"stateId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `mutation($id:String!,$stateId:String!){issueUpdate(id:$id,input:{stateId:$stateId}){success issue{id state{id name}}}}`, map[string]any{"id": p.ID, "stateId": p.StateID})
	})

	r.Register("linear.issueComments", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IssueID string `json:"issueId"`
			ID      string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := p.IssueID
		if id == "" {
			id = p.ID
		}
		lc, err := f.newLinearClient(ctx)
		if err != nil {
			return nil, err
		}
		comments, err := lc.ListComments(ctx, id)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"comments": comments}, nil
	})

	addCommentHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IssueID string `json:"issueId"`
			Body    string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `mutation($issueId:String!,$body:String!){commentCreate(input:{issueId:$issueId,body:$body}){success comment{id body createdAt}}}`, map[string]any{"issueId": p.IssueID, "body": p.Body})
	}
	r.Register("linear.addIssueComment", addCommentHandler)
	r.Register("linear.issueAddComment", addCommentHandler)

	r.Register("linear.commentEdit", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Body string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `mutation($id:String!,$body:String!){commentUpdate(id:$id,input:{body:$body}){success comment{id body}}}`, map[string]any{"id": p.ID, "body": p.Body})
	})

	r.Register("linear.commentDelete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `mutation($id:String!){commentDelete(id:$id){success}}`, map[string]any{"id": p.ID})
	})

	r.Register("linear.issueAttachLink", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IssueID string `json:"issueId"`
			URL     string `json:"url"`
			Title   string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `mutation($input:AttachmentCreateInput!){attachmentCreate(input:$input){success attachment{id url title}}}`, map[string]any{"input": map[string]any{"issueId": p.IssueID, "url": p.URL, "title": p.Title}})
	})

	r.Register("linear.issueRelationWrite", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IssueID        string `json:"issueId"`
			RelatedIssueID string `json:"relatedIssueId"`
			Type           string `json:"type"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		relType := p.Type
		if relType == "" {
			relType = "related"
		}
		return linGQL(ctx, `mutation($input:IssueRelationCreateInput!){issueRelationCreate(input:$input){success issueRelation{id type}}}`, map[string]any{"input": map[string]any{"issueId": p.IssueID, "relatedIssueId": p.RelatedIssueID, "type": relType}})
	})

	listProjectsHandler := func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return linGQL(ctx, `query{projects(first:50){nodes{id name state url}}}`, nil)
	}
	r.Register("linear.listProjects", listProjectsHandler)
	r.Register("linear.agentProjectList", listProjectsHandler)

	r.Register("linear.getProject", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `query($id:String!){project(id:$id){id name description state url}}`, map[string]any{"id": p.ID})
	})

	r.Register("linear.createProject", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name    string   `json:"name"`
			TeamIDs []string `json:"teamIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `mutation($input:ProjectCreateInput!){projectCreate(input:$input){success project{id name url}}}`, map[string]any{"input": map[string]any{"name": p.Name, "teamIds": p.TeamIDs}})
	})

	r.Register("linear.listProjectIssues", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ProjectID string `json:"projectId"`
			First     int    `json:"first"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.First <= 0 {
			p.First = 50
		}
		return linGQL(ctx, `query($id:String!,$first:Int!){project(id:$id){issues(first:$first){nodes{id identifier title url state{id name type}}}}}`, map[string]any{"id": p.ProjectID, "first": p.First})
	})

	r.Register("linear.listCustomViews", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return linGQL(ctx, `query{customViews(first:50){nodes{id name description}}}`, nil)
	})
	r.Register("linear.getCustomView", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `query($id:String!){customView(id:$id){id name description filterData}}`, map[string]any{"id": p.ID})
	})
	r.Register("linear.listCustomViewIssues", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			First int    `json:"first"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.First <= 0 {
			p.First = 50
		}
		return linGQL(ctx, `query($id:String!,$first:Int!){customView(id:$id){issues(first:$first){nodes{id identifier title url state{id name type}}}}}`, map[string]any{"id": p.ID, "first": p.First})
	})
	r.Register("linear.listCustomViewProjects", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return linGQL(ctx, `query($id:String!){customView(id:$id){projects(first:50){nodes{id name state url}}}}`, map[string]any{"id": p.ID})
	})
}

// ============================================================================
// jira (28 methods)
// ============================================================================

func (f *integrationsFacade) registerJira(r *rpc.Router) {
	jiraREST := func(ctx context.Context, method, suffix string, body any) (any, error) {
		_, raw, cfg, err := f.newJiraClient(ctx)
		if err != nil {
			return nil, err
		}
		ver := cfg.APIVersion
		if ver == "" {
			ver = "3"
		}
		var out any
		if _, err := raw.DoJSON(ctx, method, "/rest/api/"+ver+suffix, body, &out); err != nil {
			return nil, mapIntegrationErr(err)
		}
		return out, nil
	}

	statusHandler := func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var cfg jiraConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyJira, &cfg)
		tok, _ := f.getSecret("jira:token")
		return map[string]any{
			"connected":  cfg.Connected && tok != "",
			"hasToken":   tok != "",
			"baseUrl":    cfg.BaseURL,
			"siteId":     cfg.SiteID,
			"siteUrl":    cfg.SiteURL,
			"siteName":   cfg.SiteName,
			"email":      cfg.Email,
			"apiVersion": cfg.APIVersion,
			"updatedAt":  cfg.UpdatedAt,
		}, nil
	}
	r.Register("jira.status", statusHandler)
	r.Register("jira.readStatus", statusHandler)

	r.Register("jira.connect", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Token      string `json:"token"`
			APIToken   string `json:"apiToken"`
			BaseURL    string `json:"baseUrl"`
			SiteURL    string `json:"siteUrl"`
			SiteID     string `json:"siteId"`
			SiteName   string `json:"siteName"`
			Email      string `json:"email"`
			APIVersion string `json:"apiVersion"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		tok := p.Token
		if tok == "" {
			tok = p.APIToken
		}
		if err := requireParam("token", tok); err != nil {
			return nil, err
		}
		if err := f.setSecret("jira:token", tok); err != nil {
			return nil, err
		}
		base := p.BaseURL
		if base == "" {
			base = p.SiteURL
		}
		ver := p.APIVersion
		if ver == "" {
			ver = "3"
		}
		cfg := jiraConfig{
			Connected:  true,
			BaseURL:    strings.TrimRight(base, "/"),
			SiteID:     p.SiteID,
			SiteURL:    strings.TrimRight(p.SiteURL, "/"),
			SiteName:   p.SiteName,
			Email:      p.Email,
			APIVersion: ver,
			UpdatedAt:  nowRFC3339(),
		}
		if err := f.saveJSONSetting(ctx, settingKeyJira, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"connected": true, "baseUrl": cfg.BaseURL, "siteId": cfg.SiteID, "siteName": cfg.SiteName}, nil
	})

	r.Register("jira.disconnect", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if err := f.deleteSecret("jira:token"); err != nil {
			return nil, err
		}
		cfg := jiraConfig{Connected: false, UpdatedAt: nowRFC3339()}
		if err := f.saveJSONSetting(ctx, settingKeyJira, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"connected": false}, nil
	})

	r.Register("jira.selectSite", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SiteID   string `json:"siteId"`
			SiteURL  string `json:"siteUrl"`
			SiteName string `json:"siteName"`
			CloudID  string `json:"cloudId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var cfg jiraConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyJira, &cfg)
		if p.SiteID != "" {
			cfg.SiteID = p.SiteID
		}
		if p.SiteURL != "" {
			cfg.SiteURL = strings.TrimRight(p.SiteURL, "/")
			cfg.BaseURL = cfg.SiteURL
		}
		if p.SiteName != "" {
			cfg.SiteName = p.SiteName
		}
		if p.CloudID != "" {
			cfg.CloudID = p.CloudID
		}
		cfg.UpdatedAt = nowRFC3339()
		if err := f.saveJSONSetting(ctx, settingKeyJira, cfg); err != nil {
			return nil, err
		}
		return cfg, nil
	})

	r.Register("jira.testConnection", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		me, err := jiraREST(ctx, http.MethodGet, "/myself", nil)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "myself": me}, nil
	})

	getIssueHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
			ID  string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := p.Key
		if key == "" {
			key = p.ID
		}
		if err := requireParam("key", key); err != nil {
			return nil, err
		}
		jc, _, _, err := f.newJiraClient(ctx)
		if err != nil {
			return nil, err
		}
		it, err := jc.GetIssue(ctx, key)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return it, nil
	}
	r.Register("jira.getIssue", getIssueHandler)
	r.Register("jira.getIssueStream", getIssueHandler)

	searchHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			JQL        string `json:"jql"`
			StartAt    int    `json:"startAt"`
			MaxResults int    `json:"maxResults"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		jc, _, _, err := f.newJiraClient(ctx)
		if err != nil {
			return nil, err
		}
		res, err := jc.SearchJQL(ctx, p.JQL, p.StartAt, p.MaxResults)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return res, nil
	}
	r.Register("jira.searchIssues", searchHandler)
	r.Register("jira.listIssues", searchHandler)

	r.Register("jira.createIssue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Fields map[string]any `json:"fields"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return jiraREST(ctx, http.MethodPost, "/issue", map[string]any{"fields": p.Fields})
	})

	r.Register("jira.updateIssue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key          string         `json:"key"`
			Fields       map[string]any `json:"fields"`
			TransitionID string         `json:"transitionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.TransitionID != "" {
			jc, _, _, err := f.newJiraClient(ctx)
			if err != nil {
				return nil, err
			}
			if err := jc.TransitionIssue(ctx, p.Key, p.TransitionID); err != nil {
				return nil, mapIntegrationErr(err)
			}
		}
		if len(p.Fields) > 0 {
			return jiraREST(ctx, http.MethodPut, "/issue/"+url.PathEscape(p.Key), map[string]any{"fields": p.Fields})
		}
		return map[string]any{"ok": true, "key": p.Key}, nil
	})

	r.Register("jira.listTransitions", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		jc, _, _, err := f.newJiraClient(ctx)
		if err != nil {
			return nil, err
		}
		ts, err := jc.ListTransitions(ctx, p.Key)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"transitions": ts}, nil
	})

	commentsHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return jiraREST(ctx, http.MethodGet, "/issue/"+url.PathEscape(p.Key)+"/comment", nil)
	}
	r.Register("jira.issueComments", commentsHandler)
	r.Register("jira.issueCommentsStream", commentsHandler)

	r.Register("jira.addIssueComment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key  string `json:"key"`
			Body any    `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return jiraREST(ctx, http.MethodPost, "/issue/"+url.PathEscape(p.Key)+"/comment", map[string]any{"body": p.Body})
	})

	r.Register("jira.attachmentImage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			URL string `json:"url"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("url", p.URL); err != nil {
			return nil, err
		}
		if _, err := integrations.ValidateOutboundURL(p.URL, integrations.DefaultURLGuardOptions()); err != nil {
			return nil, mapIntegrationErr(err)
		}
		jc, _, _, err := f.newJiraClient(ctx)
		if err != nil {
			return nil, err
		}
		data, ct, err := jc.FetchAttachmentImage(ctx, p.URL)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{
			"mimeType":   ct,
			"dataBase64": base64.StdEncoding.EncodeToString(data),
			"size":       len(data),
		}, nil
	})

	r.Register("jira.listProjects", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return jiraREST(ctx, http.MethodGet, "/project/search", nil)
	})
	r.Register("jira.listIssueTypes", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return jiraREST(ctx, http.MethodGet, "/issuetype", nil)
	})
	r.Register("jira.listPriorities", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return jiraREST(ctx, http.MethodGet, "/priority", nil)
	})
	r.Register("jira.listCreateFields", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ProjectKey string `json:"projectKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		q := ""
		if p.ProjectKey != "" {
			q = "?projectKeys=" + url.QueryEscape(p.ProjectKey)
		}
		return jiraREST(ctx, http.MethodGet, "/issue/createmeta"+q, nil)
	})
	r.Register("jira.listFavouriteFilters", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		jc, _, _, err := f.newJiraClient(ctx)
		if err != nil {
			var cfg jiraConfig
			_, _ = f.loadJSONSetting(ctx, settingKeyJira, &cfg)
			return map[string]any{"filters": []jira.SavedFilter{}, "localOnly": true}, nil
		}
		out, err := jiraREST(ctx, http.MethodGet, "/filter/favourite", nil)
		if err != nil {
			return map[string]any{"filters": jc.ListFilters(), "localOnly": true}, nil
		}
		return out, nil
	})
	r.Register("jira.listAssignableUsers", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Project string `json:"project"`
			Query   string `json:"query"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		q := url.Values{}
		if p.Project != "" {
			q.Set("project", p.Project)
		}
		if p.Query != "" {
			q.Set("query", p.Query)
		}
		return jiraREST(ctx, http.MethodGet, "/user/assignable/search?"+q.Encode(), nil)
	})
	r.Register("jira.searchUsers", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query string `json:"query"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return jiraREST(ctx, http.MethodGet, "/user/search?query="+url.QueryEscape(p.Query), nil)
	})
	r.Register("jira.getProjectStatusOrder", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var cfg jiraConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyJira, &cfg)
		order := cfg.StatusOrder
		if len(order) == 0 {
			order = []string{"To Do", "In Progress", "In Review", "Done"}
		}
		return map[string]any{"statusOrder": order}, nil
	})

	r.Register("jira.lookupIssueSummary", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		f.mu.Lock()
		summary, ok := f.jiraSummaries[p.Key]
		f.mu.Unlock()
		return map[string]any{"key": p.Key, "summary": summary, "found": ok}, nil
	})

	r.Register("jira.generateIssueSummary", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("key", p.Key); err != nil {
			return nil, err
		}
		sumCtx, cancel := context.WithCancel(ctx)
		f.mu.Lock()
		if prev, ok := f.jiraSummaryCancels[p.Key]; ok {
			prev()
		}
		f.jiraSummaryCancels[p.Key] = cancel
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			delete(f.jiraSummaryCancels, p.Key)
			f.mu.Unlock()
			cancel()
		}()
		jc, _, _, err := f.newJiraClient(sumCtx)
		if err != nil {
			return nil, err
		}
		it, err := jc.GetIssue(sumCtx, p.Key)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		summary := fmt.Sprintf("%s [%s]: %s", it.Key, it.Status, it.Summary)
		f.mu.Lock()
		f.jiraSummaries[p.Key] = summary
		f.mu.Unlock()
		return map[string]any{"key": p.Key, "summary": summary}, nil
	})

	r.Register("jira.cancelGenerateIssueSummary", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		f.mu.Lock()
		cancel, ok := f.jiraSummaryCancels[p.Key]
		if ok {
			delete(f.jiraSummaryCancels, p.Key)
		}
		f.mu.Unlock()
		if ok {
			cancel()
		}
		return map[string]any{"key": p.Key, "cancelled": ok}, nil
	})
}

// ============================================================================
// google (44 methods)
// ============================================================================

func (f *integrationsFacade) registerGoogle(r *rpc.Router) {
	ggREST := func(ctx context.Context, method, path string, body any) (any, error) {
		_, raw, err := f.newGoogleClient(ctx)
		if err != nil {
			return nil, err
		}
		var out any
		if _, err := raw.DoJSON(ctx, method, path, body, &out); err != nil {
			return nil, mapIntegrationErr(err)
		}
		return out, nil
	}
	ggServiceREST := func(ctx context.Context, defaultBase, method, path string, body any) (any, error) {
		raw, err := f.newGoogleServiceClient(ctx, defaultBase)
		if err != nil {
			return nil, err
		}
		var out any
		if _, err := raw.DoJSON(ctx, method, path, body, &out); err != nil {
			return nil, mapIntegrationErr(err)
		}
		return out, nil
	}

	// Auth / config / sign-in / bot (11 methods)
	r.Register("google.status", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var cfg googleConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
		tok, _ := f.getSecret("google:token")
		f.mu.Lock()
		si := f.googleSignIn
		f.mu.Unlock()
		accounts := make([]any, 0, len(cfg.Accounts))
		for _, a := range cfg.Accounts {
			accounts = append(accounts, a)
		}
		var defaultAcct any
		if strings.TrimSpace(cfg.DefaultAccount) != "" {
			defaultAcct = cfg.DefaultAccount
		}
		return map[string]any{
			"client":         nil,
			"connected":      cfg.Connected && tok != "",
			"hasToken":       tok != "",
			"defaultAccount": defaultAcct,
			"accounts":       accounts,
			"bots":           []any{},
			"botConnected":   cfg.BotConnected,
			"signIn":         si,
			"updatedAt":      cfg.UpdatedAt,
		}, nil
	})

	r.Register("google.disconnect", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if err := f.deleteSecret("google:token"); err != nil {
			return nil, err
		}
		var cfg googleConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
		cfg.Connected = false
		cfg.UpdatedAt = nowRFC3339()
		if err := f.saveJSONSetting(ctx, settingKeyGoogle, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"connected": false}, nil
	})

	r.Register("google.default.set", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Account string `json:"account"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var cfg googleConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
		cfg.DefaultAccount = p.Account
		cfg.UpdatedAt = nowRFC3339()
		if err := f.saveJSONSetting(ctx, settingKeyGoogle, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"defaultAccount": cfg.DefaultAccount}, nil
	})

	r.Register("google.bot.connected", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var cfg googleConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
		return map[string]any{"connected": cfg.BotConnected, "config": cfg.BotConfig}, nil
	})

	r.Register("google.bot.set", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Connected bool           `json:"connected"`
			Config    map[string]any `json:"config"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var cfg googleConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
		cfg.BotConnected = p.Connected
		cfg.BotConfig = p.Config
		cfg.UpdatedAt = nowRFC3339()
		if err := f.saveJSONSetting(ctx, settingKeyGoogle, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"connected": cfg.BotConnected, "config": cfg.BotConfig}, nil
	})

	r.Register("google.client.export", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var cfg googleConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
		return map[string]any{"clientConfig": cfg.ClientConfig}, nil
	})

	r.Register("google.client.import", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ClientConfig map[string]any `json:"clientConfig"`
			ClientSecret string         `json:"clientSecret"`
			BaseURL      string         `json:"baseUrl"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ClientSecret != "" {
			if err := f.setSecret("google:client_secret", p.ClientSecret); err != nil {
				return nil, err
			}
		}
		var cfg googleConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
		cfg.ClientConfig = p.ClientConfig
		if p.BaseURL != "" {
			cfg.BaseURL = strings.TrimRight(p.BaseURL, "/")
		}
		cfg.UpdatedAt = nowRFC3339()
		if err := f.saveJSONSetting(ctx, settingKeyGoogle, cfg); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "clientConfig": cfg.ClientConfig}, nil
	})

	r.Register("google.signIn.start", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Scopes []string `json:"scopes"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		state, err := randomHex(16)
		if err != nil {
			return nil, err
		}
		si := googleSignInState{
			Active:    true,
			State:     state,
			Status:    "pending",
			StartedAt: nowRFC3339(),
		}
		f.mu.Lock()
		f.googleSignIn = si
		f.mu.Unlock()
		return si, nil
	})

	r.Register("google.signIn.wait", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		f.mu.Lock()
		si := f.googleSignIn
		f.mu.Unlock()
		return si, nil
	})

	r.Register("google.signIn.cancel", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		f.mu.Lock()
		f.googleSignIn = googleSignInState{Active: false, Status: "cancelled"}
		si := f.googleSignIn
		f.mu.Unlock()
		return si, nil
	})

	r.Register("google.finishSignIn", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Token   string `json:"token"`
			Account string `json:"account"`
			State   string `json:"state"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("token", p.Token); err != nil {
			return nil, err
		}
		f.mu.Lock()
		pending := f.googleSignIn
		f.mu.Unlock()
		if pending.Active && p.State != "" && pending.State != p.State {
			return nil, fmt.Errorf("%w: oauth state mismatch", contracts.ErrInvalidParams)
		}
		if err := f.setSecret("google:token", p.Token); err != nil {
			return nil, err
		}
		var cfg googleConfig
		_, _ = f.loadJSONSetting(ctx, settingKeyGoogle, &cfg)
		cfg.Connected = true
		if p.Account != "" {
			cfg.DefaultAccount = p.Account
			found := false
			for _, a := range cfg.Accounts {
				if a == p.Account {
					found = true
					break
				}
			}
			if !found {
				cfg.Accounts = append(cfg.Accounts, p.Account)
			}
		}
		cfg.UpdatedAt = nowRFC3339()
		if err := f.saveJSONSetting(ctx, settingKeyGoogle, cfg); err != nil {
			return nil, err
		}
		f.mu.Lock()
		f.googleSignIn = googleSignInState{Active: false, Status: "completed"}
		f.mu.Unlock()
		return map[string]any{"connected": true, "defaultAccount": cfg.DefaultAccount}, nil
	})

	// Calendar (8 methods)
	r.Register("google.calendar.calendars", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return ggREST(ctx, http.MethodGet, "/calendar/v3/users/me/calendarList", nil)
	})
	r.Register("google.calendar.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CalendarID string `json:"calendarId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		gc, _, err := f.newGoogleClient(ctx)
		if err != nil {
			return nil, err
		}
		events, err := gc.ListCalendarEvents(ctx, p.CalendarID)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"events": events}, nil
	})
	r.Register("google.calendar.get", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CalendarID string `json:"calendarId"`
			EventID    string `json:"eventId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.CalendarID == "" {
			p.CalendarID = "primary"
		}
		return ggREST(ctx, http.MethodGet, "/calendar/v3/calendars/"+url.PathEscape(p.CalendarID)+"/events/"+url.PathEscape(p.EventID), nil)
	})
	r.Register("google.calendar.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CalendarID string         `json:"calendarId"`
			Event      map[string]any `json:"event"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.CalendarID == "" {
			p.CalendarID = "primary"
		}
		return ggREST(ctx, http.MethodPost, "/calendar/v3/calendars/"+url.PathEscape(p.CalendarID)+"/events", p.Event)
	})
	r.Register("google.calendar.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CalendarID string         `json:"calendarId"`
			EventID    string         `json:"eventId"`
			Event      map[string]any `json:"event"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.CalendarID == "" {
			p.CalendarID = "primary"
		}
		return ggREST(ctx, http.MethodPatch, "/calendar/v3/calendars/"+url.PathEscape(p.CalendarID)+"/events/"+url.PathEscape(p.EventID), p.Event)
	})
	r.Register("google.calendar.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CalendarID string `json:"calendarId"`
			EventID    string `json:"eventId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.CalendarID == "" {
			p.CalendarID = "primary"
		}
		return ggREST(ctx, http.MethodDelete, "/calendar/v3/calendars/"+url.PathEscape(p.CalendarID)+"/events/"+url.PathEscape(p.EventID), nil)
	})
	r.Register("google.calendar.respond", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			CalendarID string `json:"calendarId"`
			EventID    string `json:"eventId"`
			Response   string `json:"response"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.CalendarID == "" {
			p.CalendarID = "primary"
		}
		return ggREST(ctx, http.MethodPatch, "/calendar/v3/calendars/"+url.PathEscape(p.CalendarID)+"/events/"+url.PathEscape(p.EventID), map[string]any{"status": p.Response})
	})
	r.Register("google.calendar.suggestTime", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TimeMin string   `json:"timeMin"`
			TimeMax string   `json:"timeMax"`
			Items   []string `json:"items"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		items := make([]map[string]string, 0, len(p.Items))
		for _, id := range p.Items {
			items = append(items, map[string]string{"id": id})
		}
		return ggREST(ctx, http.MethodPost, "/calendar/v3/freeBusy", map[string]any{"timeMin": p.TimeMin, "timeMax": p.TimeMax, "items": items})
	})

	// Contacts (1 method)
	r.Register("google.contacts.find", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query string `json:"query"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggServiceREST(ctx, googleContactsBaseURL, http.MethodGet, "/v1/people:searchContacts?readMask=names,emailAddresses&query="+url.QueryEscape(p.Query), nil)
	})

	// Docs (5 methods)
	r.Register("google.docs.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Title string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggServiceREST(ctx, googleDocsBaseURL, http.MethodPost, "/v1/documents", map[string]any{"title": p.Title})
	})
	r.Register("google.docs.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DocumentID string `json:"documentId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggServiceREST(ctx, googleDocsBaseURL, http.MethodGet, "/v1/documents/"+url.PathEscape(p.DocumentID), nil)
	})
	r.Register("google.docs.append", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DocumentID string `json:"documentId"`
			Text       string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		req := map[string]any{"requests": []map[string]any{{"insertText": map[string]any{"endOfSegmentLocation": map[string]any{}, "text": p.Text}}}}
		return ggServiceREST(ctx, googleDocsBaseURL, http.MethodPost, "/v1/documents/"+url.PathEscape(p.DocumentID)+":batchUpdate", req)
	})
	r.Register("google.docs.replace", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DocumentID string `json:"documentId"`
			Find       string `json:"find"`
			Replace    string `json:"replace"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		req := map[string]any{"requests": []map[string]any{{"replaceAllText": map[string]any{"containsText": map[string]any{"text": p.Find, "matchCase": true}, "replaceText": p.Replace}}}}
		return ggServiceREST(ctx, googleDocsBaseURL, http.MethodPost, "/v1/documents/"+url.PathEscape(p.DocumentID)+":batchUpdate", req)
	})
	r.Register("google.docs.comment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DocumentID string `json:"documentId"`
			Content    string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggREST(ctx, http.MethodPost, "/drive/v3/files/"+url.PathEscape(p.DocumentID)+"/comments?fields=id,content", map[string]any{"content": p.Content})
	})

	// Drive (8 methods)
	r.Register("google.drive.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query    string `json:"query"`
			PageSize int    `json:"pageSize"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		gc, _, err := f.newGoogleClient(ctx)
		if err != nil {
			return nil, err
		}
		files, err := gc.ListDriveFiles(ctx, p.Query, p.PageSize)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"files": files}, nil
	})
	r.Register("google.drive.search", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query    string `json:"query"`
			PageSize int    `json:"pageSize"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		gc, _, err := f.newGoogleClient(ctx)
		if err != nil {
			return nil, err
		}
		files, err := gc.ListDriveFiles(ctx, p.Query, p.PageSize)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"files": files}, nil
	})
	r.Register("google.drive.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FileID string `json:"fileId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggREST(ctx, http.MethodGet, "/drive/v3/files/"+url.PathEscape(p.FileID)+"?fields=*", nil)
	})
	r.Register("google.drive.download", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FileID string `json:"fileId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		_, raw, err := f.newGoogleClient(ctx)
		if err != nil {
			return nil, err
		}
		data, hdr, err := raw.DoRaw(ctx, http.MethodGet, "/drive/v3/files/"+url.PathEscape(p.FileID)+"?alt=media", nil, "")
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"fileId": p.FileID, "mimeType": hdr.Get("Content-Type"), "dataBase64": base64.StdEncoding.EncodeToString(data), "size": len(data)}, nil
	})
	r.Register("google.drive.upload", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name     string   `json:"name"`
			MimeType string   `json:"mimeType"`
			Parents  []string `json:"parents"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta := map[string]any{"name": p.Name}
		if p.MimeType != "" {
			meta["mimeType"] = p.MimeType
		}
		if len(p.Parents) > 0 {
			meta["parents"] = p.Parents
		}
		return ggREST(ctx, http.MethodPost, "/drive/v3/files", meta)
	})
	r.Register("google.drive.mkdir", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name    string   `json:"name"`
			Parents []string `json:"parents"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta := map[string]any{"name": p.Name, "mimeType": "application/vnd.google-apps.folder"}
		if len(p.Parents) > 0 {
			meta["parents"] = p.Parents
		}
		return ggREST(ctx, http.MethodPost, "/drive/v3/files", meta)
	})
	r.Register("google.drive.move", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FileID        string `json:"fileId"`
			AddParents    string `json:"addParents"`
			RemoveParents string `json:"removeParents"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		q := url.Values{}
		if p.AddParents != "" {
			q.Set("addParents", p.AddParents)
		}
		if p.RemoveParents != "" {
			q.Set("removeParents", p.RemoveParents)
		}
		return ggREST(ctx, http.MethodPatch, "/drive/v3/files/"+url.PathEscape(p.FileID)+"?"+q.Encode(), map[string]any{})
	})
	r.Register("google.drive.share", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			FileID       string `json:"fileId"`
			Type         string `json:"type"`
			Role         string `json:"role"`
			EmailAddress string `json:"emailAddress"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		perm := map[string]any{"type": p.Type, "role": p.Role}
		if p.EmailAddress != "" {
			perm["emailAddress"] = p.EmailAddress
		}
		return ggREST(ctx, http.MethodPost, "/drive/v3/files/"+url.PathEscape(p.FileID)+"/permissions", perm)
	})

	// Gmail (6 methods)
	r.Register("google.gmail.search", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query string `json:"query"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		gc, _, err := f.newGoogleClient(ctx)
		if err != nil {
			return nil, err
		}
		ids, err := gc.ListGmailMessageIDs(ctx, p.Query)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"messageIds": ids}, nil
	})
	r.Register("google.gmail.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			MessageID string `json:"messageId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggREST(ctx, http.MethodGet, "/gmail/v1/users/me/messages/"+url.PathEscape(p.MessageID), nil)
	})
	r.Register("google.gmail.attachment", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			MessageID    string `json:"messageId"`
			AttachmentID string `json:"attachmentId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggREST(ctx, http.MethodGet, "/gmail/v1/users/me/messages/"+url.PathEscape(p.MessageID)+"/attachments/"+url.PathEscape(p.AttachmentID), nil)
	})
	r.Register("google.gmail.draft", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Raw string `json:"raw"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggREST(ctx, http.MethodPost, "/gmail/v1/users/me/drafts", map[string]any{"message": map[string]any{"raw": p.Raw}})
	})
	r.Register("google.gmail.send", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Raw string `json:"raw"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggREST(ctx, http.MethodPost, "/gmail/v1/users/me/messages/send", map[string]any{"raw": p.Raw})
	})
	r.Register("google.gmail.modify", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			MessageID      string   `json:"messageId"`
			AddLabelIDs    []string `json:"addLabelIds"`
			RemoveLabelIDs []string `json:"removeLabelIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggREST(ctx, http.MethodPost, "/gmail/v1/users/me/messages/"+url.PathEscape(p.MessageID)+"/modify", map[string]any{
			"addLabelIds":    p.AddLabelIDs,
			"removeLabelIds": p.RemoveLabelIDs,
		})
	})

	// Sheets (5 methods)
	r.Register("google.sheets.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Title string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggServiceREST(ctx, googleSheetsBaseURL, http.MethodPost, "/v4/spreadsheets", map[string]any{"properties": map[string]any{"title": p.Title}})
	})
	r.Register("google.sheets.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SpreadsheetID string `json:"spreadsheetId"`
			Range         string `json:"range"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggServiceREST(ctx, googleSheetsBaseURL, http.MethodGet, "/v4/spreadsheets/"+url.PathEscape(p.SpreadsheetID)+"/values/"+url.PathEscape(p.Range), nil)
	})
	r.Register("google.sheets.write", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SpreadsheetID string  `json:"spreadsheetId"`
			Range         string  `json:"range"`
			Values        [][]any `json:"values"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggServiceREST(ctx, googleSheetsBaseURL, http.MethodPut, "/v4/spreadsheets/"+url.PathEscape(p.SpreadsheetID)+"/values/"+url.PathEscape(p.Range)+"?valueInputOption=USER_ENTERED", map[string]any{"values": p.Values})
	})
	r.Register("google.sheets.append", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SpreadsheetID string  `json:"spreadsheetId"`
			Range         string  `json:"range"`
			Values        [][]any `json:"values"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggServiceREST(ctx, googleSheetsBaseURL, http.MethodPost, "/v4/spreadsheets/"+url.PathEscape(p.SpreadsheetID)+"/values/"+url.PathEscape(p.Range)+":append?valueInputOption=USER_ENTERED", map[string]any{"values": p.Values})
	})
	r.Register("google.sheets.upsert", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SpreadsheetID string  `json:"spreadsheetId"`
			Range         string  `json:"range"`
			Values        [][]any `json:"values"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return ggServiceREST(ctx, googleSheetsBaseURL, http.MethodPut, "/v4/spreadsheets/"+url.PathEscape(p.SpreadsheetID)+"/values/"+url.PathEscape(p.Range)+"?valueInputOption=USER_ENTERED", map[string]any{"values": p.Values})
	})
}

// ============================================================================
// webhooks (11 methods)
// ============================================================================

func (f *integrationsFacade) registerWebhooks(r *rpc.Router) {
	r.Register("webhooks.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		f.hydrate(ctx)
		hooks := f.webhooksSvc.List()
		sort.Slice(hooks, func(i, j int) bool { return hooks[i].ID < hooks[j].ID })
		f.mu.Lock()
		items := make([]map[string]any, 0, len(hooks))
		for _, h := range hooks {
			m := f.webhookMeta[h.ID]
			entry := map[string]any{
				"id":               h.ID,
				"url":              h.URL,
				"events":           h.Events,
				"active":           h.Active,
				"secretConfigured": h.Secret != "",
				"createdAt":        h.CreatedAt,
			}
			if m != nil {
				entry["paused"] = m.Paused
				entry["callCount"] = m.CallCount
				entry["lastStatus"] = m.LastStatus
				entry["lastCallAt"] = m.LastCallAt
				entry["rotatedAt"] = m.RotatedAt
			}
			items = append(items, entry)
		}
		f.mu.Unlock()
		return map[string]any{"webhooks": items, "hooks": items}, nil
	})

	r.Register("webhooks.card", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("id", p.ID); err != nil {
			return nil, err
		}
		h, ok := f.webhooksSvc.Get(p.ID)
		if !ok {
			return nil, mapIntegrationErr(integrations.ErrNotFound)
		}
		f.mu.Lock()
		m := f.webhookMeta[p.ID]
		var paused bool
		var callCount, lastStatus int
		var lastCallAt, rotatedAt string
		if m != nil {
			paused = m.Paused
			callCount = m.CallCount
			lastStatus = m.LastStatus
			lastCallAt = m.LastCallAt
			rotatedAt = m.RotatedAt
		}
		f.mu.Unlock()
		return map[string]any{
			"id":               h.ID,
			"url":              h.URL,
			"events":           h.Events,
			"active":           h.Active,
			"paused":           paused,
			"secretConfigured": h.Secret != "",
			"callCount":        callCount,
			"lastStatus":       lastStatus,
			"lastCallAt":       lastCallAt,
			"rotatedAt":        rotatedAt,
			"createdAt":        h.CreatedAt,
		}, nil
	})

	r.Register("webhooks.calls", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		f.mu.Lock()
		var calls []webhookCallRecord
		if m, ok := f.webhookMeta[p.ID]; ok && len(m.Calls) > 0 {
			calls = append([]webhookCallRecord(nil), m.Calls...)
		} else {
			calls = []webhookCallRecord{}
		}
		f.mu.Unlock()
		return map[string]any{"id": p.ID, "calls": calls}, nil
	})

	r.Register("webhooks.call", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID         string          `json:"id"`
			Event      string          `json:"event"`
			DeliveryID string          `json:"deliveryId"`
			Signature  string          `json:"signature"`
			Payload    json.RawMessage `json:"payload"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("id", p.ID); err != nil {
			return nil, err
		}
		payload := p.Payload
		if len(payload) == 0 {
			payload = []byte(`{}`)
		}
		if p.DeliveryID == "" {
			if id, err := randomHex(8); err == nil {
				p.DeliveryID = id
			}
		}
		// Inbound verification mode when caller provides a signature header.
		if p.Signature != "" {
			h, ok := f.webhooksSvc.Get(p.ID)
			if !ok {
				return nil, mapIntegrationErr(integrations.ErrNotFound)
			}
			err := f.webhooksSvc.VerifyAndAccept(h.Secret, p.DeliveryID, p.Signature, payload)
			rec := webhookCallRecord{ID: p.DeliveryID, Event: p.Event, Direction: "inbound", Timestamp: nowRFC3339(), OK: err == nil, StatusCode: http.StatusOK}
			if err != nil {
				rec.StatusCode = http.StatusUnauthorized
				rec.Error = err.Error()
			}
			f.recordWebhookCall(ctx, p.ID, rec)
			if err != nil {
				return nil, mapIntegrationErr(err)
			}
			return map[string]any{"ok": true, "deliveryId": p.DeliveryID, "direction": "inbound"}, nil
		}
		// Outbound dispatch mode.
		status, err := f.webhooksSvc.Dispatch(ctx, p.ID, p.Event, p.DeliveryID, payload)
		rec := webhookCallRecord{ID: p.DeliveryID, Event: p.Event, Direction: "outbound", StatusCode: status, OK: err == nil, Timestamp: nowRFC3339()}
		if err != nil {
			rec.Error = err.Error()
		}
		f.recordWebhookCall(ctx, p.ID, rec)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		return map[string]any{"ok": true, "deliveryId": p.DeliveryID, "statusCode": status}, nil
	})

	r.Register("webhooks.check", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID        string          `json:"id"`
			URL       string          `json:"url"`
			Signature string          `json:"signature"`
			Payload   json.RawMessage `json:"payload"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		targetURL := p.URL
		var h webhooks.Webhook
		var exists bool
		if p.ID != "" {
			h, exists = f.webhooksSvc.Get(p.ID)
			if exists && targetURL == "" {
				targetURL = h.URL
			}
		}
		res := map[string]any{"exists": exists, "active": h.Active}
		if targetURL != "" {
			if _, err := integrations.ValidateOutboundURL(targetURL, integrations.DefaultURLGuardOptions()); err != nil {
				res["urlValid"] = false
				res["urlError"] = err.Error()
			} else {
				res["urlValid"] = true
			}
		}
		if p.Signature != "" && exists {
			if err := webhooks.VerifySignature(h.Secret, p.Payload, p.Signature); err != nil {
				res["signatureValid"] = false
				res["signatureError"] = err.Error()
			} else {
				res["signatureValid"] = true
			}
		}
		return res, nil
	})

	r.Register("webhooks.pause", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID     string `json:"id"`
			Paused *bool  `json:"paused"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("id", p.ID); err != nil {
			return nil, err
		}
		h, ok := f.webhooksSvc.Get(p.ID)
		if !ok {
			return nil, mapIntegrationErr(integrations.ErrNotFound)
		}
		paused := true
		if p.Paused != nil {
			paused = *p.Paused
		}
		h.Active = !paused
		if err := f.webhooksSvc.Register(ctx, h); err != nil {
			return nil, mapIntegrationErr(err)
		}
		f.mu.Lock()
		m, ok := f.webhookMeta[p.ID]
		if !ok {
			m = &webhookMetaEntry{}
			f.webhookMeta[p.ID] = m
		}
		m.Paused = paused
		f.mu.Unlock()
		if err := f.persistWebhooks(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"id": p.ID, "paused": paused, "active": h.Active}, nil
	})

	r.Register("webhooks.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("id", p.ID); err != nil {
			return nil, err
		}
		if err := f.webhooksSvc.Delete(ctx, p.ID); err != nil {
			return nil, mapIntegrationErr(err)
		}
		_ = f.deleteSecret("webhook:" + p.ID)
		f.mu.Lock()
		delete(f.webhookMeta, p.ID)
		f.mu.Unlock()
		if err := f.persistWebhooks(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": p.ID}, nil
	})

	r.Register("webhooks.secret", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("id", p.ID); err != nil {
			return nil, err
		}
		sec, err := f.getSecret("webhook:" + p.ID)
		if err != nil {
			return nil, err
		}
		preview := ""
		if len(sec) >= 4 {
			preview = "..." + sec[len(sec)-4:]
		}
		return map[string]any{"id": p.ID, "configured": sec != "", "preview": preview}, nil
	})

	r.Register("webhooks.reveal", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("id", p.ID); err != nil {
			return nil, err
		}
		sec, err := f.getSecret("webhook:" + p.ID)
		if err != nil {
			return nil, err
		}
		if sec == "" {
			return nil, mapIntegrationErr(integrations.ErrNotFound)
		}
		return map[string]any{"id": p.ID, "secret": sec}, nil
	})

	r.Register("webhooks.rotate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("id", p.ID); err != nil {
			return nil, err
		}
		sec, err := randomHex(32)
		if err != nil {
			return nil, err
		}
		if err := f.setSecret("webhook:"+p.ID, sec); err != nil {
			return nil, err
		}
		if h, ok := f.webhooksSvc.Get(p.ID); ok {
			h.Secret = sec
			if err := f.webhooksSvc.Register(ctx, h); err != nil {
				return nil, mapIntegrationErr(err)
			}
		}
		rotatedAt := nowRFC3339()
		f.mu.Lock()
		m, ok := f.webhookMeta[p.ID]
		if !ok {
			m = &webhookMetaEntry{}
			f.webhookMeta[p.ID] = m
		}
		m.RotatedAt = rotatedAt
		f.mu.Unlock()
		if err := f.persistWebhooks(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"id": p.ID, "rotatedAt": rotatedAt, "secretConfigured": true}, nil
	})

	r.Register("webhooks.sample", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ID    string `json:"id"`
			Event string `json:"event"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		event := p.Event
		if event == "" {
			event = "orca.sample"
		}
		payload, _ := json.Marshal(map[string]any{
			"event":     event,
			"webhookId": p.ID,
			"timestamp": nowRFC3339(),
			"sample":    true,
		})
		sig := ""
		if p.ID != "" {
			if sec, err := f.getSecret("webhook:" + p.ID); err == nil && sec != "" {
				sig = webhooks.ComputeSignature(sec, payload)
			}
		}
		return map[string]any{
			"event":     event,
			"payload":   json.RawMessage(payload),
			"signature": sig,
		}, nil
	})
}

// ============================================================================
// linkPreview (2 methods)
// ============================================================================

func (f *integrationsFacade) registerLinkPreview(r *rpc.Router) {
	r.Register("linkPreview.get", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			URL     string `json:"url"`
			Refresh bool   `json:"refresh"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("url", p.URL); err != nil {
			return nil, err
		}
		if _, err := integrations.ValidateOutboundURL(p.URL, integrations.DefaultURLGuardOptions()); err != nil {
			return nil, mapIntegrationErr(err)
		}
		if !p.Refresh {
			f.mu.Lock()
			cached, ok := f.linkPreviewCache[p.URL]
			f.mu.Unlock()
			if ok {
				return cached, nil
			}
		}
		meta, err := f.linkFetcher.Fetch(ctx, p.URL)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		f.mu.Lock()
		f.linkPreviewCache[p.URL] = meta
		f.mu.Unlock()
		return meta, nil
	})

	r.Register("linkPreview.image", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			URL string `json:"url"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("url", p.URL); err != nil {
			return nil, err
		}
		guard := integrations.DefaultURLGuardOptions()
		u, err := integrations.ValidateOutboundURL(p.URL, guard)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		hc := &http.Client{
			Timeout:   linkpreview.DefaultTimeout,
			Transport: integrations.NewSSRFGuardedTransport(guard),
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= linkpreview.DefaultMaxRedirects {
					return fmt.Errorf("%w: too many redirects", integrations.ErrSSRFBlocked)
				}
				_, err := integrations.ValidateOutboundURL(req.URL.String(), guard)
				return err
			},
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, err
		}
		resp, err := hc.Do(req)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, mapIntegrationErr(integrations.MapStatusError("linkpreview", resp.StatusCode, nil, resp.Header))
		}
		ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
		if ct != "" && !strings.HasPrefix(ct, "image/") {
			return nil, mapIntegrationErr(fmt.Errorf("%w: expected image/*, got %q", integrations.ErrInvalidContentType, ct))
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxLinkPreviewImageBytes+1))
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > maxLinkPreviewImageBytes {
			return nil, mapIntegrationErr(fmt.Errorf("%w: exceeded %d bytes", integrations.ErrResponseTooLarge, maxLinkPreviewImageBytes))
		}
		return map[string]any{
			"url":        u.String(),
			"mimeType":   ct,
			"dataBase64": base64.StdEncoding.EncodeToString(data),
			"size":       len(data),
		}, nil
	})
}

// ============================================================================
// connector (9 methods)
// ============================================================================

func (f *integrationsFacade) registerConnector(r *rpc.Router) {
	// Ensure repoIconCache is referenced as part of connector metadata helpers.
	_ = f.repoIconCache.Get

	getOrCreateThread := func(threadID string) *connectorThreadState {
		f.mu.Lock()
		defer f.mu.Unlock()
		th, ok := f.connectorThreads[threadID]
		if !ok {
			th = &connectorThreadState{ThreadID: threadID}
			f.connectorThreads[threadID] = th
		}
		return th
	}

	r.Register("connector.slackMirror.status", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		f.hydrate(ctx)
		f.mu.Lock()
		sm := f.slackMirror
		f.mu.Unlock()
		tok, _ := f.getSecret("connector:slack_token")
		return map[string]any{
			"enabled":       sm.Enabled,
			"channel":       sm.Channel,
			"workspace":     sm.Workspace,
			"webhookSet":    sm.WebhookURL != "",
			"tokenSet":      tok != "",
			"updatedAt":     sm.UpdatedAt,
			"connectorIcon": f.avatarStore.GetConnectorAvatar("composio", 32).Key,
		}, nil
	})

	r.Register("connector.slackMirror.set", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			Enabled    bool   `json:"enabled"`
			Channel    string `json:"channel"`
			Workspace  string `json:"workspace"`
			WebhookURL string `json:"webhookUrl"`
			Token      string `json:"token"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.WebhookURL != "" {
			if _, err := integrations.ValidateOutboundURL(p.WebhookURL, integrations.DefaultURLGuardOptions()); err != nil {
				return nil, mapIntegrationErr(err)
			}
		}
		if p.Token != "" {
			if err := f.setSecret("connector:slack_token", p.Token); err != nil {
				return nil, err
			}
		}
		sm := slackMirrorConfig{
			Enabled:    p.Enabled,
			Channel:    p.Channel,
			Workspace:  p.Workspace,
			WebhookURL: p.WebhookURL,
			UpdatedAt:  nowRFC3339(),
		}
		f.mu.Lock()
		f.slackMirror = sm
		f.mu.Unlock()
		if err := f.saveJSONSetting(ctx, settingKeySlackMirror, sm); err != nil {
			return nil, err
		}
		return map[string]any{"enabled": sm.Enabled, "channel": sm.Channel, "workspace": sm.Workspace, "updatedAt": sm.UpdatedAt}, nil
	})

	r.Register("connector.slackMirror.post", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			Text    string `json:"text"`
			Channel string `json:"channel"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("text", p.Text); err != nil {
			return nil, err
		}
		f.mu.Lock()
		sm := f.slackMirror
		f.mu.Unlock()
		if !sm.Enabled {
			return nil, fmt.Errorf("%w: slack mirror is disabled", contracts.ErrInvalidState)
		}
		if sm.WebhookURL == "" {
			return nil, authRequiredError("slack", "no slack mirror webhook URL configured")
		}
		guard := integrations.DefaultURLGuardOptions()
		if _, err := integrations.ValidateOutboundURL(sm.WebhookURL, guard); err != nil {
			return nil, mapIntegrationErr(err)
		}
		body, _ := json.Marshal(map[string]any{"text": p.Text, "channel": p.Channel})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, sm.WebhookURL, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		hc := &http.Client{Timeout: integrations.DefaultTimeout, Transport: integrations.NewSSRFGuardedTransport(guard)}
		resp, err := hc.Do(req)
		if err != nil {
			return nil, mapIntegrationErr(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, mapIntegrationErr(integrations.MapStatusError("slack", resp.StatusCode, nil, resp.Header))
		}
		return map[string]any{"ok": true, "statusCode": resp.StatusCode}, nil
	})

	r.Register("connector.act", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ThreadID           string         `json:"threadId"`
			Action             string         `json:"action"`
			ConnectedAccountID string         `json:"connectedAccountId"`
			Input              map[string]any `json:"input"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("action", p.Action); err != nil {
			return nil, err
		}
		if p.ConnectedAccountID != "" {
			cc, err := f.newComposioClient(ctx)
			if err != nil {
				return nil, err
			}
			res, err := cc.ExecuteAction(ctx, p.Action, p.ConnectedAccountID, p.Input)
			if err != nil {
				return nil, mapIntegrationErr(err)
			}
			return res, nil
		}
		if p.ThreadID != "" {
			th := getOrCreateThread(p.ThreadID)
			f.mu.Lock()
			th.Actions = append(th.Actions, map[string]any{"action": p.Action, "input": p.Input, "timestamp": nowRFC3339()})
			th.UpdatedAt = nowRFC3339()
			f.mu.Unlock()
			if err := f.persistConnectorThreads(ctx); err != nil {
				return nil, err
			}
		}
		return map[string]any{"ok": true, "action": p.Action, "threadId": p.ThreadID}, nil
	})

	r.Register("connector.postOwner", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ThreadID string `json:"threadId"`
			Owner    string `json:"owner"`
			Channel  string `json:"channel"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("threadId", p.ThreadID); err != nil {
			return nil, err
		}
		th := getOrCreateThread(p.ThreadID)
		f.mu.Lock()
		if p.Owner != "" {
			th.Owner = p.Owner
		}
		if p.Channel != "" {
			th.Channel = p.Channel
		}
		th.UpdatedAt = nowRFC3339()
		owner := th.Owner
		channel := th.Channel
		f.mu.Unlock()
		if p.Owner != "" || p.Channel != "" {
			if err := f.persistConnectorThreads(ctx); err != nil {
				return nil, err
			}
		}
		return map[string]any{"threadId": p.ThreadID, "owner": owner, "channel": channel}, nil
	})

	r.Register("connector.reply", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ThreadID string `json:"threadId"`
			Text     string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("threadId", p.ThreadID); err != nil {
			return nil, err
		}
		if err := requireParam("text", p.Text); err != nil {
			return nil, err
		}
		th := getOrCreateThread(p.ThreadID)
		reply := map[string]any{"text": p.Text, "timestamp": nowRFC3339()}
		f.mu.Lock()
		th.Replies = append(th.Replies, reply)
		th.UpdatedAt = nowRFC3339()
		f.mu.Unlock()
		if err := f.persistConnectorThreads(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "threadId": p.ThreadID, "reply": reply}, nil
	})

	r.Register("connector.react", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ThreadID string `json:"threadId"`
			Emoji    string `json:"emoji"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("threadId", p.ThreadID); err != nil {
			return nil, err
		}
		if err := requireParam("emoji", p.Emoji); err != nil {
			return nil, err
		}
		th := getOrCreateThread(p.ThreadID)
		rx := map[string]any{"emoji": p.Emoji, "timestamp": nowRFC3339()}
		f.mu.Lock()
		th.Reactions = append(th.Reactions, rx)
		th.UpdatedAt = nowRFC3339()
		f.mu.Unlock()
		if err := f.persistConnectorThreads(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "threadId": p.ThreadID, "reaction": rx}, nil
	})

	r.Register("connector.leaveThread", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ThreadID string `json:"threadId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("threadId", p.ThreadID); err != nil {
			return nil, err
		}
		th := getOrCreateThread(p.ThreadID)
		f.mu.Lock()
		th.Left = true
		th.UpdatedAt = nowRFC3339()
		f.mu.Unlock()
		if err := f.persistConnectorThreads(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "threadId": p.ThreadID, "left": true}, nil
	})

	r.Register("connector.wakeReplyPlace", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		f.hydrate(ctx)
		var p struct {
			ThreadID string `json:"threadId"`
			Place    string `json:"place"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := requireParam("threadId", p.ThreadID); err != nil {
			return nil, err
		}
		th := getOrCreateThread(p.ThreadID)
		f.mu.Lock()
		if p.Place != "" {
			th.WakePlace = p.Place
		}
		place := th.WakePlace
		th.UpdatedAt = nowRFC3339()
		f.mu.Unlock()
		if p.Place != "" {
			if err := f.persistConnectorThreads(ctx); err != nil {
				return nil, err
			}
		}
		return map[string]any{"ok": true, "threadId": p.ThreadID, "place": place}, nil
	})
}
