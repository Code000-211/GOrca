// Package integrations provides pure-Go adapters for external source-control
// forges, issue trackers, workspace connectors, webhooks, link previews,
// repository icons, and avatars.
//
// Lock order: internal/integrations holds only local leaf cache mutexes and
// never calls back synchronously into daemon.mu, own.mu, or worktree.mu.
package integrations

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Default limits for outbound integration requests.
const (
	DefaultMaxResponseBytes int64 = 4 << 20 // 4 MiB
	DefaultTimeout                = 15 * time.Second
	DefaultMaxRetries             = 2
	DefaultBaseBackoff            = 25 * time.Millisecond
	DefaultMaxBackoff             = 2 * time.Second
)

// Sentinel errors emitted by integration clients.
var (
	ErrSSRFBlocked         = errors.New("ssrf_blocked_address")
	ErrRateLimited         = errors.New("rate_limited")
	ErrNotFound            = errors.New("not_found")
	ErrAuthFailed          = errors.New("auth_failed")
	ErrUnsupportedProvider = errors.New("unsupported_provider")
	ErrProviderMismatch    = errors.New("provider_mismatch")
	ErrResponseTooLarge    = errors.New("response_too_large")
	ErrInvalidSignature    = errors.New("invalid_webhook_signature")
	ErrDuplicateDelivery   = errors.New("duplicate_webhook_delivery")
	ErrInvalidContentType  = errors.New("invalid_content_type")
)

// HTTPDoer matches *http.Client and allows injecting mock transports in tests.
type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// RetryPolicy configures retry and exponential backoff behavior.
type RetryPolicy struct {
	MaxRetries  int
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	// Sleep waits for d or returns ctx.Err(); injectable for deterministic tests.
	Sleep func(ctx context.Context, d time.Duration) error
}

// DefaultRetryPolicy returns a conservative retry policy for 429/5xx responses.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxRetries:  DefaultMaxRetries,
		BaseBackoff: DefaultBaseBackoff,
		MaxBackoff:  DefaultMaxBackoff,
		Sleep:       defaultSleep,
	}
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (p RetryPolicy) backoffFor(attempt int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		if p.MaxBackoff > 0 && retryAfter > p.MaxBackoff {
			return p.MaxBackoff
		}
		return retryAfter
	}
	base := p.BaseBackoff
	if base <= 0 {
		base = DefaultBaseBackoff
	}
	d := base << attempt
	if p.MaxBackoff > 0 && d > p.MaxBackoff {
		return p.MaxBackoff
	}
	return d
}

// RateLimitInfo captures normalized rate-limit headers from external APIs.
type RateLimitInfo struct {
	Limit      int
	Remaining  int
	HasRemain  bool
	ResetAt    time.Time
	RetryAfter time.Duration
}

// ParseRateLimitHeaders extracts standard, GitHub, GitLab, and Gitea rate-limit headers.
func ParseRateLimitHeaders(h http.Header) RateLimitInfo {
	var info RateLimitInfo
	if h == nil {
		return info
	}
	if v := firstHeader(h, "X-RateLimit-Limit", "RateLimit-Limit"); v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			info.Limit = n
		}
	}
	if v := firstHeader(h, "X-RateLimit-Remaining", "RateLimit-Remaining"); v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			info.Remaining = n
			info.HasRemain = true
		}
	}
	if v := firstHeader(h, "X-RateLimit-Reset", "RateLimit-Reset"); v != "" {
		if sec, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			if sec > 1_000_000_000 {
				info.ResetAt = time.Unix(sec, 0)
			} else if sec >= 0 {
				info.ResetAt = time.Now().Add(time.Duration(sec) * time.Second)
			}
		}
	}
	if v := strings.TrimSpace(h.Get("Retry-After")); v != "" {
		if sec, err := strconv.ParseInt(v, 10, 64); err == nil && sec >= 0 {
			info.RetryAfter = time.Duration(sec) * time.Second
		} else if t, err := http.ParseTime(v); err == nil {
			if d := time.Until(t); d > 0 {
				info.RetryAfter = d
			}
		}
	}
	return info
}

func firstHeader(h http.Header, keys ...string) string {
	for _, k := range keys {
		if v := h.Get(k); v != "" {
			return v
		}
	}
	return ""
}

// APIError represents a structured HTTP/RPC error returned by an integration.
type APIError struct {
	Provider   string
	StatusCode int
	Code       string
	Message    string
	RateLimit  RateLimitInfo
	Body       string
	Cause      error
}

// Error implements error.
func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	if e.Provider != "" {
		return fmt.Sprintf("%s: status %d (%s): %s", e.Provider, e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("status %d (%s): %s", e.StatusCode, e.Code, e.Message)
}

// Unwrap supports errors.Is/As against sentinel errors and CodedError.
func (e *APIError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ToCodedError maps an APIError to a contracts.CodedError for RPC responses.
func (e *APIError) ToCodedError() *contracts.CodedError {
	return contracts.NewCodedError(e.Code, e.Message, map[string]any{
		"provider": e.Provider,
		"status":   e.StatusCode,
	}, e.Cause)
}

// MapStatusError builds a structured APIError for non-2xx HTTP responses.
func MapStatusError(provider string, status int, body []byte, h http.Header) *APIError {
	rl := ParseRateLimitHeaders(h)
	snippet := strings.TrimSpace(string(body))
	if len(snippet) > 512 {
		snippet = snippet[:512]
	}
	apiErr := &APIError{
		Provider:   provider,
		StatusCode: status,
		RateLimit:  rl,
		Body:       snippet,
		Message:    http.StatusText(status),
	}
	if snippet != "" {
		apiErr.Message = snippet
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		apiErr.Code = contracts.ErrUnauthorized.Error()
		apiErr.Cause = ErrAuthFailed
	case http.StatusNotFound:
		apiErr.Code = ErrNotFound.Error()
		apiErr.Cause = ErrNotFound
	case http.StatusTooManyRequests:
		apiErr.Code = ErrRateLimited.Error()
		apiErr.Cause = ErrRateLimited
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		apiErr.Code = contracts.ErrInvalidParams.Error()
		apiErr.Cause = contracts.ErrInvalidParams
	default:
		if status >= 500 {
			apiErr.Code = contracts.ErrUnavailable.Error()
			apiErr.Cause = contracts.ErrUnavailable
		} else {
			apiErr.Code = "integration_http_error"
		}
	}
	return apiErr
}

// --- SSRF-safe outbound URL validation ---

var blockedNameSuffixes = []string{".localhost", ".internal", ".local"}

// URLGuardOptions customizes SSRF validation.
type URLGuardOptions struct {
	// AllowHosts lists exact hostnames (lowercase, port-stripped) permitted even
	// if they resolve to loopback or private addresses (e.g. for local tests).
	AllowHosts map[string]bool
	// AllowPrivate allows private/loopback IPs globally when true.
	AllowPrivate bool
	// AllowHTTP allows http:// in addition to https:// (true by default).
	AllowHTTP bool
}

// DefaultURLGuardOptions returns the strict SSRF guard configuration.
func DefaultURLGuardOptions() URLGuardOptions {
	return URLGuardOptions{AllowHTTP: true}
}

// IsBlockedIP reports whether ip is non-public (loopback, private, link-local,
// cloud metadata 169.254.169.254, multicast, unspecified, or CGNAT).
func IsBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return true
	}
	addr = addr.Unmap()
	if addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() ||
		addr.IsInterfaceLocalMulticast() {
		return true
	}
	// Block RFC 6598 Carrier-Grade NAT (100.64.0.0/10) and 0.0.0.0/8.
	if addr.Is4() {
		b := addr.As4()
		if b[0] == 0 {
			return true
		}
		if b[0] == 100 && b[1] >= 64 && b[1] <= 127 {
			return true
		}
		// Explicitly guard cloud metadata 169.254.169.254 (already link-local).
		if b[0] == 169 && b[1] == 254 {
			return true
		}
	}
	return false
}

// IsBlockedHost mirrors upstream link-preview-address-guard.ts: strips IPv6
// brackets, zone IDs, and trailing root dots before checking names and IP literals.
func IsBlockedHost(hostname string) bool {
	h := normalizeHost(hostname)
	if h == "" || h == "localhost" {
		return true
	}
	for _, s := range blockedNameSuffixes {
		if strings.HasSuffix(h, s) {
			return true
		}
	}
	// Strip IPv6 zone identifier if present.
	if idx := strings.IndexByte(h, '%'); idx >= 0 {
		h = h[:idx]
	}
	if ip := net.ParseIP(h); ip != nil {
		return IsBlockedIP(ip)
	}
	return false
}

func normalizeHost(hostname string) string {
	h := strings.ToLower(strings.TrimSpace(hostname))
	h = strings.TrimPrefix(h, "[")
	h = strings.TrimSuffix(h, "]")
	h = strings.TrimRight(h, ".")
	return h
}

// ValidateOutboundURL checks that rawURL is an http(s) URL without embedded
// credentials and whose host is not blocked by SSRF policy.
func ValidateOutboundURL(rawURL string, opts URLGuardOptions) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid URL: %v", contracts.ErrInvalidParams, err)
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
	case "http":
		if !opts.AllowHTTP {
			return nil, fmt.Errorf("%w: scheme %q not allowed", ErrSSRFBlocked, scheme)
		}
	default:
		return nil, fmt.Errorf("%w: scheme %q not allowed", ErrSSRFBlocked, scheme)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: embedded URL credentials not allowed", ErrSSRFBlocked)
	}
	host := normalizeHost(u.Hostname())
	if host == "" {
		return nil, fmt.Errorf("%w: empty host", ErrSSRFBlocked)
	}
	if opts.AllowPrivate || (opts.AllowHosts != nil && opts.AllowHosts[host]) {
		return u, nil
	}
	if IsBlockedHost(host) {
		return nil, fmt.Errorf("%w: blocked host %q", ErrSSRFBlocked, host)
	}
	return u, nil
}

// NewSSRFGuardedTransport returns an *http.Transport whose DialContext resolves
// DNS once and refuses any connection where any resolved IP is non-public
// (preventing DNS rebinding attacks).
func NewSSRFGuardedTransport(opts URLGuardOptions) *http.Transport {
	dialer := &net.Dialer{Timeout: DefaultTimeout, KeepAlive: 30 * time.Second}
	return &http.Transport{
		Proxy: nil, // Bypass env proxies to prevent SSRF via proxy hopping.
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrSSRFBlocked, err)
			}
			norm := normalizeHost(host)
			if opts.AllowPrivate || (opts.AllowHosts != nil && opts.AllowHosts[norm]) {
				return dialer.DialContext(ctx, network, addr)
			}
			if IsBlockedHost(norm) {
				return nil, fmt.Errorf("%w: blocked host %q", ErrSSRFBlocked, norm)
			}
			if ip := net.ParseIP(norm); ip != nil {
				if IsBlockedIP(ip) {
					return nil, fmt.Errorf("%w: blocked IP %s", ErrSSRFBlocked, ip)
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, norm)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("%w: host %q resolved to no addresses", ErrSSRFBlocked, norm)
			}
			for _, ipAddr := range ips {
				if IsBlockedIP(ipAddr.IP) {
					return nil, fmt.Errorf("%w: host %q resolved to blocked IP %s", ErrSSRFBlocked, norm, ipAddr.IP)
				}
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].IP.String(), port))
		},
		MaxIdleConns:        16,
		IdleConnTimeout:     60 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	}
}

// --- OAuth Single-Flight Token Refresher Bridge (T-10) ---

// RefreshTokenFunc performs the provider-specific OAuth token exchange.
// It returns the new access token and an optional rotated refresh token.
type RefreshTokenFunc func(ctx context.Context, loginID string) (accessToken string, newRefreshToken *string, err error)

// AuthBridge connects HTTP connectors to contracts.AuthManager (T-10) for
// single-flight OAuth refresh fencing without holding any lock across network I/O.
type AuthBridge struct {
	mu       sync.RWMutex
	manager  contracts.AuthManager
	loginID  string
	token    string
	refresh  RefreshTokenFunc
	fallback func(ctx context.Context) (string, error)
}

// NewAuthBridge creates an AuthBridge with an initial static or cached token.
func NewAuthBridge(manager contracts.AuthManager, loginID, initialToken string, refresh RefreshTokenFunc) *AuthBridge {
	return &AuthBridge{
		manager: manager,
		loginID: loginID,
		token:   initialToken,
		refresh: refresh,
	}
}

// SetFallback configures a CLI/keyring fallback token loader (e.g. `gh auth token`).
func (b *AuthBridge) SetFallback(fn func(ctx context.Context) (string, error)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fallback = fn
}

// Token returns the current bearer token, consulting fallback if empty.
func (b *AuthBridge) Token(ctx context.Context) (string, error) {
	b.mu.RLock()
	tok := b.token
	fb := b.fallback
	b.mu.RUnlock()
	if tok != "" {
		return tok, nil
	}
	if fb != nil {
		loaded, err := fb(ctx)
		if err != nil {
			return "", err
		}
		if loaded != "" {
			b.mu.Lock()
			if b.token == "" {
				b.token = loaded
			}
			tok = b.token
			b.mu.Unlock()
		}
		return tok, nil
	}
	return "", nil
}

// Refresh executes a single-flight OAuth refresh coordinated through contracts.AuthManager.
func (b *AuthBridge) Refresh(ctx context.Context) (string, error) {
	if b.manager == nil || b.refresh == nil || b.loginID == "" {
		return "", ErrAuthFailed
	}
	startGen, err := b.manager.StartRefresh(ctx, b.loginID)
	if err != nil {
		return "", err
	}
	newAccess, newRefresh, err := b.refresh(ctx, b.loginID)
	if err != nil {
		// Release the single-flight slot without overwriting stored tokens.
		_, _ = b.manager.CompleteRefresh(b.loginID, startGen, "", nil)
		return "", err
	}
	res, err := b.manager.CompleteRefresh(b.loginID, startGen, newAccess, newRefresh)
	if err != nil {
		return "", err
	}
	if res.Superseded {
		return "", contracts.ErrRefreshSuperseded
	}
	if res.AccessToken == "" {
		return "", ErrAuthFailed
	}
	b.mu.Lock()
	b.token = res.AccessToken
	b.mu.Unlock()
	return res.AccessToken, nil
}

// --- Shared HTTP JSON Client ---

// ClientConfig configures a shared Client.
type ClientConfig struct {
	Provider         string
	BaseURL          string
	HTTP             HTTPDoer
	Auth             *AuthBridge
	AuthScheme       string // defaults to "Bearer"; GitLab may use "PRIVATE-TOKEN" header via AuthHeader
	AuthHeader       string // defaults to "Authorization"
	Retry            RetryPolicy
	MaxResponseBytes int64
	UserAgent        string
	DefaultHeaders   map[string]string
}

// Client executes authenticated JSON/HTTP requests with retry, rate-limit parsing,
// bounded reads, and a single 401 refresh-and-retry attempt via AuthBridge.
type Client struct {
	provider   string
	baseURL    string
	http       HTTPDoer
	auth       *AuthBridge
	authScheme string
	authHeader string
	retry      RetryPolicy
	maxBytes   int64
	userAgent  string
	headers    map[string]string
}

// NewClient constructs a Client with sensible defaults.
func NewClient(cfg ClientConfig) *Client {
	hc := cfg.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: DefaultTimeout}
	}
	retry := cfg.Retry
	if retry.Sleep == nil {
		retry.Sleep = defaultSleep
	}
	maxBytes := cfg.MaxResponseBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxResponseBytes
	}
	scheme := cfg.AuthScheme
	if scheme == "" {
		scheme = "Bearer"
	}
	header := cfg.AuthHeader
	if header == "" {
		header = "Authorization"
	}
	ua := cfg.UserAgent
	if ua == "" {
		ua = "orca-go/1.0"
	}
	hdrs := make(map[string]string, len(cfg.DefaultHeaders))
	for k, v := range cfg.DefaultHeaders {
		hdrs[k] = v
	}
	return &Client{
		provider:   cfg.Provider,
		baseURL:    strings.TrimRight(cfg.BaseURL, "/"),
		http:       hc,
		auth:       cfg.Auth,
		authScheme: scheme,
		authHeader: header,
		retry:      retry,
		maxBytes:   maxBytes,
		userAgent:  ua,
		headers:    hdrs,
	}
}

// BaseURL returns the normalized base URL for this client.
func (c *Client) BaseURL() string { return c.baseURL }

// Provider returns the provider identifier.
func (c *Client) Provider() string { return c.provider }

// DoJSON sends an HTTP request with optional JSON body and decodes the JSON response into out.
// It returns response headers so callers can extract pagination links/cursors.
func (c *Client) DoJSON(ctx context.Context, method, path string, reqBody, out any) (http.Header, error) {
	var bodyBytes []byte
	var err error
	if reqBody != nil {
		bodyBytes, err = json.Marshal(reqBody)
		if err != nil {
			return nil, fmt.Errorf("%w: marshal request: %v", contracts.ErrInvalidParams, err)
		}
	}
	raw, hdr, err := c.DoRaw(ctx, method, path, bodyBytes, "application/json")
	if err != nil {
		return hdr, err
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return hdr, fmt.Errorf("%s: decode response: %w", c.provider, err)
		}
	}
	return hdr, nil
}

// DoRaw executes an HTTP request with bounded response reading, 429/5xx retry,
// and at most one 401 refresh-and-retry attempt via AuthBridge.
func (c *Client) DoRaw(ctx context.Context, method, path string, body []byte, contentType string) ([]byte, http.Header, error) {
	fullURL := c.resolveURL(path)
	refreshed := false
	for attempt := 0; ; attempt++ {
		var bodyReader io.Reader
		if len(body) > 0 {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
		if err != nil {
			return nil, nil, err
		}
		req.Header.Set("User-Agent", c.userAgent)
		req.Header.Set("Accept", "application/json")
		if contentType != "" && len(body) > 0 {
			req.Header.Set("Content-Type", contentType)
		}
		for k, v := range c.headers {
			req.Header.Set(k, v)
		}
		if c.auth != nil {
			if tok, err := c.auth.Token(ctx); err == nil && tok != "" {
				if strings.EqualFold(c.authHeader, "Authorization") {
					req.Header.Set(c.authHeader, c.authScheme+" "+tok)
				} else {
					req.Header.Set(c.authHeader, tok)
				}
			}
		}

		resp, err := c.http.Do(req)
		if err != nil {
			return nil, nil, err
		}
		data, readErr := readBounded(resp.Body, c.maxBytes)
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, resp.Header, readErr
		}

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return data, resp.Header, nil
		}

		// Single 401 refresh-and-retry via T-10 AuthManager.
		if resp.StatusCode == http.StatusUnauthorized && !refreshed && c.auth != nil {
			refreshed = true
			if _, rErr := c.auth.Refresh(ctx); rErr == nil {
				attempt-- // Refresh retry does not consume a backoff retry slot.
				continue
			} else {
				return nil, resp.Header, fmt.Errorf("%w: %v", MapStatusError(c.provider, resp.StatusCode, data, resp.Header), rErr)
			}
		}

		apiErr := MapStatusError(c.provider, resp.StatusCode, data, resp.Header)
		retryable := resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode >= 500 && resp.StatusCode <= 599)
		if !retryable || attempt >= c.retry.MaxRetries {
			return nil, resp.Header, apiErr
		}
		wait := c.retry.backoffFor(attempt, apiErr.RateLimit.RetryAfter)
		if err := c.retry.Sleep(ctx, wait); err != nil {
			return nil, resp.Header, err
		}
	}
}

func (c *Client) resolveURL(path string) string {
	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		return path
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return c.baseURL + path
}

func readBounded(r io.Reader, limit int64) ([]byte, error) {
	lr := io.LimitReader(r, limit+1)
	data, err := io.ReadAll(lr)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%w: exceeded %d bytes", ErrResponseTooLarge, limit)
	}
	return data, nil
}
