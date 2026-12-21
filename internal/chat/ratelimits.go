package chat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// MaxUsageRetryAfter caps hostile/corrupt Retry-After headers at 24h (matching upstream).
const MaxUsageRetryAfter = 24 * time.Hour

// RateLimitProvider identifies all 14 upstream rate-limit providers.
type RateLimitProvider string

const (
	RLAntigravity RateLimitProvider = "antigravity"
	RLClaude      RateLimitProvider = "claude"
	RLCodex       RateLimitProvider = "codex"
	RLCopilot     RateLimitProvider = "copilot"
	RLCursor      RateLimitProvider = "cursor"
	RLDeepSeek    RateLimitProvider = "deepseek"
	RLGemini      RateLimitProvider = "gemini"
	RLGrok        RateLimitProvider = "grok"
	RLKimi        RateLimitProvider = "kimi"
	RLMinimax     RateLimitProvider = "minimax"
	RLMistralVibe RateLimitProvider = "mistral-vibe"
	RLMuse        RateLimitProvider = "muse"
	RLOpenCodeGo  RateLimitProvider = "opencode-go"
	RLZcode       RateLimitProvider = "zcode"
)

var allRateLimitProviders = []RateLimitProvider{
	RLAntigravity,
	RLClaude,
	RLCodex,
	RLCopilot,
	RLCursor,
	RLDeepSeek,
	RLGemini,
	RLGrok,
	RLKimi,
	RLMinimax,
	RLMistralVibe,
	RLMuse,
	RLOpenCodeGo,
	RLZcode,
}

// AllRateLimitProviders returns all 14 supported rate-limit providers.
func AllRateLimitProviders() []RateLimitProvider {
	out := make([]RateLimitProvider, len(allRateLimitProviders))
	copy(out, allRateLimitProviders)
	return out
}

// IsValidRateLimitProvider reports whether p is one of the 14 supported providers.
func IsValidRateLimitProvider(p RateLimitProvider) bool {
	return slices.Contains(allRateLimitProviders, p)
}

// ErrUnknownRateLimitProvider indicates an unsupported rate-limit provider key.
var ErrUnknownRateLimitProvider = fmt.Errorf("%w: unknown rate-limit provider", contracts.ErrInvalidParams)

// RateLimitWindow summarizes a single consumption window.
type RateLimitWindow struct {
	UsedPercent      float64   `json:"usedPercent"`
	WindowMinutes    int       `json:"windowMinutes,omitempty"`
	ResetsAt         time.Time `json:"resetsAt,omitempty"`
	ResetDescription string    `json:"resetDescription,omitempty"`
}

// RateLimitBucket represents one model/quota pool bucket.
type RateLimitBucket struct {
	Name             string    `json:"name"`
	UsedPercent      float64   `json:"usedPercent"`
	WindowMinutes    int       `json:"windowMinutes,omitempty"`
	ResetsAt         time.Time `json:"resetsAt,omitempty"`
	ResetDescription string    `json:"resetDescription,omitempty"`
}

// RateLimitReading is a provider snapshot produced by polling or live response headers.
type RateLimitReading struct {
	Provider    RateLimitProvider `json:"provider"`
	AccountID   string            `json:"accountId,omitempty"`
	Inactive    bool              `json:"inactive,omitempty"`
	Buckets     []RateLimitBucket `json:"buckets"`
	ObservedAt  time.Time         `json:"observedAt"`
	RetryAfter  time.Duration     `json:"retryAfter,omitempty"`
	FailureKind string            `json:"failureKind,omitempty"`
	Error       string            `json:"error,omitempty"`
}

// RateLimitSnapshot is the merged, consumer-facing state for one provider.
type RateLimitSnapshot struct {
	Provider        RateLimitProvider `json:"provider"`
	AccountID       string            `json:"accountId,omitempty"`
	Inactive        bool              `json:"inactive,omitempty"`
	Buckets         []RateLimitBucket `json:"buckets,omitempty"`
	MostConstrained *RateLimitWindow  `json:"mostConstrained,omitempty"`
	LastFetchedAt   time.Time         `json:"lastFetchedAt,omitempty"`
	NextAllowedAt   time.Time         `json:"nextAllowedAt,omitempty"`
	FailureKind     string            `json:"failureKind,omitempty"`
	LastError       string            `json:"lastError,omitempty"`
}

// CredentialLookup retrieves secrets strictly via internal/auth.
type CredentialLookup interface {
	GetCredential(provider auth.AccountProvider, accountID string) (string, error)
	SelectedAccountID(provider auth.AccountProvider) (string, error)
}

// AuthCredentialAdapter adapts *auth.AccountsService to CredentialLookup.
type AuthCredentialAdapter struct {
	Accounts *auth.AccountsService
}

func (a AuthCredentialAdapter) GetCredential(provider auth.AccountProvider, accountID string) (string, error) {
	if a.Accounts == nil {
		return "", auth.ErrSecretNotFound
	}
	return a.Accounts.GetCredential(provider, accountID)
}

func (a AuthCredentialAdapter) SelectedAccountID(provider auth.AccountProvider) (string, error) {
	if a.Accounts == nil {
		return "", nil
	}
	st, err := a.Accounts.Status(provider)
	if err != nil {
		return "", err
	}
	return st.SelectedAccountID, nil
}

// RateLimitProviderConfig configures an HTTP or custom adapter for one provider.
type RateLimitProviderConfig struct {
	Endpoint      string
	AuthProvider  auth.AccountProvider
	AccountID     string
	IncludeInactive bool
	MinInterval   time.Duration
	Fetcher       func(ctx context.Context, token string) (RateLimitReading, error)
}

// defaultAuthProvider maps each RateLimitProvider to its auth.AccountProvider (if any).
var defaultRateLimitAuthProvider = map[RateLimitProvider]auth.AccountProvider{
	RLAntigravity: auth.ProviderAntigravityAccounts,
	RLClaude:      auth.ProviderClaudeAccounts,
	RLCodex:       auth.ProviderCodexAccounts,
	RLCopilot:     auth.ProviderCopilotAccounts,
	RLCursor:      auth.ProviderCursorAccounts,
	RLDeepSeek:    auth.ProviderDeepSeek,
	RLGrok:        auth.ProviderGrokAccounts,
	RLMinimax:     auth.ProviderMinimax,
	RLOpenCodeGo:  auth.ProviderOpenCodeGo,
	RLZcode:       auth.ProviderZcodePlan,
}

// RateLimitsService consolidates all 14 upstream rate-limit providers into ~6 core methods
// with fetch queueing, retry-after gating, live merging, and auth integration.
type RateLimitsService struct {
	mu          sync.RWMutex
	creds       CredentialLookup
	httpClient  *http.Client
	now         func() time.Time
	configs     map[RateLimitProvider]RateLimitProviderConfig
	snapshots   map[RateLimitProvider]RateLimitSnapshot
	fetchSem    chan struct{}
	pollCancel  context.CancelFunc
	pollWG      sync.WaitGroup
}

// NewRateLimitsService constructs a RateLimitsService across all 14 providers.
func NewRateLimitsService(creds CredentialLookup, httpClient *http.Client) *RateLimitsService {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	configs := make(map[RateLimitProvider]RateLimitProviderConfig, len(allRateLimitProviders))
	snapshots := make(map[RateLimitProvider]RateLimitSnapshot, len(allRateLimitProviders))
	for _, p := range allRateLimitProviders {
		configs[p] = RateLimitProviderConfig{
			AuthProvider: defaultRateLimitAuthProvider[p],
			MinInterval:  30 * time.Second,
		}
		snapshots[p] = RateLimitSnapshot{Provider: p}
	}
	return &RateLimitsService{
		creds:      creds,
		httpClient: httpClient,
		now:        func() time.Time { return time.Now().UTC() },
		configs:    configs,
		snapshots:  snapshots,
		fetchSem:   make(chan struct{}, 4), // bounded fetch queue concurrency
	}
}

// ConfigureProvider registers endpoint/fetcher/account settings for provider.
func (s *RateLimitsService) ConfigureProvider(provider RateLimitProvider, cfg RateLimitProviderConfig) error {
	if !IsValidRateLimitProvider(provider) {
		return ErrUnknownRateLimitProvider
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if cfg.AuthProvider == "" {
		cfg.AuthProvider = defaultRateLimitAuthProvider[provider]
	}
	if cfg.MinInterval <= 0 {
		cfg.MinInterval = 30 * time.Second
	}
	s.configs[provider] = cfg
	return nil
}

// GetSnapshot returns the current snapshot for provider.
func (s *RateLimitsService) GetSnapshot(provider RateLimitProvider) (RateLimitSnapshot, error) {
	if !IsValidRateLimitProvider(provider) {
		return RateLimitSnapshot{}, ErrUnknownRateLimitProvider
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneSnapshot(s.snapshots[provider]), nil
}

// ListSnapshots returns snapshots for all 14 providers in canonical order.
func (s *RateLimitsService) ListSnapshots() []RateLimitSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]RateLimitSnapshot, 0, len(allRateLimitProviders))
	for _, p := range allRateLimitProviders {
		out = append(out, cloneSnapshot(s.snapshots[p]))
	}
	return out
}

// ApplyLiveReading merges an out-of-band reading (e.g., from HTTP response headers)
// into the provider's snapshot without discarding newer data.
func (s *RateLimitsService) ApplyLiveReading(reading RateLimitReading) (RateLimitSnapshot, error) {
	if !IsValidRateLimitProvider(reading.Provider) {
		return RateLimitSnapshot{}, ErrUnknownRateLimitProvider
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.mergeReadingLocked(reading)
	return cloneSnapshot(snap), nil
}

// Refresh fetches rate limits for provider respecting Retry-After backoff and the bounded fetch queue.
func (s *RateLimitsService) Refresh(ctx context.Context, provider RateLimitProvider) (RateLimitSnapshot, error) {
	if !IsValidRateLimitProvider(provider) {
		return RateLimitSnapshot{}, ErrUnknownRateLimitProvider
	}
	now := s.now()
	s.mu.RLock()
	cfg := s.configs[provider]
	current := s.snapshots[provider]
	s.mu.RUnlock()

	if !current.NextAllowedAt.IsZero() && now.Before(current.NextAllowedAt) {
		return cloneSnapshot(current), nil
	}

	// Acquire fetch queue slot respecting caller context.
	select {
	case s.fetchSem <- struct{}{}:
		defer func() { <-s.fetchSem }()
	case <-ctx.Done():
		return cloneSnapshot(current), ctx.Err()
	}

	token, accountID, err := s.lookupToken(cfg)
	if err != nil && !cfg.IncludeInactive {
		s.mu.Lock()
		snap := s.snapshots[provider]
		snap.FailureKind = "auth_missing"
		snap.LastError = err.Error()
		snap.LastFetchedAt = now
		s.snapshots[provider] = snap
		s.mu.Unlock()
		return cloneSnapshot(snap), err
	}

	var reading RateLimitReading
	switch {
	case cfg.Fetcher != nil:
		reading, err = cfg.Fetcher(ctx, token)
	case cfg.Endpoint != "":
		reading, err = s.fetchHTTP(ctx, provider, cfg.Endpoint, token)
	default:
		return cloneSnapshot(current), nil
	}
	reading.Provider = provider
	if reading.AccountID == "" {
		reading.AccountID = accountID
	}
	if reading.ObservedAt.IsZero() {
		reading.ObservedAt = s.now()
	}
	if err != nil && reading.Error == "" {
		reading.Error = err.Error()
		if reading.FailureKind == "" {
			reading.FailureKind = "request_failed"
		}
	}

	s.mu.Lock()
	snap := s.mergeReadingLocked(reading)
	s.mu.Unlock()
	return cloneSnapshot(snap), err
}

// RefreshAll refreshes all 14 providers concurrently bounded by the fetch queue.
func (s *RateLimitsService) RefreshAll(ctx context.Context) map[RateLimitProvider]RateLimitSnapshot {
	out := make(map[RateLimitProvider]RateLimitSnapshot, len(allRateLimitProviders))
	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for _, p := range allRateLimitProviders {
		wg.Add(1)
		go func(prov RateLimitProvider) {
			defer wg.Done()
			snap, _ := s.Refresh(ctx, prov)
			mu.Lock()
			out[prov] = snap
			mu.Unlock()
		}(p)
	}
	wg.Wait()
	return out
}

// StartPolling begins background polling at interval until StopPolling or ctx cancellation.
func (s *RateLimitsService) StartPolling(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Minute
	}
	s.StopPolling()
	pctx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.pollCancel = cancel
	s.mu.Unlock()
	s.pollWG.Add(1)
	go func() {
		defer s.pollWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-pctx.Done():
				return
			case <-ticker.C:
				s.RefreshAll(pctx)
			}
		}
	}()
}

// StopPolling terminates the background polling loop and waits for exit.
func (s *RateLimitsService) StopPolling() {
	s.mu.Lock()
	cancel := s.pollCancel
	s.pollCancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
		s.pollWG.Wait()
	}
}

func (s *RateLimitsService) lookupToken(cfg RateLimitProviderConfig) (token, accountID string, err error) {
	if s.creds == nil || cfg.AuthProvider == "" {
		return "", cfg.AccountID, nil
	}
	accountID = cfg.AccountID
	if accountID == "" {
		accountID, err = s.creds.SelectedAccountID(cfg.AuthProvider)
		if err != nil {
			return "", "", err
		}
	}
	if accountID == "" {
		return "", "", auth.ErrSecretNotFound
	}
	token, err = s.creds.GetCredential(cfg.AuthProvider, accountID)
	if err != nil {
		if errors.Is(err, auth.ErrSecretNotFound) {
			return "", accountID, err
		}
		return "", accountID, err
	}
	return token, accountID, nil
}

func (s *RateLimitsService) fetchHTTP(ctx context.Context, provider RateLimitProvider, endpoint, token string) (RateLimitReading, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return RateLimitReading{Provider: provider}, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return RateLimitReading{Provider: provider}, err
	}
	defer resp.Body.Close()

	retryAfter := ParseRetryAfter(resp.Header.Get("Retry-After"), s.now())
	if resp.StatusCode == http.StatusTooManyRequests {
		return RateLimitReading{
			Provider:    provider,
			RetryAfter:  retryAfter,
			FailureKind: "rate_limited",
			Error:       fmt.Sprintf("http %d", resp.StatusCode),
		}, fmt.Errorf("rate limit fetch %s: status %d", provider, resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return RateLimitReading{
			Provider:    provider,
			RetryAfter:  retryAfter,
			FailureKind: "http_error",
			Error:       fmt.Sprintf("http %d", resp.StatusCode),
		}, fmt.Errorf("rate limit fetch %s: status %d", provider, resp.StatusCode)
	}
	var payload struct {
		Buckets []RateLimitBucket `json:"buckets"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return RateLimitReading{
			Provider:    provider,
			FailureKind: "invalid_response",
			Error:       err.Error(),
		}, err
	}
	return RateLimitReading{
		Provider:   provider,
		Buckets:    payload.Buckets,
		RetryAfter: retryAfter,
		ObservedAt: s.now(),
	}, nil
}

func (s *RateLimitsService) mergeReadingLocked(r RateLimitReading) RateLimitSnapshot {
	snap := s.snapshots[r.Provider]
	obs := r.ObservedAt
	if obs.IsZero() {
		obs = s.now()
	}
	// Do not overwrite newer bucket readings with stale ones.
	if len(r.Buckets) > 0 && (snap.LastFetchedAt.IsZero() || !obs.Before(snap.LastFetchedAt)) {
		cp := make([]RateLimitBucket, len(r.Buckets))
		copy(cp, r.Buckets)
		snap.Buckets = cp
		snap.MostConstrained = DeriveMostConstrainedWindow(cp)
	}
	if r.AccountID != "" {
		snap.AccountID = r.AccountID
	}
	snap.Inactive = r.Inactive
	if obs.After(snap.LastFetchedAt) || snap.LastFetchedAt.IsZero() {
		snap.LastFetchedAt = obs
	}
	if r.RetryAfter > 0 {
		capped := min(r.RetryAfter, MaxUsageRetryAfter)
		next := obs.Add(capped)
		if next.After(snap.NextAllowedAt) {
			snap.NextAllowedAt = next
		}
	}
	snap.FailureKind = r.FailureKind
	snap.LastError = r.Error
	s.snapshots[r.Provider] = snap
	return snap
}

// DeriveMostConstrainedWindow matches upstream rate-limit-bucket-summary.ts:
// returns the single highest-consumption bucket rather than averaging.
func DeriveMostConstrainedWindow(buckets []RateLimitBucket) *RateLimitWindow {
	if len(buckets) == 0 {
		return nil
	}
	worst := buckets[0]
	for _, b := range buckets[1:] {
		if b.UsedPercent > worst.UsedPercent {
			worst = b
		}
	}
	return &RateLimitWindow{
		UsedPercent:      worst.UsedPercent,
		WindowMinutes:    worst.WindowMinutes,
		ResetsAt:         worst.ResetsAt,
		ResetDescription: worst.ResetDescription,
	}
}

// ParseRetryAfter parses an HTTP Retry-After header (seconds or HTTP-date),
// capping the result at MaxUsageRetryAfter (24h).
func ParseRetryAfter(value string, now time.Time) time.Duration {
	v := strings.TrimSpace(value)
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		d := time.Duration(secs) * time.Second
		if secs > int64(MaxUsageRetryAfter/time.Second) || d > MaxUsageRetryAfter {
			return MaxUsageRetryAfter
		}
		return d
	}
	if t, err := http.ParseTime(v); err == nil {
		d := t.Sub(now)
		if d <= 0 {
			return 0
		}
		return min(d, MaxUsageRetryAfter)
	}
	return 0
}

func cloneSnapshot(s RateLimitSnapshot) RateLimitSnapshot {
	if s.Buckets != nil {
		cp := make([]RateLimitBucket, len(s.Buckets))
		copy(cp, s.Buckets)
		s.Buckets = cp
	}
	if s.MostConstrained != nil {
		w := *s.MostConstrained
		s.MostConstrained = &w
	}
	return s
}
