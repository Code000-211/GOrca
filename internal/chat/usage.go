package chat

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/store"
)

// UsageProvider identifies one of the 4 consolidated upstream usage analytics providers.
type UsageProvider string

const (
	UsageClaude   UsageProvider = "claude"
	UsageCodex    UsageProvider = "codex"
	UsageOpenCode UsageProvider = "opencode"
	UsageMuse     UsageProvider = "muse"
)

var allUsageProviders = []UsageProvider{
	UsageClaude,
	UsageCodex,
	UsageOpenCode,
	UsageMuse,
}

// AllUsageProviders returns a copy of all 4 consolidated usage providers.
func AllUsageProviders() []UsageProvider {
	out := make([]UsageProvider, len(allUsageProviders))
	copy(out, allUsageProviders)
	return out
}

// IsValidUsageProvider reports whether p is one of the 4 supported usage providers.
func IsValidUsageProvider(p UsageProvider) bool {
	return slices.Contains(allUsageProviders, p)
}

// ErrUnknownUsageProvider indicates an unsupported usage provider key.
var ErrUnknownUsageProvider = fmt.Errorf("%w: unknown usage provider", contracts.ErrInvalidParams)

// TokenTotals stores normalized token counts across all 4 usage providers.
type TokenTotals struct {
	InputTokens        int64 `json:"inputTokens"`
	OutputTokens       int64 `json:"outputTokens"`
	CacheReadTokens    int64 `json:"cacheReadTokens"`
	CacheWriteTokens   int64 `json:"cacheWriteTokens"`
	CacheWrite1hTokens int64 `json:"cacheWrite1hTokens,omitempty"`
	ReasoningTokens    int64 `json:"reasoningTokens,omitempty"`
}

func (t TokenTotals) add(o TokenTotals) TokenTotals {
	return TokenTotals{
		InputTokens:        t.InputTokens + o.InputTokens,
		OutputTokens:       t.OutputTokens + o.OutputTokens,
		CacheReadTokens:    t.CacheReadTokens + o.CacheReadTokens,
		CacheWriteTokens:   t.CacheWriteTokens + o.CacheWriteTokens,
		CacheWrite1hTokens: t.CacheWrite1hTokens + o.CacheWrite1hTokens,
		ReasoningTokens:    t.ReasoningTokens + o.ReasoningTokens,
	}
}

// Total returns the total billed token volume.
func (t TokenTotals) Total() int64 {
	return t.InputTokens + t.OutputTokens + t.CacheReadTokens + t.CacheWriteTokens
}

// UsageEventRecord is one normalized, deduplicable usage record produced by a provider scanner.
type UsageEventRecord struct {
	Provider     UsageProvider `json:"provider"`
	DedupeKey    string        `json:"dedupeKey"`
	SessionID    string        `json:"sessionId"`
	MessageID    string        `json:"messageId,omitempty"`
	RequestID    string        `json:"requestId,omitempty"`
	UUID         string        `json:"uuid,omitempty"`
	Model        string        `json:"model"`
	WorktreeID   string        `json:"worktreeId,omitempty"`
	AutomationID string        `json:"automationId,omitempty"`
	Timestamp    time.Time     `json:"timestamp"`
	Tokens       TokenTotals   `json:"tokens"`
	ReportedCost *float64      `json:"reportedCostUsd,omitempty"`
}

// UsageScanState tracks enablement and scan progress for one provider.
type UsageScanState struct {
	Provider    UsageProvider `json:"provider"`
	Enabled     bool          `json:"enabled"`
	Scanning    bool          `json:"scanning"`
	LastScanAt  time.Time     `json:"lastScanAt,omitempty"`
	LastError   string        `json:"lastError,omitempty"`
	RecordCount int           `json:"recordCount"`
	DedupedRows int           `json:"dedupedRows"`
}

// UsageFilter filters summary, daily, breakdown, and recent-session queries.
type UsageFilter struct {
	Provider     UsageProvider
	WorktreeID   string
	AutomationID string
	Model        string
	Since        time.Time
	Until        time.Time
	Limit        int
}

// UsageSummary aggregates totals across matching records.
type UsageSummary struct {
	Provider       UsageProvider `json:"provider,omitempty"`
	RecordCount    int           `json:"recordCount"`
	SessionCount   int           `json:"sessionCount"`
	UnpricedCount  int           `json:"unpricedCount"`
	EstimatedCost  float64       `json:"estimatedCostUsd"`
	Tokens         TokenTotals   `json:"tokens"`
}

// UsageDailyBucket aggregates usage for a single UTC calendar day (YYYY-MM-DD).
type UsageDailyBucket struct {
	Day           string      `json:"day"`
	RecordCount   int         `json:"recordCount"`
	EstimatedCost float64     `json:"estimatedCostUsd"`
	Tokens        TokenTotals `json:"tokens"`
}

// UsageModelBreakdown aggregates usage by normalized model key.
type UsageModelBreakdown struct {
	Provider      UsageProvider `json:"provider"`
	Model         string        `json:"model"`
	RecordCount   int           `json:"recordCount"`
	Priced        bool          `json:"priced"`
	EstimatedCost float64       `json:"estimatedCostUsd"`
	Tokens        TokenTotals   `json:"tokens"`
}

// UsageSessionRow summarizes a single session for recent-session listings.
type UsageSessionRow struct {
	Provider      UsageProvider `json:"provider"`
	SessionID     string        `json:"sessionId"`
	WorktreeID    string        `json:"worktreeId,omitempty"`
	AutomationID  string        `json:"automationId,omitempty"`
	LastModel     string        `json:"lastModel,omitempty"`
	RecordCount   int           `json:"recordCount"`
	EstimatedCost float64       `json:"estimatedCostUsd"`
	Tokens        TokenTotals   `json:"tokens"`
	LastSeenAt    time.Time     `json:"lastSeenAt"`
}

// UsageSnapshot returns full rollup state for a single provider.
type UsageSnapshot struct {
	State          UsageScanState        `json:"state"`
	Summary        UsageSummary          `json:"summary"`
	Daily          []UsageDailyBucket    `json:"daily"`
	Breakdown      []UsageModelBreakdown `json:"breakdown"`
	RecentSessions []UsageSessionRow     `json:"recentSessions"`
}

// UsageScanner discovers and returns new records for a single UsageProvider.
type UsageScanner interface {
	Scan(ctx context.Context) ([]UsageEventRecord, error)
}

// UsageScannerFunc adapts a function into a UsageScanner.
type UsageScannerFunc func(ctx context.Context) ([]UsageEventRecord, error)

func (f UsageScannerFunc) Scan(ctx context.Context) ([]UsageEventRecord, error) {
	return f(ctx)
}

type providerUsageData struct {
	state   UsageScanState
	scanner UsageScanner
	dedupe  map[string]struct{}
	records []UsageEventRecord
}

// UsageService consolidates claudeUsage, codexUsage, openCodeUsage, and museUsage
// into a single generic interface backed by internal/store for durable writes.
type UsageService struct {
	mu        sync.RWMutex
	store     *store.Store
	now       func() time.Time
	providers map[UsageProvider]*providerUsageData
}

// NewUsageService creates a UsageService initialized for all 4 upstream providers.
func NewUsageService(st *store.Store) (*UsageService, error) {
	if st == nil {
		return nil, fmt.Errorf("%w: store is required", contracts.ErrInvalidParams)
	}
	providers := make(map[UsageProvider]*providerUsageData, len(allUsageProviders))
	for _, p := range allUsageProviders {
		providers[p] = &providerUsageData{
			state: UsageScanState{
				Provider: p,
				Enabled:  true,
			},
			dedupe: make(map[string]struct{}),
		}
	}
	return &UsageService{
		store:     st,
		now:       func() time.Time { return time.Now().UTC() },
		providers: providers,
	}, nil
}

// RegisterScanner attaches a scanner implementation for provider.
func (s *UsageService) RegisterScanner(provider UsageProvider, scanner UsageScanner) error {
	if !IsValidUsageProvider(provider) {
		return ErrUnknownUsageProvider
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.providers[provider].scanner = scanner
	return nil
}

// GetScanState returns the current enablement and scan metadata for provider.
func (s *UsageService) GetScanState(provider UsageProvider) (UsageScanState, error) {
	if !IsValidUsageProvider(provider) {
		return UsageScanState{}, ErrUnknownUsageProvider
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.providers[provider].state, nil
}

// SetEnabled enables or disables scanning for provider and persists the change via store.
func (s *UsageService) SetEnabled(ctx context.Context, provider UsageProvider, enabled bool) error {
	if !IsValidUsageProvider(provider) {
		return ErrUnknownUsageProvider
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	pd := s.providers[provider]
	next := pd.state
	next.Enabled = enabled
	if err := s.persist(ctx, "usage.state."+string(provider), next); err != nil {
		return err
	}
	pd.state = next
	return nil
}

// Refresh runs the registered scanner for provider, deduplicates and persists ingested records.
func (s *UsageService) Refresh(ctx context.Context, provider UsageProvider) (UsageScanState, error) {
	if !IsValidUsageProvider(provider) {
		return UsageScanState{}, ErrUnknownUsageProvider
	}
	s.mu.Lock()
	pd := s.providers[provider]
	if !pd.state.Enabled {
		st := pd.state
		s.mu.Unlock()
		return st, nil
	}
	scanner := pd.scanner
	pd.state.Scanning = true
	s.mu.Unlock()

	var (
		recs    []UsageEventRecord
		scanErr error
	)
	if scanner != nil {
		recs, scanErr = scanner.Scan(ctx)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	pd.state.Scanning = false
	pd.state.LastScanAt = s.now()
	if scanErr != nil {
		pd.state.LastError = scanErr.Error()
		_ = s.persist(ctx, "usage.state."+string(provider), pd.state)
		return pd.state, scanErr
	}
	pd.state.LastError = ""
	if err := s.ingestLocked(ctx, provider, recs); err != nil {
		pd.state.LastError = err.Error()
		return pd.state, err
	}
	if err := s.persist(ctx, "usage.state."+string(provider), pd.state); err != nil {
		return pd.state, err
	}
	return pd.state, nil
}

// IngestRecords directly appends and deduplicates usage records for provider.
func (s *UsageService) IngestRecords(ctx context.Context, provider UsageProvider, recs []UsageEventRecord) (added, deduped int, err error) {
	if !IsValidUsageProvider(provider) {
		return 0, 0, ErrUnknownUsageProvider
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	pd := s.providers[provider]
	beforeRecs := len(pd.records)
	beforeDup := pd.state.DedupedRows
	if err := s.ingestLocked(ctx, provider, recs); err != nil {
		return 0, 0, err
	}
	return len(pd.records) - beforeRecs, pd.state.DedupedRows - beforeDup, nil
}

func (s *UsageService) ingestLocked(ctx context.Context, provider UsageProvider, recs []UsageEventRecord) error {
	pd := s.providers[provider]
	var accepted []UsageEventRecord
	for _, r := range recs {
		r.Provider = provider
		if r.Timestamp.IsZero() {
			r.Timestamp = s.now()
		}
		key := BuildUsageDedupeKey(r)
		if key != "" {
			if _, exists := pd.dedupe[key]; exists {
				pd.state.DedupedRows++
				continue
			}
			r.DedupeKey = key
			pd.dedupe[key] = struct{}{}
		}
		accepted = append(accepted, r)
	}
	if len(accepted) > 0 {
		if err := s.persist(ctx, fmt.Sprintf("usage.batch.%s.%d", provider, s.now().UnixNano()), accepted); err != nil {
			// Roll back dedupe keys if store rejects the write.
			for _, r := range accepted {
				if r.DedupeKey != "" {
					delete(pd.dedupe, r.DedupeKey)
				}
			}
			return err
		}
		pd.records = append(pd.records, accepted...)
		pd.state.RecordCount = len(pd.records)
	}
	return nil
}

// GetSnapshot returns the full rollup snapshot for a single provider.
func (s *UsageService) GetSnapshot(ctx context.Context, provider UsageProvider) (UsageSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return UsageSnapshot{}, err
	}
	if !IsValidUsageProvider(provider) {
		return UsageSnapshot{}, ErrUnknownUsageProvider
	}
	f := UsageFilter{Provider: provider}
	state, _ := s.GetScanState(provider)
	summary, err := s.GetSummary(ctx, f)
	if err != nil {
		return UsageSnapshot{}, err
	}
	daily, err := s.GetDaily(ctx, f)
	if err != nil {
		return UsageSnapshot{}, err
	}
	breakdown, err := s.GetBreakdown(ctx, f)
	if err != nil {
		return UsageSnapshot{}, err
	}
	recent, err := s.GetRecentSessions(ctx, f)
	if err != nil {
		return UsageSnapshot{}, err
	}
	return UsageSnapshot{
		State:          state,
		Summary:        summary,
		Daily:          daily,
		Breakdown:      breakdown,
		RecentSessions: recent,
	}, nil
}

// GetSummary returns aggregated token and cost totals matching filter.
func (s *UsageService) GetSummary(ctx context.Context, filter UsageFilter) (UsageSummary, error) {
	if err := ctx.Err(); err != nil {
		return UsageSummary{}, err
	}
	recs, err := s.matchingRecords(filter)
	if err != nil {
		return UsageSummary{}, err
	}
	sum := UsageSummary{Provider: filter.Provider}
	sessions := make(map[string]struct{})
	for _, r := range recs {
		sum.RecordCount++
		sum.Tokens = sum.Tokens.add(r.Tokens)
		if r.SessionID != "" {
			sessions[string(r.Provider)+":"+r.SessionID] = struct{}{}
		}
		if cost, ok := estimateRecordCost(r); ok {
			sum.EstimatedCost += cost
		} else {
			sum.UnpricedCount++
		}
	}
	sum.SessionCount = len(sessions)
	return sum, nil
}

// GetDaily returns UTC daily buckets sorted ascending by day.
func (s *UsageService) GetDaily(ctx context.Context, filter UsageFilter) ([]UsageDailyBucket, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	recs, err := s.matchingRecords(filter)
	if err != nil {
		return nil, err
	}
	byDay := make(map[string]*UsageDailyBucket)
	for _, r := range recs {
		day := r.Timestamp.UTC().Format("2006-01-02")
		b, ok := byDay[day]
		if !ok {
			b = &UsageDailyBucket{Day: day}
			byDay[day] = b
		}
		b.RecordCount++
		b.Tokens = b.Tokens.add(r.Tokens)
		if cost, ok := estimateRecordCost(r); ok {
			b.EstimatedCost += cost
		}
	}
	days := make([]string, 0, len(byDay))
	for d := range byDay {
		days = append(days, d)
	}
	sort.Strings(days)
	out := make([]UsageDailyBucket, 0, len(days))
	for _, d := range days {
		out = append(out, *byDay[d])
	}
	return out, nil
}

// GetBreakdown returns usage grouped by (provider, normalized model), sorted by cost descending.
func (s *UsageService) GetBreakdown(ctx context.Context, filter UsageFilter) ([]UsageModelBreakdown, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	recs, err := s.matchingRecords(filter)
	if err != nil {
		return nil, err
	}
	type bk struct {
		p UsageProvider
		m string
	}
	byKey := make(map[bk]*UsageModelBreakdown)
	for _, r := range recs {
		modelKey := NormalizeUsageModel(r.Provider, r.Model)
		if modelKey == "" {
			modelKey = strings.TrimSpace(r.Model)
		}
		k := bk{p: r.Provider, m: modelKey}
		b, ok := byKey[k]
		if !ok {
			b = &UsageModelBreakdown{Provider: r.Provider, Model: modelKey}
			byKey[k] = b
		}
		b.RecordCount++
		b.Tokens = b.Tokens.add(r.Tokens)
		if cost, ok := estimateRecordCost(r); ok {
			b.Priced = true
			b.EstimatedCost += cost
		}
	}
	out := make([]UsageModelBreakdown, 0, len(byKey))
	for _, b := range byKey {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].EstimatedCost != out[j].EstimatedCost {
			return out[i].EstimatedCost > out[j].EstimatedCost
		}
		if out[i].Provider != out[j].Provider {
			return out[i].Provider < out[j].Provider
		}
		return out[i].Model < out[j].Model
	})
	return out, nil
}

// GetRecentSessions returns sessions ordered most-recently-seen first.
func (s *UsageService) GetRecentSessions(ctx context.Context, filter UsageFilter) ([]UsageSessionRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	recs, err := s.matchingRecords(filter)
	if err != nil {
		return nil, err
	}
	type sk struct {
		p   UsageProvider
		sid string
	}
	bySess := make(map[sk]*UsageSessionRow)
	for _, r := range recs {
		k := sk{p: r.Provider, sid: r.SessionID}
		row, ok := bySess[k]
		if !ok {
			row = &UsageSessionRow{
				Provider:     r.Provider,
				SessionID:    r.SessionID,
				WorktreeID:   r.WorktreeID,
				AutomationID: r.AutomationID,
			}
			bySess[k] = row
		}
		row.RecordCount++
		row.Tokens = row.Tokens.add(r.Tokens)
		if cost, ok := estimateRecordCost(r); ok {
			row.EstimatedCost += cost
		}
		if r.WorktreeID != "" && row.WorktreeID == "" {
			row.WorktreeID = r.WorktreeID
		}
		if r.AutomationID != "" && row.AutomationID == "" {
			row.AutomationID = r.AutomationID
		}
		if r.Timestamp.After(row.LastSeenAt) || row.LastSeenAt.IsZero() {
			row.LastSeenAt = r.Timestamp
			row.LastModel = r.Model
		}
	}
	out := make([]UsageSessionRow, 0, len(bySess))
	for _, row := range bySess {
		out = append(out, *row)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastSeenAt.Equal(out[j].LastSeenAt) {
			return out[i].LastSeenAt.After(out[j].LastSeenAt)
		}
		return out[i].SessionID < out[j].SessionID
	})
	if filter.Limit > 0 && len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return out, nil
}

func (s *UsageService) matchingRecords(filter UsageFilter) ([]UsageEventRecord, error) {
	if filter.Provider != "" && !IsValidUsageProvider(filter.Provider) {
		return nil, ErrUnknownUsageProvider
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	providers := allUsageProviders
	if filter.Provider != "" {
		providers = []UsageProvider{filter.Provider}
	}
	var out []UsageEventRecord
	for _, p := range providers {
		for _, r := range s.providers[p].records {
			if filter.WorktreeID != "" && r.WorktreeID != filter.WorktreeID {
				continue
			}
			if filter.AutomationID != "" && r.AutomationID != filter.AutomationID {
				continue
			}
			if filter.Model != "" && NormalizeUsageModel(p, r.Model) != NormalizeUsageModel(p, filter.Model) && r.Model != filter.Model {
				continue
			}
			if !filter.Since.IsZero() && r.Timestamp.Before(filter.Since) {
				continue
			}
			if !filter.Until.IsZero() && r.Timestamp.After(filter.Until) {
				continue
			}
			out = append(out, r)
		}
	}
	return out, nil
}

func (s *UsageService) persist(ctx context.Context, key string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = s.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     key,
		Payload: payload,
	})
	return err
}

// HydrateFromStore reloads persisted usage scan states and event batches from SQLite
// (reading kv_state mutations and any matching settings entries) so usage analytics
// survive daemon restarts. It is safe and idempotent to call repeatedly.
func (s *UsageService) HydrateFromStore(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	type kvEntry struct {
		key     string
		payload []byte
	}
	var entries []kvEntry

	rows, err := s.store.DB().QueryContext(ctx, `SELECT key, payload FROM kv_state WHERE key LIKE 'usage.%' ORDER BY key`)
	if err != nil {
		return fmt.Errorf("hydrate usage kv_state: %w", err)
	}
	for rows.Next() {
		var e kvEntry
		if err := rows.Scan(&e.key, &e.payload); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan usage kv_state: %w", err)
		}
		entries = append(entries, e)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close usage kv_state rows: %w", err)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate usage kv_state: %w", err)
	}

	if settings, err := s.store.ListSettings(ctx); err == nil {
		for _, rec := range settings {
			if strings.HasPrefix(rec.Key, "usage.") {
				entries = append(entries, kvEntry{key: rec.Key, payload: []byte(rec.ValueJSON)})
			}
		}
	}

	states := make(map[UsageProvider]UsageScanState)
	batches := make(map[UsageProvider][]UsageEventRecord)
	for _, e := range entries {
		switch {
		case strings.HasPrefix(e.key, "usage.state."):
			p := UsageProvider(strings.TrimPrefix(e.key, "usage.state."))
			if !IsValidUsageProvider(p) {
				continue
			}
			var st UsageScanState
			if err := json.Unmarshal(e.payload, &st); err != nil {
				continue
			}
			st.Provider = p
			st.Scanning = false
			states[p] = st
		case strings.HasPrefix(e.key, "usage.batch."):
			rest := strings.TrimPrefix(e.key, "usage.batch.")
			dot := strings.IndexByte(rest, '.')
			if dot <= 0 {
				continue
			}
			p := UsageProvider(rest[:dot])
			if !IsValidUsageProvider(p) {
				continue
			}
			var recs []UsageEventRecord
			if err := json.Unmarshal(e.payload, &recs); err != nil {
				continue
			}
			batches[p] = append(batches[p], recs...)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range allUsageProviders {
		pd := s.providers[p]
		for _, r := range batches[p] {
			r.Provider = p
			key := BuildUsageDedupeKey(r)
			if key != "" {
				if _, exists := pd.dedupe[key]; exists {
					continue
				}
				r.DedupeKey = key
				pd.dedupe[key] = struct{}{}
			}
			pd.records = append(pd.records, r)
		}
		if st, ok := states[p]; ok {
			st.RecordCount = len(pd.records)
			pd.state = st
		} else {
			pd.state.RecordCount = len(pd.records)
		}
	}
	return nil
}

// BuildUsageDedupeKey produces the canonical per-provider deduplication key matching upstream.
func BuildUsageDedupeKey(r UsageEventRecord) string {
	if k := strings.TrimSpace(r.DedupeKey); k != "" {
		return k
	}
	msgID := strings.TrimSpace(r.MessageID)
	reqID := strings.TrimSpace(r.RequestID)
	uuid := strings.TrimSpace(r.UUID)
	switch r.Provider {
	case UsageClaude:
		if msgID != "" && reqID != "" {
			return msgID + ":" + reqID
		}
		if msgID != "" {
			return "msg:" + msgID
		}
		if uuid != "" {
			return "uuid:" + uuid
		}
		return ""
	case UsageCodex:
		if reqID != "" {
			return "codex:" + r.SessionID + ":" + reqID
		}
		if uuid != "" {
			return "codex:" + uuid
		}
		return ""
	case UsageOpenCode:
		if msgID != "" {
			return "opencode:" + r.SessionID + ":" + msgID
		}
		if uuid != "" {
			return "opencode:" + uuid
		}
		return ""
	case UsageMuse:
		if msgID != "" {
			return "muse:" + r.SessionID + ":" + msgID
		}
		if uuid != "" {
			return "muse:" + uuid
		}
		return ""
	default:
		return ""
	}
}

// --- Exact upstream pricing tables (Claude & Codex) ---

type claudeRateTier struct {
	input        float64
	output       float64
	cacheRead    float64
	cacheWrite   float64
	cacheWrite1h float64
}

type claudeModelPricing struct {
	claudeRateTier
	longThreshold int64
	long          *claudeRateTier
}

var sonnet4LongContext = &claudeRateTier{
	input:        6,
	output:       22.5,
	cacheRead:    0.6,
	cacheWrite:   7.5,
	cacheWrite1h: 12,
}

var claudePricingTable = map[string]claudeModelPricing{
	"claude-fable-5-2":  {claudeRateTier: claudeRateTier{8, 40, 0.2, 10, 16}},
	"claude-mythos-5-2": {claudeRateTier: claudeRateTier{8, 40, 0.2, 10, 16}},
	"claude-fable-5-1":  {claudeRateTier: claudeRateTier{10, 50, 0.25, 12.5, 20}},
	"claude-mythos-5-1": {claudeRateTier: claudeRateTier{10, 50, 0.25, 12.5, 20}},
	"claude-fable-5":    {claudeRateTier: claudeRateTier{10, 50, 1, 12.5, 20}},
	"claude-mythos-5":   {claudeRateTier: claudeRateTier{10, 50, 1, 12.5, 20}},
	"claude-opus-5-5":   {claudeRateTier: claudeRateTier{4, 20, 0.2, 5, 8}},
	"claude-opus-5":     {claudeRateTier: claudeRateTier{5, 25, 0.5, 6.25, 10}},
	"claude-sonnet-5-5": {claudeRateTier: claudeRateTier{2, 10, 0.1, 2.5, 4}},
	"claude-sonnet-5":   {claudeRateTier: claudeRateTier{2, 10, 0.2, 2.5, 4}},
	"claude-opus-4-8":   {claudeRateTier: claudeRateTier{5, 25, 0.5, 6.25, 10}},
	"claude-opus-4-7":   {claudeRateTier: claudeRateTier{5, 25, 0.5, 6.25, 10}},
	"claude-opus-4-6":   {claudeRateTier: claudeRateTier{5, 25, 0.5, 6.25, 10}},
	"claude-opus-4-5":   {claudeRateTier: claudeRateTier{5, 25, 0.5, 6.25, 10}},
	"claude-opus-4-1":   {claudeRateTier: claudeRateTier{15, 75, 1.5, 18.75, 30}},
	"claude-opus-4":     {claudeRateTier: claudeRateTier{15, 75, 1.5, 18.75, 30}},
	"claude-sonnet-4-6": {claudeRateTier: claudeRateTier{3, 15, 0.3, 3.75, 6}},
	"claude-sonnet-4-5": {claudeRateTier: claudeRateTier{3, 15, 0.3, 3.75, 6}, longThreshold: 200_000, long: sonnet4LongContext},
	"claude-sonnet-4":   {claudeRateTier: claudeRateTier{3, 15, 0.3, 3.75, 6}, longThreshold: 200_000, long: sonnet4LongContext},
	"claude-sonnet-3-7": {claudeRateTier: claudeRateTier{3, 15, 0.3, 3.75, 6}},
	"claude-sonnet-3-5": {claudeRateTier: claudeRateTier{3, 15, 0.3, 3.75, 6}},
	"claude-haiku-5-5": {
		claudeRateTier: claudeRateTier{0.1, 0.5, 0.01, 0.125, 0.2},
		longThreshold:  100_000,
		long:           &claudeRateTier{0.5, 2.5, 0.05, 0.625, 1},
	},
	"claude-haiku-4-5": {claudeRateTier: claudeRateTier{1, 5, 0.1, 1.25, 2}},
	"claude-haiku-3-5": {claudeRateTier: claudeRateTier{0.8, 4, 0.08, 1, 1.6}},
	"claude-haiku-3":   {claudeRateTier: claudeRateTier{0.25, 1.25, 0.03, 0.3, 0.5}},
}

var claudeModelAliases = map[string]string{
	"model_placeholder_m26": "claude-opus-4-6",
	"model_placeholder_m35": "claude-sonnet-4-6",
}

var (
	claudeFamilyFirstRe = regexp.MustCompile(`(?:^|[^a-z])(fable|mythos|opus|sonnet|haiku)-(\d{1,2})(?:-(\d{1,2})(?:[^0-9a-z]|$))?`)
	claudeVerFirstRe    = regexp.MustCompile(`(?:^|[^0-9a-z])(\d{1,2})(?:-(\d{1,2}))?-(fable|mythos|opus|sonnet|haiku)(?:[^a-z]|$)`)
)

type codexRateTier struct {
	input       float64
	cachedInput float64
	output      float64
}

type codexModelPricing struct {
	codexRateTier
	long *codexRateTier
}

const codexLongContextThreshold int64 = 272_000

var codexPricingTable = map[string]codexModelPricing{
	"gpt-5":               {codexRateTier: codexRateTier{1.25, 0.125, 10}},
	"gpt-5.1":             {codexRateTier: codexRateTier{1.25, 0.125, 10}},
	"gpt-5.1-codex":       {codexRateTier: codexRateTier{1.25, 0.125, 10}},
	"gpt-5.1-codex-max":   {codexRateTier: codexRateTier{1.25, 0.125, 10}},
	"gpt-5.1-codex-mini":  {codexRateTier: codexRateTier{0.25, 0.025, 2}},
	"gpt-5.2":             {codexRateTier: codexRateTier{1.75, 0.175, 14}},
	"gpt-5.2-pro":         {codexRateTier: codexRateTier{21, 21, 168}},
	"gpt-5.2-codex":       {codexRateTier: codexRateTier{1.75, 0.175, 14}},
	"gpt-5.3":             {codexRateTier: codexRateTier{1.75, 0.175, 14}},
	"gpt-5.3-codex":       {codexRateTier: codexRateTier{1.75, 0.175, 14}},
	"gpt-5.3-codex-spark": {codexRateTier: codexRateTier{1.75, 0.175, 14}},
	"gpt-5.4-mini":        {codexRateTier: codexRateTier{0.75, 0.075, 4.5}},
	"gpt-5.4-nano":        {codexRateTier: codexRateTier{0.2, 0.02, 1.25}},
	"gpt-5.4-pro":         {codexRateTier: codexRateTier{30, 30, 180}, long: &codexRateTier{60, 60, 270}},
	"gpt-5.4":             {codexRateTier: codexRateTier{2.5, 0.25, 15}, long: &codexRateTier{5, 0.5, 22.5}},
	"gpt-5.5-pro":         {codexRateTier: codexRateTier{30, 30, 180}, long: &codexRateTier{60, 60, 270}},
	"gpt-5.5":             {codexRateTier: codexRateTier{5, 0.5, 30}, long: &codexRateTier{10, 1, 45}},
	"gpt-5.6-sol":         {codexRateTier: codexRateTier{4, 0.4, 20}, long: &codexRateTier{8, 0.8, 30}},
	"gpt-5.6-terra":       {codexRateTier: codexRateTier{2, 0.2, 12}, long: &codexRateTier{4, 0.4, 18}},
	"gpt-5.6-luna":        {codexRateTier: codexRateTier{0.2, 0.02, 1.2}, long: &codexRateTier{0.4, 0.04, 1.8}},
	"gpt-6-astra":         {codexRateTier: codexRateTier{10, 1, 50}, long: &codexRateTier{20, 2, 75}},
	"gpt-6-sol":           {codexRateTier: codexRateTier{2, 0.2, 10}, long: &codexRateTier{4, 0.4, 15}},
	"gpt-6.1-sol":         {codexRateTier: codexRateTier{2, 0.1, 10}, long: &codexRateTier{4, 0.2, 15}},
	"gpt-6.1-terra":       {codexRateTier: codexRateTier{1, 0.05, 5}, long: &codexRateTier{2, 0.1, 7.5}},
	"gpt-6.2-astra":       {codexRateTier: codexRateTier{8, 0.4, 40}, long: &codexRateTier{16, 0.8, 60}},
	"gpt-6.2-sol":         {codexRateTier: codexRateTier{2, 0.1, 10}, long: &codexRateTier{4, 0.2, 15}},
	"gpt-6.3-astra":       {codexRateTier: codexRateTier{8, 0.4, 40}, long: &codexRateTier{16, 0.8, 60}},
	"gpt-6-luna":          {codexRateTier: codexRateTier{0.1, 0.01, 0.5}, long: &codexRateTier{0.2, 0.02, 0.75}},
}

var (
	codexDatedSuffixRe  = regexp.MustCompile(`-\d{4}-\d{2}-\d{2}$`)
	codexParenTierRe    = regexp.MustCompile(`^(.*)\(([^()]*)\)$`)
	codexDashTiers      = []string{"minimal", "low", "medium", "high", "xhigh", "auto", "none"}
	codexParenAllTiers  = append(append([]string(nil), codexDashTiers...), "max", "ultra")
)

// NormalizeUsageModel maps provider-specific model IDs to canonical pricing keys.
func NormalizeUsageModel(provider UsageProvider, model string) string {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return ""
	}
	switch provider {
	case UsageClaude:
		if alias, ok := claudeModelAliases[m]; ok {
			return alias
		}
		norm := strings.ReplaceAll(m, ".", "-")
		if g := claudeFamilyFirstRe.FindStringSubmatch(norm); g != nil {
			key := buildClaudeKey(g[1], g[2], g[3])
			if _, ok := claudePricingTable[key]; ok {
				return key
			}
		}
		if g := claudeVerFirstRe.FindStringSubmatch(norm); g != nil {
			key := buildClaudeKey(g[3], g[1], g[2])
			if _, ok := claudePricingTable[key]; ok {
				return key
			}
		}
		return ""
	case UsageCodex:
		if match := codexParenTierRe.FindStringSubmatch(m); match != nil {
			tier := strings.TrimSpace(match[2])
			if !slices.Contains(codexParenAllTiers, tier) {
				return ""
			}
			m = strings.TrimSpace(match[1])
		}
		for range 4 {
			stripped := false
			for _, tier := range codexDashTiers {
				if strings.HasSuffix(m, "-"+tier) {
					m = strings.TrimSuffix(m, "-"+tier)
					stripped = true
					break
				}
			}
			if !stripped {
				break
			}
		}
		m = codexDatedSuffixRe.ReplaceAllString(m, "")
		if m == "gpt-5-codex" {
			return "gpt-5"
		}
		if m == "gpt-5.6" {
			return "gpt-5.6-sol"
		}
		// Match longest prefix present in codexPricingTable.
		best := ""
		for k := range codexPricingTable {
			if (m == k || strings.HasPrefix(m, k+"-")) && len(k) > len(best) {
				best = k
			}
		}
		return best
	default:
		// OpenCode and Muse may carry Claude or Codex model names directly.
		if k := NormalizeUsageModel(UsageClaude, m); k != "" {
			return k
		}
		if k := NormalizeUsageModel(UsageCodex, m); k != "" {
			return k
		}
		return m
	}
}

func buildClaudeKey(family, major, minor string) string {
	if minor == "" || minor == "0" {
		return "claude-" + family + "-" + major
	}
	return "claude-" + family + "-" + major + "-" + minor
}

// EstimateUsageCostUSD estimates USD cost using upstream pricing tables.
// Unknown models return (0, false) — never fabricating a cost.
func EstimateUsageCostUSD(provider UsageProvider, model string, tokens TokenTotals) (float64, bool) {
	switch provider {
	case UsageClaude:
		key := NormalizeUsageModel(UsageClaude, model)
		p, ok := claudePricingTable[key]
		if !ok {
			return 0, false
		}
		tier := p.claudeRateTier
		prompt := tokens.InputTokens + tokens.CacheReadTokens + tokens.CacheWriteTokens
		if p.long != nil && prompt > p.longThreshold {
			tier = *p.long
		}
		write1h := min(max(tokens.CacheWrite1hTokens, 0), tokens.CacheWriteTokens)
		cost := float64(tokens.InputTokens)*tier.input +
			float64(tokens.OutputTokens)*tier.output +
			float64(tokens.CacheReadTokens)*tier.cacheRead +
			float64(tokens.CacheWriteTokens-write1h)*tier.cacheWrite +
			float64(write1h)*tier.cacheWrite1h
		return cost / 1_000_000, true
	case UsageCodex:
		key := NormalizeUsageModel(UsageCodex, model)
		p, ok := codexPricingTable[key]
		if !ok {
			return 0, false
		}
		tier := p.codexRateTier
		if p.long != nil && (tokens.InputTokens+tokens.CacheReadTokens) > codexLongContextThreshold {
			tier = *p.long
		}
		cost := float64(tokens.InputTokens)*tier.input +
			float64(tokens.CacheReadTokens)*tier.cachedInput +
			float64(tokens.OutputTokens)*tier.output
		return cost / 1_000_000, true
	default:
		if c, ok := EstimateUsageCostUSD(UsageClaude, model, tokens); ok {
			return c, true
		}
		return EstimateUsageCostUSD(UsageCodex, model, tokens)
	}
}

func estimateRecordCost(r UsageEventRecord) (float64, bool) {
	if r.ReportedCost != nil {
		return *r.ReportedCost, true
	}
	return EstimateUsageCostUSD(r.Provider, r.Model, r.Tokens)
}
