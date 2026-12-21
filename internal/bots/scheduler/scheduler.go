package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/orchestration"
	"github.com/Code000-211/GORCA/internal/bots"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/integrations"
)

// TriggerKind classifies how an automation is triggered.
type TriggerKind string

const (
	TriggerCron    TriggerKind = "cron"
	TriggerPRWatch TriggerKind = "pr_watch"
	TriggerManual  TriggerKind = "manual"
)

// Automation defines a scheduled or PR-watched automation job.
type Automation struct {
	ID          string               `json:"id"`
	Name        string               `json:"name"`
	BotID       string               `json:"botId"`
	Cron        string               `json:"cron,omitempty"`
	Timezone    string               `json:"timezone,omitempty"`
	Trigger     TriggerKind          `json:"trigger"`
	Enabled     bool                 `json:"enabled"`
	PRWatchRepo *integrations.RepoRef `json:"prWatchRepo,omitempty"`
	Prompt      string               `json:"prompt,omitempty"`
	CreatedAt   time.Time            `json:"createdAt"`
	UpdatedAt   time.Time            `json:"updatedAt"`
	LastRunAt   time.Time            `json:"lastRunAt,omitempty"`
	NextFireAt  time.Time            `json:"nextFireAt,omitempty"`
}

// RunRecord captures one execution attempt of an automation.
type RunRecord struct {
	ID           string    `json:"id"`
	AutomationID string    `json:"automationId"`
	Epoch        uint64    `json:"epoch"`
	Trigger      TriggerKind `json:"trigger"`
	StartedAt    time.Time `json:"startedAt"`
	FinishedAt   time.Time `json:"finishedAt"`
	Success      bool      `json:"success"`
	Error        string    `json:"error,omitempty"`
}

// RunHandler executes a triggered automation.
type RunHandler func(ctx context.Context, auto Automation, epoch uint64) error

type automationEntry struct {
	auto       Automation
	compiled   *CronExpr
	loc        *time.Location
	seenPRSHAs map[int]string
}

// Scheduler manages automation CRUD, deterministic cron firing, PR-watch
// triggers, restart catch-up epoch deduplication via orchestration.RestartCatchUp,
// single-use dispatch tokens via orchestration.TokenLedger, and circuit-breaker
// backoff via orchestration.CircuitBreaker.
//
// Lock ordering: Scheduler never holds s.mu while calling Store, ForgeProvider,
// RunHandler, or orchestration locks.
type Scheduler struct {
	clock   Clock
	store   contracts.Store
	catchUp *orchestration.RestartCatchUp
	breaker *orchestration.CircuitBreaker
	tokens  *orchestration.TokenLedger
	handler RunHandler

	nextTokenID atomic.Uint64
	nextRunID   atomic.Uint64

	mu       sync.Mutex
	entries  map[string]*automationEntry
	history  map[string][]RunRecord
	maxHist  int
	baseBack time.Duration
	maxBack  time.Duration
	failSeq  map[string]int
	coolTill map[string]time.Time
}

// Option configures a Scheduler.
type Option func(*Scheduler)

// WithClock sets the clock used for scheduling and run timestamps.
func WithClock(c Clock) Option {
	return func(s *Scheduler) {
		if c != nil {
			s.clock = c
		}
	}
}

// WithStore attaches a contracts.Store for durable automation mutations.
func WithStore(st contracts.Store) Option {
	return func(s *Scheduler) {
		s.store = st
	}
}

// WithRestartCatchUp attaches the T-08 RestartCatchUp epoch guard.
func WithRestartCatchUp(rc *orchestration.RestartCatchUp) Option {
	return func(s *Scheduler) {
		if rc != nil {
			s.catchUp = rc
		}
	}
}

// WithCircuitBreaker attaches the T-08 CircuitBreaker.
func WithCircuitBreaker(cb *orchestration.CircuitBreaker) Option {
	return func(s *Scheduler) {
		if cb != nil {
			s.breaker = cb
		}
	}
}

// WithTokenLedger attaches the T-08 TokenLedger for single-use dispatch tokens.
func WithTokenLedger(tl *orchestration.TokenLedger) Option {
	return func(s *Scheduler) {
		if tl != nil {
			s.tokens = tl
		}
	}
}

// WithRunHandler sets the callback invoked when an automation fires.
func WithRunHandler(h RunHandler) Option {
	return func(s *Scheduler) {
		s.handler = h
	}
}

// WithBackoff configures exponential per-automation backoff after failures.
func WithBackoff(base, max time.Duration) Option {
	return func(s *Scheduler) {
		if base > 0 {
			s.baseBack = base
		}
		if max > 0 {
			s.maxBack = max
		}
	}
}

// New constructs a Scheduler with sensible defaults.
func New(opts ...Option) *Scheduler {
	s := &Scheduler{
		clock:    RealClock{},
		catchUp:  orchestration.NewRestartCatchUp(0),
		breaker:  orchestration.NewCircuitBreaker(orchestration.MaxFailuresDefault),
		tokens:   orchestration.NewTokenLedger(orchestration.MaxTokensDefault),
		entries:  make(map[string]*automationEntry),
		history:  make(map[string][]RunRecord),
		maxHist:  64,
		baseBack: time.Second,
		maxBack:  5 * time.Minute,
		failSeq:  make(map[string]int),
		coolTill: make(map[string]time.Time),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func compileEntry(auto Automation, now time.Time) (*automationEntry, error) {
	if auto.ID == "" {
		return nil, fmt.Errorf("%w: automation id is required", contracts.ErrInvalidParams)
	}
	if auto.Trigger == "" {
		auto.Trigger = TriggerCron
	}
	loc := time.UTC
	if auto.Timezone != "" {
		loaded, err := time.LoadLocation(auto.Timezone)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid timezone %q: %v", contracts.ErrInvalidParams, auto.Timezone, err)
		}
		loc = loaded
	}
	entry := &automationEntry{
		auto:       auto,
		loc:        loc,
		seenPRSHAs: make(map[int]string),
	}
	if auto.Trigger == TriggerCron {
		compiled, err := ParseCron(auto.Cron)
		if err != nil {
			return nil, err
		}
		entry.compiled = compiled
		if auto.Enabled {
			next, err := compiled.NextFire(now, loc)
			if err != nil {
				return nil, err
			}
			entry.auto.NextFireAt = next
		}
	}
	return entry, nil
}

// Create registers and persists a new automation.
func (s *Scheduler) Create(ctx context.Context, auto Automation) (Automation, error) {
	now := s.clock.Now()
	if auto.CreatedAt.IsZero() {
		auto.CreatedAt = now
	}
	auto.UpdatedAt = now
	entry, err := compileEntry(auto, now)
	if err != nil {
		return Automation{}, err
	}

	s.mu.Lock()
	if _, exists := s.entries[auto.ID]; exists {
		s.mu.Unlock()
		return Automation{}, bots.ErrAlreadyExists
	}
	s.entries[auto.ID] = entry
	saved := entry.auto
	s.mu.Unlock()

	if err := s.persistAutomation(ctx, "automation:"+saved.ID, saved); err != nil {
		s.mu.Lock()
		delete(s.entries, saved.ID)
		s.mu.Unlock()
		return Automation{}, err
	}
	return saved, nil
}

// Update replaces an existing automation's definition and persists it.
func (s *Scheduler) Update(ctx context.Context, auto Automation) (Automation, error) {
	now := s.clock.Now()
	auto.UpdatedAt = now
	entry, err := compileEntry(auto, now)
	if err != nil {
		return Automation{}, err
	}

	s.mu.Lock()
	prev, exists := s.entries[auto.ID]
	if !exists {
		s.mu.Unlock()
		return Automation{}, bots.ErrNotFound
	}
	entry.auto.CreatedAt = prev.auto.CreatedAt
	entry.auto.LastRunAt = prev.auto.LastRunAt
	entry.seenPRSHAs = prev.seenPRSHAs
	s.entries[auto.ID] = entry
	saved := entry.auto
	s.mu.Unlock()

	if err := s.persistAutomation(ctx, "automation:"+saved.ID, saved); err != nil {
		s.mu.Lock()
		s.entries[saved.ID] = prev
		s.mu.Unlock()
		return Automation{}, err
	}
	return saved, nil
}

// SetEnabled enables or disables an automation.
func (s *Scheduler) SetEnabled(ctx context.Context, id string, enabled bool) (Automation, error) {
	now := s.clock.Now()
	s.mu.Lock()
	entry, exists := s.entries[id]
	if !exists {
		s.mu.Unlock()
		return Automation{}, bots.ErrNotFound
	}
	prev := entry.auto
	entry.auto.Enabled = enabled
	entry.auto.UpdatedAt = now
	if enabled && entry.compiled != nil {
		next, err := entry.compiled.NextFire(now, entry.loc)
		if err != nil {
			entry.auto = prev
			s.mu.Unlock()
			return Automation{}, err
		}
		entry.auto.NextFireAt = next
	} else {
		entry.auto.NextFireAt = time.Time{}
	}
	saved := entry.auto
	s.mu.Unlock()

	if err := s.persistAutomation(ctx, "automation:"+id, saved); err != nil {
		s.mu.Lock()
		if cur, ok := s.entries[id]; ok {
			cur.auto = prev
		}
		s.mu.Unlock()
		return Automation{}, err
	}
	return saved, nil
}

// Delete removes an automation and persists a tombstone.
func (s *Scheduler) Delete(ctx context.Context, id string) error {
	s.mu.Lock()
	prev, exists := s.entries[id]
	if !exists {
		s.mu.Unlock()
		return bots.ErrNotFound
	}
	delete(s.entries, id)
	s.mu.Unlock()

	if s.store != nil {
		if _, err := s.store.EnqueueMutation(ctx, contracts.Mutation{
			Key:     "automation:deleted:" + id,
			Payload: []byte(`{"deleted":true}`),
		}); err != nil {
			s.mu.Lock()
			s.entries[id] = prev
			s.mu.Unlock()
			return err
		}
		if _, err := s.store.Flush(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Get returns a snapshot of an automation.
func (s *Scheduler) Get(id string) (Automation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[id]
	if !ok {
		return Automation{}, bots.ErrNotFound
	}
	return entry.auto, nil
}

// List returns all registered automations.
func (s *Scheduler) List() []Automation {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Automation, 0, len(s.entries))
	for _, entry := range s.entries {
		out = append(out, entry.auto)
	}
	return out
}

// History returns recent run records for an automation.
func (s *Scheduler) History(id string) []RunRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	recs := s.history[id]
	out := make([]RunRecord, len(recs))
	copy(out, recs)
	return out
}

// CatchUpEpoch strictly delegates restart catch-up epoch deduplication to
// T-08's RestartCatchUp so a daemon restart never double-fires an automation.
func (s *Scheduler) CatchUpEpoch(ctx context.Context, epoch uint64) error {
	return s.catchUp.CatchUpRunContext(ctx, epoch, s.breaker.IsOpen())
}

// LastDispatchedEpoch returns the highest accepted catch-up epoch from T-08.
func (s *Scheduler) LastDispatchedEpoch() uint64 {
	return s.catchUp.LastDispatchedEpoch()
}

// Tick evaluates all enabled cron automations due at or before now, firing
// each with a single-use dispatch token from T-08.
func (s *Scheduler) Tick(ctx context.Context) []RunRecord {
	now := s.clock.Now()
	type dueJob struct {
		auto  Automation
		epoch uint64
	}
	var due []dueJob

	s.mu.Lock()
	for id, entry := range s.entries {
		if !entry.auto.Enabled || entry.auto.Trigger != TriggerCron || entry.compiled == nil {
			continue
		}
		if entry.auto.NextFireAt.IsZero() || now.Before(entry.auto.NextFireAt) {
			continue
		}
		if cool, ok := s.coolTill[id]; ok && now.Before(cool) {
			continue
		}
		fireEpoch := uint64(entry.auto.NextFireAt.Unix())
		next, err := entry.compiled.NextFire(now, entry.loc)
		if err == nil {
			entry.auto.NextFireAt = next
		}
		due = append(due, dueJob{auto: entry.auto, epoch: fireEpoch})
	}
	s.mu.Unlock()

	results := make([]RunRecord, 0, len(due))
	for _, job := range due {
		rec := s.dispatch(ctx, job.auto, job.epoch, TriggerCron)
		results = append(results, rec)
	}
	return results
}

// TriggerManual immediately runs an automation bypassing its cron schedule.
func (s *Scheduler) TriggerManual(ctx context.Context, id string) (RunRecord, error) {
	s.mu.Lock()
	entry, ok := s.entries[id]
	if !ok {
		s.mu.Unlock()
		return RunRecord{}, bots.ErrNotFound
	}
	auto := entry.auto
	s.mu.Unlock()

	epoch := uint64(s.clock.Now().UnixNano())
	rec := s.dispatch(ctx, auto, epoch, TriggerManual)
	if !rec.Success {
		return rec, fmt.Errorf("automation %s failed: %s", id, rec.Error)
	}
	return rec, nil
}

// PollPRWatches checks all enabled TriggerPRWatch automations against provider
// and fires when a new PR or updated HeadSHA is observed.
func (s *Scheduler) PollPRWatches(ctx context.Context, provider integrations.ForgeProvider) ([]RunRecord, error) {
	if provider == nil {
		return nil, contracts.ErrInvalidParams
	}
	s.mu.Lock()
	var watches []Automation
	for _, entry := range s.entries {
		if entry.auto.Enabled && entry.auto.Trigger == TriggerPRWatch && entry.auto.PRWatchRepo != nil {
			watches = append(watches, entry.auto)
		}
	}
	s.mu.Unlock()

	var results []RunRecord
	for _, w := range watches {
		prs, err := provider.ListPullRequests(ctx, *w.PRWatchRepo, integrations.ListPRsOptions{State: "open"})
		if err != nil {
			s.breaker.RecordFailure()
			return results, err
		}
		var changed []integrations.PullRequest
		s.mu.Lock()
		entry, ok := s.entries[w.ID]
		if ok {
			for _, pr := range prs {
				if prevSHA, seen := entry.seenPRSHAs[pr.Number]; !seen || prevSHA != pr.HeadSHA {
					entry.seenPRSHAs[pr.Number] = pr.HeadSHA
					changed = append(changed, pr)
				}
			}
		}
		s.mu.Unlock()

		for _, pr := range changed {
			autoCopy := w
			autoCopy.Prompt = fmt.Sprintf("PR #%d (%s) updated to %s", pr.Number, pr.Title, pr.HeadSHA)
			epoch := uint64(s.clock.Now().UnixNano())
			rec := s.dispatch(ctx, autoCopy, epoch, TriggerPRWatch)
			results = append(results, rec)
		}
	}
	return results, nil
}

func (s *Scheduler) dispatch(ctx context.Context, auto Automation, epoch uint64, trigger TriggerKind) RunRecord {
	started := s.clock.Now()
	rec := RunRecord{
		ID:           fmt.Sprintf("run-%d", s.nextRunID.Add(1)),
		AutomationID: auto.ID,
		Epoch:        epoch,
		Trigger:      trigger,
		StartedAt:    started,
	}

	if s.breaker.IsOpen() {
		rec.FinishedAt = s.clock.Now()
		rec.Error = contracts.ErrCircuitOpen.Error()
		s.recordHistory(rec)
		return rec
	}

	tokID := s.nextTokenID.Add(1)
	resID := epoch
	if err := s.tokens.Issue(tokID, resID); err != nil {
		rec.FinishedAt = s.clock.Now()
		rec.Error = err.Error()
		s.recordHistory(rec)
		return rec
	}
	if err := s.tokens.ConsumeForDispatch(tokID, resID); err != nil {
		rec.FinishedAt = s.clock.Now()
		rec.Error = err.Error()
		s.recordHistory(rec)
		return rec
	}
	defer func() { _ = s.tokens.Finish(tokID) }()

	var runErr error
	if s.handler != nil {
		runErr = s.handler(ctx, auto, epoch)
	}
	finished := s.clock.Now()
	rec.FinishedAt = finished

	s.mu.Lock()
	if entry, ok := s.entries[auto.ID]; ok {
		entry.auto.LastRunAt = finished
	}
	if runErr != nil {
		fails := s.failSeq[auto.ID] + 1
		s.failSeq[auto.ID] = fails
		delay := s.baseBack << min(fails-1, 10)
		if delay > s.maxBack {
			delay = s.maxBack
		}
		s.coolTill[auto.ID] = finished.Add(delay)
	} else {
		delete(s.failSeq, auto.ID)
		delete(s.coolTill, auto.ID)
	}
	s.mu.Unlock()

	if runErr != nil {
		s.breaker.RecordFailure()
		rec.Error = runErr.Error()
	} else {
		s.breaker.RecordSuccess()
		rec.Success = true
	}
	s.recordHistory(rec)
	return rec
}

func (s *Scheduler) recordHistory(rec RunRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	recs := append(s.history[rec.AutomationID], rec)
	if len(recs) > s.maxHist {
		recs = recs[len(recs)-s.maxHist:]
	}
	s.history[rec.AutomationID] = recs
}

func (s *Scheduler) persistAutomation(ctx context.Context, key string, auto Automation) error {
	if s.store == nil {
		return nil
	}
	payload, err := json.Marshal(auto)
	if err != nil {
		return err
	}
	if _, err := s.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     key,
		Payload: payload,
	}); err != nil {
		return err
	}
	_, err = s.store.Flush(ctx)
	return err
}
