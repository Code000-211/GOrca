package scheduler

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/orchestration"
	"github.com/Code000-211/GORCA/internal/bots"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/integrations"
	"github.com/Code000-211/GORCA/internal/store"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
}

type mockStore struct {
	mu      sync.Mutex
	muts    []contracts.Mutation
	flushed int
}

func (m *mockStore) EnqueueMutation(_ context.Context, mut contracts.Mutation) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.muts = append(m.muts, mut)
	return uint64(len(m.muts)), nil
}
func (m *mockStore) Flush(_ context.Context) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.flushed++
	return uint64(len(m.muts)), nil
}
func (m *mockStore) NeedsReconciliation() bool                                       { return false }
func (m *mockStore) ReconcileFromDisk(context.Context) error                         { return nil }
func (m *mockStore) Checkpoint(context.Context, contracts.WALCheckpointMode) (contracts.WALCheckpointMode, error) {
	return contracts.WALCheckpointPassive, nil
}
func (m *mockStore) Close() error { return nil }

type mockForge struct {
	prs []integrations.PullRequest
}

func (f *mockForge) Kind() integrations.ForgeKind { return integrations.ForgeGitHub }
func (f *mockForge) SupportsHost(string) bool     { return true }
func (f *mockForge) GetRepo(context.Context, integrations.RepoRef) (*integrations.RepoInfo, error) {
	return nil, nil
}
func (f *mockForge) ListPullRequests(context.Context, integrations.RepoRef, integrations.ListPRsOptions) ([]integrations.PullRequest, error) {
	return f.prs, nil
}
func (f *mockForge) FindPullRequestByBranch(context.Context, integrations.RepoRef, string) (*integrations.PullRequest, error) {
	return nil, nil
}
func (f *mockForge) CreatePullRequest(context.Context, integrations.RepoRef, integrations.CreatePRInput) (*integrations.PullRequest, error) {
	return nil, nil
}
func (f *mockForge) ListCheckRuns(context.Context, integrations.RepoRef, int) ([]integrations.CheckRun, error) {
	return nil, nil
}
func (f *mockForge) ListComments(context.Context, integrations.RepoRef, int) ([]integrations.ReviewComment, error) {
	return nil, nil
}
func (f *mockForge) ListIssues(context.Context, integrations.RepoRef, string, int) ([]integrations.Issue, error) {
	return nil, nil
}

func TestSchedulerCronParser(t *testing.T) {
	base := time.Date(2026, time.January, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		expr string
		want time.Time
	}{
		{"*/15 * * * *", time.Date(2026, 1, 1, 10, 15, 0, 0, time.UTC)},
		{"0 9 * * 1-5", time.Date(2026, 1, 2, 9, 0, 0, 0, time.UTC)},
		{"30 10 * * 7", time.Date(2026, 1, 4, 10, 30, 0, 0, time.UTC)}, // 7 == Sunday
		{"@daily", time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)},
		{"0 12 1,15 * *", time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)},
	}
	for _, tc := range tests {
		expr, err := ParseCron(tc.expr)
		if err != nil {
			t.Fatalf("ParseCron(%q): %v", tc.expr, err)
		}
		got, err := expr.NextFire(base, time.UTC)
		if err != nil {
			t.Fatalf("NextFire(%q): %v", tc.expr, err)
		}
		if !got.Equal(tc.want) {
			t.Errorf("cron %q: got %v, want %v", tc.expr, got, tc.want)
		}
	}

	// Timezone-aware NextFire.
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("load tz: %v", err)
	}
	c, _ := ParseCron("0 9 * * *")
	nextNY, err := c.NextFire(time.Date(2026, 1, 1, 13, 0, 0, 0, time.UTC), ny) // 08:00 EST
	if err != nil {
		t.Fatalf("NextFire NY: %v", err)
	}
	if nextNY.Hour() != 9 || nextNY.Location().String() != "America/New_York" {
		t.Errorf("unexpected NY fire: %v", nextNY)
	}

	// Invalid expressions fail closed.
	for _, bad := range []string{"", "0 * * *", "60 * * * *", "0 24 * * *", "0 0 31 2 *", "5-2 * * * *"} {
		expr, err := ParseCron(bad)
		if err == nil {
			if _, err2 := expr.NextFire(base, time.UTC); err2 == nil {
				t.Errorf("expected error for invalid cron %q", bad)
			}
		} else if !errors.Is(err, bots.ErrInvalidCron) {
			t.Errorf("expected ErrInvalidCron for %q, got %v", bad, err)
		}
	}
}

func TestSchedulerTickAndPRWatch(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	st := &mockStore{}
	var fired []string
	var mu sync.Mutex
	s := New(
		WithClock(clk),
		WithStore(st),
		WithRunHandler(func(_ context.Context, a Automation, _ uint64) error {
			mu.Lock()
			fired = append(fired, a.ID)
			mu.Unlock()
			return nil
		}),
	)

	if _, err := s.Create(context.Background(), Automation{
		ID:      "auto-1",
		Name:    "Every 5m",
		BotID:   "bot-1",
		Cron:    "*/5 * * * *",
		Trigger: TriggerCron,
		Enabled: true,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if recs := s.Tick(context.Background()); len(recs) != 0 {
		t.Fatalf("expected 0 fires before due time, got %d", len(recs))
	}
	clk.Advance(5 * time.Minute)
	recs := s.Tick(context.Background())
	if len(recs) != 1 || !recs[0].Success {
		t.Fatalf("expected 1 successful fire, got %+v", recs)
	}
	if len(s.History("auto-1")) != 1 {
		t.Fatalf("expected 1 history record")
	}

	// PR watch trigger fires once per unique HeadSHA.
	repo := integrations.RepoRef{Host: "github.com", Owner: "acme", Repo: "app"}
	if _, err := s.Create(context.Background(), Automation{
		ID:          "pr-watch-1",
		Name:        "PR Watch",
		BotID:       "bot-1",
		Trigger:     TriggerPRWatch,
		Enabled:     true,
		PRWatchRepo: &repo,
	}); err != nil {
		t.Fatalf("Create pr-watch: %v", err)
	}
	forge := &mockForge{prs: []integrations.PullRequest{{Number: 42, Title: "Fix", HeadSHA: "abc"}}}
	res, err := s.PollPRWatches(context.Background(), forge)
	if err != nil || len(res) != 1 {
		t.Fatalf("expected 1 PR watch fire, got len=%d err=%v", len(res), err)
	}
	res2, err := s.PollPRWatches(context.Background(), forge)
	if err != nil || len(res2) != 0 {
		t.Fatalf("expected 0 duplicate PR watch fires, got len=%d err=%v", len(res2), err)
	}
}

func TestRestartCatchUpNoDoubleFire(t *testing.T) {
	rc := orchestration.NewRestartCatchUp(10)
	cb := orchestration.NewCircuitBreaker(3)
	s := New(WithRestartCatchUp(rc), WithCircuitBreaker(cb))

	if err := s.CatchUpEpoch(context.Background(), 10); !errors.Is(err, orchestration.ErrAlreadyDispatchedInEpoch) {
		t.Fatalf("expected ErrAlreadyDispatchedInEpoch for epoch 10, got %v", err)
	}
	if err := s.CatchUpEpoch(context.Background(), 11); err != nil {
		t.Fatalf("expected epoch 11 to succeed, got %v", err)
	}
	if err := s.CatchUpEpoch(context.Background(), 11); !errors.Is(err, orchestration.ErrAlreadyDispatchedInEpoch) {
		t.Fatalf("expected ErrAlreadyDispatchedInEpoch on replay of epoch 11, got %v", err)
	}
	if got := s.LastDispatchedEpoch(); got != 11 {
		t.Fatalf("expected lastDispatchedEpoch=11, got %d", got)
	}
}

func TestSchedulerCircuitBreakerBackoff(t *testing.T) {
	cb := orchestration.NewCircuitBreaker(2)
	s := New(
		WithCircuitBreaker(cb),
		WithBackoff(time.Millisecond, 10*time.Millisecond),
		WithRunHandler(func(context.Context, Automation, uint64) error {
			return errors.New("boom")
		}),
	)
	_, _ = s.Create(context.Background(), Automation{
		ID:      "fail-auto",
		Name:    "Failing",
		Cron:    "* * * * *",
		Trigger: TriggerCron,
		Enabled: true,
	})
	_, _ = s.TriggerManual(context.Background(), "fail-auto")
	_, _ = s.TriggerManual(context.Background(), "fail-auto")
	if !cb.IsOpen() {
		t.Fatalf("expected circuit breaker open after 2 failures")
	}
	rec, _ := s.TriggerManual(context.Background(), "fail-auto")
	if rec.Error != contracts.ErrCircuitOpen.Error() {
		t.Fatalf("expected circuit_open error, got %q", rec.Error)
	}
}

func TestSchedulerBackgroundTickerAndSQLiteHydration(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "scheduler.db")
	st, err := store.Open(ctx, dbPath, store.Options{
		OwnerID:               "sched-test",
		DisableCutoverSidecar: true,
	})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}

	clk := &fakeClock{now: time.Date(2026, 12, 21, 9, 0, 0, 0, time.UTC)}
	firedCh := make(chan string, 4)
	var firedCount atomic.Int64

	s := New(
		WithClock(clk),
		WithStore(st),
		WithRunHandler(func(_ context.Context, a Automation, _ uint64) error {
			firedCount.Add(1)
			select {
			case firedCh <- a.ID:
			default:
			}
			return nil
		}),
	)

	if _, err := s.Create(ctx, Automation{
		ID:      "ticker-auto",
		Name:    "Every Minute",
		BotID:   "bot-1",
		Cron:    "* * * * *",
		Trigger: TriggerCron,
		Enabled: true,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Start is idempotent under repeated calls.
	tctx, cancel := context.WithCancel(ctx)
	s.Start(tctx, 20*time.Millisecond)
	s.Start(tctx, 20*time.Millisecond)

	// Advance clock past NextFireAt and wait for background ticker to fire.
	clk.Advance(time.Minute)
	select {
	case id := <-firedCh:
		if id != "ticker-auto" {
			t.Fatalf("unexpected fired id %q", id)
		}
	case <-time.After(2 * time.Second):
		s.Stop()
		cancel()
		t.Fatalf("timed out waiting for background ticker to fire automation")
	}

	// Stop is idempotent and exits cleanly.
	s.Stop()
	s.Stop()
	cancel()

	// Verify context cancellation stops ticker cleanly and allows restart.
	cctx, ccancel := context.WithCancel(ctx)
	s.Start(cctx, 20*time.Millisecond)
	ccancel()
	time.Sleep(35 * time.Millisecond)
	s.Stop()

	// Concurrent Start/Stop smoke test under -race.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Start(ctx, 15*time.Millisecond)
			time.Sleep(10 * time.Millisecond)
			s.Stop()
		}()
	}
	wg.Wait()

	// Persist another automation, disable + delete a third, then reopen SQLite.
	if _, err := s.Create(ctx, Automation{
		ID:      "temp-auto",
		Name:    "Temporary",
		BotID:   "bot-1",
		Cron:    "0 * * * *",
		Trigger: TriggerCron,
		Enabled: true,
	}); err != nil {
		t.Fatalf("Create temp: %v", err)
	}
	if err := s.Delete(ctx, "temp-auto"); err != nil {
		t.Fatalf("Delete temp: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close st: %v", err)
	}

	// Reopen DB and verify auto-hydration in New(WithStore(st2)).
	st2, err := store.Open(ctx, dbPath, store.Options{
		OwnerID:               "sched-test",
		DisableCutoverSidecar: true,
	})
	if err != nil {
		t.Fatalf("store.Open 2: %v", err)
	}
	defer func() { _ = st2.Close() }()

	s2 := New(WithClock(clk), WithStore(st2))
	list := s2.List()
	if len(list) != 1 || list[0].ID != "ticker-auto" {
		t.Fatalf("expected hydrated ticker-auto only, got %+v", list)
	}
	if list[0].LastRunAt.IsZero() {
		t.Fatalf("expected hydrated LastRunAt to be preserved")
	}
	if hist := s2.History("ticker-auto"); len(hist) != int(firedCount.Load()) || len(hist) == 0 {
		t.Fatalf("expected hydrated history len=%d, got %d", firedCount.Load(), len(hist))
	}
	if _, err := s2.Get("temp-auto"); !errors.Is(err, bots.ErrNotFound) {
		t.Fatalf("expected deleted temp-auto to stay absent after hydration, got %v", err)
	}
}
