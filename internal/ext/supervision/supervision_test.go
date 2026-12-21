package supervision

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func allActions() []Action {
	return []Action{
		StartPlugin(),
		CompleteRestart(),
		CleanExit(),
		CrashPlugin(),
		ExpireCrashWindow(),
		ManualReset(),
		AcquireSlot(),
		ReleaseSlot(),
		AbortWaiter(),
		StartDrain(),
		BeginSkillJournal(JournalNone),
		BeginSkillJournal(JournalInstall),
		BeginSkillJournal(JournalRemoval),
		BeginSkillJournal(JournalPlacement),
		BeginSkillJournal(JournalDelete),
		CommitSkillJournal(),
		CrashDuringJournal(),
		ReconcileJournal(),
	}
}

func mustStep(t *testing.T, s State, a Action) State {
	t.Helper()
	next, err := Step(s, a)
	if err != nil {
		t.Fatalf("Step(%+v, %s) unexpected error: %v", s, a, err)
	}
	if !Invariant(next) {
		t.Fatalf("Invariant violated after %s: %+v", a, next)
	}
	return next
}

func assertLeanErr(t *testing.T, got error, want *LeanError) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v (code=%q), want %v (code=%q)", got, ErrCode(got), want, want.Code())
	}
	if ErrCode(got) != want.Code() {
		t.Fatalf("ErrCode = %q, want %q", ErrCode(got), want.Code())
	}
}

// Guards Lean theorem: init_invariant
func TestTheorem_InitInvariant(t *testing.T) {
	s := Init()
	if !Invariant(s) {
		t.Fatalf("Init() violates Invariant: %+v", s)
	}
	if s.Supervisor != Inactive || s.MaxCrashesInWindow != 3 || s.CrashesInWindow != 0 {
		t.Fatalf("unexpected supervisor init state: %+v", s)
	}
	if s.MaxSlots != 2 || s.ActiveSlots != 0 || s.Waiters != 0 || s.Draining {
		t.Fatalf("unexpected slot pool init state: %+v", s)
	}
	if s.PendingJournal != JournalNone || s.InstallLockHeld {
		t.Fatalf("unexpected journal init state: %+v", s)
	}
}

// Guards Lean theorem: step_preserves_invariant
func TestTheorem_StepPreservesInvariant_BFS(t *testing.T) {
	init := Init()
	visited := map[State]struct{}{init: {}}
	queue := []State{init}
	actions := allActions()
	const maxStates = 1200

	for len(queue) > 0 && len(visited) < maxStates {
		cur := queue[0]
		queue = queue[1:]
		if !Invariant(cur) {
			t.Fatalf("reachable state violates invariant: %+v", cur)
		}
		for _, a := range actions {
			next, err := Step(cur, a)
			if err != nil {
				if next != cur {
					t.Fatalf("failed step %s mutated state: before=%+v after=%+v err=%v", a, cur, next, err)
				}
				continue
			}
			if !Invariant(next) {
				t.Fatalf("step %s broke invariant: before=%+v after=%+v", a, cur, next)
			}
			// Keep BFS finite on unbounded waiter counter.
			if next.Waiters > 3 {
				continue
			}
			if _, seen := visited[next]; !seen {
				visited[next] = struct{}{}
				queue = append(queue, next)
			}
		}
	}
	if len(visited) < 200 {
		t.Fatalf("expected broad state-space exploration, got only %d states", len(visited))
	}
}

// Guards Lean theorem: crash_threshold_enters_errored_no_loop
func TestTheorem_CrashThresholdEntersErroredNoLoop(t *testing.T) {
	s := mustStep(t, Init(), StartPlugin())
	for i := 0; i < DefaultMaxCrashesInWindow-1; i++ {
		s = mustStep(t, s, CrashPlugin())
		if s.Supervisor != Restarting {
			t.Fatalf("crash %d: status=%s, want restarting", i+1, s.Supervisor)
		}
		s = mustStep(t, s, CompleteRestart())
	}
	// Threshold crash enters errored.
	sErr := mustStep(t, s, CrashPlugin())
	if sErr.Supervisor != Errored || sErr.CrashesInWindow != sErr.MaxCrashesInWindow {
		t.Fatalf("expected errored at cap, got %+v", sErr)
	}
	for _, blocked := range []Action{StartPlugin(), CompleteRestart(), CleanExit(), CrashPlugin(), ExpireCrashWindow()} {
		_, err := Step(sErr, blocked)
		assertLeanErr(t, err, ErrSupervisorErrored)
		if !errors.Is(err, contracts.ErrSupervisorErrored) {
			t.Fatalf("action %s error %v does not unwrap to contracts.ErrSupervisorErrored", blocked, err)
		}
	}
	// Only ManualReset clears terminal errored state.
	sReset := mustStep(t, sErr, ManualReset())
	if sReset.Supervisor != Inactive || sReset.CrashesInWindow != 0 {
		t.Fatalf("ManualReset failed: %+v", sReset)
	}
}

// Guards Lean theorem: slot_pool_bounded_and_draining_rejects
func TestTheorem_SlotPoolBoundedAndDrainingRejects(t *testing.T) {
	s := mustStep(t, Init(), AcquireSlot())
	s = mustStep(t, s, AcquireSlot())
	s = mustStep(t, s, AcquireSlot()) // queued waiter
	s = mustStep(t, s, StartDrain())

	if s.ActiveSlots > s.MaxSlots {
		t.Fatalf("activeSlots %d exceeded maxSlots %d", s.ActiveSlots, s.MaxSlots)
	}
	_, err := Step(s, AcquireSlot())
	assertLeanErr(t, err, ErrPoolDraining)
	if !errors.Is(err, contracts.ErrPoolDraining) {
		t.Fatalf("error %v does not unwrap to contracts.ErrPoolDraining", err)
	}

	// AbortWaiter decrements waiters without leaking activeSlots.
	sAfterAbort := mustStep(t, s, AbortWaiter())
	if sAfterAbort.Waiters != s.Waiters-1 || sAfterAbort.ActiveSlots != s.ActiveSlots {
		t.Fatalf("AbortWaiter leaked or miscounted: before=%+v after=%+v", s, sAfterAbort)
	}

	// Under draining, releaseSlot decrements activeSlots even if waiters remain.
	sReleaseDrain := mustStep(t, s, ReleaseSlot())
	if sReleaseDrain.ActiveSlots != s.ActiveSlots-1 || sReleaseDrain.Waiters != s.Waiters {
		t.Fatalf("releaseSlot under draining should decrement activeSlots, got %+v", sReleaseDrain)
	}
}

// Guards Lean theorem: no_concurrent_skill_install
func TestTheorem_NoConcurrentSkillInstall(t *testing.T) {
	s := mustStep(t, Init(), BeginSkillJournal(JournalInstall))
	for _, op := range []JournalOp{JournalInstall, JournalRemoval, JournalPlacement, JournalDelete} {
		_, err := Step(s, BeginSkillJournal(op))
		assertLeanErr(t, err, ErrInstallLockHeld)
	}
	_, err := Step(s, ReconcileJournal())
	assertLeanErr(t, err, ErrInstallLockHeld)

	// Invalid op still rejected before lock check (matches Lean guard order).
	_, err = Step(s, BeginSkillJournal(JournalNone))
	assertLeanErr(t, err, ErrInvalidJournalOp)
}

// Guards Lean theorem: crash_journal_blocks_fresh_mutation
func TestTheorem_CrashJournalBlocksFreshMutation(t *testing.T) {
	for _, op := range []JournalOp{JournalInstall, JournalRemoval, JournalPlacement, JournalDelete} {
		s := mustStep(t, Init(), BeginSkillJournal(op))
		crashed := mustStep(t, s, CrashDuringJournal())
		if crashed.PendingJournal == JournalNone || crashed.InstallLockHeld {
			t.Fatalf("unexpected crash state for %s: %+v", op, crashed)
		}
		for _, nextOp := range []JournalOp{JournalInstall, JournalRemoval, JournalPlacement, JournalDelete} {
			_, err := Step(crashed, BeginSkillJournal(nextOp))
			assertLeanErr(t, err, ErrJournalPending)
			if !errors.Is(err, contracts.ErrJournalRecoveryRequired) {
				t.Fatalf("error %v does not unwrap to contracts.ErrJournalRecoveryRequired", err)
			}
		}
		reconciled := mustStep(t, crashed, ReconcileJournal())
		if reconciled.PendingJournal != JournalNone || reconciled.InstallLockHeld {
			t.Fatalf("expected clean state after reconcile, got %+v", reconciled)
		}
	}
}

// Mirrors all 4 non-vacuity witnesses in formal/PluginSupervision.lean.
func TestLeanNonVacuityWitnesses(t *testing.T) {
	// Witness 1: 3 crashes -> errored -> blocked -> manualReset.
	s := Init()
	s = mustStep(t, s, StartPlugin())
	s = mustStep(t, s, CrashPlugin())
	s = mustStep(t, s, CompleteRestart())
	s = mustStep(t, s, CrashPlugin())
	s = mustStep(t, s, CompleteRestart())
	s = mustStep(t, s, CrashPlugin())
	if s.Supervisor != Errored || s.CrashesInWindow != 3 {
		t.Fatalf("witness 1 crash state mismatch: %+v", s)
	}
	_, err := Step(s, StartPlugin())
	assertLeanErr(t, err, ErrSupervisorErrored)
	s = mustStep(t, s, ManualReset())
	if s.Supervisor != Inactive || s.CrashesInWindow != 0 {
		t.Fatalf("witness 1 reset mismatch: %+v", s)
	}

	// Witness 2: pool capacity 2, waiter queued, drain rejects, abort waiter, release to 0.
	p := Init()
	p = mustStep(t, p, AcquireSlot())
	p = mustStep(t, p, AcquireSlot())
	p = mustStep(t, p, AcquireSlot())
	if p.ActiveSlots != 2 || p.Waiters != 1 {
		t.Fatalf("witness 2 queue mismatch: %+v", p)
	}
	p = mustStep(t, p, StartDrain())
	_, err = Step(p, AcquireSlot())
	assertLeanErr(t, err, ErrPoolDraining)
	p = mustStep(t, p, AbortWaiter())
	if p.ActiveSlots != 2 || p.Waiters != 0 {
		t.Fatalf("witness 2 abort mismatch: %+v", p)
	}
	p = mustStep(t, p, ReleaseSlot())
	p = mustStep(t, p, ReleaseSlot())
	if p.ActiveSlots != 0 {
		t.Fatalf("witness 2 release mismatch: %+v", p)
	}

	// Witness 3: active install lock blocks concurrent removal.
	j := Init()
	j = mustStep(t, j, BeginSkillJournal(JournalInstall))
	_, err = Step(j, BeginSkillJournal(JournalRemoval))
	assertLeanErr(t, err, ErrInstallLockHeld)
	j = mustStep(t, j, CommitSkillJournal())
	if j.PendingJournal != JournalNone || j.InstallLockHeld {
		t.Fatalf("witness 3 commit mismatch: %+v", j)
	}

	// Witness 4: crash during placement blocks delete until reconcile.
	c := Init()
	c = mustStep(t, c, BeginSkillJournal(JournalPlacement))
	c = mustStep(t, c, CrashDuringJournal())
	if c.PendingJournal != JournalPlacement || c.InstallLockHeld {
		t.Fatalf("witness 4 crash mismatch: %+v", c)
	}
	_, err = Step(c, BeginSkillJournal(JournalDelete))
	assertLeanErr(t, err, ErrJournalPending)
	c = mustStep(t, c, ReconcileJournal())
	if c.PendingJournal != JournalNone {
		t.Fatalf("witness 4 reconcile mismatch: %+v", c)
	}
}

func TestStepInvalidEdgeErrors(t *testing.T) {
	init := Init()
	assertLeanErr(t, func() error { _, e := Step(init, CompleteRestart()); return e }(), ErrInvalidSupervisorTransition)
	assertLeanErr(t, func() error { _, e := Step(init, CleanExit()); return e }(), ErrInvalidSupervisorTransition)
	assertLeanErr(t, func() error { _, e := Step(init, CrashPlugin()); return e }(), ErrInvalidSupervisorTransition)
	assertLeanErr(t, func() error { _, e := Step(init, ReleaseSlot()); return e }(), ErrNoActiveSlot)
	assertLeanErr(t, func() error { _, e := Step(init, AbortWaiter()); return e }(), ErrNoWaiter)
	assertLeanErr(t, func() error { _, e := Step(init, CommitSkillJournal()); return e }(), ErrNoJournalToCommit)
	assertLeanErr(t, func() error { _, e := Step(init, CrashDuringJournal()); return e }(), ErrNoJournalToReconcile)
	assertLeanErr(t, func() error { _, e := Step(init, ReconcileJournal()); return e }(), ErrNoJournalToReconcile)
	assertLeanErr(t, func() error { _, e := Step(init, BeginSkillJournal("bogus")); return e }(), ErrInvalidJournalOp)
	assertLeanErr(t, func() error { _, e := Step(init, Action{Kind: "unknown"}); return e }(), ErrInvalidSupervisorTransition)

	running := mustStep(t, init, StartPlugin())
	assertLeanErr(t, func() error { _, e := Step(running, StartPlugin()); return e }(), ErrInvalidSupervisorTransition)
	restarting := mustStep(t, running, CrashPlugin())
	assertLeanErr(t, func() error { _, e := Step(restarting, CrashPlugin()); return e }(), ErrInvalidSupervisorTransition)
	assertLeanErr(t, func() error { _, e := Step(restarting, CleanExit()); return e }(), ErrInvalidSupervisorTransition)
}

func TestEngineConcurrentAccess(t *testing.T) {
	eng := NewEngine()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				var a Action
				switch (id + j) % 6 {
				case 0:
					a = StartPlugin()
				case 1:
					a = CrashPlugin()
				case 2:
					a = CompleteRestart()
				case 3:
					a = AcquireSlot()
				case 4:
					a = ReleaseSlot()
				case 5:
					a = ManualReset()
				}
				_, _ = eng.Apply(a)
				if !Invariant(eng.Snapshot()) {
					t.Errorf("Engine invariant violated: %+v", eng.Snapshot())
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestSupervisorSlidingWindowAndLifecycle(t *testing.T) {
	t.Parallel()
	sup := NewSupervisorWithWindow(3, 5*time.Minute)
	var _ contracts.PluginSupervisor = sup
	ctx := context.Background()
	base := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)

	if st := sup.Status("p1"); st != contracts.SupervisorStopped {
		t.Fatalf("initial status = %s, want stopped", st)
	}
	if err := sup.Start(ctx, "p1"); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if sup.Status("p1") != contracts.SupervisorRunning || sup.LeanStatus("p1") != Running {
		t.Fatalf("expected running")
	}

	// Two crashes inside window, then partial expiry before third crash avoids errored.
	st, err := sup.RecordCrash("p1", base)
	if err != nil || st != contracts.SupervisorBackoff {
		t.Fatalf("crash 1: st=%s err=%v", st, err)
	}
	if err := sup.CompleteRestart("p1"); err != nil {
		t.Fatalf("CompleteRestart 1: %v", err)
	}
	st, err = sup.RecordCrash("p1", base.Add(2*time.Minute))
	if err != nil || st != contracts.SupervisorBackoff {
		t.Fatalf("crash 2: st=%s err=%v", st, err)
	}
	if err := sup.CompleteRestart("p1"); err != nil {
		t.Fatalf("CompleteRestart 2: %v", err)
	}
	// At +5m30s, crash 1 expired while crash 2 (3m30s ago) remains -> count becomes 2 (restarting).
	st, err = sup.RecordCrash("p1", base.Add(5*time.Minute+30*time.Second))
	if err != nil || st != contracts.SupervisorBackoff {
		t.Fatalf("crash 3 after partial expiry: st=%s err=%v", st, err)
	}
	if snap := sup.Snapshot("p1"); snap.CrashesInWindow != 2 {
		t.Fatalf("expected 2 crashes in window after partial expiry, got %d", snap.CrashesInWindow)
	}
	if err := sup.CompleteRestart("p1"); err != nil {
		t.Fatalf("CompleteRestart 3: %v", err)
	}

	// Full expiry resets window to 0 before crash 4.
	st, err = sup.RecordCrash("p1", base.Add(15*time.Minute))
	if err != nil || st != contracts.SupervisorBackoff || sup.Snapshot("p1").CrashesInWindow != 1 {
		t.Fatalf("crash 4 after full expiry: st=%s err=%v snap=%+v", st, err, sup.Snapshot("p1"))
	}
	if err := sup.CompleteRestart("p1"); err != nil {
		t.Fatalf("CompleteRestart 4: %v", err)
	}

	// Two rapid crashes hit threshold 3 -> terminal errored.
	if _, err := sup.RecordCrash("p1", base.Add(15*time.Minute+10*time.Second)); err != nil {
		t.Fatalf("crash 5: %v", err)
	}
	if err := sup.CompleteRestart("p1"); err != nil {
		t.Fatalf("CompleteRestart 5: %v", err)
	}
	st, err = sup.RecordCrash("p1", base.Add(15*time.Minute+20*time.Second))
	if err != nil || st != contracts.SupervisorErrored {
		t.Fatalf("crash 6 expected errored: st=%s err=%v", st, err)
	}

	// Even far in the future, errored never auto-recovers.
	_, err = sup.RecordCrash("p1", base.Add(24*time.Hour))
	assertLeanErr(t, err, ErrSupervisorErrored)
	assertLeanErr(t, sup.Start(ctx, "p1"), ErrSupervisorErrored)
	assertLeanErr(t, sup.ExpireCrashWindow("p1"), ErrSupervisorErrored)

	// Other plugins remain isolated.
	if err := sup.Start(ctx, "p2"); err != nil {
		t.Fatalf("p2 Start should be unaffected: %v", err)
	}
	if err := sup.CleanExit("p2"); err != nil {
		t.Fatalf("p2 CleanExit: %v", err)
	}

	// ManualReset recovers p1.
	if err := sup.ManualReset("p1"); err != nil {
		t.Fatalf("ManualReset: %v", err)
	}
	if err := sup.Start(ctx, "p1"); err != nil {
		t.Fatalf("Start after ManualReset: %v", err)
	}
}

func TestSupervisorConcurrentRace(t *testing.T) {
	sup := NewSupervisor(3)
	var wg sync.WaitGroup
	now := time.Now()
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			pluginID := "shared"
			if id%2 == 0 {
				pluginID = "plugin-even"
			}
			for j := 0; j < 100; j++ {
				switch j % 5 {
				case 0:
					_ = sup.Start(context.Background(), pluginID)
				case 1:
					_, _ = sup.RecordCrash(pluginID, now.Add(time.Duration(j)*time.Second))
				case 2:
					_ = sup.CompleteRestart(pluginID)
				case 3:
					_ = sup.ExpireCrashWindow(pluginID)
				case 4:
					_ = sup.ManualReset(pluginID)
				}
				if !Invariant(sup.Snapshot(pluginID)) {
					t.Errorf("Supervisor invariant violated for %s: %+v", pluginID, sup.Snapshot(pluginID))
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestWorkerSlotPoolFIFOAndDrainAndAbort(t *testing.T) {
	pool := NewWorkerSlotPool(2)
	var _ contracts.WorkerSlotPool = pool
	ctx := context.Background()

	s1, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire 1: %v", err)
	}
	s2, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire 2: %v", err)
	}
	// Duplicate or unknown release is a safe no-op.
	pool.Release(99999)
	if st := pool.Stats(); st.ActiveSlots != 2 || st.Waiters != 0 {
		t.Fatalf("unexpected stats after bogus release: %+v", st)
	}

	// Queue two FIFO waiters; hold granted slots until asserted so stats checks are deterministic.
	order := make(chan int, 2)
	started := make(chan int, 2)
	releaseWaiters := make(chan struct{})
	var wg sync.WaitGroup
	for i := 1; i <= 2; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			started <- i
			slot, err := pool.Acquire(ctx)
			if err != nil {
				t.Errorf("waiter %d unexpected err: %v", i, err)
				return
			}
			order <- i
			<-releaseWaiters
			pool.Release(slot)
		}()
		<-started
		// Wait until waiter i is registered in queue so FIFO ordering is deterministic.
		deadline := time.Now().Add(2 * time.Second)
		for pool.Stats().Waiters < i && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if pool.Stats().Waiters < i {
			t.Fatalf("waiter %d did not enqueue", i)
		}
	}

	// Release s1 first and confirm waiter 1 (oldest) is granted while waiter 2 stays queued.
	pool.Release(s1)
	// Double-release s1 must not decrement activeSlots or corrupt waiter handoff.
	pool.Release(s1)
	first := <-order
	if first != 1 {
		t.Fatalf("FIFO order violated on first release: got %d, want 1", first)
	}
	if st := pool.Stats(); st.Waiters != 1 || st.ActiveSlots != 2 {
		t.Fatalf("expected 1 waiter remaining with full pool, got %+v", st)
	}

	pool.Release(s2)
	second := <-order
	close(releaseWaiters)
	wg.Wait()
	close(order)

	if second != 2 {
		t.Fatalf("FIFO order violated on second release: got %d, want 2", second)
	}
	if st := pool.Stats(); st.ActiveSlots != 0 || st.Waiters != 0 {
		t.Fatalf("expected clean drained pool counts, got %+v", st)
	}

	// Drain rejects new acquires and AbortWaiter cancels queued waiter without leaking slots.
	a1, _ := pool.Acquire(ctx)
	a2, _ := pool.Acquire(ctx)
	waitErrCh := make(chan error, 1)
	go func() {
		_, err := pool.Acquire(ctx)
		waitErrCh <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for pool.Stats().Waiters != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	pool.BeginDrain()
	_, err = pool.Acquire(ctx)
	assertLeanErr(t, err, ErrPoolDraining)
	if err := pool.AbortWaiter(); err != nil {
		t.Fatalf("AbortWaiter: %v", err)
	}
	assertLeanErr(t, <-waitErrCh, ErrPoolDraining)
	if st := pool.Stats(); st.ActiveSlots != 2 || st.Waiters != 0 || !st.Draining {
		t.Fatalf("unexpected stats after drain+abort: %+v", st)
	}
	pool.Release(a1)
	pool.Release(a2)
	if st := pool.Stats(); st.ActiveSlots != 0 || st.Waiters != 0 {
		t.Fatalf("slots leaked after drain+abort+release: %+v", st)
	}
}

func TestWorkerSlotPoolConcurrentCancelNoLeak(t *testing.T) {
	pool := NewWorkerSlotPool(3)
	var maxObserved int32
	var cur int32
	var wg sync.WaitGroup

	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				ctx := context.Background()
				var cancel context.CancelFunc
				if (id+j)%3 == 0 {
					ctx, cancel = context.WithTimeout(ctx, 2*time.Millisecond)
				}
				slot, err := pool.Acquire(ctx)
				if cancel != nil {
					cancel()
				}
				if err != nil {
					continue
				}
				n := atomic.AddInt32(&cur, 1)
				for {
					m := atomic.LoadInt32(&maxObserved)
					if n <= m || atomic.CompareAndSwapInt32(&maxObserved, m, n) {
						break
					}
				}
				time.Sleep(50 * time.Microsecond)
				atomic.AddInt32(&cur, -1)
				pool.Release(slot)
			}
		}(i)
	}
	wg.Wait()

	if maxObserved > 3 {
		t.Fatalf("exceeded maxSlots=3: observed %d concurrent holders", maxObserved)
	}
	st := pool.Stats()
	if st.ActiveSlots != 0 || st.Waiters != 0 {
		t.Fatalf("slot or waiter leak after concurrent stress: %+v", st)
	}
	if !Invariant(pool.Snapshot()) {
		t.Fatalf("pool invariant violated: %+v", pool.Snapshot())
	}
}

func TestTransactionJournalPersistenceCrashAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "skill-journal.json")
	j := NewTransactionJournal(path)
	var _ contracts.SkillJournal = j

	if j.NeedsRecovery() || j.Pending() != JournalNone {
		t.Fatalf("expected clean initial journal")
	}
	assertLeanErr(t, j.Begin(JournalNone), ErrInvalidJournalOp)

	// Begin persists pending journal to disk before returning.
	if err := j.BeginWithID("tx-1", JournalPlacement); err != nil {
		t.Fatalf("BeginWithID: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("journal file not persisted on Begin: %v", err)
	}
	assertLeanErr(t, j.Begin(JournalDelete), ErrInstallLockHeld)
	assertLeanErr(t, j.Reconcile(context.Background()), ErrInstallLockHeld)
	assertLeanErr(t, j.CommitTransaction("wrong-tx"), ErrInvalidJournalOp)

	// Crash releases lock while keeping pending journal on disk.
	if err := j.SimulateCrashForTest(); err != nil {
		t.Fatalf("SimulateCrashForTest: %v", err)
	}
	if !j.NeedsRecovery() || j.Pending() != JournalPlacement {
		t.Fatalf("expected recovery needed for placement, got needs=%v op=%s", j.NeedsRecovery(), j.Pending())
	}
	assertLeanErr(t, j.Begin(JournalDelete), ErrJournalPending)

	// Simulate process restart by opening a fresh TransactionJournal on the same path.
	reloaded := NewTransactionJournal(path)
	if !reloaded.NeedsRecovery() || reloaded.Pending() != JournalPlacement {
		t.Fatalf("reloaded journal lost pending state: needs=%v op=%s", reloaded.NeedsRecovery(), reloaded.Pending())
	}
	assertLeanErr(t, reloaded.BeginTransaction("tx-2"), ErrJournalPending)

	// Reconcile replays and clears disk journal.
	if err := reloaded.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if reloaded.NeedsRecovery() || reloaded.Pending() != JournalNone {
		t.Fatalf("reconcile did not clear journal")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected journal file removed after reconcile, got err=%v", err)
	}

	// Normal install -> commit cycle works via contracts.SkillJournal interface.
	if err := reloaded.BeginTransaction("tx-3"); err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := reloaded.CommitTransaction("tx-3"); err != nil {
		t.Fatalf("CommitTransaction: %v", err)
	}
	if reloaded.NeedsRecovery() || reloaded.Pending() != JournalNone {
		t.Fatalf("commit did not clear journal")
	}
}

func TestTransactionJournalCorruptFileFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt-journal.json")
	if err := os.WriteFile(path, []byte("{not-json"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	j := NewTransactionJournal(path)
	if !j.NeedsRecovery() {
		t.Fatalf("corrupt journal must require recovery")
	}
	assertLeanErr(t, j.Begin(JournalInstall), ErrJournalPending)
	if err := j.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile corrupt journal: %v", err)
	}
	if j.NeedsRecovery() || j.Pending() != JournalNone {
		t.Fatalf("expected clean state after reconciling corrupt journal")
	}
	if err := j.Begin(JournalRemoval); err != nil {
		t.Fatalf("Begin after reconcile: %v", err)
	}
	if err := j.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestTransactionJournalPersistFailureDoesNotMutateState(t *testing.T) {
	// Initialize clean journal at a non-existent path, then replace the target path
	// with a directory so atomic rename fails with EISDIR even when running as root.
	path := filepath.Join(t.TempDir(), "journal.json")
	j := NewTransactionJournal(path)
	if j.NeedsRecovery() {
		t.Fatalf("expected clean initial journal")
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("mkdir blocker: %v", err)
	}
	if err := j.Begin(JournalInstall); err == nil {
		t.Fatalf("expected Begin to fail when target path is a directory")
	}
	if j.Pending() != JournalNone || j.Snapshot().InstallLockHeld || j.NeedsRecovery() {
		t.Fatalf("state mutated after persist failure: %+v", j.Snapshot())
	}
}

func TestTransactionJournalConcurrentSerialization(t *testing.T) {
	j := NewTransactionJournal(filepath.Join(t.TempDir(), "concurrent.json"))
	var succeeded int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ops := []JournalOp{JournalInstall, JournalRemoval, JournalPlacement, JournalDelete}
			op := ops[id%len(ops)]
			if err := j.Begin(op); err == nil {
				atomic.AddInt32(&succeeded, 1)
				time.Sleep(time.Millisecond)
				if cErr := j.Commit(); cErr != nil {
					t.Errorf("holder failed to commit: %v", cErr)
				}
			}
		}(i)
	}
	wg.Wait()
	if succeeded < 1 {
		t.Fatalf("expected at least one writer to acquire the install lock")
	}
	if !Invariant(j.Snapshot()) || j.Pending() != JournalNone || j.Snapshot().InstallLockHeld {
		t.Fatalf("journal ended in unexpected state: %+v", j.Snapshot())
	}
}
