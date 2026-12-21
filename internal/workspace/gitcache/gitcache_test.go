package gitcache_test

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
)

func mustStep(t *testing.T, s gitcache.State, a gitcache.Action) gitcache.State {
	t.Helper()
	next, err := gitcache.Step(s, a)
	if err != nil {
		t.Fatalf("Step(%+v) failed unexpectedly: %v", a, err)
	}
	return next
}

func mustStepErr(t *testing.T, s gitcache.State, a gitcache.Action, want error) {
	t.Helper()
	next, err := gitcache.Step(s, a)
	if !errors.Is(err, want) {
		t.Fatalf("Step(%+v) error = %v, want %v", a, err, want)
	}
	if !next.Equal(s) {
		t.Fatalf("Step(%+v) mutated state on error: got %+v, want %+v", a, next, s)
	}
}

// --- 1:1 Lean Theorem Seam Tests (10/10 public theorems in formal/GitCache.lean) ---

func TestInitInvariant(t *testing.T) {
	// Guards Lean theorem: init_invariant
	s := gitcache.NewState()
	if !gitcache.Invariant(s) {
		t.Fatalf("NewState() violated Invariant: %+v", s)
	}
	if s.MaxWorkers != gitcache.DefaultMaxWorkers || s.InteractiveHeadroom != gitcache.DefaultInteractiveHeadroom {
		t.Fatalf("unexpected defaults: max=%d headroom=%d", s.MaxWorkers, s.InteractiveHeadroom)
	}
	if s.Cache.Kind != gitcache.FreshnessStale || s.ActiveWorkers != 0 || s.CatalogEpoch != 0 {
		t.Fatalf("unexpected initial state: %+v", s)
	}
}

func TestStepPreservesInvariantRandomized(t *testing.T) {
	// Guards Lean theorem: step_preserves_invariant
	rng := rand.New(rand.NewSource(42))
	classes := []gitcache.AdmissionClass{gitcache.ClassGeneral, gitcache.ClassNetwork, gitcache.ClassCheckout}
	prios := []gitcache.Priority{gitcache.PriorityInteractive, gitcache.PriorityBackground}
	timestamps := [][2]uint64{
		{5000, 3000}, // exact boundary -> fresh
		{5000, 3001}, // racy by 1ms -> stale
		{5000, 6000}, // clock skew -> stale
		{10000, 1000},
		{0, 0},
		{math.MaxUint64, math.MaxUint64 - 1999},
		{math.MaxUint64, math.MaxUint64 - 2000},
		{math.MaxUint64 - 1, math.MaxUint64},
	}

	s := gitcache.NewState()
	for i := 0; i < 5000; i++ {
		cls := classes[rng.Intn(len(classes))]
		prio := prios[rng.Intn(len(prios))]
		ts := timestamps[rng.Intn(len(timestamps))]
		var a gitcache.Action
		switch rng.Intn(10) {
		case 0:
			a = gitcache.FSNotifyAction()
		case 1:
			a = gitcache.StartScanAction(cls, prio)
		case 2:
			a = gitcache.FinishScanAction(ts[0], ts[1])
		case 3:
			a = gitcache.TimeoutScanCallerAction()
		case 4:
			a = gitcache.ReapDeferredSlotAction()
		case 5:
			a = gitcache.StartMutationAction(prio)
		case 6:
			a = gitcache.FinishMutationAction()
		case 7:
			a = gitcache.OtherWorkerAcquireAction(cls, prio)
		case 8:
			a = gitcache.OtherWorkerReleaseAction()
		case 9:
			a = gitcache.RestartDaemonAction()
		}

		next, err := gitcache.Step(s, a)
		if err != nil {
			if !next.Equal(s) {
				t.Fatalf("step %d (%+v): state mutated on err=%v", i, a, err)
			}
			continue
		}
		if !gitcache.Invariant(next) {
			t.Fatalf("step %d (%+v): invariant violated: prev=%+v next=%+v", i, a, s, next)
		}
		s = next
	}
}

func TestStaleScanNeverMarksFresh(t *testing.T) {
	// Guards Lean theorem: stale_scan_never_marks_fresh
	s0 := gitcache.NewState()
	s1 := mustStep(t, s0, gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
	s2 := mustStep(t, s1, gitcache.FSNotifyAction()) // bumps currentGen: 0 -> 1
	s3 := mustStep(t, s2, gitcache.FinishScanAction(5000, 1000))
	if s3.Cache.Kind != gitcache.FreshnessStale {
		t.Fatalf("stale scan marked cache fresh: %+v", s3.Cache)
	}
	// Rescan at currentGen=1 succeeds as FreshAt(1).
	s4 := mustStep(t, s3, gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
	s5 := mustStep(t, s4, gitcache.FinishScanAction(5000, 1000))
	if s5.Cache != gitcache.FreshAt(1) {
		t.Fatalf("rescan cache = %+v, want FreshAt(1)", s5.Cache)
	}
}

func TestNoConcurrentMutationsOnSameWorktree(t *testing.T) {
	// Guards Lean theorem: no_concurrent_mutations_on_same_worktree
	s0 := gitcache.NewState()
	s1 := mustStep(t, s0, gitcache.StartMutationAction(gitcache.PriorityInteractive))
	mustStepErr(t, s1, gitcache.StartMutationAction(gitcache.PriorityInteractive), gitcache.ErrMutationLocked)
	mustStepErr(t, s1, gitcache.StartMutationAction(gitcache.PriorityBackground), gitcache.ErrMutationLocked)
	s2 := mustStep(t, s1, gitcache.FinishMutationAction())
	if s2.MutationInFlight || s2.ActiveWorkers != 0 {
		t.Fatalf("unexpected state after finishMutation: %+v", s2)
	}
	mustStepErr(t, s2, gitcache.FinishMutationAction(), gitcache.ErrNoMutationInFlight)
}

func TestFSNotifyNeverSpawnsWorker(t *testing.T) {
	// Guards Lean theorem: fsnotify_never_spawns_worker
	s := gitcache.NewState()
	for i := 1; i <= 100; i++ {
		next := mustStep(t, s, gitcache.FSNotifyAction())
		if next.ActiveWorkers != s.ActiveWorkers {
			t.Fatalf("fsNotify spawned worker: before=%d after=%d", s.ActiveWorkers, next.ActiveWorkers)
		}
		if next.CurrentGen != s.CurrentGen+1 {
			t.Fatalf("fsNotify did not increment currentGen: before=%d after=%d", s.CurrentGen, next.CurrentGen)
		}
		if next.MutationRevision != s.MutationRevision || next.CatalogEpoch != s.CatalogEpoch {
			t.Fatalf("fsNotify unexpectedly bumped revision/epoch: before=%+v after=%+v", s, next)
		}
		s = next
	}
}

func TestBackgroundCannotConsumeInteractiveHeadroom(t *testing.T) {
	// Guards Lean theorem: background_cannot_consume_interactive_headroom
	s := gitcache.NewState()
	s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
	s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassNetwork, gitcache.PriorityBackground))
	s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassCheckout, gitcache.PriorityBackground))
	mustStepErr(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityBackground), gitcache.ErrInteractiveHeadroomReserved)
	mustStepErr(t, s, gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground), gitcache.ErrInteractiveHeadroomReserved)
	mustStepErr(t, s, gitcache.StartMutationAction(gitcache.PriorityBackground), gitcache.ErrInteractiveHeadroomReserved)
}

func TestInteractiveCanUseHeadroom(t *testing.T) {
	// Guards Lean theorem: interactive_can_use_headroom
	s := gitcache.NewState()
	s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
	s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassNetwork, gitcache.PriorityBackground))
	s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassCheckout, gitcache.PriorityBackground))
	s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityInteractive))
	if s.ActiveWorkers != 4 {
		t.Fatalf("ActiveWorkers = %d, want 4", s.ActiveWorkers)
	}
	mustStepErr(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityInteractive), gitcache.ErrWorkerPoolFull)
}

func TestTimeoutRetainsSlotUntilReaped(t *testing.T) {
	// Guards Lean theorem: timeout_retains_slot_until_reaped
	s0 := gitcache.NewState()
	s1 := mustStep(t, s0, gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityInteractive))
	s2 := mustStep(t, s1, gitcache.TimeoutScanCallerAction())
	if s2.ScanInFlight != nil || s2.ScanClass != nil {
		t.Fatalf("timeout did not clear scanInFlight/scanClass: %+v", s2)
	}
	if s2.ActiveWorkers != s1.ActiveWorkers || s2.DeferredSlots != 1 || s2.Cache.Kind != gitcache.FreshnessStale {
		t.Fatalf("timeout failed to retain slot or settle stale: %+v", s2)
	}
	mustStepErr(t, s2, gitcache.TimeoutScanCallerAction(), gitcache.ErrNoScanInFlight)

	s3 := mustStep(t, s2, gitcache.ReapDeferredSlotAction())
	if s3.ActiveWorkers != 0 || s3.DeferredSlots != 0 {
		t.Fatalf("reap did not free deferred slot: %+v", s3)
	}
	mustStepErr(t, s3, gitcache.ReapDeferredSlotAction(), gitcache.ErrNoDeferredSlot)
}

func TestRacyOrSkewedTimestampNeverMarksFresh(t *testing.T) {
	// Guards Lean theorem: racy_or_skewed_timestamp_never_marks_fresh
	cases := []struct {
		name      string
		scanTime  uint64
		fileMtime uint64
		wantFresh bool
	}{
		{"racy_within_window", 5000, 3500, false},
		{"racy_1ms_short", 4999, 3000, false},
		{"same_timestamp", 5000, 5000, false},
		{"clock_skew_future", 5000, 5001, false},
		{"exact_2000ms_boundary", 5000, 3000, true},
		{"beyond_margin", 10000, 3000, true},
		{"uint64_max_racy", math.MaxUint64, math.MaxUint64 - 1999, false},
		{"uint64_max_exact", math.MaxUint64, math.MaxUint64 - 2000, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := mustStep(t, gitcache.NewState(), gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
			s = mustStep(t, s, gitcache.FinishScanAction(tc.scanTime, tc.fileMtime))
			gotFresh := s.Cache.Kind == gitcache.FreshnessFresh
			if gotFresh != tc.wantFresh {
				t.Fatalf("scan=%d mtime=%d: fresh=%v, want %v (cache=%+v)",
					tc.scanTime, tc.fileMtime, gotFresh, tc.wantFresh, s.Cache)
			}
		})
	}
}

func TestRestartBumpsCatalogEpoch(t *testing.T) {
	// Guards Lean theorem: restart_bumps_catalog_epoch
	s := gitcache.NewState()
	s = mustStep(t, s, gitcache.StartMutationAction(gitcache.PriorityInteractive))
	s = mustStep(t, s, gitcache.FinishMutationAction())
	s = mustStep(t, s, gitcache.StartScanAction(gitcache.ClassNetwork, gitcache.PriorityBackground))
	s = mustStep(t, s, gitcache.TimeoutScanCallerAction())
	s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityBackground))

	restarted := mustStep(t, s, gitcache.RestartDaemonAction())
	if restarted.CatalogEpoch != s.CatalogEpoch+1 {
		t.Fatalf("catalogEpoch=%d, want %d", restarted.CatalogEpoch, s.CatalogEpoch+1)
	}
	if restarted.MutationRevision != 0 || restarted.ActiveWorkers != 0 || restarted.DeferredSlots != 0 || restarted.OtherWorkers != 0 {
		t.Fatalf("restart did not reset counters: %+v", restarted)
	}
	if restarted.ScanInFlight != nil || restarted.ScanClass != nil || restarted.MutationInFlight || restarted.Cache.Kind != gitcache.FreshnessStale {
		t.Fatalf("restart did not clear in-flight/cache: %+v", restarted)
	}
}

// --- Lean Non-Vacuity Witnesses (5/5 from formal/GitCache.lean) ---

func TestLeanNonVacuityWitnesses(t *testing.T) {
	t.Run("witness_1_interactive_headroom", func(t *testing.T) {
		s := gitcache.NewState()
		s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
		s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassNetwork, gitcache.PriorityBackground))
		s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassCheckout, gitcache.PriorityBackground))
		mustStepErr(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityBackground), gitcache.ErrInteractiveHeadroomReserved)
		s = mustStep(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityInteractive))
		if s.ActiveWorkers != 4 {
			t.Fatalf("activeWorkers=%d, want 4", s.ActiveWorkers)
		}
		mustStepErr(t, s, gitcache.OtherWorkerAcquireAction(gitcache.ClassGeneral, gitcache.PriorityInteractive), gitcache.ErrWorkerPoolFull)
	})

	t.Run("witness_2_timeout_deferred_reap", func(t *testing.T) {
		s1 := mustStep(t, gitcache.NewState(), gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityInteractive))
		s2 := mustStep(t, s1, gitcache.TimeoutScanCallerAction())
		s3 := mustStep(t, s2, gitcache.ReapDeferredSlotAction())
		if s2.ScanInFlight != nil || s2.DeferredSlots != 1 || s2.ActiveWorkers != 1 || s2.Cache.Kind != gitcache.FreshnessStale {
			t.Fatalf("unexpected s2: %+v", s2)
		}
		if s3.DeferredSlots != 0 || s3.ActiveWorkers != 0 {
			t.Fatalf("unexpected s3: %+v", s3)
		}
	})

	t.Run("witness_3_racy_skew_exact_boundary", func(t *testing.T) {
		s1 := mustStep(t, gitcache.NewState(), gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
		s2 := mustStep(t, s1, gitcache.FinishScanAction(5000, 3500))
		s3 := mustStep(t, s2, gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
		s4 := mustStep(t, s3, gitcache.FinishScanAction(5000, 6000))
		s5 := mustStep(t, s4, gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
		s6 := mustStep(t, s5, gitcache.FinishScanAction(5000, 3000))
		if s2.Cache.Kind != gitcache.FreshnessStale || s4.Cache.Kind != gitcache.FreshnessStale || s6.Cache != gitcache.FreshAt(0) {
			t.Fatalf("caches = (%+v, %+v, %+v), want (stale, stale, fresh 0)", s2.Cache, s4.Cache, s6.Cache)
		}
	})

	t.Run("witness_4_stale_scan_discard_rescan", func(t *testing.T) {
		s1 := mustStep(t, gitcache.NewState(), gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
		s2 := mustStep(t, s1, gitcache.FSNotifyAction())
		s3 := mustStep(t, s2, gitcache.FinishScanAction(5000, 1000))
		s4 := mustStep(t, s3, gitcache.StartScanAction(gitcache.ClassGeneral, gitcache.PriorityBackground))
		s5 := mustStep(t, s4, gitcache.FinishScanAction(5000, 1000))
		if s3.Cache.Kind != gitcache.FreshnessStale || s5.Cache != gitcache.FreshAt(1) || s5.MutationRevision != 0 || s5.ActiveWorkers != 0 {
			t.Fatalf("unexpected s3/s5: s3=%+v s5=%+v", s3, s5)
		}
	})

	t.Run("witness_5_mutation_and_restart", func(t *testing.T) {
		s1 := mustStep(t, gitcache.NewState(), gitcache.StartMutationAction(gitcache.PriorityInteractive))
		s2 := mustStep(t, s1, gitcache.FinishMutationAction())
		s3 := mustStep(t, s2, gitcache.RestartDaemonAction())
		if s2.CurrentGen != 2 || s2.MutationRevision != 2 || s2.CatalogEpoch != 0 {
			t.Fatalf("unexpected s2: %+v", s2)
		}
		if s3.CatalogEpoch != 1 || s3.MutationRevision != 0 || s3.Cache.Kind != gitcache.FreshnessStale {
			t.Fatalf("unexpected s3: %+v", s3)
		}
	})
}

func TestLeanErrorCodeMapping(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{nil, ""},
		{gitcache.ErrScanAlreadyInFlight, "scanAlreadyInFlight"},
		{gitcache.ErrCacheAlreadyFresh, "cacheAlreadyFresh"},
		{gitcache.ErrWorkerPoolFull, "workerPoolFull"},
		{gitcache.ErrInteractiveHeadroomReserved, "interactiveHeadroomReserved"},
		{gitcache.ErrNoScanInFlight, "noScanInFlight"},
		{gitcache.ErrNoDeferredSlot, "noDeferredSlot"},
		{gitcache.ErrMutationLocked, "mutationLocked"},
		{gitcache.ErrNoMutationInFlight, "noMutationInFlight"},
		{gitcache.ErrNoOtherWorker, "noOtherWorker"},
	}
	for _, tc := range cases {
		if got := gitcache.LeanErrorCode(tc.err); got != tc.want {
			t.Fatalf("LeanErrorCode(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}

// --- Timestamp / DiffStampValidator Seam Tests ---

func TestTimestampHelpersAndOverflowSafety(t *testing.T) {
	// Guards Lean theorem: racy_or_skewed_timestamp_never_marks_fresh
	v := gitcache.NewDiffStampValidator()
	if v.MarginMs() != gitcache.RacyMarginMs || gitcache.RacyMarginMs != 2000 {
		t.Fatalf("margin=%d, want 2000", v.MarginMs())
	}

	if !gitcache.IsClockSkewed(5000, 5001) {
		t.Fatal("expected clock skew for mtime > scanTime")
	}
	if gitcache.IsClockSkewed(5000, 5000) {
		t.Fatal("equal timestamps must not be clock skew")
	}
	if !gitcache.IsWithinRacyWindow(4999, 3000) {
		t.Fatal("expected 1999ms gap to be inside racy window")
	}
	if gitcache.IsWithinRacyWindow(5000, 3000) {
		t.Fatal("exact 2000ms gap must be outside racy window")
	}
	if !gitcache.CanMarkFreshByTimestamp(5000, 3000) {
		t.Fatal("exact 2000ms boundary must allow fresh")
	}
	if gitcache.CanMarkFreshByTimestamp(5000, 3001) {
		t.Fatal("1999ms gap must reject fresh")
	}
	if gitcache.CanMarkFreshByTimestamp(5000, 5001) {
		t.Fatal("clock skew must reject fresh")
	}

	// Overflow safety around math.MaxInt64.
	if !gitcache.IsWithinRacyWindow(math.MaxInt64, math.MaxInt64-100) {
		t.Fatal("near-MaxInt64 mtime must stay within racy window without overflow")
	}
	if gitcache.CanMarkFreshByTimestamp(math.MaxInt64, math.MaxInt64-1999) {
		t.Fatal("near-MaxInt64 1999ms gap must reject fresh")
	}
	if !gitcache.CanMarkFreshByTimestamp(math.MaxInt64, math.MaxInt64-2000) {
		t.Fatal("near-MaxInt64 exact 2000ms gap must allow fresh")
	}
	if !errors.Is(v.Validate(5001, 5000), contracts.ErrClockSkewDetected) {
		t.Fatal("expected ErrClockSkewDetected")
	}
	if !errors.Is(v.Validate(3001, 5000), gitcache.ErrRacyWriteWindow) {
		t.Fatal("expected ErrRacyWriteWindow")
	}
	if err := v.Validate(3000, 5000); err != nil {
		t.Fatalf("unexpected error at exact boundary: %v", err)
	}

	// Sub-millisecond precision for time.Time.
	base := time.Unix(1000, 900_000_000)           // 1000.9s
	almost := base.Add(1999 * time.Millisecond)    // 1002.899s (floor ms diff would be 1999)
	almost2 := base.Add(1999*time.Millisecond + 900*time.Microsecond)
	exact := base.Add(2000 * time.Millisecond)
	if gitcache.CanMarkFreshByTime(base, almost) {
		t.Fatal("1999ms time.Time gap must be rejected")
	}
	if gitcache.CanMarkFreshByTime(base, almost2) {
		t.Fatal("1999.9ms time.Time gap must be rejected")
	}
	if !gitcache.CanMarkFreshByTime(base, exact) {
		t.Fatal("exact 2000ms time.Time gap must be accepted")
	}
	if gitcache.CanMarkFreshByTime(exact, exact.Add(-time.Nanosecond)) {
		t.Fatal("1ns clock skew must be rejected")
	}
}

// --- Scheduler & DeferredReaper Seam Tests ---

func TestSchedulerContractAndConcurrency(t *testing.T) {
	// Guards Lean theorems: background_cannot_consume_interactive_headroom, interactive_can_use_headroom, timeout_retains_slot_until_reaped
	sched := gitcache.NewScheduler()
	var iface contracts.GitScheduler = sched

	ctx := context.Background()
	l1, err := iface.Acquire(ctx, gitcache.ClassGeneral, gitcache.PriorityBackground)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := iface.Acquire(ctx, gitcache.ClassNetwork, gitcache.PriorityBackground)
	if err != nil {
		t.Fatal(err)
	}
	l3, err := iface.Acquire(ctx, gitcache.ClassCheckout, gitcache.PriorityBackground)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := iface.Acquire(ctx, gitcache.ClassGeneral, gitcache.PriorityBackground); !errors.Is(err, contracts.ErrInteractiveHeadroomReserved) {
		t.Fatalf("expected ErrInteractiveHeadroomReserved, got %v", err)
	}
	l4, err := iface.Acquire(ctx, gitcache.ClassGeneral, gitcache.PriorityInteractive)
	if err != nil {
		t.Fatalf("interactive should consume headroom: %v", err)
	}
	if _, err := iface.Acquire(ctx, gitcache.ClassGeneral, gitcache.PriorityInteractive); !errors.Is(err, contracts.ErrWorkerPoolFull) {
		t.Fatalf("expected ErrWorkerPoolFull, got %v", err)
	}

	// Timeout keeps slot reserved until reaped; Release on deferred lease is a no-op.
	iface.MarkTimedOutDeferred(l4)
	iface.Release(l4)
	st := sched.Stats()
	if st.ActiveWorkers != 4 || st.DeferredSlots != 1 || st.ActiveLeases != 3 {
		t.Fatalf("unexpected stats after defer+release: %+v", st)
	}
	// Double reap is a no-op.
	iface.ReapDeferred(l4)
	iface.ReapDeferred(l4)
	st = sched.Stats()
	if st.ActiveWorkers != 3 || st.DeferredSlots != 0 {
		t.Fatalf("unexpected stats after double reap: %+v", st)
	}

	// Canceled context fails closed without leaking a slot.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := iface.Acquire(cctx, gitcache.ClassGeneral, gitcache.PriorityInteractive); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	iface.Release(l1)
	iface.Release(l1) // idempotent
	iface.Release(l2)
	iface.Release(l3)
	if st := sched.Stats(); st.ActiveWorkers != 0 || st.DeferredSlots != 0 {
		t.Fatalf("leaked slots: %+v", st)
	}
}

func TestDeferredReaperHoldsSlotUntilChildExit(t *testing.T) {
	// Guards Lean theorem: timeout_retains_slot_until_reaped
	sched := gitcache.NewScheduler()
	reaper := gitcache.NewDeferredReaper()
	lease, err := sched.Acquire(context.Background(), gitcache.ClassGeneral, gitcache.PriorityInteractive)
	if err != nil {
		t.Fatal(err)
	}

	releaseChild := make(chan struct{})
	doneCh := make(chan error, 1)
	reaper.ReapLease(sched, lease, func() error {
		<-releaseChild
		return errors.New("killed")
	}, func(err error) {
		doneCh <- err
	})

	// While child is still running, slot must stay counted in ActiveWorkers and DeferredSlots.
	st := sched.Stats()
	if st.ActiveWorkers != 1 || st.DeferredSlots != 1 {
		t.Fatalf("slot released early before child exit: %+v", st)
	}

	close(releaseChild)
	if err := <-doneCh; err == nil {
		t.Fatal("expected child wait error")
	}
	reaper.Wait()

	st = sched.Stats()
	if st.ActiveWorkers != 0 || st.DeferredSlots != 0 {
		t.Fatalf("slot not reaped after child exit: %+v", st)
	}
}

func TestSchedulerConcurrentRaceStress(t *testing.T) {
	// Guards Lean theorems: step_preserves_invariant, background_cannot_consume_interactive_headroom
	sched, err := gitcache.NewSchedulerWithConfig(8, 2)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var bgViolations atomic.Int64
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			prio := gitcache.PriorityBackground
			if id%2 == 0 {
				prio = gitcache.PriorityInteractive
			}
			for i := 0; i < 200; i++ {
				lease, err := sched.Acquire(context.Background(), gitcache.ClassGeneral, prio)
				if err != nil {
					continue
				}
				st := sched.Stats()
				if st.ActiveWorkers > st.MaxWorkers {
					bgViolations.Add(1)
				}
				if i%5 == 0 {
					sched.MarkTimedOutDeferred(lease)
					sched.ReapDeferred(lease)
				} else {
					sched.Release(lease)
				}
			}
		}(g)
	}
	wg.Wait()
	if bgViolations.Load() > 0 {
		t.Fatalf("observed %d pool-bound violations", bgViolations.Load())
	}
	if st := sched.Stats(); st.ActiveWorkers != 0 || st.DeferredSlots != 0 {
		t.Fatalf("slots leaked after stress test: %+v", st)
	}
}

// --- WorktreeCache Seam & Concurrency Tests ---

func TestWorktreeCacheFSNotifyBurstNeverSpawns(t *testing.T) {
	// Guards Lean theorem: fsnotify_never_spawns_worker
	var events atomic.Int64
	sink := contracts.EventSinkFunc[gitcache.CacheEvent](func(ev gitcache.CacheEvent) bool {
		events.Add(1)
		return true
	})
	sched := gitcache.NewScheduler()
	cache := gitcache.NewWorktreeCache("/tmp/wt", sched, gitcache.WithEventSink(sink))

	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				cache.NotifyFS()
			}
		}()
	}
	wg.Wait()

	st := cache.State()
	if st.CurrentGen != 1000 || st.ActiveWorkers != 0 || st.MutationRevision != 0 || st.CatalogEpoch != 0 {
		t.Fatalf("unexpected cache state after 1000 fsNotify: %+v", st)
	}
	if pool := sched.Stats(); pool.ActiveWorkers != 0 {
		t.Fatalf("fsNotify spawned pool worker: %+v", pool)
	}
	if events.Load() != 1000 {
		t.Fatalf("emitted events=%d, want 1000", events.Load())
	}
}

func TestWorktreeCacheSingleFlightStaleDiscardAndMutationLock(t *testing.T) {
	// Guards Lean theorems: stale_scan_never_marks_fresh, no_concurrent_mutations_on_same_worktree, restart_bumps_catalog_epoch
	cache := gitcache.NewWorktreeCache("/tmp/wt", gitcache.NewScheduler())
	ctx := context.Background()

	_, gen0, epoch0, err := cache.StartScan(ctx, gitcache.ClassGeneral, gitcache.PriorityBackground)
	if err != nil || gen0 != 0 || epoch0 != 0 {
		t.Fatalf("StartScan = (gen=%d epoch=%d err=%v)", gen0, epoch0, err)
	}
	if _, _, _, err := cache.StartScan(ctx, gitcache.ClassGeneral, gitcache.PriorityInteractive); !errors.Is(err, gitcache.ErrScanAlreadyInFlight) {
		t.Fatalf("expected ErrScanAlreadyInFlight, got %v", err)
	}

	// Mutation starts mid-scan -> bumps currentGen and prevents second mutation.
	if _, err := cache.StartMutation(ctx, gitcache.PriorityInteractive); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.StartMutation(ctx, gitcache.PriorityInteractive); !errors.Is(err, gitcache.ErrMutationLocked) {
		t.Fatalf("expected ErrMutationLocked, got %v", err)
	}
	// Finishing the scan while mutationInFlight (and stale gen) keeps cache stale.
	st, err := cache.FinishScan(10000, 1000)
	if err != nil || st.Cache.Kind != gitcache.FreshnessStale {
		t.Fatalf("scan marked fresh during mutation: st=%+v err=%v", st, err)
	}
	st, err = cache.FinishMutation()
	if err != nil || st.MutationRevision != 2 || st.ActiveWorkers != 0 {
		t.Fatalf("unexpected state after FinishMutation: st=%+v err=%v", st, err)
	}

	// Fresh rescan succeeds, then rejects redundant startScan.
	if _, _, _, err := cache.StartScan(ctx, gitcache.ClassGeneral, gitcache.PriorityBackground); err != nil {
		t.Fatal(err)
	}
	st, err = cache.FinishScan(10000, 8000) // exact 2000ms margin
	if err != nil || st.Cache != gitcache.FreshAt(st.CurrentGen) {
		t.Fatalf("expected fresh cache, got st=%+v err=%v", st, err)
	}
	if _, _, _, err := cache.StartScan(ctx, gitcache.ClassGeneral, gitcache.PriorityBackground); !errors.Is(err, gitcache.ErrCacheAlreadyFresh) {
		t.Fatalf("expected ErrCacheAlreadyFresh, got %v", err)
	}

	// RestartDaemon bumps catalogEpoch, resets mutationRevision, and clears cache.
	restarted := cache.RestartDaemon()
	if restarted.CatalogEpoch != 1 || restarted.MutationRevision != 0 || restarted.Cache.Kind != gitcache.FreshnessStale {
		t.Fatalf("unexpected restarted state: %+v", restarted)
	}
}

func TestWorktreeCacheTimeoutScanRetainsPoolSlotUntilReaped(t *testing.T) {
	// Guards Lean theorem: timeout_retains_slot_until_reaped
	sched := gitcache.NewScheduler()
	cache := gitcache.NewWorktreeCache("/tmp/wt", sched)

	if _, _, _, err := cache.StartScan(context.Background(), gitcache.ClassGeneral, gitcache.PriorityInteractive); err != nil {
		t.Fatal(err)
	}
	releaseChild := make(chan struct{})
	lease, err := cache.TimeoutScanCallerWithReaper(func() error {
		<-releaseChild
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if lease.ID == 0 {
		t.Fatal("expected valid deferred lease")
	}

	if pool := sched.Stats(); pool.ActiveWorkers != 1 || pool.DeferredSlots != 1 {
		t.Fatalf("expected slot retained in pool, got %+v", pool)
	}
	if st := cache.State(); st.ActiveWorkers != 1 || st.DeferredSlots != 1 || st.Cache.Kind != gitcache.FreshnessStale {
		t.Fatalf("expected slot retained in cache state, got %+v", st)
	}

	close(releaseChild)
	cache.WaitReapers()

	if pool := sched.Stats(); pool.ActiveWorkers != 0 || pool.DeferredSlots != 0 {
		t.Fatalf("expected pool slot reaped, got %+v", pool)
	}
	if st := cache.State(); st.ActiveWorkers != 0 || st.DeferredSlots != 0 {
		t.Fatalf("expected cache deferred slot reaped, got %+v", st)
	}
}

// --- Real Git Subprocess Runner & End-to-End Scan Tests ---

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}
	runGit("init", "-b", "main")
	f := filepath.Join(dir, "hello.txt")
	if err := os.WriteFile(f, []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "hello.txt")
	runGit("commit", "-m", "init")
	if err := os.WriteFile(f, []byte("hello world\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestExecGitRunnerAndScanEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	repo := initTempGitRepo(t)
	runner := gitcache.NewExecGitRunner()

	// Use a clock far enough after repo creation so the 2000ms margin is satisfied.
	clockTime := time.Now().Add(5 * time.Second)
	cache := gitcache.NewWorktreeCache(repo, gitcache.NewScheduler(), gitcache.WithClock(func() time.Time {
		return clockTime
	}))

	snap, err := cache.Scan(context.Background(), gitcache.PriorityInteractive, runner)
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if snap.Git == nil {
		t.Fatal("expected GitSnapshot on fresh scan")
	}
	if snap.Git.Branch != "main" {
		t.Fatalf("branch=%q, want main", snap.Git.Branch)
	}
	if snap.State.Cache != gitcache.FreshAt(0) {
		t.Fatalf("expected FreshAt(0), got %+v", snap.State.Cache)
	}
	if snap.Git.Diff == "" || snap.Git.Status == "" {
		t.Fatalf("expected non-empty status and diff: %+v", snap.Git)
	}

	// ReadWorktreeStamp directly verifies HEAD/index/working file stamping.
	stamp, err := gitcache.ReadWorktreeStamp(repo, []string{"hello.txt"}, clockTime)
	if err != nil {
		t.Fatal(err)
	}
	if !stamp.HasTimestamp || stamp.Value == "" {
		t.Fatalf("unexpected stamp: %+v", stamp)
	}
	if !gitcache.NewDiffStampValidator().CanMarkFreshStamp(stamp) {
		t.Fatalf("expected stamp %+v to satisfy 2000ms margin", stamp)
	}
}

type blockingGitRunner struct {
	started chan struct{}
	release chan struct{}
}

func (r *blockingGitRunner) Status(ctx context.Context, _ string) (string, error) {
	close(r.started)
	<-r.release
	return "", nil
}
func (r *blockingGitRunner) Diff(context.Context, string) (string, error)   { return "", nil }
func (r *blockingGitRunner) Branch(context.Context, string) (string, error) { return "main", nil }

func TestWorktreeCacheScanTimeoutDefersSlotUntilRunnerExits(t *testing.T) {
	// Guards Lean theorem: timeout_retains_slot_until_reaped
	sched := gitcache.NewScheduler()
	cache := gitcache.NewWorktreeCache("/tmp/wt", sched)
	runner := &blockingGitRunner{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	snap, err := cache.Scan(ctx, gitcache.PriorityBackground, runner)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	<-runner.started

	if snap.State.Cache.Kind != gitcache.FreshnessStale {
		t.Fatalf("timed-out scan must settle stale: %+v", snap.State)
	}
	if st := sched.Stats(); st.ActiveWorkers != 1 || st.DeferredSlots != 1 {
		t.Fatalf("expected slot retained while runner still blocked: %+v", st)
	}

	close(runner.release)
	cache.WaitReapers()

	if st := sched.Stats(); st.ActiveWorkers != 0 || st.DeferredSlots != 0 {
		t.Fatalf("expected deferred slot reaped after runner exit: %+v", st)
	}
}

func TestGlobalLockOrderContract(t *testing.T) {
	if err := contracts.ValidateLockTransition(contracts.RankGitCache, contracts.RankGitPool); err != nil {
		t.Fatalf("gitcache.mu -> pool.mu must be permitted: %v", err)
	}
	if err := contracts.ValidateLockTransition(contracts.RankGitPool, contracts.RankGitCache); err == nil {
		t.Fatal("pool.mu -> gitcache.mu must be forbidden")
	}
	if err := contracts.ValidateLockTransition(contracts.RankGitPool, contracts.RankWorktree); err == nil {
		t.Fatal("pool.mu -> worktree.mu must be forbidden")
	}
	if err := contracts.ValidateLockTransition(contracts.RankGitCache, contracts.RankWorktree); err == nil {
		t.Fatal("gitcache.mu -> worktree.mu must be forbidden")
	}
}

func TestSharedSchedulerIsolationAcrossWorktreesAndRestart(t *testing.T) {
	// Guards Lean theorems: background_cannot_consume_interactive_headroom, restart_bumps_catalog_epoch
	sched := gitcache.NewScheduler()
	wtA := gitcache.NewWorktreeCache("/tmp/wt-a", sched)
	wtB := gitcache.NewWorktreeCache("/tmp/wt-b", sched)
	ctx := context.Background()

	if _, _, _, err := wtA.StartScan(ctx, gitcache.ClassGeneral, gitcache.PriorityBackground); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := wtB.StartScan(ctx, gitcache.ClassNetwork, gitcache.PriorityBackground); err != nil {
		t.Fatal(err)
	}
	if _, err := wtA.StartMutation(ctx, gitcache.PriorityBackground); err != nil {
		t.Fatal(err)
	}
	// 3 background slots occupied globally -> 4th background request must fail with headroom reserved.
	if _, err := wtB.StartMutation(ctx, gitcache.PriorityBackground); !errors.Is(err, contracts.ErrInteractiveHeadroomReserved) {
		t.Fatalf("expected ErrInteractiveHeadroomReserved, got %v", err)
	}

	// Restarting wtA releases wtA's 2 slots without touching wtB's active scan slot.
	restartedA := wtA.RestartDaemon()
	if restartedA.CatalogEpoch != 1 || restartedA.ActiveWorkers != 0 {
		t.Fatalf("unexpected restarted wtA: %+v", restartedA)
	}
	if pool := sched.Stats(); pool.ActiveWorkers != 1 || pool.ActiveLeases != 1 {
		t.Fatalf("wtA restart affected wtB lease: %+v", pool)
	}
	if stB := wtB.State(); stB.ScanInFlight == nil || stB.ActiveWorkers != 1 {
		t.Fatalf("wtB state unexpectedly altered: %+v", stB)
	}
}

func TestReadWorktreeStampDetachedHeadAbsentFiles(t *testing.T) {
	dir := t.TempDir()
	gitDir := filepath.Join(dir, ".git")
	if err := os.MkdirAll(gitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Detached HEAD with no index and no working file.
	if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), []byte("0123456789abcdef0123456789abcdef01234567\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stamp, err := gitcache.ReadWorktreeStamp(dir, []string{"missing.txt"}, time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	if stamp.HasTimestamp {
		t.Fatalf("expected HasTimestamp=false for detached HEAD with absent files, got %+v", stamp)
	}
	if !gitcache.NewDiffStampValidator().CanMarkFreshStamp(stamp) {
		t.Fatalf("absent-only stamp should be accepted: %+v", stamp)
	}
}

func TestWorktreeCacheRestartDuringInFlightScan(t *testing.T) {
	// Guards Lean theorem: restart_bumps_catalog_epoch
	sched := gitcache.NewScheduler()
	cache := gitcache.NewWorktreeCache("/tmp/wt", sched)
	runner := &blockingGitRunner{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := cache.Scan(context.Background(), gitcache.PriorityInteractive, runner)
		errCh <- err
	}()
	<-runner.started

	// Restart daemon while old scan worker is still blocked.
	restarted := cache.RestartDaemon()
	if restarted.CatalogEpoch != 1 || restarted.ActiveWorkers != 0 {
		t.Fatalf("unexpected restarted state: %+v", restarted)
	}
	// Start a brand-new scan in epoch 1 before old worker finishes.
	if _, gen1, epoch1, err := cache.StartScan(context.Background(), gitcache.ClassGeneral, gitcache.PriorityInteractive); err != nil || epoch1 != 1 || gen1 != restarted.CurrentGen {
		t.Fatalf("epoch-1 StartScan failed: gen=%d epoch=%d err=%v", gen1, epoch1, err)
	}

	// Unblock old epoch-0 worker; it must NOT disturb epoch-1 scan!
	close(runner.release)
	<-errCh

	st := cache.State()
	if st.CatalogEpoch != 1 || st.ScanInFlight == nil || *st.ScanInFlight != restarted.CurrentGen {
		t.Fatalf("stale epoch-0 scan disturbed epoch-1 state: %+v", st)
	}
	if pool := sched.Stats(); pool.ActiveWorkers != 1 {
		t.Fatalf("pool slot accounting corrupted: %+v", pool)
	}
}
