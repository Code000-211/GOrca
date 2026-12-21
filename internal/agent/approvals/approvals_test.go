package approvals_test

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// Compile-time interface check for contracts.ApprovalBook.
var _ contracts.ApprovalBook = (*approvals.ContractBook)(nil)

// Guards Lean theorem: init_invariant
func TestInitInvariant(t *testing.T) {
	s := approvals.InitState()
	if err := s.CheckInvariant(); err != nil {
		t.Fatalf("InitState failed invariant: %v", err)
	}
	if s.Status.Kind != approvals.HoldPending {
		t.Fatalf("Status.Kind = %v, want HoldPending", s.Status.Kind)
	}
	if s.Status.IsSettled() {
		t.Fatalf("InitState must not be settled")
	}
	if s.Status.EffectiveDecision() != approvals.VerdictDeny {
		t.Fatalf("pending EffectiveDecision = %v, want VerdictDeny (fail-closed)", s.Status.EffectiveDecision())
	}
	if s.Replied || s.ReplyCount != 0 {
		t.Fatalf("replied=%v replyCount=%d, want false/0", s.Replied, s.ReplyCount)
	}
	if s.BoundIncarnation != 1 || s.CurrentIncarnation != 1 {
		t.Fatalf("incarnations = (%d, %d), want (1, 1)", s.BoundIncarnation, s.CurrentIncarnation)
	}
	if s.PersonOnly {
		t.Fatalf("PersonOnly must default to false")
	}
	if s.ElapsedMs != 0 || s.BudgetMs != approvals.HoldBudgetMs || approvals.HoldBudgetMs != 122000 {
		t.Fatalf("budget/elapsed = (%d, %d), want (122000, 0)", s.BudgetMs, s.ElapsedMs)
	}
	if approvals.CloseEvidenceMs != 600000 {
		t.Fatalf("CloseEvidenceMs = %d, want 600000", approvals.CloseEvidenceMs)
	}
	if approvals.NewState(1) != s {
		t.Fatalf("NewState(1) != InitState()")
	}
	// Zero-value Verdict and HoldStatus must fail closed to deny.
	var zeroVerdict approvals.Verdict
	if zeroVerdict != approvals.VerdictDeny {
		t.Fatalf("zero Verdict = %v, want VerdictDeny", zeroVerdict)
	}
	var zeroStatus approvals.HoldStatus
	if zeroStatus.EffectiveDecision() != approvals.VerdictDeny || zeroStatus.IsSettled() {
		t.Fatalf("zero HoldStatus = %+v, want unsettled fail-closed deny", zeroStatus)
	}
}

// Guards Lean non-vacuity witnesses 1-5 from formal/ApprovalHolds.lean.
func TestLeanNonVacuityWitnesses(t *testing.T) {
	t.Run("witness1_happy_path_allow", func(t *testing.T) {
		s1, err := approvals.InitState().Step(approvals.Action{
			Kind:        approvals.ActionAnswer,
			Incarnation: 1,
			Verdict:     approvals.VerdictAllow,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if s1.Status.Kind != approvals.HoldAnswered || s1.Status.Verdict != approvals.VerdictAllow {
			t.Fatalf("status = %+v, want answered(allow)", s1.Status)
		}
		if s1.Status.EffectiveDecision() != approvals.VerdictAllow || !s1.Replied || s1.ReplyCount != 1 {
			t.Fatalf("unexpected state: %+v", s1)
		}
		if err := s1.CheckInvariant(); err != nil {
			t.Fatalf("invariant violated: %v", err)
		}
	})

	t.Run("witness2_timeout_after_answer_rejected", func(t *testing.T) {
		s1, err := approvals.InitState().Step(approvals.Action{
			Kind:        approvals.ActionAnswer,
			Incarnation: 1,
			Verdict:     approvals.VerdictAllow,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		_, err = s1.Step(approvals.Action{
			Kind:      approvals.ActionBudgetTimeout,
			ElapsedMs: approvals.HoldBudgetMs,
		})
		if !errors.Is(err, approvals.ErrAlreadyReplied) || !errors.Is(err, contracts.ErrAlreadyReplied) {
			t.Fatalf("err = %v, want ErrAlreadyReplied", err)
		}
	})

	t.Run("witness3_stale_incarnation_after_restart", func(t *testing.T) {
		s1, err := approvals.InitState().Step(approvals.Action{Kind: approvals.ActionProcessRestarted})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		_, err = s1.Step(approvals.Action{
			Kind:        approvals.ActionAnswer,
			Incarnation: 1,
			Verdict:     approvals.VerdictAllow,
		})
		if !errors.Is(err, approvals.ErrBindingStale) || !errors.Is(err, contracts.ErrBindingStale) {
			t.Fatalf("err = %v, want ErrBindingStale", err)
		}
	})

	t.Run("witness4_timeout_fail_closed_locks_out_late_answer", func(t *testing.T) {
		s1, err := approvals.InitState().Step(approvals.Action{
			Kind:      approvals.ActionBudgetTimeout,
			ElapsedMs: approvals.HoldBudgetMs,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if s1.Status.Kind != approvals.HoldTimedOut || s1.Status.EffectiveDecision() != approvals.VerdictDeny || !s1.Replied || s1.ReplyCount != 1 {
			t.Fatalf("unexpected state: %+v", s1)
		}
		_, err = s1.Step(approvals.Action{
			Kind:        approvals.ActionAnswer,
			Incarnation: 1,
			Verdict:     approvals.VerdictAllow,
		})
		if !errors.Is(err, approvals.ErrAlreadyReplied) {
			t.Fatalf("err = %v, want ErrAlreadyReplied", err)
		}
	})

	t.Run("witness5_person_only_refuses_allow_permits_deny", func(t *testing.T) {
		s1, err := approvals.InitState().Step(approvals.Action{Kind: approvals.ActionMarkPersonOnly})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		_, err = s1.Step(approvals.Action{
			Kind:        approvals.ActionAnswer,
			Incarnation: 1,
			Verdict:     approvals.VerdictAllow,
		})
		if !errors.Is(err, approvals.ErrPersonOnlyRequired) || !errors.Is(err, contracts.ErrPersonOnly) {
			t.Fatalf("err = %v, want ErrPersonOnlyRequired", err)
		}
		s2, err := s1.Step(approvals.Action{
			Kind:        approvals.ActionAnswer,
			Incarnation: 1,
			Verdict:     approvals.VerdictDeny,
		})
		if err != nil {
			t.Fatalf("deny on personOnly failed: %v", err)
		}
		if s2.Status.Kind != approvals.HoldAnswered || s2.Status.Verdict != approvals.VerdictDeny || s2.ReplyCount != 1 {
			t.Fatalf("unexpected state: %+v", s2)
		}
	})
}

// Guards Lean theorems: step_preserves_invariant, exactly_once_reply
func TestStepPreservesInvariantAndExactlyOnce(t *testing.T) {
	allActions := []approvals.Action{
		{Kind: approvals.ActionAnswer, Incarnation: 0, Verdict: approvals.VerdictAllow},
		{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictAllow},
		{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictDeny},
		{Kind: approvals.ActionAnswer, Incarnation: 2, Verdict: approvals.VerdictAllow},
		{Kind: approvals.ActionBudgetTimeout, ElapsedMs: 0},
		{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs - 1},
		{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs},
		{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs + 5000},
		{Kind: approvals.ActionHookGone},
		{Kind: approvals.ActionAppQuit},
		{Kind: approvals.ActionProcessRestarted},
		{Kind: approvals.ActionMarkPersonOnly},
	}

	// Exhaustive bounded BFS (depth 4) from InitState over every action variant.
	type node struct {
		s     approvals.State
		depth int
	}
	queue := []node{{s: approvals.InitState(), depth: 0}}
	visited := map[approvals.State]bool{approvals.InitState(): true}
	transitions := 0
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if err := cur.s.CheckInvariant(); err != nil {
			t.Fatalf("state %+v violated invariant: %v", cur.s, err)
		}
		if cur.depth >= 4 {
			continue
		}
		for _, a := range allActions {
			next, err := cur.s.Step(a)
			transitions++
			if err != nil {
				continue
			}
			if err := next.CheckInvariant(); err != nil {
				t.Fatalf("step(%+v, %+v) -> %+v violated invariant: %v", cur.s, a, next, err)
			}
			if next.ReplyCount > 1 {
				t.Fatalf("exactly_once_reply violated: replyCount=%d", next.ReplyCount)
			}
			if !visited[next] {
				visited[next] = true
				queue = append(queue, node{s: next, depth: cur.depth + 1})
			}
		}
	}
	if transitions == 0 {
		t.Fatal("no transitions explored")
	}
}

// Guards Lean theorem: second_settlement_rejected
func TestSecondSettlementRejected(t *testing.T) {
	firstSettlements := []approvals.Action{
		{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictAllow},
		{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictDeny},
		{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs},
		{Kind: approvals.ActionHookGone},
		{Kind: approvals.ActionAppQuit},
	}
	secondSettlements := []approvals.Action{
		{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictAllow},
		{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictDeny},
		{Kind: approvals.ActionAnswer, Incarnation: 99, Verdict: approvals.VerdictAllow},
		{Kind: approvals.ActionBudgetTimeout, ElapsedMs: 0},
		{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs},
		{Kind: approvals.ActionHookGone},
		{Kind: approvals.ActionAppQuit},
	}
	for _, first := range firstSettlements {
		s1, err := approvals.InitState().Step(first)
		if err != nil {
			t.Fatalf("first action %+v failed: %v", first, err)
		}
		for _, second := range secondSettlements {
			if !second.IsSettlement() {
				t.Fatalf("expected settlement action: %+v", second)
			}
			_, err := s1.Step(second)
			if !errors.Is(err, approvals.ErrAlreadyReplied) {
				t.Fatalf("after %+v, second %+v got err=%v, want ErrAlreadyReplied", first, second, err)
			}
		}
		// markPersonOnly after settlement must also return ErrAlreadyReplied.
		_, err = s1.Step(approvals.Action{Kind: approvals.ActionMarkPersonOnly})
		if !errors.Is(err, approvals.ErrAlreadyReplied) {
			t.Fatalf("after %+v, markPersonOnly got err=%v, want ErrAlreadyReplied", first, err)
		}
		// processRestarted remains allowed after settlement and preserves invariant.
		s2, err := s1.Step(approvals.Action{Kind: approvals.ActionProcessRestarted})
		if err != nil {
			t.Fatalf("after %+v, processRestarted failed: %v", first, err)
		}
		if err := s2.CheckInvariant(); err != nil {
			t.Fatalf("invariant failed after restart: %v", err)
		}
	}
}

// Guards Lean theorem: stale_incarnation_cannot_approve
// Guards Lean helper lemma: stillBound_eq_false_of_stale
func TestStaleIncarnationCannotApprove(t *testing.T) {
	s := approvals.NewState(5)
	if !s.StillBound(5) {
		t.Fatal("expected StillBound(5) == true")
	}
	if s.StillBound(4) || s.StillBound(6) {
		t.Fatal("mismatched incarnation must fail StillBound")
	}
	for _, badInc := range []uint64{0, 4, 6} {
		for _, v := range []approvals.Verdict{approvals.VerdictAllow, approvals.VerdictDeny} {
			_, err := s.Step(approvals.Action{Kind: approvals.ActionAnswer, Incarnation: badInc, Verdict: v})
			if !errors.Is(err, approvals.ErrBindingStale) {
				t.Fatalf("Answer(inc=%d, v=%v) err=%v, want ErrBindingStale", badInc, v, err)
			}
		}
	}

	restarted, err := s.Step(approvals.Action{Kind: approvals.ActionProcessRestarted})
	if err != nil {
		t.Fatalf("restart failed: %v", err)
	}
	if restarted.StillBound(5) || restarted.StillBound(6) {
		t.Fatal("after restart, neither old nor new incarnation may satisfy StillBound")
	}
	for _, inc := range []uint64{5, 6} {
		for _, v := range []approvals.Verdict{approvals.VerdictAllow, approvals.VerdictDeny} {
			_, err := restarted.Step(approvals.Action{Kind: approvals.ActionAnswer, Incarnation: inc, Verdict: v})
			if !errors.Is(err, approvals.ErrBindingStale) {
				t.Fatalf("after restart Answer(inc=%d, v=%v) err=%v, want ErrBindingStale", inc, v, err)
			}
		}
	}

	// Overflow guard: CurrentIncarnation at math.MaxUint64 must not wrap.
	maxState := approvals.NewState(math.MaxUint64)
	if _, err := maxState.Step(approvals.Action{Kind: approvals.ActionProcessRestarted}); err == nil {
		t.Fatal("expected error when CurrentIncarnation would overflow uint64")
	}
}

// Guards Lean theorem: timeout_and_quit_fail_closed
func TestTimeoutAndQuitFailClosed(t *testing.T) {
	// Reject elapsed < budgetMs (122000).
	for _, tooEarly := range []uint64{0, 1, 60000, approvals.HoldBudgetMs - 1} {
		_, err := approvals.InitState().Step(approvals.Action{
			Kind:      approvals.ActionBudgetTimeout,
			ElapsedMs: tooEarly,
		})
		if !errors.Is(err, approvals.ErrInvalidBudget) {
			t.Fatalf("BudgetTimeout(%d) err=%v, want ErrInvalidBudget", tooEarly, err)
		}
	}

	cases := []struct {
		name string
		act  approvals.Action
		kind approvals.HoldStatusKind
	}{
		{"timeout_exact", approvals.Action{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs}, approvals.HoldTimedOut},
		{"timeout_over", approvals.Action{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs + 4000}, approvals.HoldTimedOut},
		{"hook_gone", approvals.Action{Kind: approvals.ActionHookGone}, approvals.HoldHookGone},
		{"app_quit", approvals.Action{Kind: approvals.ActionAppQuit}, approvals.HoldQuitCancelled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s1, err := approvals.InitState().Step(tc.act)
			if err != nil {
				t.Fatalf("step failed: %v", err)
			}
			if s1.Status.Kind != tc.kind {
				t.Fatalf("status=%v, want %v", s1.Status.Kind, tc.kind)
			}
			if s1.Status.EffectiveDecision() != approvals.VerdictDeny || !s1.Replied || s1.ReplyCount != 1 {
				t.Fatalf("non-answer settlement must fail closed to deny with replied=true/count=1: %+v", s1)
			}
			if err := s1.CheckInvariant(); err != nil {
				t.Fatalf("invariant violated: %v", err)
			}
		})
	}
}

// Guards Lean theorem: person_only_cannot_allow
func TestPersonOnlyCannotAllow(t *testing.T) {
	s1, err := approvals.InitState().Step(approvals.Action{Kind: approvals.ActionMarkPersonOnly})
	if err != nil {
		t.Fatalf("markPersonOnly failed: %v", err)
	}
	if !s1.PersonOnly {
		t.Fatal("expected PersonOnly == true")
	}
	// Idempotent before settlement.
	s1b, err := s1.Step(approvals.Action{Kind: approvals.ActionMarkPersonOnly})
	if err != nil || !s1b.PersonOnly {
		t.Fatalf("repeated markPersonOnly failed: %+v, %v", s1b, err)
	}
	if _, err := s1b.Step(approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictAllow}); !errors.Is(err, approvals.ErrPersonOnlyRequired) {
		t.Fatalf("expected ErrPersonOnlyRequired, got %v", err)
	}
	// Stale check takes precedence over personOnly, matching Lean step order.
	if _, err := s1b.Step(approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 2, Verdict: approvals.VerdictAllow}); !errors.Is(err, approvals.ErrBindingStale) {
		t.Fatalf("stale+personOnly expected ErrBindingStale, got %v", err)
	}
	// Deny still succeeds.
	s2, err := s1b.Step(approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictDeny})
	if err != nil || s2.Status.EffectiveDecision() != approvals.VerdictDeny || s2.ReplyCount != 1 {
		t.Fatalf("deny on personOnly failed: %+v, %v", s2, err)
	}
	// Verify invalid enum Verdict fails closed.
	if _, err := approvals.InitState().Step(approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.Verdict(99)}); err == nil {
		t.Fatal("expected error for invalid Verdict enum")
	}
	// Verify invalid enum HoldStatus fails closed to VerdictDeny.
	badStatus := approvals.HoldStatus{Kind: approvals.HoldAnswered, Verdict: approvals.Verdict(99)}
	if badStatus.EffectiveDecision() != approvals.VerdictDeny {
		t.Fatalf("invalid answered verdict must fail closed to deny, got %v", badStatus.EffectiveDecision())
	}
}

func TestPermissionHoldLifecycleAndWait(t *testing.T) {
	t.Run("person_only_enforce_and_wait", func(t *testing.T) {
		h := approvals.NewPermissionHold("h-po", 7)
		if err := h.EnforcePersonOnly(); err != nil {
			t.Fatalf("non-personOnly EnforcePersonOnly err=%v, want nil", err)
		}
		if err := h.MarkPersonOnly(); err != nil {
			t.Fatalf("MarkPersonOnly err=%v", err)
		}
		if err := h.EnforcePersonOnly(); !errors.Is(err, approvals.ErrPersonOnlyRequired) {
			t.Fatalf("EnforcePersonOnly err=%v, want ErrPersonOnlyRequired", err)
		}
		if err := h.Answer(7, approvals.VerdictAllow); !errors.Is(err, approvals.ErrPersonOnlyRequired) {
			t.Fatalf("Answer(allow) err=%v, want ErrPersonOnlyRequired", err)
		}
		// Wait with cancelled context returns fail-closed VerdictDeny without settling hold.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if got := h.Wait(ctx); got != approvals.VerdictDeny {
			t.Fatalf("cancelled Wait = %v, want VerdictDeny", got)
		}
		if h.State().Replied {
			t.Fatal("cancelled Wait must not settle hold")
		}
		if err := h.Answer(7, approvals.VerdictDeny); err != nil {
			t.Fatalf("Answer(deny) err=%v", err)
		}
		if got := h.Wait(context.Background()); got != approvals.VerdictDeny {
			t.Fatalf("Wait = %v, want VerdictDeny", got)
		}
		if err := h.MarkPersonOnly(); !errors.Is(err, approvals.ErrAlreadyReplied) {
			t.Fatalf("MarkPersonOnly after settle err=%v, want ErrAlreadyReplied", err)
		}
		if v := <-h.C(); v != approvals.VerdictDeny {
			t.Fatalf("C() = %v, want VerdictDeny", v)
		}
	})

	t.Run("wait_receives_allow_and_timer_cancels_cleanly", func(t *testing.T) {
		h := approvals.NewPermissionHold("h-allow", 3)
		stopTimer := h.StartBudgetTimer()
		defer stopTimer()

		waitRes := make(chan approvals.Verdict, 2)
		var wg sync.WaitGroup
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				waitRes <- h.Wait(context.Background())
			}()
		}

		if err := h.Answer(3, approvals.VerdictAllow); err != nil {
			t.Fatalf("Answer(allow) failed: %v", err)
		}
		wg.Wait()
		close(waitRes)
		for v := range waitRes {
			if v != approvals.VerdictAllow {
				t.Fatalf("Wait got %v, want VerdictAllow", v)
			}
		}
		if v := <-h.C(); v != approvals.VerdictAllow {
			t.Fatalf("C() = %v, want VerdictAllow", v)
		}
	})

	t.Run("budget_timer_fires_fail_closed", func(t *testing.T) {
		h := approvals.NewPermissionHold("h-timer", 1)
		stopTimer := h.StartBudgetTimerAfter(15 * time.Millisecond)
		defer stopTimer()

		got := h.Wait(context.Background())
		if got != approvals.VerdictDeny {
			t.Fatalf("timer Wait = %v, want VerdictDeny", got)
		}
		st := h.State()
		if st.Status.Kind != approvals.HoldTimedOut || st.ElapsedMs != approvals.HoldBudgetMs || st.ReplyCount != 1 {
			t.Fatalf("unexpected timer-settled state: %+v", st)
		}
	})
}

// Guards Lean theorems: exactly_once_reply, second_settlement_rejected, timeout_and_quit_fail_closed under contention.
func TestPermissionHoldConcurrentRaceExactlyOnce(t *testing.T) {
	for round := 0; round < 50; round++ {
		h := approvals.NewPermissionHold("race-hold", 1)
		const racers = 32
		var wins atomic.Int32
		var alreadyReplied atomic.Int32
		start := make(chan struct{})
		var wg sync.WaitGroup

		for i := 0; i < racers; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				var err error
				switch id % 4 {
				case 0:
					err = h.Answer(1, approvals.VerdictAllow)
				case 1:
					err = h.BudgetTimeout(approvals.HoldBudgetMs)
				case 2:
					err = h.HookGone()
				case 3:
					err = h.AppQuit()
				}
				if err == nil {
					wins.Add(1)
				} else if errors.Is(err, approvals.ErrAlreadyReplied) {
					alreadyReplied.Add(1)
				} else {
					t.Errorf("unexpected error from racer %d: %v", id, err)
				}
			}(i)
		}

		// Concurrent waiters must all agree with the winning effective decision.
		waiters := make([]approvals.Verdict, 8)
		var waitWG sync.WaitGroup
		for i := range waiters {
			waitWG.Add(1)
			go func(idx int) {
				defer waitWG.Done()
				<-start
				waiters[idx] = h.Wait(context.Background())
			}(i)
		}

		close(start)
		wg.Wait()
		waitWG.Wait()

		if wins.Load() != 1 {
			t.Fatalf("round %d: wins=%d, want 1", round, wins.Load())
		}
		if alreadyReplied.Load() != racers-1 {
			t.Fatalf("round %d: alreadyReplied=%d, want %d", round, alreadyReplied.Load(), racers-1)
		}
		st := h.State()
		if err := st.CheckInvariant(); err != nil {
			t.Fatalf("round %d: invariant violated: %v", round, err)
		}
		if st.ReplyCount != 1 || !st.Replied {
			t.Fatalf("round %d: unexpected state %+v", round, st)
		}
		want := st.Status.EffectiveDecision()
		for i, got := range waiters {
			if got != want {
				t.Fatalf("round %d: waiter %d got %v, want %v", round, i, got, want)
			}
		}
		// Exactly one verdict delivered on buffered channel C().
		select {
		case got := <-h.C():
			if got != want {
				t.Fatalf("round %d: C() got %v, want %v", round, got, want)
			}
		default:
			t.Fatalf("round %d: expected winning verdict in C()", round)
		}
		select {
		case extra := <-h.C():
			t.Fatalf("round %d: unexpected second verdict in C(): %v", round, extra)
		default:
		}
	}
}

func TestApprovalBookLifecycleAndEvidencePruning(t *testing.T) {
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	book := approvals.NewApprovalBookWithClock(clock)

	// Empty ID rejected.
	if _, err := book.Register("", 1); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty holdID err=%v, want ErrInvalidParams", err)
	}

	h1, err := book.RegisterForWorker("worker-a", "hold-1", 10)
	if err != nil {
		t.Fatalf("RegisterForWorker hold-1: %v", err)
	}
	h2, err := book.RegisterForWorker("worker-b", "hold-2", 20)
	if err != nil {
		t.Fatalf("RegisterForWorker hold-2: %v", err)
	}
	h3, err := book.Register("hold-3", 30)
	if err != nil {
		t.Fatalf("Register hold-3: %v", err)
	}

	// Duplicate rejected.
	if _, err := book.Register("hold-1", 10); !errors.Is(err, contracts.ErrInvalidState) {
		t.Fatalf("duplicate Register err=%v, want ErrInvalidState", err)
	}
	if book.OpenCount() != 3 {
		t.Fatalf("OpenCount=%d, want 3", book.OpenCount())
	}
	if !book.StillBound("hold-1", 10) || book.StillBound("hold-1", 99) || book.StillBound("missing", 1) {
		t.Fatal("StillBound check mismatch")
	}

	// Restarting worker-a fences only hold-1; worker-b's hold-2 stays bound.
	book.MarkRestarted("worker-a")
	if book.StillBound("hold-1", 10) {
		t.Fatal("hold-1 must be stale after MarkRestarted(worker-a)")
	}
	if err := book.Answer("hold-1", 10, approvals.VerdictAllow); !errors.Is(err, approvals.ErrBindingStale) {
		t.Fatalf("stale hold-1 Answer err=%v, want ErrBindingStale", err)
	}
	if !book.StillBound("hold-2", 20) {
		t.Fatal("hold-2 must remain bound after MarkRestarted(worker-a)")
	}
	if err := book.Answer("hold-2", 20, approvals.VerdictAllow); err != nil {
		t.Fatalf("hold-2 Answer err=%v", err)
	}
	// Second answer on settled hold-2 must still return ErrAlreadyReplied before evidence expiry.
	if err := book.Answer("hold-2", 20, approvals.VerdictDeny); !errors.Is(err, approvals.ErrAlreadyReplied) {
		t.Fatalf("second hold-2 Answer err=%v, want ErrAlreadyReplied", err)
	}
	if h2.EffectiveDecision() != approvals.VerdictAllow {
		t.Fatalf("h2 effective=%v, want VerdictAllow", h2.EffectiveDecision())
	}

	// Direct settlement on hold-3 is also tracked by PruneExpiredEvidence.
	if err := h3.HookGone(); err != nil {
		t.Fatalf("h3.HookGone err=%v", err)
	}
	if book.OpenCount() != 1 || book.EvidenceCount() != 2 {
		t.Fatalf("counts=(open:%d, ev:%d), want (1, 2)", book.OpenCount(), book.EvidenceCount())
	}

	// Before CloseEvidenceMs (599,999 ms): nothing pruned.
	book.PruneExpiredEvidence(now.Add(time.Duration(approvals.CloseEvidenceMs-1) * time.Millisecond))
	if book.EvidenceCount() != 2 || book.OpenCount() != 1 {
		t.Fatalf("pruned too early: counts=(open:%d, ev:%d)", book.OpenCount(), book.EvidenceCount())
	}

	// At exact CloseEvidenceMs (600,000 ms): settled holds pruned, pending hold-1 kept.
	book.PruneExpiredEvidence(now.Add(time.Duration(approvals.CloseEvidenceMs) * time.Millisecond))
	if book.EvidenceCount() != 0 || book.OpenCount() != 1 {
		t.Fatalf("expected settled holds pruned at 600s: counts=(open:%d, ev:%d)", book.OpenCount(), book.EvidenceCount())
	}
	if _, ok := book.Get("hold-2"); ok {
		t.Fatal("hold-2 should have been pruned")
	}
	if _, ok := book.Get("hold-3"); ok {
		t.Fatal("hold-3 should have been pruned")
	}
	if _, ok := book.Get("hold-1"); !ok {
		t.Fatal("pending hold-1 must not be pruned")
	}

	// CancelAllOnQuit cancels remaining open holds fail-closed.
	book.CancelAllOnQuit()
	if h1.Status().Kind != approvals.HoldQuitCancelled || h1.EffectiveDecision() != approvals.VerdictDeny {
		t.Fatalf("h1 after CancelAllOnQuit: %+v", h1.State())
	}
	if book.OpenCount() != 0 || book.EvidenceCount() != 1 {
		t.Fatalf("after quit counts=(open:%d, ev:%d), want (0, 1)", book.OpenCount(), book.EvidenceCount())
	}
}

func TestContractBookAdapter(t *testing.T) {
	book := approvals.NewApprovalBook()
	cb := book.AsContract()

	// Invalid budget (including negative) rejected fail-closed.
	if err := cb.Register(contracts.ApprovalHold{ID: "bad-budget", BoundIncarnation: 1, BudgetMs: 5000}); !errors.Is(err, approvals.ErrInvalidBudget) {
		t.Fatalf("bad budget err=%v, want ErrInvalidBudget", err)
	}
	if err := cb.Register(contracts.ApprovalHold{ID: "neg-budget", BoundIncarnation: 1, BudgetMs: -1}); !errors.Is(err, approvals.ErrInvalidBudget) {
		t.Fatalf("neg budget err=%v, want ErrInvalidBudget", err)
	}

	// Register default budget (0 -> HoldBudgetMs) and explicit budget.
	if err := cb.Register(contracts.ApprovalHold{ID: "c1", BoundIncarnation: 2, PersonOnly: true}); err != nil {
		t.Fatalf("Register c1: %v", err)
	}
	if err := cb.Register(contracts.ApprovalHold{ID: "c2", BoundIncarnation: 1, BudgetMs: int(approvals.HoldBudgetMs)}); err != nil {
		t.Fatalf("Register c2: %v", err)
	}
	if err := cb.Register(contracts.ApprovalHold{ID: "c3", BoundIncarnation: 1}); err != nil {
		t.Fatalf("Register c3: %v", err)
	}
	if err := cb.Register(contracts.ApprovalHold{ID: "c4", BoundIncarnation: 1}); err != nil {
		t.Fatalf("Register c4: %v", err)
	}

	// PersonOnly refuses allow unconditionally (matching Lean person_only_cannot_allow).
	dec, err := cb.Answer("c1", 2, contracts.ApprovalAllow, false)
	if !errors.Is(err, contracts.ErrPersonOnly) || dec != contracts.ApprovalDeny {
		t.Fatalf("c1 allow got (%v, %v), want (deny, ErrPersonOnly)", dec, err)
	}
	dec, err = cb.Answer("c1", 2, contracts.ApprovalAllow, true)
	if !errors.Is(err, contracts.ErrPersonOnly) || dec != contracts.ApprovalDeny {
		t.Fatalf("c1 allow (byPerson=true) got (%v, %v), want (deny, ErrPersonOnly)", dec, err)
	}
	// Deny succeeds.
	dec, err = cb.Answer("c1", 2, contracts.ApprovalDeny, true)
	if err != nil || dec != contracts.ApprovalDeny {
		t.Fatalf("c1 deny got (%v, %v), want (deny, nil)", dec, err)
	}

	// Timeout fails closed and locks out late Answer.
	dec, err = cb.Timeout("c2")
	if err != nil || dec != contracts.ApprovalDeny {
		t.Fatalf("c2 timeout got (%v, %v), want (deny, nil)", dec, err)
	}
	if dec, err = cb.Answer("c2", 1, contracts.ApprovalAllow, true); !errors.Is(err, contracts.ErrAlreadyReplied) || dec != contracts.ApprovalDeny {
		t.Fatalf("c2 late answer got (%v, %v), want (deny, ErrAlreadyReplied)", dec, err)
	}

	// HookGone fails closed.
	dec, err = cb.HookGone("c3")
	if err != nil || dec != contracts.ApprovalDeny {
		t.Fatalf("c3 hookGone got (%v, %v), want (deny, nil)", dec, err)
	}

	// AppQuit cancels only remaining pending hold (c4).
	if cancelled := cb.AppQuit(); cancelled != 1 {
		t.Fatalf("AppQuit cancelled=%d, want 1", cancelled)
	}
	if cancelled := cb.AppQuit(); cancelled != 0 {
		t.Fatalf("second AppQuit cancelled=%d, want 0", cancelled)
	}
}

func TestAnswerAsPersonApprovesPersonOnlyHold(t *testing.T) {
	// Guards Lean theorem: person_only_cannot_allow (hook channel remains fail-closed)
	// and verifies the separate authenticated person channel enforces exactly_once_reply
	// and stale_incarnation_cannot_approve.
	book := approvals.NewApprovalBook()
	cb := book.AsContract()

	if err := cb.Register(contracts.ApprovalHold{ID: "po-allow", BoundIncarnation: 4, PersonOnly: true}); err != nil {
		t.Fatalf("Register po-allow: %v", err)
	}
	// Hook channel remains fail-closed even when callers pass byPerson=true.
	if dec, err := cb.Answer("po-allow", 4, contracts.ApprovalAllow, true); !errors.Is(err, contracts.ErrPersonOnly) || dec != contracts.ApprovalDeny {
		t.Fatalf("hook Answer(byPerson=true) got (%v, %v), want (deny, ErrPersonOnly)", dec, err)
	}
	// Person channel also enforces stale incarnation fencing.
	if dec, err := cb.AnswerAsPerson("po-allow", 99, contracts.ApprovalAllow); !errors.Is(err, approvals.ErrBindingStale) || dec != contracts.ApprovalDeny {
		t.Fatalf("stale AnswerAsPerson got (%v, %v), want (deny, ErrBindingStale)", dec, err)
	}
	// Person channel may approve a bound pending personOnly hold.
	dec, err := cb.AnswerAsPerson("po-allow", 4, contracts.ApprovalAllow)
	if err != nil || dec != contracts.ApprovalAllow {
		t.Fatalf("AnswerAsPerson allow got (%v, %v), want (allow, nil)", dec, err)
	}
	h, ok := book.Get("po-allow")
	if !ok {
		t.Fatal("po-allow missing")
	}
	if h.EffectiveDecision() != approvals.VerdictAllow || h.ReplyCount() != 1 || !h.AnsweredByPerson() || !h.WasPersonOnly() {
		t.Fatalf("unexpected hold after AnswerAsPerson: eff=%v count=%d byPerson=%v wasPO=%v",
			h.EffectiveDecision(), h.ReplyCount(), h.AnsweredByPerson(), h.WasPersonOnly())
	}
	if err := h.State().CheckInvariant(); err != nil {
		t.Fatalf("State.CheckInvariant failed after AnswerAsPerson: %v", err)
	}
	// Second settlement via either channel is rejected as ErrAlreadyReplied.
	if dec, err := cb.AnswerAsPerson("po-allow", 4, contracts.ApprovalDeny); !errors.Is(err, approvals.ErrAlreadyReplied) || dec != contracts.ApprovalDeny {
		t.Fatalf("second AnswerAsPerson got (%v, %v), want (deny, ErrAlreadyReplied)", dec, err)
	}
	if dec, err := cb.Answer("po-allow", 4, contracts.ApprovalDeny, false); !errors.Is(err, approvals.ErrAlreadyReplied) || dec != contracts.ApprovalDeny {
		t.Fatalf("post-person hook Answer got (%v, %v), want (deny, ErrAlreadyReplied)", dec, err)
	}

	// Person channel supports deny on personOnly holds and respects MarkRestarted.
	if _, err := book.RegisterForWorker("wk-po", "po-restarted", 1); err != nil {
		t.Fatalf("RegisterForWorker po-restarted: %v", err)
	}
	hR, _ := book.Get("po-restarted")
	if err := hR.MarkPersonOnly(); err != nil {
		t.Fatalf("MarkPersonOnly: %v", err)
	}
	book.MarkRestarted("wk-po")
	if dec, err := cb.AnswerAsPerson("po-restarted", 1, contracts.ApprovalAllow); !errors.Is(err, approvals.ErrBindingStale) || dec != contracts.ApprovalDeny {
		t.Fatalf("restarted AnswerAsPerson got (%v, %v), want (deny, ErrBindingStale)", dec, err)
	}

	// Concurrent race between hook deny, person allow, and timeout settles strictly once.
	if err := cb.Register(contracts.ApprovalHold{ID: "po-race", BoundIncarnation: 1, PersonOnly: true}); err != nil {
		t.Fatalf("Register po-race: %v", err)
	}
	hRace, _ := book.Get("po-race")
	start := make(chan struct{})
	var wg sync.WaitGroup
	var wins sync.Map
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			var err error
			switch idx % 3 {
			case 0:
				_, err = cb.AnswerAsPerson("po-race", 1, contracts.ApprovalAllow)
			case 1:
				_, err = cb.Answer("po-race", 1, contracts.ApprovalAllow, true)
			case 2:
				_, err = cb.Timeout("po-race")
			}
			if err == nil {
				wins.Store(idx, true)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	winCount := 0
	wins.Range(func(_, _ any) bool {
		winCount++
		return true
	})
	if winCount != 1 || hRace.ReplyCount() != 1 {
		t.Fatalf("po-race wins=%d replyCount=%d, want (1, 1)", winCount, hRace.ReplyCount())
	}
	if err := hRace.State().CheckInvariant(); err != nil {
		t.Fatalf("po-race invariant violated: %v", err)
	}
	// Invalid decision fails closed.
	if err := cb.Register(contracts.ApprovalHold{ID: "po-bad", BoundIncarnation: 1, PersonOnly: true}); err != nil {
		t.Fatalf("Register po-bad: %v", err)
	}
	if dec, err := cb.AnswerAsPerson("po-bad", 1, contracts.ApprovalDecision("maybe")); !errors.Is(err, contracts.ErrInvalidParams) || dec != contracts.ApprovalDeny {
		t.Fatalf("invalid decision got (%v, %v), want (deny, ErrInvalidParams)", dec, err)
	}
}

func TestApprovalBookConcurrentStress(t *testing.T) {
	book := approvals.NewApprovalBook()
	const workers = 16
	const holdsPerWorker = 10
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		wKey := "w-" + string(rune('a'+w))
		for h := 0; h < holdsPerWorker; h++ {
			id := wKey + "-" + string(rune('0'+h))
			if _, err := book.RegisterForWorker(wKey, id, 1); err != nil {
				t.Fatalf("RegisterForWorker(%s, %s): %v", wKey, id, err)
			}
			wg.Add(3)
			go func(id string) {
				defer wg.Done()
				_ = book.Answer(id, 1, approvals.VerdictAllow)
			}(id)
			go func(id string) {
				defer wg.Done()
				_ = book.HookGone(id)
			}(id)
			go func(wKey string) {
				defer wg.Done()
				book.MarkRestarted(wKey)
			}(wKey)
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		book.CancelAllOnQuit()
	}()
	wg.Wait()

	for w := 0; w < workers; w++ {
		wKey := "w-" + string(rune('a'+w))
		for h := 0; h < holdsPerWorker; h++ {
			id := wKey + "-" + string(rune('0'+h))
			hold, ok := book.Get(id)
			if !ok {
				t.Fatalf("missing hold %s", id)
			}
			st := hold.State()
			if err := st.CheckInvariant(); err != nil {
				t.Fatalf("hold %s invariant violated: %v", id, err)
			}
			if st.ReplyCount != 1 {
				t.Fatalf("hold %s replyCount=%d, want 1", id, st.ReplyCount)
			}
		}
	}
}
