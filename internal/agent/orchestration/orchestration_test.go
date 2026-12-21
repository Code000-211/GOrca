package orchestration

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func TestInitInvariant(t *testing.T) {
	// Guards Lean theorem: init_invariant
	s := InitState()
	if s.MaxFailures != MaxFailuresDefault {
		t.Fatalf("MaxFailures = %d, want %d", s.MaxFailures, MaxFailuresDefault)
	}
	if s.ConsecutiveFailures != 0 {
		t.Fatalf("ConsecutiveFailures = %d, want 0", s.ConsecutiveFailures)
	}
	if s.CircuitOpen {
		t.Fatalf("CircuitOpen = true, want false")
	}
	if s.MaxTokens != MaxTokensDefault {
		t.Fatalf("MaxTokens = %d, want %d", s.MaxTokens, MaxTokensDefault)
	}
	if len(s.Tokens) != 0 {
		t.Fatalf("len(Tokens) = %d, want 0", len(s.Tokens))
	}
	if s.TaskStatus != TaskPending {
		t.Fatalf("TaskStatus = %v, want %v", s.TaskStatus, TaskPending)
	}
	if s.LastDispatchedEpoch != 0 {
		t.Fatalf("LastDispatchedEpoch = %d, want 0", s.LastDispatchedEpoch)
	}
	if err := s.CheckInvariant(); err != nil {
		t.Fatalf("CheckInvariant() failed: %v", err)
	}

	// NewState clamps non-positive limits to safe defaults preserving init_invariant.
	ns := NewState(0, -5)
	if ns.MaxFailures != MaxFailuresDefault || ns.MaxTokens != MaxTokensDefault {
		t.Fatalf("NewState(0, -5) = (%d, %d), want defaults", ns.MaxFailures, ns.MaxTokens)
	}
	if err := ns.CheckInvariant(); err != nil {
		t.Fatalf("NewState(0, -5).CheckInvariant() failed: %v", err)
	}

	// CheckInvariant fails closed on invalid states.
	bad := []State{
		{MaxFailures: 0, MaxTokens: 1},
		{MaxFailures: 1, MaxTokens: 0},
		{MaxFailures: 1, MaxTokens: 1, ConsecutiveFailures: -1},
		{MaxFailures: 1, MaxTokens: 1, Tokens: []TokenRecord{{ID: 1}, {ID: 2}}},
		{MaxFailures: 3, MaxTokens: 1, ConsecutiveFailures: 3, CircuitOpen: false},
		{MaxFailures: 1, MaxTokens: 1, TaskStatus: TaskStatus(99)},
	}
	for i, bs := range bad {
		if err := bs.CheckInvariant(); err == nil {
			t.Fatalf("bad[%d]: CheckInvariant() = nil, want error", i)
		}
	}
}

func TestUpdateTokenLength(t *testing.T) {
	// Guards Lean theorem: updateToken_length
	tokens := []TokenRecord{
		{ID: 1, ReservationID: 10},
		{ID: 2, ReservationID: 20},
		{ID: 3, ReservationID: 30},
	}
	updated := updateToken(2, tokens, func(tok TokenRecord) TokenRecord {
		tok.Expired = true
		return tok
	})
	if len(updated) != len(tokens) {
		t.Fatalf("len(updated) = %d, want %d", len(updated), len(tokens))
	}
	if tokens[1].Expired {
		t.Fatalf("updateToken mutated input slice")
	}
	if !updated[1].Expired {
		t.Fatalf("updated[1].Expired = false, want true")
	}
	missing := updateToken(999, tokens, func(tok TokenRecord) TokenRecord {
		tok.Used = true
		return tok
	})
	if len(missing) != len(tokens) {
		t.Fatalf("len(missing) = %d, want %d", len(missing), len(tokens))
	}
}

func TestEvictFirstEvictableLengthAndPreservesInFlight(t *testing.T) {
	// Guards Lean theorems: evictFirstEvictable_length, evictFirstEvictable_preserves_inflight
	if _, ok := evictFirstEvictable(nil); ok {
		t.Fatalf("evictFirstEvictable(nil) succeeded, want false")
	}
	allInFlight := []TokenRecord{
		{ID: 1, InFlight: true},
		{ID: 2, InFlight: true},
	}
	if _, ok := evictFirstEvictable(allInFlight); ok {
		t.Fatalf("evictFirstEvictable(allInFlight) succeeded, want false")
	}

	tokens := []TokenRecord{
		{ID: 1, InFlight: true},
		{ID: 2, InFlight: false},
		{ID: 3, InFlight: true},
		{ID: 4, InFlight: false},
	}
	evicted, ok := evictFirstEvictable(tokens)
	if !ok {
		t.Fatalf("evictFirstEvictable failed, want ok")
	}
	if len(evicted)+1 != len(tokens) {
		t.Fatalf("len(evicted)+1 = %d, want %d", len(evicted)+1, len(tokens))
	}
	// Original slice must not be mutated.
	if len(tokens) != 4 || tokens[1].ID != 2 {
		t.Fatalf("input slice mutated: %+v", tokens)
	}
	// Every inFlight token must survive; oldest non-inFlight (ID=2) is evicted.
	for _, wantID := range []uint64{1, 3, 4} {
		if _, _, found := findToken(wantID, evicted); !found {
			t.Fatalf("expected token %d to remain after eviction: %+v", wantID, evicted)
		}
	}
	if _, _, found := findToken(2, evicted); found {
		t.Fatalf("expected oldest idle token 2 to be evicted: %+v", evicted)
	}
}

func TestEvaluateDagConvergence(t *testing.T) {
	cases := []struct {
		name                                              string
		pending, ready, dispatched, completed, failed, bl int
		want                                              DagConvergence
	}{
		{"empty", 0, 0, 0, 0, 0, 0, DagEmpty},
		{"all completed", 0, 0, 0, 3, 0, 0, DagAllDone},
		{"all failed", 0, 0, 0, 0, 2, 0, DagAllDone},
		{"completed and failed", 0, 0, 0, 2, 1, 0, DagAllDone},
		{"pending active", 1, 0, 0, 2, 0, 0, DagActive},
		{"ready active", 0, 1, 0, 2, 0, 0, DagActive},
		{"dispatched active", 0, 0, 1, 2, 0, 0, DagActive},
		{"blocked stuck is active", 0, 0, 0, 2, 0, 1, DagActive},
		{"all zero except blocked", 0, 0, 0, 0, 0, 1, DagActive},
		{"negative fail-closed", -1, 0, 0, 1, 0, 0, DagActive},
		{"overflow safe allDone", 0, 0, 0, math.MaxInt, math.MaxInt, 0, DagAllDone},
		{"overflow safe active", math.MaxInt, 0, 0, 0, 0, math.MaxInt, DagActive},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := EvaluateDagConvergence(tc.pending, tc.ready, tc.dispatched, tc.completed, tc.failed, tc.bl)
			if got != tc.want {
				t.Fatalf("EvaluateDagConvergence = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestWitness1HappyPathReplayAndCatchUpNoDoubleFire(t *testing.T) {
	// Guards Lean theorems: used_token_cannot_replay, restart_catchup_no_double_fire,
	// step_preserves_invariant, and non-vacuity witness 1.
	s := InitState()
	mustStep := func(st State, a Action) State {
		t.Helper()
		next, err := st.Step(a)
		if err != nil {
			t.Fatalf("Step(%v) unexpected error: %v", a.Kind, err)
		}
		if err := next.CheckInvariant(); err != nil {
			t.Fatalf("Step(%v) broke invariant: %v", a.Kind, err)
		}
		return next
	}

	s1 := mustStep(s, Action{Kind: ActionIssueToken, TokenID: 10, ReservationID: 1})
	s2 := mustStep(s1, Action{Kind: ActionMarkTaskReady})
	s3 := mustStep(s2, Action{Kind: ActionDispatchTask, TokenID: 10, ReservationID: 1})
	s4 := mustStep(s3, Action{Kind: ActionCompleteTask})
	if s4.TaskStatus != TaskCompleted {
		t.Fatalf("s4.TaskStatus = %v, want completed", s4.TaskStatus)
	}
	s5 := mustStep(s4, Action{Kind: ActionResetTask})
	s6 := mustStep(s5, Action{Kind: ActionMarkTaskReady})

	if _, err := s6.Step(Action{Kind: ActionDispatchTask, TokenID: 10, ReservationID: 1}); !errors.Is(err, ErrTokenReplay) {
		t.Fatalf("replay err = %v, want ErrTokenReplay", err)
	} else if !errors.Is(err, contracts.ErrTokenInvalid) {
		t.Fatalf("replay err %v does not wrap contracts.ErrTokenInvalid", err)
	} else if got := LeanErrorCode(err); got != "tokenReplay" {
		t.Fatalf("LeanErrorCode = %q, want tokenReplay", got)
	}

	s7 := mustStep(s6, Action{Kind: ActionCatchUpRun, Epoch: 1})
	if s7.LastDispatchedEpoch != 1 {
		t.Fatalf("LastDispatchedEpoch = %d, want 1", s7.LastDispatchedEpoch)
	}
	if _, err := s7.Step(Action{Kind: ActionCatchUpRun, Epoch: 1}); !errors.Is(err, ErrAlreadyDispatchedInEpoch) {
		t.Fatalf("catchUp err = %v, want ErrAlreadyDispatchedInEpoch", err)
	} else if !errors.Is(err, contracts.ErrAlreadyDispatched) {
		t.Fatalf("catchUp err %v does not wrap contracts.ErrAlreadyDispatched", err)
	}
	if _, err := s7.Step(Action{Kind: ActionCatchUpRun, Epoch: 0}); !errors.Is(err, ErrAlreadyDispatchedInEpoch) {
		t.Fatalf("catchUp(0) err = %v, want ErrAlreadyDispatchedInEpoch", err)
	}
	// Verify persistence of original state s2 (no aliasing mutation from s3).
	if s2.TaskStatus != TaskReady || s2.Tokens[0].Used || s2.Tokens[0].InFlight {
		t.Fatalf("s2 was mutated by Step: %+v", s2)
	}
}

func TestWitness2CircuitBreakerTripsAndBlocksUntilReset(t *testing.T) {
	// Guards Lean theorems: circuit_breaker_blocks_dispatch, step_preserves_invariant,
	// and non-vacuity witness 2.
	s, err := InitState().Step(Action{Kind: ActionIssueToken, TokenID: 10, ReservationID: 1})
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.Step(Action{Kind: ActionMarkTaskReady})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		s, err = s.Step(Action{Kind: ActionRecordDispatchFailure})
		if err != nil {
			t.Fatalf("failure %d: %v", i, err)
		}
		if err := s.CheckInvariant(); err != nil {
			t.Fatalf("failure %d invariant: %v", i, err)
		}
		if i < 3 && s.CircuitOpen {
			t.Fatalf("breaker opened early at failure %d", i)
		}
	}
	if !s.CircuitOpen {
		t.Fatalf("CircuitOpen = false after 3 failures, want true")
	}
	if _, err := s.Step(Action{Kind: ActionDispatchTask, TokenID: 10, ReservationID: 1}); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("dispatch err = %v, want ErrCircuitOpen", err)
	} else if !errors.Is(err, contracts.ErrCircuitOpen) {
		t.Fatalf("dispatch err %v does not match contracts.ErrCircuitOpen", err)
	}
	if _, err := s.Step(Action{Kind: ActionCatchUpRun, Epoch: 1}); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("catchUp err = %v, want ErrCircuitOpen", err)
	}

	s, err = s.Step(Action{Kind: ActionResetCircuit})
	if err != nil {
		t.Fatal(err)
	}
	if s.CircuitOpen || s.ConsecutiveFailures != 0 {
		t.Fatalf("after ResetCircuit: open=%v failures=%d", s.CircuitOpen, s.ConsecutiveFailures)
	}
	s, err = s.Step(Action{Kind: ActionDispatchTask, TokenID: 10, ReservationID: 1})
	if err != nil {
		t.Fatalf("dispatch after ResetCircuit failed: %v", err)
	}
	if s.TaskStatus != TaskDispatched {
		t.Fatalf("TaskStatus = %v, want dispatched", s.TaskStatus)
	}
}

func TestWitness3EvictionAtCapacitySkipsInFlight(t *testing.T) {
	// Guards Lean theorems: evict_never_drops_inflight_token,
	// issue_evict_never_drops_inflight_token, and non-vacuity witness 3.
	base := NewState(MaxFailuresDefault, 2)
	s1, err := base.Step(Action{Kind: ActionIssueToken, TokenID: 1, ReservationID: 100})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := s1.Step(Action{Kind: ActionIssueToken, TokenID: 2, ReservationID: 200})
	if err != nil {
		t.Fatal(err)
	}
	s3, err := s2.Step(Action{Kind: ActionMarkTaskReady})
	if err != nil {
		t.Fatal(err)
	}
	s4, err := s3.Step(Action{Kind: ActionDispatchTask, TokenID: 1, ReservationID: 100})
	if err != nil {
		t.Fatal(err)
	}
	s5, err := s4.Step(Action{Kind: ActionIssueToken, TokenID: 3, ReservationID: 300})
	if err != nil {
		t.Fatal(err)
	}
	if err := s5.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
	if len(s5.Tokens) != 2 {
		t.Fatalf("len(s5.Tokens) = %d, want 2", len(s5.Tokens))
	}
	if _, _, ok := findToken(1, s5.Tokens); !ok {
		t.Fatalf("inFlight token 1 was dropped")
	}
	if _, _, ok := findToken(2, s5.Tokens); ok {
		t.Fatalf("idle token 2 should have been evicted")
	}
	if _, _, ok := findToken(3, s5.Tokens); !ok {
		t.Fatalf("new token 3 missing")
	}

	// Evicting via evictOneToken also skips inFlight token 1 and drops idle token 3.
	s6, err := s5.Step(Action{Kind: ActionEvictOneToken})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := findToken(1, s6.Tokens); !ok {
		t.Fatalf("evictOneToken dropped inFlight token 1")
	}
	if _, _, ok := findToken(3, s6.Tokens); ok {
		t.Fatalf("evictOneToken should have dropped idle token 3")
	}
	// Now only inFlight token 1 remains: evictOneToken fails with ErrNoEvictableToken.
	if _, err := s6.Step(Action{Kind: ActionEvictOneToken}); !errors.Is(err, ErrNoEvictableToken) {
		t.Fatalf("evictOneToken err = %v, want ErrNoEvictableToken", err)
	}

	// Fill remaining slot and dispatch a second task so ALL tokens are inFlight:
	// issuing at capacity must fail closed with ErrTokenPoolExhausted.
	s7, err := s6.Step(Action{Kind: ActionIssueToken, TokenID: 4, ReservationID: 400})
	if err != nil {
		t.Fatal(err)
	}
	s7, err = s7.Step(Action{Kind: ActionResetTask})
	if err != nil {
		t.Fatal(err)
	}
	s7, err = s7.Step(Action{Kind: ActionMarkTaskReady})
	if err != nil {
		t.Fatal(err)
	}
	s7, err = s7.Step(Action{Kind: ActionDispatchTask, TokenID: 4, ReservationID: 400})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s7.Step(Action{Kind: ActionIssueToken, TokenID: 5, ReservationID: 500}); !errors.Is(err, ErrTokenPoolExhausted) {
		t.Fatalf("issueToken when all inFlight err = %v, want ErrTokenPoolExhausted", err)
	}
}

func TestStepPreconditionOrderAndEdgeTheorems(t *testing.T) {
	// Guards Lean theorems: circuit_breaker_blocks_dispatch, terminal_task_cannot_dispatch,
	// used_token_cannot_replay, expired_token_rejected, step_preserves_invariant.

	// 1. CircuitOpen beats TaskAlreadyTerminal, TaskNotReady, and token errors.
	s := State{
		MaxFailures: 3, ConsecutiveFailures: 3, CircuitOpen: true,
		MaxTokens: 2, TaskStatus: TaskCompleted,
	}
	if _, err := s.Step(Action{Kind: ActionDispatchTask, TokenID: 99, ReservationID: 1}); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("got %v, want ErrCircuitOpen", err)
	}

	// 2. Terminal task beats missing/expired/used tokens.
	for _, term := range []TaskStatus{TaskCompleted, TaskFailed} {
		st := State{MaxFailures: 3, MaxTokens: 2, TaskStatus: term}
		if _, err := st.Step(Action{Kind: ActionDispatchTask, TokenID: 99, ReservationID: 1}); !errors.Is(err, ErrTaskAlreadyTerminal) {
			t.Fatalf("status=%v: got %v, want ErrTaskAlreadyTerminal", term, err)
		}
		if _, err := st.Step(Action{Kind: ActionMarkTaskReady}); !errors.Is(err, ErrTaskAlreadyTerminal) {
			t.Fatalf("markReady status=%v: got %v, want ErrTaskAlreadyTerminal", term, err)
		}
		if _, err := st.Step(Action{Kind: ActionBlockTask}); !errors.Is(err, ErrTaskAlreadyTerminal) {
			t.Fatalf("block status=%v: got %v, want ErrTaskAlreadyTerminal", term, err)
		}
	}

	// 3. Non-ready non-terminal beats missing token.
	for _, st := range []TaskStatus{TaskPending, TaskBlocked, TaskDispatched} {
		s := State{MaxFailures: 3, MaxTokens: 2, TaskStatus: st}
		if _, err := s.Step(Action{Kind: ActionDispatchTask, TokenID: 99, ReservationID: 1}); !errors.Is(err, ErrTaskNotReady) {
			t.Fatalf("status=%v: got %v, want ErrTaskNotReady", st, err)
		}
	}

	// 4. Token checks order: notFound -> expired -> replay -> inFlight -> reservationMismatch.
	base := State{
		MaxFailures: 3, MaxTokens: 4, TaskStatus: TaskReady,
		Tokens: []TokenRecord{
			{ID: 1, ReservationID: 10, Expired: true, Used: true, InFlight: true},
			{ID: 2, ReservationID: 20, Expired: false, Used: true, InFlight: true},
			{ID: 3, ReservationID: 30, Expired: false, Used: false, InFlight: true},
			{ID: 4, ReservationID: 40, Expired: false, Used: false, InFlight: false},
		},
	}
	if _, err := base.Step(Action{Kind: ActionDispatchTask, TokenID: 99, ReservationID: 1}); !errors.Is(err, ErrTokenNotFound) {
		t.Fatalf("got %v, want ErrTokenNotFound", err)
	}
	if _, err := base.Step(Action{Kind: ActionDispatchTask, TokenID: 1, ReservationID: 999}); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("got %v, want ErrTokenExpired", err)
	}
	if _, err := base.Step(Action{Kind: ActionDispatchTask, TokenID: 2, ReservationID: 999}); !errors.Is(err, ErrTokenReplay) {
		t.Fatalf("got %v, want ErrTokenReplay", err)
	}
	if _, err := base.Step(Action{Kind: ActionDispatchTask, TokenID: 3, ReservationID: 999}); !errors.Is(err, ErrTokenInFlight) {
		t.Fatalf("got %v, want ErrTokenInFlight", err)
	}
	if _, err := base.Step(Action{Kind: ActionDispatchTask, TokenID: 4, ReservationID: 999}); !errors.Is(err, ErrTokenReservationMismatch) {
		t.Fatalf("got %v, want ErrTokenReservationMismatch", err)
	}

	// 5. CompleteTask does NOT clear ConsecutiveFailures if CircuitOpen is already true.
	openDispatched := State{
		MaxFailures: 3, ConsecutiveFailures: 3, CircuitOpen: true,
		MaxTokens: 2, TaskStatus: TaskDispatched,
	}
	done, err := openDispatched.Step(Action{Kind: ActionCompleteTask})
	if err != nil {
		t.Fatal(err)
	}
	if done.ConsecutiveFailures != 3 || !done.CircuitOpen {
		t.Fatalf("CompleteTask cleared open breaker: failures=%d open=%v", done.ConsecutiveFailures, done.CircuitOpen)
	}
	if err := done.CheckInvariant(); err != nil {
		t.Fatal(err)
	}

	// 6. FailTask increments failures and latches breaker at threshold.
	closedDispatched := State{
		MaxFailures: 3, ConsecutiveFailures: 2, CircuitOpen: false,
		MaxTokens: 2, TaskStatus: TaskDispatched,
	}
	failed, err := closedDispatched.Step(Action{Kind: ActionFailTask})
	if err != nil {
		t.Fatal(err)
	}
	if failed.TaskStatus != TaskFailed || failed.ConsecutiveFailures != 3 || !failed.CircuitOpen {
		t.Fatalf("unexpected FailTask state: %+v", failed)
	}

	// 7. CompleteTask / FailTask require dispatched.
	if _, err := (State{MaxFailures: 3, MaxTokens: 2, TaskStatus: TaskReady}).Step(Action{Kind: ActionCompleteTask}); !errors.Is(err, ErrTaskNotDispatched) {
		t.Fatalf("got %v, want ErrTaskNotDispatched", err)
	}
	if _, err := (State{MaxFailures: 3, MaxTokens: 2, TaskStatus: TaskReady}).Step(Action{Kind: ActionFailTask}); !errors.Is(err, ErrTaskNotDispatched) {
		t.Fatalf("got %v, want ErrTaskNotDispatched", err)
	}

	// 8. Block/Ready invalid transitions and duplicate/missing token errors.
	if _, err := (State{MaxFailures: 3, MaxTokens: 2, TaskStatus: TaskReady}).Step(Action{Kind: ActionMarkTaskReady}); !errors.Is(err, ErrInvalidTaskTransition) {
		t.Fatalf("got %v, want ErrInvalidTaskTransition", err)
	}
	if _, err := (State{MaxFailures: 3, MaxTokens: 2, TaskStatus: TaskDispatched}).Step(Action{Kind: ActionBlockTask}); !errors.Is(err, ErrInvalidTaskTransition) {
		t.Fatalf("got %v, want ErrInvalidTaskTransition", err)
	}
	if _, err := (State{MaxFailures: 3, MaxTokens: 2, TaskStatus: TaskBlocked}).Step(Action{Kind: ActionBlockTask}); !errors.Is(err, ErrInvalidTaskTransition) {
		t.Fatalf("got %v, want ErrInvalidTaskTransition", err)
	}
	if _, err := base.Step(Action{Kind: ActionIssueToken, TokenID: 1, ReservationID: 10}); !errors.Is(err, ErrDuplicateTokenID) {
		t.Fatalf("got %v, want ErrDuplicateTokenID", err)
	}
	if _, err := base.Step(Action{Kind: ActionExpireToken, TokenID: 999}); !errors.Is(err, ErrTokenNotFound) {
		t.Fatalf("got %v, want ErrTokenNotFound", err)
	}
	if _, err := base.Step(Action{Kind: ActionFinishToken, TokenID: 999}); !errors.Is(err, ErrTokenNotFound) {
		t.Fatalf("got %v, want ErrTokenNotFound", err)
	}

	// 9. Expire and Finish mutate only target token.
	exp, err := base.Step(Action{Kind: ActionExpireToken, TokenID: 4})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := exp.Step(Action{Kind: ActionDispatchTask, TokenID: 4, ReservationID: 40}); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("got %v, want ErrTokenExpired", err)
	}
	fin, err := base.Step(Action{Kind: ActionFinishToken, TokenID: 3})
	if err != nil {
		t.Fatal(err)
	}
	tok3, _, ok := findToken(3, fin.Tokens)
	if !ok || tok3.InFlight {
		t.Fatalf("FinishToken did not clear InFlight: %+v", tok3)
	}
	// Failure count saturates at math.MaxInt without overflowing negative.
	sat := State{MaxFailures: 3, ConsecutiveFailures: math.MaxInt, CircuitOpen: true, MaxTokens: 2}
	satNext, err := sat.Step(Action{Kind: ActionRecordDispatchFailure})
	if err != nil {
		t.Fatal(err)
	}
	if satNext.ConsecutiveFailures != math.MaxInt || !satNext.CircuitOpen {
		t.Fatalf("saturation failed: %+v", satNext)
	}
	if err := satNext.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

func TestCircuitBreakerLatchAndConcurrency(t *testing.T) {
	// Guards Lean theorems: circuit_breaker_blocks_dispatch, step_preserves_invariant.
	cb := NewCircuitBreaker(0) // defaults to MaxFailuresDefault (3)
	if cb.MaxFailures() != MaxFailuresDefault {
		t.Fatalf("MaxFailures = %d, want %d", cb.MaxFailures(), MaxFailuresDefault)
	}
	if cb.IsOpen() {
		t.Fatalf("new breaker should be closed")
	}
	cb.RecordFailure()
	cb.RecordFailure()
	if cb.IsOpen() || cb.ConsecutiveFailures() != 2 {
		t.Fatalf("after 2 failures: open=%v failures=%d", cb.IsOpen(), cb.ConsecutiveFailures())
	}
	// Success while closed resets consecutive failures.
	cb.RecordSuccess()
	if cb.ConsecutiveFailures() != 0 || cb.IsOpen() {
		t.Fatalf("RecordSuccess while closed failed: open=%v failures=%d", cb.IsOpen(), cb.ConsecutiveFailures())
	}
	cb.RecordFailure()
	cb.RecordFailure()
	cb.RecordFailure()
	if !cb.IsOpen() || cb.ConsecutiveFailures() != 3 {
		t.Fatalf("after 3 failures: open=%v failures=%d", cb.IsOpen(), cb.ConsecutiveFailures())
	}
	// Success while OPEN must NOT clear failures or close breaker.
	cb.RecordSuccess()
	if !cb.IsOpen() || cb.ConsecutiveFailures() != 3 {
		t.Fatalf("RecordSuccess while open cleared latch: open=%v failures=%d", cb.IsOpen(), cb.ConsecutiveFailures())
	}
	// Explicit Reset clears latch.
	cb.Reset()
	if cb.IsOpen() || cb.ConsecutiveFailures() != 0 {
		t.Fatalf("after Reset: open=%v failures=%d", cb.IsOpen(), cb.ConsecutiveFailures())
	}

	// Concurrent stress test under -race.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				cb.RecordFailure()
				_ = cb.IsOpen()
				cb.RecordSuccess()
				if (id+i)%25 == 0 {
					cb.Reset()
				}
			}
		}(g)
	}
	wg.Wait()
	// Snapshot invariant check.
	if f := cb.ConsecutiveFailures(); f >= cb.MaxFailures() && !cb.IsOpen() {
		t.Fatalf("invariant violated: failures=%d >= max=%d while open=false", f, cb.MaxFailures())
	}
}

func TestTokenLedgerLifecycleAndConcurrentEviction(t *testing.T) {
	// Guards Lean theorems: updateToken_length, evictFirstEvictable_length,
	// evictFirstEvictable_preserves_inflight, used_token_cannot_replay,
	// expired_token_rejected, evict_never_drops_inflight_token,
	// issue_evict_never_drops_inflight_token.
	ledger := NewTokenLedger(0) // defaults to MaxTokensDefault (1024)
	if ledger.MaxTokens() != MaxTokensDefault {
		t.Fatalf("MaxTokens = %d, want %d", ledger.MaxTokens(), MaxTokensDefault)
	}

	small := NewTokenLedger(2)
	if err := small.Issue(1, 10); err != nil {
		t.Fatal(err)
	}
	if err := small.Issue(1, 10); !errors.Is(err, ErrDuplicateTokenID) {
		t.Fatalf("duplicate issue err = %v, want ErrDuplicateTokenID", err)
	}
	if err := small.Issue(2, 20); err != nil {
		t.Fatal(err)
	}
	if err := small.ConsumeForDispatch(1, 999); !errors.Is(err, ErrTokenReservationMismatch) {
		t.Fatalf("mismatch err = %v, want ErrTokenReservationMismatch", err)
	}
	if err := small.ConsumeForDispatch(1, 10); err != nil {
		t.Fatal(err)
	}
	if err := small.ConsumeForDispatch(1, 10); !errors.Is(err, ErrTokenReplay) {
		t.Fatalf("replay err = %v, want ErrTokenReplay", err)
	}
	// Issue 3 at capacity: must evict idle token 2 and preserve inFlight token 1.
	if err := small.Issue(3, 30); err != nil {
		t.Fatal(err)
	}
	if small.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", small.Len())
	}
	if _, ok := small.Get(1); !ok {
		t.Fatalf("inFlight token 1 evicted")
	}
	if _, ok := small.Get(2); ok {
		t.Fatalf("idle token 2 should have been evicted")
	}
	if err := small.Expire(3); err != nil {
		t.Fatal(err)
	}
	if err := small.ConsumeForDispatch(3, 30); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("expired err = %v, want ErrTokenExpired", err)
	}
	if err := small.EvictOne(); err != nil {
		t.Fatal(err)
	}
	if err := small.EvictOne(); !errors.Is(err, ErrNoEvictableToken) {
		t.Fatalf("evict when all inFlight err = %v, want ErrNoEvictableToken", err)
	}
	if err := small.Finish(1); err != nil {
		t.Fatal(err)
	}
	// Finished token is still Used, so replay stays rejected, and now eviction succeeds.
	if err := small.ConsumeForDispatch(1, 10); !errors.Is(err, ErrTokenReplay) {
		t.Fatalf("replay after Finish err = %v, want ErrTokenReplay", err)
	}
	if err := small.EvictOne(); err != nil {
		t.Fatalf("evict after Finish failed: %v", err)
	}

	// Concurrent stress test: keep token 999999 inFlight while goroutines issue/evict.
	pool := NewTokenLedger(8)
	if err := pool.Issue(999999, 1); err != nil {
		t.Fatal(err)
	}
	if err := pool.ConsumeForDispatch(999999, 1); err != nil {
		t.Fatal(err)
	}
	var nextID atomic.Uint64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				id := nextID.Add(1)
				_ = pool.Issue(id, id)
				if i%3 == 0 {
					_ = pool.EvictOne()
				}
				if i%5 == 0 {
					_ = pool.ConsumeForDispatch(id, id)
					_ = pool.Finish(id)
				}
			}
		}()
	}
	wg.Wait()
	if pool.Len() > 8 {
		t.Fatalf("pool.Len() = %d > maxTokens 8", pool.Len())
	}
	tok, ok := pool.Get(999999)
	if !ok || !tok.InFlight {
		t.Fatalf("inFlight sentinel token lost under concurrent eviction: ok=%v tok=%+v", ok, tok)
	}

	// Concurrent single-use race: only ONE goroutine may consume token 77.
	racePool := NewTokenLedger(4)
	if err := racePool.Issue(77, 770); err != nil {
		t.Fatal(err)
	}
	var winners atomic.Int64
	var replays atomic.Int64
	start := make(chan struct{})
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := racePool.ConsumeForDispatch(77, 770)
			if err == nil {
				winners.Add(1)
			} else if errors.Is(err, ErrTokenReplay) {
				replays.Add(1)
			} else {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if winners.Load() != 1 || replays.Load() != 31 {
		t.Fatalf("winners=%d replays=%d, want 1 and 31", winners.Load(), replays.Load())
	}
}

type fakeEpochStore struct {
	mu     sync.Mutex
	fail   error
	saved  []uint64
	onSave func(epoch uint64)
}

func (f *fakeEpochStore) SaveLastDispatchedEpoch(_ context.Context, epoch uint64) error {
	if f.onSave != nil {
		f.onSave(epoch)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return f.fail
	}
	f.saved = append(f.saved, epoch)
	return nil
}

func TestRestartCatchUpMonotonicAndRollback(t *testing.T) {
	// Guards Lean theorem: restart_catchup_no_double_fire.
	cu := NewRestartCatchUp(0)
	if cu.LastDispatchedEpoch() != 0 {
		t.Fatalf("initial epoch = %d, want 0", cu.LastDispatchedEpoch())
	}
	if err := cu.CatchUpRun(0, false); !errors.Is(err, ErrAlreadyDispatchedInEpoch) {
		t.Fatalf("epoch 0 err = %v, want ErrAlreadyDispatchedInEpoch", err)
	}
	if err := cu.CatchUpRun(1, true); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("breaker open err = %v, want ErrCircuitOpen", err)
	}
	// Rejected open-breaker catch-up must NOT advance epoch.
	if cu.LastDispatchedEpoch() != 0 {
		t.Fatalf("epoch advanced despite ErrCircuitOpen: %d", cu.LastDispatchedEpoch())
	}
	if err := cu.CatchUpRun(2, false); err != nil {
		t.Fatal(err)
	}
	if err := cu.CatchUpRun(2, false); !errors.Is(err, ErrAlreadyDispatchedInEpoch) {
		t.Fatalf("replay epoch 2 err = %v, want ErrAlreadyDispatchedInEpoch", err)
	}
	if err := cu.CatchUpRun(1, false); !errors.Is(err, ErrAlreadyDispatchedInEpoch) {
		t.Fatalf("older epoch 1 err = %v, want ErrAlreadyDispatchedInEpoch", err)
	}

	// Store failure rolls back (does not advance epoch).
	store := &fakeEpochStore{fail: errors.New("disk full")}
	cuStore := NewRestartCatchUpWithStore(5, store)
	if err := cuStore.CatchUpRun(6, false); err == nil {
		t.Fatalf("expected store error, got nil")
	}
	if cuStore.LastDispatchedEpoch() != 5 {
		t.Fatalf("epoch advanced despite store failure: %d", cuStore.LastDispatchedEpoch())
	}
	store.mu.Lock()
	store.fail = nil
	store.mu.Unlock()
	if err := cuStore.CatchUpRun(6, false); err != nil {
		t.Fatalf("retry epoch 6 failed: %v", err)
	}
	if cuStore.LastDispatchedEpoch() != 6 {
		t.Fatalf("epoch = %d, want 6", cuStore.LastDispatchedEpoch())
	}

	// Concurrent race for same epoch: exactly ONE succeeds.
	raceCU := NewRestartCatchUp(0)
	var wins atomic.Int64
	start := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := raceCU.CatchUpRun(10, false); err == nil {
				wins.Add(1)
			} else if !errors.Is(err, ErrAlreadyDispatchedInEpoch) {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 || raceCU.LastDispatchedEpoch() != 10 {
		t.Fatalf("wins=%d epoch=%d, want 1 and 10", wins.Load(), raceCU.LastDispatchedEpoch())
	}
}

type fakeStateStore struct {
	mu          sync.Mutex
	failTask    error
	failEpoch   error
	taskWrites  int
	epochWrites int
	onTaskSave  func()
	onEpochSave func()
}

func (s *fakeStateStore) SaveTaskStatus(_ context.Context, _ string, _ TaskStatus) error {
	if s.onTaskSave != nil {
		s.onTaskSave()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failTask != nil {
		return s.failTask
	}
	s.taskWrites++
	return nil
}

func (s *fakeStateStore) SaveLastDispatchedEpoch(_ context.Context, _ uint64) error {
	if s.onEpochSave != nil {
		s.onEpochSave()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failEpoch != nil {
		return s.failEpoch
	}
	s.epochWrites++
	return nil
}

func TestCoordinatorImplementsContractAndLockFreePersistence(t *testing.T) {
	// Guards Lean theorems: all 12 theorems via Coordinator & contracts.Orchestrator seam.
	var _ contracts.Orchestrator = (*Coordinator)(nil)

	store := &fakeStateStore{}
	coord := NewCoordinator(WithMaxFailures(3), WithMaxTokens(2), WithStateStore(store))
	// Verify persistence callback does NOT hold Coordinator.mu (calling read-only Convergence inside callback cannot deadlock).
	store.onTaskSave = func() {
		_ = coord.Convergence()
	}
	store.onEpochSave = func() {
		_ = coord.Convergence()
	}

	if got := coord.Convergence(); got != DagEmpty {
		t.Fatalf("initial Convergence = %v, want empty", got)
	}
	if err := coord.MarkTaskStatus("t1", contracts.TaskReady); err != nil {
		t.Fatal(err)
	}
	if got := coord.Convergence(); got != DagActive {
		t.Fatalf("Convergence = %v, want active", got)
	}
	if err := coord.MarkTaskStatus("t2", contracts.TaskBlocked); err != nil {
		t.Fatal(err)
	}
	tok1, err := coord.IssueToken("t1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.ConsumeToken(tok1.Token); err != nil {
		t.Fatal(err)
	}
	// Unknown token fails closed with ErrTokenNotFound.
	if err := coord.ConsumeToken("nonexistent"); !errors.Is(err, ErrTokenNotFound) {
		t.Fatalf("unknown token err = %v, want ErrTokenNotFound", err)
	}
	// While t1 is dispatched, consuming tok1 again fails closed.
	if err := coord.ConsumeToken(tok1.Token); !errors.Is(err, ErrTaskNotReady) {
		t.Fatalf("dispatched consume err = %v, want ErrTaskNotReady", err)
	}
	// Complete t1, reset and re-ready, verify replay fails with ErrTokenReplay.
	if err := coord.MarkTaskStatus("t1", contracts.TaskCompleted); err != nil {
		t.Fatal(err)
	}
	if err := coord.MarkTaskStatus("t1", contracts.TaskReady); !errors.Is(err, ErrTaskAlreadyTerminal) {
		t.Fatalf("re-ready terminal task err = %v, want ErrTaskAlreadyTerminal", err)
	}
	if err := coord.MarkTaskStatus("t1", contracts.TaskPending); err != nil {
		t.Fatal(err)
	}
	if err := coord.MarkTaskStatus("t1", contracts.TaskReady); err != nil {
		t.Fatal(err)
	}
	if err := coord.ConsumeToken(tok1.Token); !errors.Is(err, ErrTokenReplay) {
		t.Fatalf("replay err = %v, want ErrTokenReplay", err)
	}
	// Complete t1 and t2 so DAG converges to allDone.
	if err := coord.MarkTaskStatus("t1", contracts.TaskDispatched); err != nil {
		t.Fatal(err)
	}
	if err := coord.MarkTaskStatus("t1", contracts.TaskCompleted); err != nil {
		t.Fatal(err)
	}
	if err := coord.MarkTaskStatus("t2", contracts.TaskReady); err != nil {
		t.Fatal(err)
	}
	if err := coord.MarkTaskStatus("t2", contracts.TaskDispatched); err != nil {
		t.Fatal(err)
	}
	if err := coord.MarkTaskStatus("t2", contracts.TaskFailed); err != nil {
		t.Fatal(err)
	}
	if got := coord.Convergence(); got != DagAllDone {
		t.Fatalf("Convergence = %v, want allDone", got)
	}

	// Eviction through IssueToken cleans up token metadata maps (evicted token fails with ErrTokenNotFound).
	tokA, err := coord.IssueToken("t3", 2)
	if err != nil {
		t.Fatal(err)
	}
	tokB, err := coord.IssueToken("t3", 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.MarkTaskStatus("t3", contracts.TaskReady); err != nil {
		t.Fatal(err)
	}
	// tok1 is still inFlight, so tokA (oldest idle) must be evicted when tokB is issued!
	if err := coord.ConsumeToken(tokA.Token); !errors.Is(err, ErrTokenNotFound) {
		t.Fatalf("evicted tokA err = %v, want ErrTokenNotFound", err)
	}
	if err := coord.ConsumeToken(tokB.Token); err != nil {
		t.Fatalf("tokB consume failed: %v", err)
	}

	// Store failure on MarkTaskStatus rolls back state.
	store.mu.Lock()
	store.failTask = errors.New("wal write failed")
	store.mu.Unlock()
	if err := coord.MarkTaskStatus("t3", contracts.TaskCompleted); err == nil {
		t.Fatalf("expected WAL failure")
	}
	if st, ok := coord.TaskState("t3"); !ok || st != TaskDispatched {
		t.Fatalf("t3 state mutated on store failure: ok=%v st=%v", ok, st)
	}
	store.mu.Lock()
	store.failTask = nil
	store.mu.Unlock()

	// CatchUpRun with store failure rolls back, then succeeds, then rejects duplicate epoch.
	store.mu.Lock()
	store.failEpoch = errors.New("wal epoch failed")
	store.mu.Unlock()
	if err := coord.CatchUpRun(context.Background(), 5); err == nil {
		t.Fatalf("expected WAL epoch failure")
	}
	if coord.LastDispatchedEpoch() != 0 {
		t.Fatalf("epoch mutated on store failure: %d", coord.LastDispatchedEpoch())
	}
	store.mu.Lock()
	store.failEpoch = nil
	store.mu.Unlock()
	if err := coord.CatchUpRun(context.Background(), 5); err != nil {
		t.Fatal(err)
	}
	if err := coord.CatchUpRun(context.Background(), 5); !errors.Is(err, ErrAlreadyDispatchedInEpoch) {
		t.Fatalf("duplicate epoch err = %v, want ErrAlreadyDispatchedInEpoch", err)
	}
	// Cancelled context fails before committing.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := coord.CatchUpRun(ctx, 6); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
	}
	if coord.LastDispatchedEpoch() != 5 {
		t.Fatalf("epoch changed on canceled ctx: %d", coord.LastDispatchedEpoch())
	}

	// Circuit breaker via RecordFailure (2 more failures after t2 failed = 3 total).
	if err := coord.RecordFailure(fmt.Errorf("transient 1")); err != nil {
		t.Fatalf("failure 2 err = %v, want nil", err)
	}
	if err := coord.RecordFailure(fmt.Errorf("transient 2")); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("failure 3 err = %v, want ErrCircuitOpen", err)
	}
	if err := coord.CatchUpRun(context.Background(), 7); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("catchUp with open breaker err = %v, want ErrCircuitOpen", err)
	}
	coord.ResetCircuit()
	if err := coord.CatchUpRun(context.Background(), 7); err != nil {
		t.Fatalf("catchUp after ResetCircuit failed: %v", err)
	}

	// Single-task Lean mirror methods on Coordinator.
	single := NewCoordinator(WithMaxFailures(3), WithMaxTokens(2))
	if err := single.IssueDispatchToken(10, 1); err != nil {
		t.Fatal(err)
	}
	if err := single.MarkTaskReady(); err != nil {
		t.Fatal(err)
	}
	if err := single.DispatchTask(10, 1); err != nil {
		t.Fatal(err)
	}
	if err := single.CompleteTask(); err != nil {
		t.Fatal(err)
	}
	if err := single.FinishToken(10); err != nil {
		t.Fatal(err)
	}
	single.ResetTask()
	if err := single.BlockTask(); err != nil {
		t.Fatal(err)
	}
	if err := single.ExpireToken(10); err != nil {
		t.Fatal(err)
	}
	if err := single.EvictOneToken(); err != nil {
		t.Fatal(err)
	}
	if err := single.State().CheckInvariant(); err != nil {
		t.Fatal(err)
	}
	if err := single.MarkTaskStatus("bad", contracts.TaskStatus("bogus")); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("bogus status err = %v, want ErrInvalidParams", err)
	}
}

func TestCoordinatorConcurrentRace(t *testing.T) {
	coord := NewCoordinator(WithMaxFailures(3), WithMaxTokens(16), WithInitialEpoch(0))
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			taskID := fmt.Sprintf("task-%d", id%4)
			for i := 0; i < 40; i++ {
				epoch := uint64(id*40 + i + 1)
				_ = coord.MarkTaskStatus(taskID, contracts.TaskReady)
				if tok, err := coord.IssueToken(taskID, epoch); err == nil {
					_ = coord.ConsumeToken(tok.Token)
				}
				if i%3 == 0 {
					_ = coord.MarkTaskStatus(taskID, contracts.TaskCompleted)
				} else {
					_ = coord.MarkTaskStatus(taskID, contracts.TaskFailed)
				}
				_ = coord.MarkTaskStatus(taskID, contracts.TaskPending)
				_ = coord.CatchUpRun(context.Background(), epoch)
				_ = coord.Convergence()
				if i%10 == 0 {
					_ = coord.RecordFailure(errors.New("boom"))
				}
				if i%15 == 0 {
					coord.ResetCircuit()
				}
				_ = coord.State().CheckInvariant()
			}
		}(g)
	}
	wg.Wait()
	if err := coord.State().CheckInvariant(); err != nil {
		t.Fatalf("final invariant violated: %v", err)
	}
}
