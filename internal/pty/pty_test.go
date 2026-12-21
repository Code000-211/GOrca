package pty

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Guards Lean theorem: init_invariant
func TestInitInvariant(t *testing.T) {
	s := DefaultState()
	if err := s.CheckInvariant(); err != nil {
		t.Fatalf("DefaultState violates invariant: %v", err)
	}
	if s.IncarnationID != 1 || s.Capacity != 64 || s.HeadSeq != 0 ||
		s.TermState != TermAlive || s.Cols != 80 || s.Rows != 24 ||
		s.HasSizeOwner || s.ClientCursor != 0 || s.ExitDelivered ||
		s.StreamOpened || s.StreamPaused || s.HandoverPaused {
		t.Fatalf("DefaultState mismatch: %+v", s)
	}
	if got := s.OldestSeq(); got != 0 {
		t.Fatalf("OldestSeq(init) = %d, want 0", got)
	}
	bad := NewState(0, -1, 0)
	if err := bad.CheckInvariant(); err == nil {
		t.Fatalf("expected invalid state invariant error for %+v", bad)
	}
}

// Guards Lean theorem: step_preserves_invariant
func TestStepPreservesInvariantExhaustiveSlice(t *testing.T) {
	actions := []Action{
		{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 32},
		{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 64},
		{Kind: ActionAttachStream, ExpectedIncarnation: 1},
		{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1},
		{Kind: ActionResumeStream, ExpectedIncarnation: 1},
		{Kind: ActionBeginHandover, ExpectedIncarnation: 1},
		{Kind: ActionResumeHandover, ExpectedIncarnation: 1},
		{Kind: ActionBeginTermination, ExpectedIncarnation: 1},
		{Kind: ActionCancelTermination, ExpectedIncarnation: 1, Reason: RefusalRunningWork},
		{Kind: ActionBeginTermination, ExpectedIncarnation: 1},
		{Kind: ActionGiveUpTermination, ExpectedIncarnation: 1},
		{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1},
		{Kind: ActionClaimFocus, ExpectedIncarnation: 1, ClientID: 7, Role: RoleInteractive},
		{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 7, Role: RoleInteractive, NewCols: 120, NewRows: 40},
		{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16},
		{Kind: ActionPhysicalExit, ExpectedIncarnation: 1, ExitCode: 42},
		{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16},
		{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16},
		{Kind: ActionRespawn},
	}

	s := DefaultState()
	for i, a := range actions {
		next, _, err := s.Step(a)
		if err != nil {
			t.Fatalf("step %d (%+v) unexpected error: %v", i, a, err)
		}
		if err := next.CheckInvariant(); err != nil {
			t.Fatalf("step %d (%+v) broke invariant: %v (state=%+v)", i, a, err, next)
		}
		s = next
	}
	if s.IncarnationID != 2 || s.TermState != TermAlive || s.HeadSeq != 0 || s.Cols != 120 || s.Rows != 40 {
		t.Fatalf("unexpected post-respawn state: %+v", s)
	}
	if s.HasSizeOwner || s.StreamOpened || s.StreamPaused || s.HandoverPaused || s.ExitDelivered {
		t.Fatalf("expected respawn to reset ownership/stream/pause/exit flags: %+v", s)
	}
}

// Guards Lean theorem: stale_incarnation_rejected
func TestStaleIncarnationRejectedAllFencedActions(t *testing.T) {
	s := DefaultState()
	fenced := []Action{
		{Kind: ActionPtyOutput, ExpectedIncarnation: 99, Bytes: 4},
		{Kind: ActionBeginTermination, ExpectedIncarnation: 99},
		{Kind: ActionCancelTermination, ExpectedIncarnation: 99, Reason: RefusalRunningWork},
		{Kind: ActionGiveUpTermination, ExpectedIncarnation: 99},
		{Kind: ActionPhysicalExit, ExpectedIncarnation: 99, ExitCode: 0},
		{Kind: ActionRequestStreamPause, ExpectedIncarnation: 99},
		{Kind: ActionResumeStream, ExpectedIncarnation: 99},
		{Kind: ActionBeginHandover, ExpectedIncarnation: 99},
		{Kind: ActionResumeHandover, ExpectedIncarnation: 99},
		{Kind: ActionAttachStream, ExpectedIncarnation: 99},
		{Kind: ActionClientPull, ExpectedIncarnation: 99, Batch: 16},
		{Kind: ActionClaimFocus, ExpectedIncarnation: 99, ClientID: 1, Role: RoleInteractive},
		{Kind: ActionClientResize, ExpectedIncarnation: 99, ClientID: 1, Role: RoleInteractive, NewCols: 100, NewRows: 30},
	}
	for _, a := range fenced {
		if _, ok := a.GetExpectedIncarnation(); !ok {
			t.Fatalf("expected action %+v to carry incarnation fence", a)
		}
		next, ev, err := s.Step(a)
		if !errors.Is(err, ErrStaleIncarnation) || !errors.Is(err, contracts.ErrStaleIncarnation) {
			t.Fatalf("action %+v: err = %v, want ErrStaleIncarnation", a, err)
		}
		if next != s || ev.Kind != EventNone {
			t.Fatalf("action %+v mutated state or emitted event on error: next=%+v ev=%+v", a, next, ev)
		}
	}
	if _, ok := (Action{Kind: ActionRespawn}).GetExpectedIncarnation(); ok {
		t.Fatalf("respawn must not carry an expected incarnation fence")
	}
}

// Guards Lean theorem: terminating_refuses_new_stream_pause
func TestTerminatingRefusesNewStreamPause(t *testing.T) {
	for _, opened := range []bool{false, true} {
		s := DefaultState()
		s.StreamOpened = opened
		s, _, err := s.Step(Action{Kind: ActionBeginTermination, ExpectedIncarnation: 1})
		if err != nil {
			t.Fatalf("opened=%v beginTermination failed: %v", opened, err)
		}
		_, _, err = s.Step(Action{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1})
		if !errors.Is(err, ErrTerminatingBlocksPause) {
			t.Fatalf("opened=%v requestStreamPause err = %v, want ErrTerminatingBlocksPause", opened, err)
		}
	}
}

// Guards Lean theorem: pty_output_never_blocked_by_slow_client
func TestPtyOutputNeverBlockedBySlowClient(t *testing.T) {
	s := DefaultState()
	next, ev, err := s.Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 500})
	if err != nil {
		t.Fatalf("ptyOutput failed: %v", err)
	}
	if next.HeadSeq != 500 || next.ClientCursor != 0 || ev.Kind != EventNone {
		t.Fatalf("unexpected result: next=%+v ev=%+v", next, ev)
	}
	// Overflow safety: refuse wraparound past math.MaxUint64.
	nearMax := DefaultState()
	nearMax.HeadSeq = math.MaxUint64 - 3
	if _, _, err := nearMax.Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 10}); err == nil {
		t.Fatalf("expected error on headSeq uint64 overflow")
	}
}

// Guards Lean theorem: pre_attach_suppresses_delivery
func TestPreAttachSuppressesDelivery(t *testing.T) {
	s, _, err := DefaultState().Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 10})
	if err != nil {
		t.Fatalf("ptyOutput: %v", err)
	}
	next, ev, err := s.Step(Action{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16})
	if err != nil {
		t.Fatalf("clientPull before attach failed: %v", err)
	}
	if next != s || ev.Kind != EventNone {
		t.Fatalf("pre-attach pull must suppress delivery: next=%+v ev=%+v", next, ev)
	}
}

// Guards Lean theorem: exit_never_dropped_after_resync
func TestExitNeverDroppedAfterResync(t *testing.T) {
	s := DefaultState()
	var err error
	s, _, err = s.Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 120})
	if err != nil {
		t.Fatal(err)
	}
	s, _, err = s.Step(Action{Kind: ActionPhysicalExit, ExpectedIncarnation: 1, ExitCode: 7})
	if err != nil {
		t.Fatal(err)
	}
	s, _, err = s.Step(Action{Kind: ActionAttachStream, ExpectedIncarnation: 1})
	if err != nil {
		t.Fatal(err)
	}
	s1, ev1, err := s.Step(Action{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: math.MaxUint64})
	if err != nil {
		t.Fatal(err)
	}
	want1 := ClientEvent{Kind: EventResync, FromSeq: 56, ToSeq: 120}
	if ev1 != want1 || s1.ClientCursor != 120 {
		t.Fatalf("first pull got (%+v, cursor=%d), want (%+v, cursor=120)", ev1, s1.ClientCursor, want1)
	}
	s2, ev2, err := s1.Step(Action{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16})
	if err != nil {
		t.Fatal(err)
	}
	want2 := ClientEvent{Kind: EventExited, ExitCode: 7}
	if ev2 != want2 || !s2.ExitDelivered {
		t.Fatalf("second pull got (%+v, delivered=%v), want (%+v, delivered=true)", ev2, s2.ExitDelivered, want2)
	}
	// Exit delivered exactly once.
	s3, ev3, err := s2.Step(Action{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16})
	if err != nil || ev3.Kind != EventNone || s3 != s2 {
		t.Fatalf("third pull must emit none: (%+v, %+v, %v)", s3, ev3, err)
	}
}

// Guards Lean theorem: observer_cannot_resize
func TestObserverCannotResize(t *testing.T) {
	s := DefaultState()
	if _, _, err := s.Step(Action{Kind: ActionClaimFocus, ExpectedIncarnation: 1, ClientID: 1, Role: RoleObserver}); !errors.Is(err, ErrObserverCannotResize) || !errors.Is(err, contracts.ErrObserverCannotResize) {
		t.Fatalf("observer claimFocus err = %v, want ErrObserverCannotResize", err)
	}
	if _, _, err := s.Step(Action{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 1, Role: RoleObserver, NewCols: 100, NewRows: 30}); !errors.Is(err, ErrObserverCannotResize) {
		t.Fatalf("observer resize err = %v, want ErrObserverCannotResize", err)
	}
}

// Guards Lean theorem: non_owner_cannot_resize
func TestNonOwnerCannotResize(t *testing.T) {
	s, _, err := DefaultState().Step(Action{Kind: ActionClaimFocus, ExpectedIncarnation: 1, ClientID: 10, Role: RoleInteractive})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Step(Action{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 11, Role: RoleInteractive, NewCols: 100, NewRows: 30}); !errors.Is(err, ErrNotSizeOwner) {
		t.Fatalf("non-owner resize err = %v, want ErrNotSizeOwner", err)
	}
	if _, _, err := s.Step(Action{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 10, Role: RoleInteractive, NewCols: 0, NewRows: 30}); !errors.Is(err, ErrInvalidDimensions) {
		t.Fatalf("zero cols resize err = %v, want ErrInvalidDimensions", err)
	}
	if _, _, err := s.Step(Action{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 10, Role: RoleInteractive, NewCols: 80, NewRows: 0}); !errors.Is(err, ErrInvalidDimensions) {
		t.Fatalf("zero rows resize err = %v, want ErrInvalidDimensions", err)
	}
}

// Guards Lean theorem: gave_up_keeps_id_reserved
func TestGaveUpKeepsIDReserved(t *testing.T) {
	s := DefaultState()
	var err error
	s, _, err = s.Step(Action{Kind: ActionAttachStream, ExpectedIncarnation: 1})
	if err != nil {
		t.Fatal(err)
	}
	s, _, err = s.Step(Action{Kind: ActionBeginTermination, ExpectedIncarnation: 1})
	if err != nil {
		t.Fatal(err)
	}
	s, _, err = s.Step(Action{Kind: ActionGiveUpTermination, ExpectedIncarnation: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Step(Action{Kind: ActionRespawn}); !errors.Is(err, ErrStillAlive) {
		t.Fatalf("respawn during gaveUp err = %v, want ErrStillAlive", err)
	}
	if _, _, err := s.Step(Action{Kind: ActionBeginHandover, ExpectedIncarnation: 1}); !errors.Is(err, ErrStillAlive) {
		t.Fatalf("beginHandover during gaveUp err = %v, want ErrStillAlive", err)
	}
	paused, _, err := s.Step(Action{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1})
	if err != nil || !paused.StreamPaused {
		t.Fatalf("expected stream pause to be allowed during gaveUp: (%+v, %v)", paused, err)
	}
}

// Guards Lean non-vacuity witnesses 1-4 from formal/PtyMultiplexer.lean.
func TestLeanNonVacuityWitnesses(t *testing.T) {
	t.Run("witness1_overflow_preattach_resync_exit", func(t *testing.T) {
		s1, _, err := DefaultState().Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 100})
		if err != nil {
			t.Fatal(err)
		}
		s2, preEv, err := s1.Step(Action{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16})
		if err != nil || preEv.Kind != EventNone {
			t.Fatalf("preEv=(%+v, %v)", preEv, err)
		}
		s3, _, err := s2.Step(Action{Kind: ActionPhysicalExit, ExpectedIncarnation: 1, ExitCode: 0})
		if err != nil {
			t.Fatal(err)
		}
		s4, _, err := s3.Step(Action{Kind: ActionAttachStream, ExpectedIncarnation: 1})
		if err != nil {
			t.Fatal(err)
		}
		s5, ev1, err := s4.Step(Action{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16})
		if err != nil || ev1 != (ClientEvent{Kind: EventResync, FromSeq: 36, ToSeq: 100}) {
			t.Fatalf("ev1=(%+v, %v)", ev1, err)
		}
		s6, ev2, err := s5.Step(Action{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16})
		if err != nil || ev2 != (ClientEvent{Kind: EventExited, ExitCode: 0}) || !s6.ExitDelivered {
			t.Fatalf("ev2=(%+v, %v, delivered=%v)", ev2, err, s6.ExitDelivered)
		}
	})

	t.Run("witness2_handover_pause_resume", func(t *testing.T) {
		s1, _, err := DefaultState().Step(Action{Kind: ActionBeginHandover, ExpectedIncarnation: 1})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := s1.Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 10}); !errors.Is(err, ErrHandoverPaused) {
			t.Fatalf("got %v, want ErrHandoverPaused", err)
		}
		s2, _, err := s1.Step(Action{Kind: ActionResumeHandover, ExpectedIncarnation: 1})
		if err != nil {
			t.Fatal(err)
		}
		s3, _, err := s2.Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 10})
		if err != nil || s3.HeadSeq != 10 {
			t.Fatalf("got (%+v, %v), want headSeq=10", s3, err)
		}
	})

	t.Run("witness3_respawn_incarnation_fence", func(t *testing.T) {
		s1, _, err := DefaultState().Step(Action{Kind: ActionPhysicalExit, ExpectedIncarnation: 1, ExitCode: 0})
		if err != nil {
			t.Fatal(err)
		}
		s2, _, err := s1.Step(Action{Kind: ActionRespawn})
		if err != nil || s2.IncarnationID != 2 {
			t.Fatalf("got (%+v, %v)", s2, err)
		}
		if _, _, err := s2.Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 8}); !errors.Is(err, ErrStaleIncarnation) {
			t.Fatalf("stale inc 1 got %v, want ErrStaleIncarnation", err)
		}
		s3, _, err := s2.Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 2, Bytes: 8})
		if err != nil || s3.HeadSeq != 8 {
			t.Fatalf("inc 2 got (%+v, %v), want headSeq=8", s3, err)
		}
	})

	t.Run("witness4_termination_blocks_pause_cancel_restores", func(t *testing.T) {
		s1, _, err := DefaultState().Step(Action{Kind: ActionAttachStream, ExpectedIncarnation: 1})
		if err != nil {
			t.Fatal(err)
		}
		s2, _, err := s1.Step(Action{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1})
		if err != nil {
			t.Fatal(err)
		}
		s3, _, err := s2.Step(Action{Kind: ActionBeginTermination, ExpectedIncarnation: 1})
		if err != nil || s3.StreamPaused {
			t.Fatalf("beginTermination got (%+v, %v), want streamPaused=false", s3, err)
		}
		if _, _, err := s3.Step(Action{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1}); !errors.Is(err, ErrTerminatingBlocksPause) {
			t.Fatalf("got %v, want ErrTerminatingBlocksPause", err)
		}
		s4, _, err := s3.Step(Action{Kind: ActionCancelTermination, ExpectedIncarnation: 1, Reason: RefusalRunningWork})
		if err != nil {
			t.Fatal(err)
		}
		s5, _, err := s4.Step(Action{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1})
		if err != nil || s5.TermState != TermAlive || !s5.StreamPaused {
			t.Fatalf("got (%+v, %v), want alive & streamPaused=true", s5, err)
		}
	})
}

func TestModelBatchOverflowAndUnknownEnumFailClosed(t *testing.T) {
	s := DefaultState()
	s.StreamOpened = true
	s, _, err := s.Step(Action{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 10})
	if err != nil {
		t.Fatal(err)
	}
	s.ClientCursor = 5
	// Huge batch must not overflow uint64 addition.
	next, ev, err := s.Step(Action{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: math.MaxUint64})
	if err != nil {
		t.Fatal(err)
	}
	if next.ClientCursor != 10 || ev != (ClientEvent{Kind: EventData, FromSeq: 5, ToSeq: 10}) {
		t.Fatalf("got next=%+v ev=%+v", next, ev)
	}
	if _, _, err := s.Step(Action{Kind: ActionKind(255)}); err == nil {
		t.Fatalf("expected error on unknown action kind")
	}
	if _, _, err := s.Step(Action{Kind: ActionClaimFocus, ExpectedIncarnation: 1, ClientID: 1, Role: ClientRole(99)}); err == nil {
		t.Fatalf("expected error on unknown client role")
	}
	if _, _, err := s.Step(Action{Kind: ActionCancelTermination, ExpectedIncarnation: 1, Reason: IdlePtyTeardownRefusal(99)}); err == nil {
		t.Fatalf("expected error on unknown teardown refusal")
	}
}

func TestRingBufferNonBlockingWrapAndResync(t *testing.T) {
	rb := NewRingBuffer(8)
	if rb.Capacity() != 8 || rb.HeadSeq() != 0 || rb.OldestSeq() != 0 {
		t.Fatalf("unexpected initial ring buffer: cap=%d head=%d oldest=%d", rb.Capacity(), rb.HeadSeq(), rb.OldestSeq())
	}

	from, to, err := rb.Write([]byte("abcd"))
	if err != nil || from != 0 || to != 4 {
		t.Fatalf("write1 got (%d,%d,%v)", from, to, err)
	}
	from, to, err = rb.Write([]byte("efghij"))
	if err != nil || from != 4 || to != 10 || rb.OldestSeq() != 2 {
		t.Fatalf("write2 got (%d,%d,%v) oldest=%d", from, to, err, rb.OldestSeq())
	}

	// Cursor behind oldestSeq triggers resync and returns headSeq.
	ev, data, next := rb.Pull(1, 4)
	if ev != (ClientEvent{Kind: EventResync, FromSeq: 2, ToSeq: 10}) || data != nil || next != 10 {
		t.Fatalf("resync pull got (%+v, %q, %d)", ev, data, next)
	}
	// Slice behind oldestSeq fails closed with contracts.ErrResyncRequired.
	if _, err := rb.Slice(1, 5); !errors.Is(err, contracts.ErrResyncRequired) {
		t.Fatalf("slice behind oldest err = %v, want ErrResyncRequired", err)
	}
	// Exact oldestSeq reads cleanly across ring wrap.
	got, err := rb.Slice(2, 10)
	if err != nil || string(got) != "cdefghij" {
		t.Fatalf("slice(2,10) = (%q, %v), want cdefghij", got, err)
	}
	// Mutating returned slice must not corrupt ring storage.
	got[0] = 'X'
	got2, err := rb.Slice(2, 4)
	if err != nil || string(got2) != "cd" {
		t.Fatalf("ring buffer backing array leaked: %q (%v)", got2, err)
	}
	// Write larger than capacity keeps exact tail and advances headSeq cleanly.
	from, to, err = rb.Write([]byte("0123456789ABCDEF"))
	if err != nil || from != 10 || to != 26 || rb.OldestSeq() != 18 {
		t.Fatalf("large write got (%d,%d,%v) oldest=%d", from, to, err, rb.OldestSeq())
	}
	ev, data, next = rb.Pull(18, 4)
	if ev != (ClientEvent{Kind: EventData, FromSeq: 18, ToSeq: 22}) || string(data) != "89AB" || next != 22 {
		t.Fatalf("pull after large write got (%+v, %q, %d)", ev, data, next)
	}
	ev, data, next = rb.Pull(22, math.MaxUint64)
	if ev != (ClientEvent{Kind: EventData, FromSeq: 22, ToSeq: 26}) || string(data) != "CDEF" || next != 26 {
		t.Fatalf("pull tail got (%+v, %q, %d)", ev, data, next)
	}
	rb.Reset()
	if rb.HeadSeq() != 0 || rb.OldestSeq() != 0 {
		t.Fatalf("reset failed: head=%d oldest=%d", rb.HeadSeq(), rb.OldestSeq())
	}
}

func TestTerminationControllerTransitions(t *testing.T) {
	tc := NewTerminationController(1)
	if tc.TermState() != TermAlive || tc.IsTerminating() {
		t.Fatalf("unexpected initial term state: %v", tc.TermState())
	}
	if err := tc.BeginTermination(2); !errors.Is(err, ErrStaleIncarnation) {
		t.Fatalf("stale begin err = %v", err)
	}
	if err := tc.CancelTermination(1, RefusalRunningWork); !errors.Is(err, ErrNotTerminating) {
		t.Fatalf("cancel when alive err = %v", err)
	}
	if err := tc.BeginTermination(1); err != nil {
		t.Fatalf("beginTermination: %v", err)
	}
	if !tc.IsTerminating() || tc.CanPauseStream() {
		t.Fatalf("terminating must block stream pause")
	}
	if err := tc.BeginTermination(1); !errors.Is(err, ErrAlreadyTerminating) {
		t.Fatalf("double begin err = %v", err)
	}
	if err := tc.CancelTermination(1, RefusalUnverifiable); err != nil {
		t.Fatalf("cancelTermination: %v", err)
	}
	if tc.TermState() != TermAlive {
		t.Fatalf("expected alive after cancel, got %v", tc.TermState())
	}
	if err := tc.BeginTermination(1); err != nil {
		t.Fatal(err)
	}
	if err := tc.GiveUpTermination(1); err != nil {
		t.Fatalf("giveUpTermination: %v", err)
	}
	if tc.TermState() != TermGaveUp || !tc.CanPauseStream() {
		t.Fatalf("gaveUp state must allow pause: state=%v canPause=%v", tc.TermState(), tc.CanPauseStream())
	}
	if err := tc.MarkExited(1, 137); err != nil {
		t.Fatalf("markExited: %v", err)
	}
	if tc.TermState() != TermExited || tc.ExitCode() != 137 {
		t.Fatalf("expected exited(137), got %v(%d)", tc.TermState(), tc.ExitCode())
	}
	if err := tc.MarkExited(1, 0); !errors.Is(err, ErrAlreadyExited) {
		t.Fatalf("double exit err = %v", err)
	}
}

func TestHandoverGateTransitions(t *testing.T) {
	hg := NewHandoverGate(1)
	if err := hg.RequestStreamPause(1); !errors.Is(err, ErrStreamDetached) {
		t.Fatalf("pause before attach err = %v, want ErrStreamDetached", err)
	}
	if err := hg.AttachStream(2); !errors.Is(err, ErrStaleIncarnation) {
		t.Fatalf("stale attach err = %v", err)
	}
	if err := hg.AttachStream(1); err != nil || !hg.StreamOpened() {
		t.Fatalf("attachStream failed: %v opened=%v", err, hg.StreamOpened())
	}
	if err := hg.RequestStreamPause(1); err != nil || !hg.StreamPaused() {
		t.Fatalf("requestStreamPause failed: %v paused=%v", err, hg.StreamPaused())
	}
	if err := hg.ResumeStream(1); err != nil || hg.StreamPaused() {
		t.Fatalf("resumeStream failed: %v paused=%v", err, hg.StreamPaused())
	}
	if err := hg.BeginHandover(1); err != nil || !hg.HandoverPaused() {
		t.Fatalf("beginHandover failed: %v handover=%v", err, hg.HandoverPaused())
	}
	if err := hg.ResumeHandover(1); err != nil || hg.HandoverPaused() {
		t.Fatalf("resumeHandover failed: %v handover=%v", err, hg.HandoverPaused())
	}
}

type fakePTYHandle struct {
	mu       sync.Mutex
	chunks   chan []byte
	closed   bool
	setSizes [][2]uint16
	sizeErr  error
	signals  []os.Signal
	onResize func()
}

func newFakePTYHandle() *fakePTYHandle {
	return &fakePTYHandle{chunks: make(chan []byte, 16)}
}

func (f *fakePTYHandle) Read(p []byte) (int, error) {
	chunk, ok := <-f.chunks
	if !ok {
		return 0, io.EOF
	}
	return copy(p, chunk), nil
}

func (f *fakePTYHandle) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, io.ErrClosedPipe
	}
	return len(p), nil
}

func (f *fakePTYHandle) Setsize(cols, rows uint16) error {
	f.mu.Lock()
	if f.sizeErr != nil {
		err := f.sizeErr
		f.mu.Unlock()
		return err
	}
	f.setSizes = append(f.setSizes, [2]uint16{cols, rows})
	cb := f.onResize
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
	return nil
}

func (f *fakePTYHandle) Signal(sig os.Signal) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.signals = append(f.signals, sig)
	return nil
}

func (f *fakePTYHandle) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.closed {
		f.closed = true
		close(f.chunks)
	}
	return nil
}

func TestSessionFocusResizeFailClosedAndNonBlockingSink(t *testing.T) {
	fh := newFakePTYHandle()
	var eventsMu sync.Mutex
	var events []SessionEvent
	var sess *Session
	// Verify EventSink is never invoked while sess.mu is held (calling Snapshot would deadlock if it were).
	sink := contracts.EventSinkFunc[SessionEvent](func(ev SessionEvent) bool {
		_ = sess.Snapshot()
		eventsMu.Lock()
		events = append(events, ev)
		eventsMu.Unlock()
		return true
	})

	sess = NewSession("sess-1",
		WithCapacity(16),
		WithEventSink(sink),
		WithSpawner(func(ctx context.Context, cols, rows uint16) (PTYHandle, error) {
			return fh, nil
		}),
	)
	defer func() { _ = sess.Close() }()

	inc, err := sess.Spawn(context.Background(), 80, 24)
	if err != nil || inc != 1 {
		t.Fatalf("Spawn got (%d, %v), want (1, nil)", inc, err)
	}
	if err := sess.Resize(inc, 1, RoleObserver, 120, 40); !errors.Is(err, ErrObserverCannotResize) {
		t.Fatalf("observer resize err = %v", err)
	}
	if err := sess.Resize(inc, 1, RoleInteractive, 120, 40); !errors.Is(err, ErrNotSizeOwner) {
		t.Fatalf("non-owner resize err = %v", err)
	}
	if err := sess.ClaimFocus(inc, 1, RoleInteractive); err != nil {
		t.Fatal(err)
	}
	fh.sizeErr = errors.New("ioctl failed")
	if err := sess.Resize(inc, 1, RoleInteractive, 120, 40); err == nil {
		t.Fatalf("expected Setsize failure")
	}
	if snap := sess.Snapshot(); snap.Cols != 80 || snap.Rows != 24 {
		t.Fatalf("failed Setsize must not mutate dimensions: %dx%d", snap.Cols, snap.Rows)
	}
	fh.sizeErr = nil
	if err := sess.Resize(inc, 1, RoleInteractive, 120, 40); err != nil {
		t.Fatalf("owner resize failed: %v", err)
	}
	if snap := sess.Snapshot(); snap.Cols != 120 || snap.Rows != 40 {
		t.Fatalf("expected 120x40, got %dx%d", snap.Cols, snap.Rows)
	}
	fh.mu.Lock()
	sizes := append([][2]uint16(nil), fh.setSizes...)
	fh.mu.Unlock()
	if len(sizes) != 1 || sizes[0] != [2]uint16{120, 40} {
		t.Fatalf("unexpected Setsize calls: %+v", sizes)
	}

	// Emit output & verify sink fired without deadlocking.
	if err := sess.WriteOutput(inc, []byte("ping")); err != nil {
		t.Fatal(err)
	}
	eventsMu.Lock()
	gotEvents := len(events)
	eventsMu.Unlock()
	if gotEvents == 0 {
		t.Fatalf("expected non-blocking EventSink notifications")
	}
}

func TestSessionHandoverLosslessReaderPump(t *testing.T) {
	fh := newFakePTYHandle()
	sess := NewSession("handover-1",
		WithCapacity(64),
		WithSpawner(func(ctx context.Context, cols, rows uint16) (PTYHandle, error) {
			return fh, nil
		}),
	)
	defer func() { _ = sess.Close() }()

	inc, err := sess.Spawn(context.Background(), 80, 24)
	if err != nil {
		t.Fatal(err)
	}
	if err := sess.AttachStream(inc); err != nil {
		t.Fatal(err)
	}
	if err := sess.BeginHandover(inc); err != nil {
		t.Fatal(err)
	}
	// Explicit WriteOutput must fail closed while handoverPaused.
	if err := sess.WriteOutput(inc, []byte("nope")); !errors.Is(err, ErrHandoverPaused) {
		t.Fatalf("WriteOutput while handoverPaused err = %v, want ErrHandoverPaused", err)
	}
	// Push data into the OS PTY mock while paused; pump must retain it until ResumeHandover.
	fh.chunks <- []byte("chunk-1|")
	fh.chunks <- []byte("chunk-2")
	time.Sleep(30 * time.Millisecond)
	if sess.HeadSeq() != 0 {
		t.Fatalf("expected reader pump to hold bytes during handover, headSeq=%d", sess.HeadSeq())
	}
	if err := sess.ResumeHandover(inc); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for sess.HeadSeq() < uint64(len("chunk-1|chunk-2")) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	ev, data, err := sess.NextFrame(inc, 64)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Kind != EventData || string(data) != "chunk-1|chunk-2" {
		t.Fatalf("got (%+v, %q), want full lossless handover payload", ev, data)
	}
}

func TestSessionRealPosixPTYIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess := NewSession("posix-1",
		WithCapacity(4096),
		WithSpawner(NewExecSpawner("/bin/sh", "-c", "stty size; printf 'orca-ok'; exit 3")),
	)
	defer func() { _ = sess.Close() }()

	inc, err := sess.Spawn(ctx, 100, 33)
	if err != nil {
		t.Fatalf("real POSIX Spawn failed: %v", err)
	}
	if err := sess.AttachStream(inc); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	gotExit := false
	exitCode := -999
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) && !gotExit {
		ev, data, err := sess.NextFrame(inc, 512)
		if err != nil {
			t.Fatalf("NextFrame: %v", err)
		}
		switch ev.Kind {
		case EventData:
			out.Write(data)
		case EventExited:
			gotExit = true
			exitCode = ev.ExitCode
		case EventResync:
			t.Fatalf("unexpected resync on 4096-byte ring: %+v", ev)
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !gotExit {
		t.Fatalf("timed out waiting for POSIX PTY exit; output=%q snap=%+v", out.String(), sess.Snapshot())
	}
	if exitCode != 3 {
		t.Fatalf("exitCode = %d, want 3 (output=%q)", exitCode, out.String())
	}
	got := out.String()
	if !strings.Contains(got, "33 100") || !strings.Contains(got, "orca-ok") {
		t.Fatalf("unexpected POSIX PTY output: %q", got)
	}
}

func TestSessionRealPosixPTYResizeWriteAndSignal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Wait for one line on stdin, echo it with current terminal size, then wait for SIGTERM.
	sess := NewSession("posix-sig-1",
		WithCapacity(4096),
		WithSpawner(NewExecSpawner("/bin/sh", "-c", "IFS= read -r line; printf 'ECHO:%s|' \"$line\"; stty size; sleep 30")),
	)
	defer func() { _ = sess.Close() }()

	inc, err := sess.Spawn(ctx, 80, 24)
	if err != nil {
		t.Fatalf("Spawn failed: %v", err)
	}
	if err := sess.AttachStream(inc); err != nil {
		t.Fatal(err)
	}
	if err := sess.ClaimFocus(inc, 1, RoleInteractive); err != nil {
		t.Fatal(err)
	}
	if err := sess.Resize(inc, 1, RoleInteractive, 132, 45); err != nil {
		t.Fatalf("Resize failed: %v", err)
	}
	if _, err := sess.WriteInput(inc, []byte("hello-stdin\n")); err != nil {
		t.Fatalf("WriteInput failed: %v", err)
	}

	var out bytes.Buffer
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(out.String(), "45 132") {
		ev, data, err := sess.NextFrame(inc, 512)
		if err != nil {
			t.Fatalf("NextFrame: %v", err)
		}
		if ev.Kind == EventData {
			out.Write(data)
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !strings.Contains(out.String(), "ECHO:hello-stdin|") || !strings.Contains(out.String(), "45 132") {
		t.Fatalf("expected echoed line and resized dimensions 45 132, got %q", out.String())
	}

	if err := sess.BeginTermination(inc); err != nil {
		t.Fatal(err)
	}
	if err := sess.Signal(inc, syscall.SIGTERM); err != nil {
		t.Fatalf("Signal(SIGTERM) failed: %v", err)
	}

	gotExit := false
	exitCode := -999
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !gotExit {
		ev, _, err := sess.NextFrame(inc, 512)
		if err != nil {
			t.Fatalf("NextFrame: %v", err)
		}
		if ev.Kind == EventExited {
			gotExit = true
			exitCode = ev.ExitCode
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !gotExit || exitCode != 128+int(syscall.SIGTERM) {
		t.Fatalf("expected exit 143 after SIGTERM, got (exited=%v, code=%d)", gotExit, exitCode)
	}
}

func TestMultiplexerExplicitAttachAndStaleRoleFence(t *testing.T) {
	mux := NewMultiplexer(WithExplicitAttach(), WithDefaultCapacity(32))
	defer func() { _ = mux.Close() }()
	ctx := context.Background()

	inc, err := mux.Spawn(ctx, "s-exp", 80, 24)
	if err != nil {
		t.Fatal(err)
	}
	if err := mux.ClaimFocus("s-exp", inc, "obs", contracts.PtyRoleObserver); !errors.Is(err, contracts.ErrObserverCannotResize) {
		t.Fatalf("expected observer rejection, got %v", err)
	}
	// Stale incarnation ClaimFocus must not overwrite observer role.
	if err := mux.ClaimFocus("s-exp", inc+99, "obs", contracts.PtyRoleInteractive); !errors.Is(err, ErrStaleIncarnation) {
		t.Fatalf("expected stale incarnation, got %v", err)
	}
	if err := mux.Resize("s-exp", inc, "obs", 100, 30); !errors.Is(err, contracts.ErrObserverCannotResize) {
		t.Fatalf("stale ClaimFocus overwrote observer role; got %v", err)
	}
	// Explicit attach suppresses NextFrame until AttachStream runs.
	if err := mux.WriteOutput("s-exp", inc, []byte("queued")); err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	_, err = mux.NextFrame(waitCtx, "s-exp", inc, 0)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected pre-attach NextFrame to block until attach, got %v", err)
	}
	if err := mux.AttachStream("s-exp", inc); err != nil {
		t.Fatal(err)
	}
	f, err := mux.NextFrame(ctx, "s-exp", inc, 0)
	if err != nil || string(f.Data) != "queued" || f.Seq != 6 {
		t.Fatalf("expected queued data after attach, got (%+v, %v)", f, err)
	}
	// Respawn should also reset clientRoles? Actually check a fresh session "s-other" allows same clientID as interactive.
	incOther, err := mux.Spawn(ctx, "s-other", 80, 24)
	if err != nil {
		t.Fatal(err)
	}
	if err := mux.ClaimFocus("s-other", incOther, "obs", contracts.PtyRoleInteractive); err != nil {
		t.Fatalf("expected same clientID to be interactive on separate session: %v", err)
	}
	if err := mux.Resize("s-other", incOther, "obs", 90, 25); err != nil {
		t.Fatalf("expected resize to succeed on s-other: %v", err)
	}
	if err := mux.Resize("s-exp", inc, "obs", 90, 25); !errors.Is(err, contracts.ErrObserverCannotResize) {
		t.Fatalf("expected obs to remain observer on s-exp, got %v", err)
	}
}

func TestMultiplexerContractsInterfaceAndConcurrency(t *testing.T) {
	mux := NewMultiplexer(WithDefaultCapacity(16))
	var iface contracts.PtyMultiplexer = mux
	ctx := context.Background()

	inc1, err := iface.Spawn(ctx, "pty-1", 80, 24)
	if err != nil || inc1 != 1 {
		t.Fatalf("Spawn got (%d, %v), want (1, nil)", inc1, err)
	}
	if _, err := iface.Spawn(ctx, "pty-1", 80, 24); !errors.Is(err, ErrStillAlive) {
		t.Fatalf("Spawn on live session err = %v, want ErrStillAlive", err)
	}
	// Focus-Ownership via contracts.PtyMultiplexer.
	if err := iface.ClaimFocus("pty-1", inc1, "obs", contracts.PtyRoleObserver); !errors.Is(err, contracts.ErrObserverCannotResize) {
		t.Fatalf("observer claim err = %v", err)
	}
	if err := iface.Resize("pty-1", inc1, "obs", 100, 30); !errors.Is(err, contracts.ErrObserverCannotResize) {
		t.Fatalf("observer resize err = %v", err)
	}
	if err := iface.ClaimFocus("pty-1", inc1, "desk", contracts.PtyRoleInteractive); err != nil {
		t.Fatal(err)
	}
	if err := iface.Resize("pty-1", inc1, "other", 100, 30); !errors.Is(err, ErrNotSizeOwner) {
		t.Fatalf("non-owner resize err = %v", err)
	}
	if err := iface.Resize("pty-1", inc1, "desk", 120, 40); err != nil {
		t.Fatalf("owner resize err = %v", err)
	}
	// Termination & cancel via contracts.PtyMultiplexer.
	if err := iface.BeginTermination("pty-1", inc1); err != nil {
		t.Fatal(err)
	}
	if err := mux.RequestStreamPause("pty-1", inc1); !errors.Is(err, ErrTerminatingBlocksPause) {
		t.Fatalf("pause during terminating err = %v", err)
	}
	if err := iface.CancelTermination("pty-1", inc1, "runningWork"); err != nil {
		t.Fatal(err)
	}
	// Handover pause/resume via contracts.PtyMultiplexer.
	if err := iface.PrepareHandover("pty-1", inc1); err != nil {
		t.Fatal(err)
	}
	if err := iface.Write("pty-1", inc1, []byte("blocked")); !errors.Is(err, ErrHandoverPaused) {
		t.Fatalf("write during handover err = %v", err)
	}
	if err := iface.ResumeHandover("pty-1", inc1); err != nil {
		t.Fatal(err)
	}
	// Overflow 16-byte ring -> resync -> exit delivered once -> respawn fences inc1.
	if err := iface.Write("pty-1", inc1, []byte("0123456789abcdefghij")); err != nil {
		t.Fatal(err)
	}
	if err := mux.PhysicalExit("pty-1", inc1, 9); err != nil {
		t.Fatal(err)
	}
	f1, err := iface.NextFrame(ctx, "pty-1", inc1, 0)
	if err != nil || !f1.Resync || f1.Seq != 20 {
		t.Fatalf("expected resync(20), got (%+v, %v)", f1, err)
	}
	f2, err := iface.NextFrame(ctx, "pty-1", inc1, f1.Seq)
	if err != nil || !f2.Exited || f2.ExitCode != 9 {
		t.Fatalf("expected exited(9), got (%+v, %v)", f2, err)
	}
	inc2, err := iface.Spawn(ctx, "pty-1", 80, 24)
	if err != nil || inc2 != 2 {
		t.Fatalf("respawn got (%d, %v), want (2, nil)", inc2, err)
	}
	if err := iface.Write("pty-1", inc1, []byte("stale")); !errors.Is(err, contracts.ErrStaleIncarnation) {
		t.Fatalf("stale write err = %v", err)
	}

	// Concurrent -race stress test ensuring invariant always holds.
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = mux.WriteOutput("pty-1", inc2, []byte("abcdef"))
		}
		stop.Store(true)
	}()
	go func() {
		defer wg.Done()
		var after uint64
		for !stop.Load() {
			pctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
			f, err := iface.NextFrame(pctx, "pty-1", inc2, after)
			cancel()
			if err == nil && f.Seq > after {
				after = f.Seq
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_ = iface.ClaimFocus("pty-1", inc2, "c1", contracts.PtyRoleInteractive)
			_ = iface.Resize("pty-1", inc2, "c1", uint16(80+(i%20)), uint16(24+(i%10)))
			_ = iface.Resize("pty-1", inc2, "obs", 10, 10)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_ = iface.BeginTermination("pty-1", inc2)
			_ = mux.RequestStreamPause("pty-1", inc2)
			_ = iface.CancelTermination("pty-1", inc2, "unverifiable")
			if s, ok := mux.Session("pty-1"); ok {
				if err := s.Snapshot().CheckInvariant(); err != nil {
					t.Errorf("invariant violated concurrently: %v", err)
				}
			}
		}
	}()
	wg.Wait()
}

func TestDynamicExecSpawnerRealPTYLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tmpDir := t.TempDir()
	resolvedDir, err := filepath.EvalSymlinks(tmpDir)
	if err != nil {
		resolvedDir = tmpDir
	}
	t.Setenv("ORCA_DROP_ME", "should-be-deleted")

	var cbMu sync.Mutex
	var cbOut bytes.Buffer
	var lastCBSeq uint64
	var mux *Multiplexer

	mux = NewMultiplexer(
		WithDefaultCapacity(8192),
		WithOptionsSpawnerFactory(func(string) OptionsPTYSpawner {
			return NewDynamicExecSpawner()
		}),
		WithOutputCallback(func(sessionID string, incarnationID uint64, seq uint64, data []byte) {
			// Must not hold mux.mu or session.mu when invoked.
			if s, ok := mux.Session(sessionID); ok {
				_ = s.Snapshot()
			}
			cbMu.Lock()
			if seq <= lastCBSeq {
				t.Errorf("non-monotonic output callback seq: got %d <= %d", seq, lastCBSeq)
			}
			lastCBSeq = seq
			cbOut.Write(data)
			cbMu.Unlock()
		}),
	)
	defer func() { _ = mux.Close() }()

	script := `printf 'PID=%s\n' "$$"; pwd; echo PTY_REAL_OK; printf 'DROP=[%s] ENV=[%s] EXTRA=[%s] OVR=[%s] TERM=[%s] COLORTERM=[%s]\n' "$ORCA_DROP_ME" "$ORCA_FROM_ENV" "$ORCA_FROM_EXTRA" "$ORCA_OVERRIDE" "$TERM" "$COLORTERM"; sleep 30`
	inc, err := mux.SpawnWithOptions(ctx, "real-dyn", SpawnOptions{
		Cwd:       tmpDir,
		Command:   "/bin/sh",
		Args:      []string{"-c", script},
		EnvDelete: []string{"ORCA_DROP_ME"},
		Env:       []string{"ORCA_FROM_ENV=hello_env", "ORCA_OVERRIDE=from_env"},
		ExtraEnv:  map[string]string{"ORCA_FROM_EXTRA": "hello_extra", "ORCA_OVERRIDE": "from_extra"},
		Cols:      100,
		Rows:      32,
	})
	if err != nil {
		t.Fatalf("SpawnWithOptions failed: %v", err)
	}
	sess, ok := mux.Session("real-dyn")
	if !ok {
		t.Fatal("expected session real-dyn to exist")
	}
	if err := mux.AttachStream("real-dyn", inc); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(out.String(), "COLORTERM=[truecolor]") {
		ev, data, err := sess.NextFrame(inc, 1024)
		if err != nil {
			t.Fatalf("NextFrame: %v", err)
		}
		if ev.Kind == EventData {
			out.Write(data)
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}

	got := out.String()
	wantParts := []string{
		resolvedDir,
		"PTY_REAL_OK",
		"DROP=[]",
		"ENV=[hello_env]",
		"EXTRA=[hello_extra]",
		"OVR=[from_extra]",
		"TERM=[xterm-256color]",
		"COLORTERM=[truecolor]",
	}
	for _, want := range wantParts {
		if !strings.Contains(got, want) {
			t.Fatalf("NextFrame output missing %q; got:\n%s", want, got)
		}
	}

	// Wait briefly for asynchronous OutputCallback to deliver the same markers.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cbMu.Lock()
		cbStr := cbOut.String()
		cbMu.Unlock()
		if strings.Contains(cbStr, "COLORTERM=[truecolor]") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cbMu.Lock()
	cbStr := cbOut.String()
	cbMu.Unlock()
	for _, want := range wantParts {
		if !strings.Contains(cbStr, want) {
			t.Fatalf("OutputCallback missing %q; got:\n%s", want, cbStr)
		}
	}

	// Extract child PID so we can confirm zero orphan process after BeginTermination.
	pid := 0
	for _, line := range strings.Split(strings.ReplaceAll(got, "\r\n", "\n"), "\n") {
		if strings.HasPrefix(line, "PID=") {
			parsed, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "PID=")))
			if err != nil {
				t.Fatalf("parse child PID from %q: %v", line, err)
			}
			pid = parsed
			break
		}
	}
	if pid <= 0 {
		t.Fatalf("failed to capture child PID from output:\n%s", got)
	}

	// Verify ClearBuffer resets unread buffer while keeping monotonic seq and invariant.
	if err := mux.WriteOutput("real-dyn", inc, []byte("UNREAD-BEFORE-CLEAR")); err != nil {
		t.Fatal(err)
	}
	headBeforeClear := sess.HeadSeq()
	if err := mux.ClearBuffer("real-dyn", inc); err != nil {
		t.Fatalf("ClearBuffer failed: %v", err)
	}
	if err := sess.Snapshot().CheckInvariant(); err != nil {
		t.Fatalf("invariant violated after ClearBuffer: %v", err)
	}
	if sess.HeadSeq() != headBeforeClear {
		t.Fatalf("ClearBuffer must keep HeadSeq monotonic: got %d, want %d", sess.HeadSeq(), headBeforeClear)
	}
	if sess.OldestSeq() != headBeforeClear {
		t.Fatalf("ClearBuffer must advance OldestSeq to HeadSeq: got %d, want %d", sess.OldestSeq(), headBeforeClear)
	}
	ev, data, err := sess.NextFrame(inc, 1024)
	if err != nil || ev.Kind != EventNone || len(data) != 0 {
		t.Fatalf("expected empty unread buffer after ClearBuffer, got (%+v, %q, %v)", ev, data, err)
	}
	resyncFrame, err := mux.NextFrame(ctx, "real-dyn", inc, 0)
	if err != nil || !resyncFrame.Resync || resyncFrame.Seq != headBeforeClear || len(resyncFrame.Data) != 0 {
		t.Fatalf("expected resync after ClearBuffer for stale cursor, got (%+v, %v)", resyncFrame, err)
	}
	if err := mux.WriteOutput("real-dyn", inc, []byte("AFTER-CLEAR")); err != nil {
		t.Fatal(err)
	}
	ev, data, err = sess.NextFrame(inc, 1024)
	if err != nil || ev.Kind != EventData || string(data) != "AFTER-CLEAR" {
		t.Fatalf("expected fresh output after ClearBuffer, got (%+v, %q, %v)", ev, data, err)
	}

	// Verify BeginTermination sends SIGTERM and kills the sleeping sh process cleanly within 3s.
	termStart := time.Now()
	if err := mux.BeginTermination("real-dyn", inc); err != nil {
		t.Fatalf("BeginTermination failed: %v", err)
	}
	gotExit := false
	exitCode := -999
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !gotExit {
		ev, _, err := sess.NextFrame(inc, 512)
		if err != nil {
			t.Fatalf("NextFrame while waiting exit: %v", err)
		}
		if ev.Kind == EventExited {
			gotExit = true
			exitCode = ev.ExitCode
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !gotExit {
		t.Fatalf("BeginTermination did not kill sleeping sh within 3s (snap=%+v)", sess.Snapshot())
	}
	if elapsed := time.Since(termStart); elapsed > 3*time.Second {
		t.Fatalf("BeginTermination took too long: %v", elapsed)
	}
	if exitCode != 128+int(syscall.SIGTERM) {
		t.Fatalf("exitCode = %d, want %d (SIGTERM)", exitCode, 128+int(syscall.SIGTERM))
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected child pid %d to be fully reaped (ESRCH), got %v", pid, err)
	}
}

func TestBeginTerminationEscalatesToSIGKILL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	mux := NewMultiplexer(
		WithDefaultCapacity(4096),
		WithMultiplexerTerminationGrace(200*time.Millisecond),
	)
	defer func() { _ = mux.Close() }()

	// No explicit factory configured: SpawnWithOptions defaults to NewDynamicExecSpawner().
	inc, err := mux.SpawnWithOptions(ctx, "sigkill-1", SpawnOptions{
		Command: "/bin/sh",
		Args:    []string{"-c", `trap '' TERM; printf 'READY:%s\n' "$$"; sleep 30`},
		Cols:    80,
		Rows:    24,
	})
	if err != nil {
		t.Fatalf("SpawnWithOptions failed: %v", err)
	}
	sess, _ := mux.Session("sigkill-1")
	if err := sess.AttachStream(inc); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(out.String(), "\n") {
		ev, data, err := sess.NextFrame(inc, 512)
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == EventData {
			out.Write(data)
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}
	line := strings.TrimSpace(strings.ReplaceAll(out.String(), "\r", ""))
	if !strings.HasPrefix(line, "READY:") {
		t.Fatalf("expected READY:<pid>, got %q", out.String())
	}
	pid, err := strconv.Atoi(strings.TrimPrefix(line, "READY:"))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid READY pid %q: %v", line, err)
	}

	if err := sess.BeginTermination(inc); err != nil {
		t.Fatalf("BeginTermination: %v", err)
	}
	gotExit := false
	exitCode := -999
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !gotExit {
		ev, _, err := sess.NextFrame(inc, 512)
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == EventExited {
			gotExit = true
			exitCode = ev.ExitCode
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !gotExit || exitCode != 128+int(syscall.SIGKILL) {
		t.Fatalf("expected SIGKILL escalation exit 137, got (exited=%v, code=%d)", gotExit, exitCode)
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected child pid %d to be reaped (ESRCH), got %v", pid, err)
	}
}

func TestCancelTerminationStopsSIGKILLEscalation(t *testing.T) {
	fh := newFakePTYHandle()
	sess := NewSession("cancel-term",
		WithCapacity(64),
		WithTerminationGrace(80*time.Millisecond),
		WithSpawner(func(ctx context.Context, cols, rows uint16) (PTYHandle, error) {
			return fh, nil
		}),
	)
	defer func() { _ = sess.Close() }()

	inc, err := sess.Spawn(context.Background(), 80, 24)
	if err != nil {
		t.Fatal(err)
	}
	if err := sess.BeginTermination(inc); err != nil {
		t.Fatal(err)
	}
	fh.mu.Lock()
	gotFirst := len(fh.signals) == 1 && fh.signals[0] == syscall.SIGTERM
	fh.mu.Unlock()
	if !gotFirst {
		t.Fatalf("expected immediate SIGTERM on BeginTermination")
	}
	if err := sess.CancelTermination(inc, RefusalRunningWork); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)

	fh.mu.Lock()
	sigs := append([]os.Signal(nil), fh.signals...)
	closed := fh.closed
	fh.mu.Unlock()
	if len(sigs) != 1 || sigs[0] != syscall.SIGTERM || closed {
		t.Fatalf("CancelTermination failed to stop escalation: sigs=%v closed=%v", sigs, closed)
	}
	if sess.Snapshot().TermState != TermAlive {
		t.Fatalf("expected TermAlive after CancelTermination, got %v", sess.Snapshot().TermState)
	}
}

func TestSpawnWithOptionsDefaultsCallbackAsyncAndClearErrors(t *testing.T) {
	// Invalid dimensions fail closed.
	muxErr := NewMultiplexer()
	defer func() { _ = muxErr.Close() }()
	if _, err := muxErr.SpawnWithOptions(context.Background(), "bad", SpawnOptions{Cols: 0, Rows: 24}); !errors.Is(err, ErrInvalidDimensions) {
		t.Fatalf("expected ErrInvalidDimensions for cols=0, got %v", err)
	}
	if _, err := muxErr.SpawnWithOptions(context.Background(), "bad", SpawnOptions{Cols: 80, Rows: 0}); !errors.Is(err, ErrInvalidDimensions) {
		t.Fatalf("expected ErrInvalidDimensions for rows=0, got %v", err)
	}
	if err := muxErr.ClearBuffer("missing", 1); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound, got %v", err)
	}

	// Default shell resolution falls back cleanly when $SHELL is invalid.
	t.Setenv("SHELL", "/nonexistent/orca-shell")
	resolved := resolveDefaultShell()
	if resolved != "/bin/bash" && resolved != "/bin/sh" {
		t.Fatalf("unexpected fallback shell: %q", resolved)
	}

	// Async FIFO OutputCallback must not block WriteOutput even while blocked on gate.
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	var mu sync.Mutex
	var chunks []string
	var seqs []uint64
	mux := NewMultiplexer(
		WithDefaultCapacity(64),
		WithOutputCallback(func(sessionID string, inc uint64, seq uint64, data []byte) {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-gate
			mu.Lock()
			chunks = append(chunks, string(data))
			seqs = append(seqs, seq)
			mu.Unlock()
		}),
	)
	inc, err := mux.Spawn(context.Background(), "cb-async", 80, 24)
	if err != nil {
		t.Fatal(err)
	}
	if err := mux.ClearBuffer("cb-async", inc+1); !errors.Is(err, ErrStaleIncarnation) {
		t.Fatalf("expected ErrStaleIncarnation on stale ClearBuffer, got %v", err)
	}
	// WriteOutput must return immediately without waiting for gate.
	if err := mux.WriteOutput("cb-async", inc, []byte("one|")); err != nil {
		t.Fatal(err)
	}
	<-entered
	if err := mux.WriteOutput("cb-async", inc, []byte("two|")); err != nil {
		t.Fatal(err)
	}
	if err := mux.WriteOutput("cb-async", inc, []byte("three")); err != nil {
		t.Fatal(err)
	}
	close(gate)
	// Close drains queued callback items and joins the worker goroutine cleanly.
	if err := mux.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(chunks, "") != "one|two|three" {
		t.Fatalf("unexpected FIFO callback chunks: %q", chunks)
	}
	if len(seqs) != 3 || seqs[0] != 4 || seqs[1] != 8 || seqs[2] != 13 {
		t.Fatalf("unexpected callback seqs: %v", seqs)
	}
}

func TestBuildSpawnEnvEnrichesNonEmptyPATH(t *testing.T) {
	home := t.TempDir()
	localBin := filepath.Join(home, ".local", "bin")
	micropiBin := filepath.Join(home, ".micropi", "bin")
	cargoBin := filepath.Join(home, ".cargo", "bin")
	for _, d := range []string{localBin, micropiBin, cargoBin} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	t.Setenv("HOME", home)
	t.Setenv("PATH", "/usr/bin")

	env := buildSpawnEnv(SpawnOptions{})
	var gotPath string
	for _, kv := range env {
		if strings.HasPrefix(kv, "PATH=") {
			gotPath = strings.TrimPrefix(kv, "PATH=")
			break
		}
	}
	parts := filepath.SplitList(gotPath)
	if len(parts) == 0 || parts[0] != "/usr/bin" {
		t.Fatalf("expected existing PATH first, got %q", gotPath)
	}
	for _, want := range []string{localBin, micropiBin, cargoBin} {
		found := false
		for _, p := range parts {
			if p == filepath.Clean(want) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected %q in enriched PTY PATH %v", want, parts)
		}
	}

	// Explicit empty PATH is preserved without probing HOME.
	envEmpty := buildSpawnEnv(SpawnOptions{ExtraEnv: map[string]string{"PATH": ""}})
	for _, kv := range envEmpty {
		if strings.HasPrefix(kv, "PATH=") && kv != "PATH=" {
			t.Fatalf("expected empty PATH preserved, got %q", kv)
		}
	}
}
