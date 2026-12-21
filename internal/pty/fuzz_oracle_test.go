//go:build leanoracle

package pty

import (
	"math"
	"reflect"
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toLeanState(s State) leanoracle.PtyState {
	var ts leanoracle.TermState
	switch s.TermState {
	case TermAlive:
		ts = leanoracle.TermState{Kind: leanoracle.TermAlive}
	case TermTerminating:
		ts = leanoracle.TermState{Kind: leanoracle.TermTerminating}
	case TermGaveUp:
		ts = leanoracle.TermState{Kind: leanoracle.TermGaveUp}
	case TermExited:
		ts = leanoracle.TermState{Kind: leanoracle.TermExited, ExitCode: int64(s.ExitCode)}
	}
	var owner *uint64
	if s.HasSizeOwner {
		owner = leanoracle.Uint64Ptr(s.SizeOwner)
	}
	return leanoracle.PtyState{
		IncarnationID:  s.IncarnationID,
		Capacity:       s.Capacity,
		HeadSeq:        s.HeadSeq,
		TermState:      ts,
		Cols:           s.Cols,
		Rows:           s.Rows,
		SizeOwner:      owner,
		ClientCursor:   s.ClientCursor,
		ExitDelivered:  s.ExitDelivered,
		StreamOpened:   s.StreamOpened,
		StreamPaused:   s.StreamPaused,
		HandoverPaused: s.HandoverPaused,
	}
}

func toLeanEvent(ev ClientEvent) leanoracle.PtyClientEvent {
	switch ev.Kind {
	case EventNone:
		return leanoracle.PtyClientEvent{Kind: leanoracle.PtyEventNone}
	case EventData:
		return leanoracle.PtyClientEvent{
			Kind:    leanoracle.PtyEventData,
			FromSeq: ev.FromSeq,
			ToSeq:   ev.ToSeq,
		}
	case EventResync:
		return leanoracle.PtyClientEvent{
			Kind:      leanoracle.PtyEventResync,
			OldestSeq: ev.FromSeq,
			HeadSeq:   ev.ToSeq,
		}
	case EventExited:
		return leanoracle.PtyClientEvent{
			Kind:     leanoracle.PtyEventExited,
			ExitCode: int64(ev.ExitCode),
		}
	default:
		return leanoracle.PtyClientEvent{}
	}
}

func toLeanRefusal(r IdlePtyTeardownRefusal) leanoracle.IdlePtyTeardownRefusal {
	if r == RefusalUnverifiable {
		return leanoracle.RefusalUnverifiable
	}
	return leanoracle.RefusalRunningWork
}

func toLeanRole(r ClientRole) leanoracle.ClientRole {
	if r == RoleObserver {
		return leanoracle.RoleObserver
	}
	return leanoracle.RoleInteractive
}

func toLeanAction(a Action) leanoracle.PtyAction {
	switch a.Kind {
	case ActionPtyOutput:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyOutput,
			ExpectedIncarnation: a.ExpectedIncarnation,
			Bytes:               a.Bytes,
		}
	case ActionBeginTermination:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyBeginTermination,
			ExpectedIncarnation: a.ExpectedIncarnation,
		}
	case ActionCancelTermination:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyCancelTermination,
			ExpectedIncarnation: a.ExpectedIncarnation,
			Reason:              toLeanRefusal(a.Reason),
		}
	case ActionGiveUpTermination:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyGiveUpTermination,
			ExpectedIncarnation: a.ExpectedIncarnation,
		}
	case ActionPhysicalExit:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyPhysicalExit,
			ExpectedIncarnation: a.ExpectedIncarnation,
			ExitCode:            int64(a.ExitCode),
		}
	case ActionRequestStreamPause:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyRequestStreamPause,
			ExpectedIncarnation: a.ExpectedIncarnation,
		}
	case ActionResumeStream:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyResumeStream,
			ExpectedIncarnation: a.ExpectedIncarnation,
		}
	case ActionBeginHandover:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyBeginHandover,
			ExpectedIncarnation: a.ExpectedIncarnation,
		}
	case ActionResumeHandover:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyResumeHandover,
			ExpectedIncarnation: a.ExpectedIncarnation,
		}
	case ActionAttachStream:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyAttachStream,
			ExpectedIncarnation: a.ExpectedIncarnation,
		}
	case ActionClientPull:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyClientPull,
			ExpectedIncarnation: a.ExpectedIncarnation,
			Batch:               a.Batch,
		}
	case ActionClaimFocus:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyClaimFocus,
			ExpectedIncarnation: a.ExpectedIncarnation,
			ClientID:            a.ClientID,
			Role:                toLeanRole(a.Role),
		}
	case ActionClientResize:
		return leanoracle.PtyAction{
			Kind:                leanoracle.PtyClientResize,
			ExpectedIncarnation: a.ExpectedIncarnation,
			ClientID:            a.ClientID,
			Role:                toLeanRole(a.Role),
			NewCols:             a.NewCols,
			NewRows:             a.NewRows,
		}
	case ActionRespawn:
		return leanoracle.PtyAction{Kind: leanoracle.PtyRespawn}
	default:
		return leanoracle.PtyAction{}
	}
}

func assertStepMatchesOracle(t *testing.T, goState State, leanState leanoracle.PtyState, a Action) (State, leanoracle.PtyState) {
	t.Helper()
	goNext, goEv, goErr := goState.Step(a)
	leanNext, leanEv, leanErrCode, err := leanoracle.StepPty(leanState, toLeanAction(a))
	if err != nil {
		t.Fatalf("leanoracle.StepPty failed for %+v: %v", a, err)
	}
	goErrCode := ErrCode(goErr)
	if goErrCode != leanErrCode {
		t.Fatalf("error mismatch on action %+v (state=%+v): goErr=%q leanErr=%q", a, goState, goErrCode, leanErrCode)
	}
	if goErr != nil {
		if goNext != goState || goEv != (ClientEvent{}) {
			t.Fatalf("go error path mutated state or emitted event: next=%+v ev=%+v", goNext, goEv)
		}
		return goState, leanState
	}
	if !reflect.DeepEqual(toLeanState(goNext), leanNext) {
		t.Fatalf("state mismatch on action %+v:\n  go:   %+v\n  lean: %+v", a, toLeanState(goNext), leanNext)
	}
	if gotEv := toLeanEvent(goEv); gotEv != leanEv {
		t.Fatalf("event mismatch on action %+v:\n  go:   %+v\n  lean: %+v", a, gotEv, leanEv)
	}
	if err := goNext.CheckInvariant(); err != nil {
		t.Fatalf("invariant broken after action %+v: %v (state=%+v)", a, err, goNext)
	}
	return goNext, leanNext
}

func TestPtyMultiplexerOracleAllActions(t *testing.T) {
	leanState, err := leanoracle.InitPty()
	if err != nil {
		t.Fatalf("leanoracle.InitPty: %v", err)
	}
	goState := DefaultState()
	if !reflect.DeepEqual(toLeanState(goState), leanState) {
		t.Fatalf("init mismatch:\n  go:   %+v\n  lean: %+v", toLeanState(goState), leanState)
	}

	// Covers all 14 Action variants and all 11 Lean Err constructors.
	seq := []Action{
		{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1},                                                     // streamDetached
		{Kind: ActionAttachStream, ExpectedIncarnation: 1},                                                           // ok
		{Kind: ActionPtyOutput, ExpectedIncarnation: 9, Bytes: 4},                                                    // staleIncarnation
		{Kind: ActionCancelTermination, ExpectedIncarnation: 1, Reason: RefusalRunningWork},                          // notTerminating
		{Kind: ActionGiveUpTermination, ExpectedIncarnation: 1},                                                      // notTerminating
		{Kind: ActionRespawn},                                                                                        // stillAlive
		{Kind: ActionClaimFocus, ExpectedIncarnation: 1, ClientID: 1, Role: RoleObserver},                            // observerCannotResize
		{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 1, Role: RoleObserver, NewCols: 100, NewRows: 30}, // observerCannotResize
		{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 1, Role: RoleInteractive, NewCols: 100, NewRows: 30}, // notSizeOwner
		{Kind: ActionClaimFocus, ExpectedIncarnation: 1, ClientID: 1, Role: RoleInteractive},                         // ok
		{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 1, Role: RoleInteractive, NewCols: 0, NewRows: 30}, // invalidDimensions
		{Kind: ActionClientResize, ExpectedIncarnation: 1, ClientID: 1, Role: RoleInteractive, NewCols: 120, NewRows: 40}, // ok
		{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1},                                                     // ok
		{Kind: ActionBeginHandover, ExpectedIncarnation: 1},                                                          // ok
		{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 8},                                                    // handoverPaused
		{Kind: ActionResumeHandover, ExpectedIncarnation: 1},                                                         // ok
		{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 100},                                                  // ok (overflows 64-byte ring)
		{Kind: ActionBeginTermination, ExpectedIncarnation: 1},                                                       // ok (clears streamPaused)
		{Kind: ActionBeginTermination, ExpectedIncarnation: 1},                                                       // alreadyTerminating
		{Kind: ActionBeginHandover, ExpectedIncarnation: 1},                                                          // alreadyTerminating
		{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1},                                                     // terminatingBlocksPause
		{Kind: ActionCancelTermination, ExpectedIncarnation: 1, Reason: RefusalRunningWork},                          // ok
		{Kind: ActionBeginTermination, ExpectedIncarnation: 1},                                                       // ok
		{Kind: ActionGiveUpTermination, ExpectedIncarnation: 1},                                                      // ok
		{Kind: ActionBeginHandover, ExpectedIncarnation: 1},                                                          // stillAlive
		{Kind: ActionRespawn},                                                                                        // stillAlive
		{Kind: ActionRequestStreamPause, ExpectedIncarnation: 1},                                                     // ok in gaveUp
		{Kind: ActionCancelTermination, ExpectedIncarnation: 1, Reason: RefusalUnverifiable},                         // ok (preserves streamPaused)
		{Kind: ActionResumeStream, ExpectedIncarnation: 1},                                                           // ok
		{Kind: ActionPhysicalExit, ExpectedIncarnation: 1, ExitCode: -15},                                            // ok
		{Kind: ActionPhysicalExit, ExpectedIncarnation: 1, ExitCode: 0},                                              // alreadyExited
		{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: math.MaxUint64},                                      // resync(36, 100)
		{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16},                                                  // exited(-15)
		{Kind: ActionClientPull, ExpectedIncarnation: 1, Batch: 16},                                                  // none
		{Kind: ActionRespawn},                                                                                        // ok -> inc 2
		{Kind: ActionPtyOutput, ExpectedIncarnation: 1, Bytes: 1},                                                    // staleIncarnation
		{Kind: ActionPtyOutput, ExpectedIncarnation: 2, Bytes: 12},                                                   // ok
		{Kind: ActionAttachStream, ExpectedIncarnation: 2},                                                           // ok
		{Kind: ActionClientPull, ExpectedIncarnation: 2, Batch: 0},                                                   // data(0, 0)
		{Kind: ActionClientPull, ExpectedIncarnation: 2, Batch: 5},                                                   // data(0, 5)
		{Kind: ActionClientPull, ExpectedIncarnation: 2, Batch: math.MaxUint64},                                      // data(5, 12)
	}
	for _, a := range seq {
		goState, leanState = assertStepMatchesOracle(t, goState, leanState, a)
	}
}

func FuzzPtyMultiplexerOracle(f *testing.F) {
	f.Add([]byte{0, 10, 0, 0, 1, 20, 0, 0, 9, 0, 0, 0, 10, 16, 0, 0, 4, 3, 0, 0, 10, 16, 0, 0, 13, 0, 0, 0})
	f.Add([]byte{1, 0, 0, 0, 5, 0, 0, 0, 2, 1, 0, 0, 3, 0, 0, 0, 7, 0, 0, 0, 8, 0, 0, 0})
	f.Add([]byte{11, 1, 0, 0, 12, 1, 100, 30, 12, 2, 80, 24, 12, 1, 0, 24, 11, 2, 1, 0})

	f.Fuzz(func(t *testing.T, script []byte) {
		leanState, err := leanoracle.InitPty()
		if err != nil {
			t.Fatalf("leanoracle.InitPty: %v", err)
		}
		goState := DefaultState()
		if !reflect.DeepEqual(toLeanState(goState), leanState) {
			t.Fatalf("init state mismatch")
		}

		for i := 0; i+3 < len(script); i += 4 {
			op := script[i] % 14
			b1, b2, b3 := script[i+1], script[i+2], script[i+3]

			// Exercise valid incarnation most of the time, plus stale fences.
			inc := goState.IncarnationID
			switch b3 & 0x07 {
			case 5:
				if inc > 0 {
					inc--
				}
			case 6:
				inc++
			case 7:
				inc = 0
			}

			var a Action
			switch ActionKind(op) {
			case ActionPtyOutput:
				n := uint64(b1)
				if n > math.MaxUint64-goState.HeadSeq {
					n = 0
				}
				a = Action{Kind: ActionPtyOutput, ExpectedIncarnation: inc, Bytes: n}
			case ActionBeginTermination:
				a = Action{Kind: ActionBeginTermination, ExpectedIncarnation: inc}
			case ActionCancelTermination:
				reason := RefusalRunningWork
				if b1&1 == 1 {
					reason = RefusalUnverifiable
				}
				a = Action{Kind: ActionCancelTermination, ExpectedIncarnation: inc, Reason: reason}
			case ActionGiveUpTermination:
				a = Action{Kind: ActionGiveUpTermination, ExpectedIncarnation: inc}
			case ActionPhysicalExit:
				codes := [...]int{-15, -1, 0, 1, 42, 137}
				a = Action{Kind: ActionPhysicalExit, ExpectedIncarnation: inc, ExitCode: codes[int(b1)%len(codes)]}
			case ActionRequestStreamPause:
				a = Action{Kind: ActionRequestStreamPause, ExpectedIncarnation: inc}
			case ActionResumeStream:
				a = Action{Kind: ActionResumeStream, ExpectedIncarnation: inc}
			case ActionBeginHandover:
				a = Action{Kind: ActionBeginHandover, ExpectedIncarnation: inc}
			case ActionResumeHandover:
				a = Action{Kind: ActionResumeHandover, ExpectedIncarnation: inc}
			case ActionAttachStream:
				a = Action{Kind: ActionAttachStream, ExpectedIncarnation: inc}
			case ActionClientPull:
				batch := uint64(b1)
				if b2 == 0xff {
					batch = math.MaxUint64
				}
				a = Action{Kind: ActionClientPull, ExpectedIncarnation: inc, Batch: batch}
			case ActionClaimFocus:
				role := RoleInteractive
				if b2&1 == 1 {
					role = RoleObserver
				}
				a = Action{Kind: ActionClaimFocus, ExpectedIncarnation: inc, ClientID: uint64(b1 % 4), Role: role}
			case ActionClientResize:
				role := RoleInteractive
				if b3&0x08 != 0 {
					role = RoleObserver
				}
				a = Action{
					Kind:                ActionClientResize,
					ExpectedIncarnation: inc,
					ClientID:            uint64(b1 % 4),
					Role:                role,
					NewCols:             uint64(b2 % 160),
					NewRows:             uint64((b3 >> 4) % 80),
				}
			case ActionRespawn:
				a = Action{Kind: ActionRespawn}
			}
			goState, leanState = assertStepMatchesOracle(t, goState, leanState, a)
		}
	})
}
