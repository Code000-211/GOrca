//go:build leanoracle

package orchestration

import (
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toOracleState(s State) leanoracle.OrchestrationState {
	var toks []leanoracle.TokenRecord
	if len(s.Tokens) > 0 {
		toks = make([]leanoracle.TokenRecord, len(s.Tokens))
		for i, t := range s.Tokens {
			toks[i] = leanoracle.TokenRecord{
				ID:            t.ID,
				ReservationID: t.ReservationID,
				Used:          t.Used,
				InFlight:      t.InFlight,
				Expired:       t.Expired,
			}
		}
	}
	return leanoracle.OrchestrationState{
		MaxFailures:         uint64(s.MaxFailures),
		ConsecutiveFailures: uint64(s.ConsecutiveFailures),
		CircuitOpen:         s.CircuitOpen,
		MaxTokens:           uint64(s.MaxTokens),
		Tokens:              toks,
		TaskStatus:          leanoracle.TaskStatus(s.TaskStatus.String()),
		LastDispatchedEpoch: s.LastDispatchedEpoch,
	}
}

func toOracleAction(a Action) leanoracle.OrchestrationAction {
	var kind leanoracle.OrchestrationActionKind
	switch a.Kind {
	case ActionMarkTaskReady:
		kind = leanoracle.OrchMarkTaskReady
	case ActionBlockTask:
		kind = leanoracle.OrchBlockTask
	case ActionIssueToken:
		kind = leanoracle.OrchIssueToken
	case ActionEvictOneToken:
		kind = leanoracle.OrchEvictOneToken
	case ActionExpireToken:
		kind = leanoracle.OrchExpireToken
	case ActionFinishToken:
		kind = leanoracle.OrchFinishToken
	case ActionDispatchTask:
		kind = leanoracle.OrchDispatchTask
	case ActionCompleteTask:
		kind = leanoracle.OrchCompleteTask
	case ActionFailTask:
		kind = leanoracle.OrchFailTask
	case ActionRecordDispatchFailure:
		kind = leanoracle.OrchRecordDispatchFailure
	case ActionResetTask:
		kind = leanoracle.OrchResetTask
	case ActionResetCircuit:
		kind = leanoracle.OrchResetCircuit
	case ActionCatchUpRun:
		kind = leanoracle.OrchCatchUpRun
	}
	return leanoracle.OrchestrationAction{
		Kind:          kind,
		TokenID:       a.TokenID,
		ReservationID: a.ReservationID,
		Epoch:         a.Epoch,
	}
}

func oracleStatesEqual(a, b leanoracle.OrchestrationState) bool {
	if a.MaxFailures != b.MaxFailures ||
		a.ConsecutiveFailures != b.ConsecutiveFailures ||
		a.CircuitOpen != b.CircuitOpen ||
		a.MaxTokens != b.MaxTokens ||
		a.TaskStatus != b.TaskStatus ||
		a.LastDispatchedEpoch != b.LastDispatchedEpoch ||
		len(a.Tokens) != len(b.Tokens) {
		return false
	}
	for i := range a.Tokens {
		if a.Tokens[i] != b.Tokens[i] {
			return false
		}
	}
	return true
}

func decodeFuzzAction(op, arg1, arg2 byte) Action {
	switch op % 13 {
	case 0:
		return Action{Kind: ActionMarkTaskReady}
	case 1:
		return Action{Kind: ActionBlockTask}
	case 2:
		return Action{Kind: ActionIssueToken, TokenID: uint64(arg1 % 6), ReservationID: uint64(arg2 % 4)}
	case 3:
		return Action{Kind: ActionEvictOneToken}
	case 4:
		return Action{Kind: ActionExpireToken, TokenID: uint64(arg1 % 6)}
	case 5:
		return Action{Kind: ActionFinishToken, TokenID: uint64(arg1 % 6)}
	case 6:
		return Action{Kind: ActionDispatchTask, TokenID: uint64(arg1 % 6), ReservationID: uint64(arg2 % 4)}
	case 7:
		return Action{Kind: ActionCompleteTask}
	case 8:
		return Action{Kind: ActionFailTask}
	case 9:
		return Action{Kind: ActionRecordDispatchFailure}
	case 10:
		return Action{Kind: ActionResetTask}
	case 11:
		return Action{Kind: ActionResetCircuit}
	default:
		return Action{Kind: ActionCatchUpRun, Epoch: uint64(arg1 % 8)}
	}
}

func TestOrchestrationDispatchOracleInitAndConvergence(t *testing.T) {
	if uint64(MaxFailuresDefault) != leanoracle.OrchestrationMaxFailuresDefault {
		t.Fatalf("MaxFailuresDefault mismatch: go=%d lean=%d", MaxFailuresDefault, leanoracle.OrchestrationMaxFailuresDefault)
	}
	if uint64(MaxTokensDefault) != leanoracle.OrchestrationMaxTokensDefault {
		t.Fatalf("MaxTokensDefault mismatch: go=%d lean=%d", MaxTokensDefault, leanoracle.OrchestrationMaxTokensDefault)
	}

	leanInit, err := leanoracle.InitOrchestration()
	if err != nil {
		t.Fatalf("InitOrchestration failed: %v", err)
	}
	goInit := InitState()
	if !oracleStatesEqual(toOracleState(goInit), leanInit) {
		t.Fatalf("init state mismatch:\n  go:   %+v\n  lean: %+v", toOracleState(goInit), leanInit)
	}

	counts := [][6]int{
		{0, 0, 0, 0, 0, 0},
		{0, 0, 0, 1, 0, 0},
		{0, 0, 0, 0, 2, 0},
		{0, 0, 0, 2, 3, 0},
		{1, 0, 0, 2, 0, 0},
		{0, 1, 0, 2, 0, 0},
		{0, 0, 1, 2, 0, 0},
		{0, 0, 0, 2, 0, 1},
		{1, 2, 3, 4, 5, 6},
	}
	for _, c := range counts {
		goConv := EvaluateDagConvergence(c[0], c[1], c[2], c[3], c[4], c[5])
		leanConv, err := leanoracle.EvaluateDagConvergence(uint64(c[0]), uint64(c[1]), uint64(c[2]), uint64(c[3]), uint64(c[4]), uint64(c[5]))
		if err != nil {
			t.Fatalf("EvaluateDagConvergence(%v) oracle error: %v", c, err)
		}
		if goConv.String() != string(leanConv) {
			t.Fatalf("EvaluateDagConvergence(%v): go=%q lean=%q", c, goConv.String(), leanConv)
		}
	}
}

func FuzzOrchestrationDispatchOracle(f *testing.F) {
	f.Add([]byte{2, 1, 1, 0, 0, 0, 6, 1, 1, 7, 0, 0, 10, 0, 0, 0, 0, 0, 6, 1, 1, 12, 1, 0, 12, 1, 0})
	f.Add([]byte{2, 1, 1, 0, 0, 0, 9, 0, 0, 9, 0, 0, 9, 0, 0, 6, 1, 1, 11, 0, 0, 6, 1, 1})
	f.Add([]byte{1, 2, 1, 0, 2, 2, 0, 0, 0, 0, 6, 1, 0, 2, 3, 0, 3, 0, 0, 4, 3, 0, 5, 1, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		// Alternate between default limits (init) and tight capacity (maxTokens=2)
		// to heavily exercise capacity eviction and tokenPoolExhausted paths.
		var goState State
		var leanState leanoracle.OrchestrationState
		var err error
		if data[0]%2 == 0 {
			goState = InitState()
			leanState, err = leanoracle.InitOrchestration()
			if err != nil {
				t.Fatalf("InitOrchestration: %v", err)
			}
		} else {
			goState = NewState(MaxFailuresDefault, 2)
			leanState = toOracleState(goState)
		}

		for i := 1; i+2 < len(data); i += 3 {
			act := decodeFuzzAction(data[i], data[i+1], data[i+2])
			goNext, goErr := goState.Step(act)
			leanNext, leanErrCode, oracleErr := leanoracle.StepOrchestration(leanState, toOracleAction(act))
			if oracleErr != nil {
				t.Fatalf("StepOrchestration transport error: %v", oracleErr)
			}

			goErrCode := LeanErrorCode(goErr)
			if goErrCode != leanErrCode {
				t.Fatalf("step %d action=%+v error mismatch:\n  goErr:   %v (%q)\n  leanErr: %q\n  state:   %+v",
					i/3, act, goErr, goErrCode, leanErrCode, goState)
			}
			if goErr == nil {
				if err := goNext.CheckInvariant(); err != nil {
					t.Fatalf("step %d action=%+v broke Go invariant: %v", i/3, act, err)
				}
				if !oracleStatesEqual(toOracleState(goNext), leanNext) {
					t.Fatalf("step %d action=%+v state mismatch:\n  go:   %+v\n  lean: %+v",
						i/3, act, toOracleState(goNext), leanNext)
				}
				goState = goNext
				leanState = leanNext
			} else if !oracleStatesEqual(toOracleState(goState), leanState) {
				t.Fatalf("step %d action=%+v mutated state on error", i/3, act)
			}
		}
	})
}
