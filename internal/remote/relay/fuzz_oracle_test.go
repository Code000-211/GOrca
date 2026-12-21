//go:build leanoracle

package relay

import (
	"math"
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toOracleState(s State) leanoracle.RelayState {
	var cut *uint64
	if s.PendingCut != nil {
		v := *s.PendingCut
		cut = &v
	}
	return leanoracle.RelayState{
		PushedSeq:       s.PushedSeq,
		SavedSeq:        s.SavedSeq,
		AckedSeq:        s.AckedSeq,
		ReleasedThrough: s.ReleasedThrough,
		KeptFrom:        s.KeptFrom,
		PendingCut:      cut,
	}
}

func fromOracleState(s leanoracle.RelayState) State {
	var cut *uint64
	if s.PendingCut != nil {
		v := *s.PendingCut
		cut = &v
	}
	return State{
		PushedSeq:       s.PushedSeq,
		SavedSeq:        s.SavedSeq,
		AckedSeq:        s.AckedSeq,
		ReleasedThrough: s.ReleasedThrough,
		KeptFrom:        s.KeptFrom,
		PendingCut:      cut,
	}
}

func toOracleAction(a Action) leanoracle.RelayAction {
	return leanoracle.RelayAction{
		Kind: leanoracle.RelayActionKind(a.Kind),
		Seq:  a.Seq,
	}
}

func goErrCode(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func oracleStatesEqual(a State, b leanoracle.RelayState) bool {
	if a.PushedSeq != b.PushedSeq ||
		a.SavedSeq != b.SavedSeq ||
		a.AckedSeq != b.AckedSeq ||
		a.ReleasedThrough != b.ReleasedThrough ||
		a.KeptFrom != b.KeptFrom {
		return false
	}
	if a.PendingCut == nil && b.PendingCut == nil {
		return true
	}
	if a.PendingCut == nil || b.PendingCut == nil {
		return false
	}
	return *a.PendingCut == *b.PendingCut
}

func decodeFuzzAction(s State, opByte, seqByte byte) Action {
	// Mix interesting state-relative boundary values with raw small integers
	// so the fuzzer hits guard edges frequently.
	var seq uint64
	switch seqByte % 16 {
	case 0:
		seq = 0
	case 1:
		seq = 1
	case 2:
		seq = s.KeptFrom
	case 3:
		if s.KeptFrom > 0 {
			seq = s.KeptFrom - 1
		}
	case 4:
		seq = s.ReleasedThrough
	case 5:
		if s.ReleasedThrough > 0 {
			seq = s.ReleasedThrough - 1
		}
	case 6:
		seq = s.AckedSeq
	case 7:
		seq = s.AckedSeq + 1
	case 8:
		seq = s.SavedSeq
	case 9:
		seq = s.SavedSeq + 1
	case 10:
		seq = s.PushedSeq
	case 11:
		seq = s.PushedSeq + 1
	default:
		seq = uint64(seqByte / 16)
	}

	switch opByte % 6 {
	case 0:
		return PushItem()
	case 1:
		return SaveDurable(seq)
	case 2:
		return SendAck(seq)
	case 3:
		return PruneReleased(seq)
	case 4:
		return BeginCut(seq)
	default:
		return ReconnectRestart(seq)
	}
}

func TestRelayOracleConstantsAndInit(t *testing.T) {
	if MaxTrackedInstances != leanoracle.RelayMaxTrackedInstances {
		t.Fatalf("MaxTrackedInstances = %d, leanoracle = %d", MaxTrackedInstances, leanoracle.RelayMaxTrackedInstances)
	}
	if MaxTrackedRelayEpochs != leanoracle.RelayMaxTrackedEpochs {
		t.Fatalf("MaxTrackedRelayEpochs = %d, leanoracle = %d", MaxTrackedRelayEpochs, leanoracle.RelayMaxTrackedEpochs)
	}
	leanInit, err := leanoracle.InitRelay()
	if err != nil {
		t.Fatalf("InitRelay: %v", err)
	}
	goInit := Init()
	if !oracleStatesEqual(goInit, leanInit) {
		t.Fatalf("init mismatch: go=%+v lean=%+v", goInit, leanInit)
	}
}

func FuzzRelayAckCursorOracle(f *testing.F) {
	// Seed corpus covering happy path, cuts, reconnect clamps, and invalid transitions.
	f.Add([]byte{0, 0, 0, 0, 1, 10, 2, 1, 3, 1, 4, 10, 5, 1})
	f.Add([]byte{0, 0, 0, 0, 0, 0, 1, 10, 2, 6, 3, 7, 4, 11, 5, 3, 5, 11})
	f.Add([]byte{0, 0, 1, 10, 2, 8, 4, 10, 4, 10, 5, 2, 0, 0, 1, 10, 2, 10, 3, 10})
	f.Add([]byte{1, 1, 2, 1, 3, 1, 4, 0, 5, 0, 5, 11})

	f.Fuzz(func(t *testing.T, script []byte) {
		if len(script) == 0 {
			return
		}
		leanState, err := leanoracle.InitRelay()
		if err != nil {
			t.Fatalf("InitRelay: %v", err)
		}
		goState := fromOracleState(leanState)
		if !Invariant(goState) {
			t.Fatalf("initial invariant violated: %+v", goState)
		}

		for i := 0; i+1 < len(script); i += 2 {
			action := decodeFuzzAction(goState, script[i], script[i+1])
			// Lean uses unbounded Nat; skip uint64 overflow on PushItem.
			if action.Kind == ActionPushItem && goState.PushedSeq == math.MaxUint64 {
				continue
			}

			goNext, goErr := Step(goState, action)
			leanNext, leanCode, err := leanoracle.StepRelay(toOracleState(goState), toOracleAction(action))
			if err != nil {
				t.Fatalf("StepRelay transport error at step %d (%+v): %v", i/2, action, err)
			}

			if gotCode := goErrCode(goErr); gotCode != leanCode {
				t.Fatalf("step %d (%+v) on %+v: err mismatch go=%q lean=%q",
					i/2, action, goState, gotCode, leanCode)
			}
			if goErr != nil {
				if !oracleStatesEqual(goNext, toOracleState(goState)) {
					t.Fatalf("step %d (%+v): Go mutated state on error %q: %+v -> %+v",
						i/2, action, leanCode, goState, goNext)
				}
				continue
			}

			if !oracleStatesEqual(goNext, leanNext) {
				t.Fatalf("step %d (%+v) on %+v: state mismatch go=%+v lean=%+v",
					i/2, action, goState, goNext, leanNext)
			}
			if !Invariant(goNext) {
				t.Fatalf("step %d (%+v): invariant violated on %+v", i/2, action, goNext)
			}

			goState = goNext
			leanState = leanNext
		}
	})
}
