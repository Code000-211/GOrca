//go:build leanoracle

package approvals_test

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toLeanVerdict(v approvals.Verdict) leanoracle.ApprovalVerdict {
	if v == approvals.VerdictAllow {
		return leanoracle.VerdictAllow
	}
	return leanoracle.VerdictDeny
}

func toLeanStatus(s approvals.HoldStatus) leanoracle.HoldStatus {
	switch s.Kind {
	case approvals.HoldPending:
		return leanoracle.HoldStatus{Kind: leanoracle.HoldPending}
	case approvals.HoldAnswered:
		return leanoracle.HoldStatus{Kind: leanoracle.HoldAnswered, Verdict: toLeanVerdict(s.Verdict)}
	case approvals.HoldTimedOut:
		return leanoracle.HoldStatus{Kind: leanoracle.HoldTimedOut}
	case approvals.HoldHookGone:
		return leanoracle.HoldStatus{Kind: leanoracle.HoldHookGone}
	case approvals.HoldQuitCancelled:
		return leanoracle.HoldStatus{Kind: leanoracle.HoldQuitCancelled}
	default:
		return leanoracle.HoldStatus{Kind: leanoracle.HoldStatusKind("invalid")}
	}
}

func toLeanState(s approvals.State) leanoracle.ApprovalState {
	return leanoracle.ApprovalState{
		Status:             toLeanStatus(s.Status),
		Replied:            s.Replied,
		ReplyCount:         s.ReplyCount,
		BoundIncarnation:   s.BoundIncarnation,
		CurrentIncarnation: s.CurrentIncarnation,
		PersonOnly:         s.PersonOnly,
		ElapsedMs:          s.ElapsedMs,
		BudgetMs:           s.BudgetMs,
	}
}

func toLeanErrCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, approvals.ErrAlreadyReplied):
		return "alreadyReplied"
	case errors.Is(err, approvals.ErrBindingStale):
		return "bindingStale"
	case errors.Is(err, approvals.ErrPersonOnlyRequired):
		return "personOnlyRequired"
	case errors.Is(err, approvals.ErrInvalidBudget):
		return "invalidBudget"
	default:
		return err.Error()
	}
}

func decodeOracleAction(op, arg0, arg1 byte, extra uint16) (approvals.Action, leanoracle.ApprovalAction) {
	switch op % 6 {
	case 0:
		// Cover incarnation 0, 1, 2, 3, and higher values for stale checks.
		inc := uint64(arg0 % 5)
		v := approvals.VerdictDeny
		if arg1&1 == 1 {
			v = approvals.VerdictAllow
		}
		return approvals.Action{
			Kind:        approvals.ActionAnswer,
			Incarnation: inc,
			Verdict:     v,
		}, leanoracle.ApprovalAction{
			Kind:        leanoracle.ApprovalAnswer,
			Incarnation: inc,
			Verdict:     toLeanVerdict(v),
		}
	case 1:
		// Bias elapsedMs around HoldBudgetMs boundary (121999, 122000, 122001, etc.).
		var elapsed uint64
		switch arg0 % 6 {
		case 0:
			elapsed = 0
		case 1:
			elapsed = approvals.HoldBudgetMs - 1
		case 2:
			elapsed = approvals.HoldBudgetMs
		case 3:
			elapsed = approvals.HoldBudgetMs + 1
		case 4:
			elapsed = approvals.HoldBudgetMs + uint64(extra)
		default:
			elapsed = uint64(extra)
		}
		return approvals.Action{
			Kind:      approvals.ActionBudgetTimeout,
			ElapsedMs: elapsed,
		}, leanoracle.ApprovalAction{
			Kind:      leanoracle.ApprovalBudgetTimeout,
			ElapsedMs: elapsed,
		}
	case 2:
		return approvals.Action{Kind: approvals.ActionHookGone},
			leanoracle.ApprovalAction{Kind: leanoracle.ApprovalHookGone}
	case 3:
		return approvals.Action{Kind: approvals.ActionAppQuit},
			leanoracle.ApprovalAction{Kind: leanoracle.ApprovalAppQuit}
	case 4:
		return approvals.Action{Kind: approvals.ActionProcessRestarted},
			leanoracle.ApprovalAction{Kind: leanoracle.ApprovalProcessRestarted}
	default:
		return approvals.Action{Kind: approvals.ActionMarkPersonOnly},
			leanoracle.ApprovalAction{Kind: leanoracle.ApprovalMarkPersonOnly}
	}
}

func assertStatesEqual(t *testing.T, step int, goState approvals.State, leanState leanoracle.ApprovalState) {
	t.Helper()
	if got := toLeanState(goState); got != leanState {
		t.Fatalf("step %d state mismatch:\n  go:   %+v\n  lean: %+v", step, got, leanState)
	}
}

func TestOracleApprovalWitnessParity(t *testing.T) {
	if approvals.HoldBudgetMs != leanoracle.ApprovalHoldBudgetMs {
		t.Fatalf("HoldBudgetMs=%d != lean %d", approvals.HoldBudgetMs, leanoracle.ApprovalHoldBudgetMs)
	}
	if approvals.CloseEvidenceMs != leanoracle.ApprovalCloseEvidenceMs {
		t.Fatalf("CloseEvidenceMs=%d != lean %d", approvals.CloseEvidenceMs, leanoracle.ApprovalCloseEvidenceMs)
	}
	ls, err := leanoracle.InitApproval()
	if err != nil {
		t.Fatalf("InitApproval: %v", err)
	}
	gs := approvals.InitState()
	assertStatesEqual(t, 0, gs, ls)

	traces := [][]struct {
		goAct   approvals.Action
		leanAct leanoracle.ApprovalAction
	}{
		// Witness 1 & 2: allow then budgetTimeout rejected.
		{
			{approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictAllow}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalAnswer, Incarnation: 1, Verdict: leanoracle.VerdictAllow}},
			{approvals.Action{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalBudgetTimeout, ElapsedMs: leanoracle.ApprovalHoldBudgetMs}},
		},
		// Witness 3: processRestarted then stale answer.
		{
			{approvals.Action{Kind: approvals.ActionProcessRestarted}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalProcessRestarted}},
			{approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictAllow}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalAnswer, Incarnation: 1, Verdict: leanoracle.VerdictAllow}},
		},
		// Witness 4: invalid budget, valid timeout, late answer.
		{
			{approvals.Action{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs - 1}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalBudgetTimeout, ElapsedMs: leanoracle.ApprovalHoldBudgetMs - 1}},
			{approvals.Action{Kind: approvals.ActionBudgetTimeout, ElapsedMs: approvals.HoldBudgetMs}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalBudgetTimeout, ElapsedMs: leanoracle.ApprovalHoldBudgetMs}},
			{approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictAllow}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalAnswer, Incarnation: 1, Verdict: leanoracle.VerdictAllow}},
		},
		// Witness 5: markPersonOnly, refuse allow, accept deny, reject hookGone.
		{
			{approvals.Action{Kind: approvals.ActionMarkPersonOnly}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalMarkPersonOnly}},
			{approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictAllow}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalAnswer, Incarnation: 1, Verdict: leanoracle.VerdictAllow}},
			{approvals.Action{Kind: approvals.ActionAnswer, Incarnation: 1, Verdict: approvals.VerdictDeny}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalAnswer, Incarnation: 1, Verdict: leanoracle.VerdictDeny}},
			{approvals.Action{Kind: approvals.ActionHookGone}, leanoracle.ApprovalAction{Kind: leanoracle.ApprovalHookGone}},
		},
	}

	for ti, trace := range traces {
		gs = approvals.InitState()
		ls, err = leanoracle.InitApproval()
		if err != nil {
			t.Fatalf("trace %d InitApproval: %v", ti, err)
		}
		for si, step := range trace {
			nextG, gErr := gs.Step(step.goAct)
			nextL, lCode, lErr := leanoracle.StepApproval(ls, step.leanAct)
			if lErr != nil {
				t.Fatalf("trace %d step %d oracle error: %v", ti, si, lErr)
			}
			if gCode := toLeanErrCode(gErr); gCode != lCode {
				t.Fatalf("trace %d step %d err mismatch: go=%q (%v) lean=%q", ti, si, gCode, gErr, lCode)
			}
			if gErr == nil {
				gs = nextG
				ls = nextL
				assertStatesEqual(t, si, gs, ls)
				if err := gs.CheckInvariant(); err != nil {
					t.Fatalf("trace %d step %d invariant violated: %v", ti, si, err)
				}
			}
		}
	}
}

func FuzzApprovalHoldsOracle(f *testing.F) {
	// Seed sequences covering all 6 action variants and boundary cases.
	f.Add([]byte{0, 1, 1, 0, 0, 1, 2, 0, 0, 0})                // answer(1, allow), timeout(122000)
	f.Add([]byte{4, 0, 0, 0, 0, 0, 1, 1, 0, 0})                // restart, answer(1, allow)
	f.Add([]byte{5, 0, 0, 0, 0, 0, 1, 1, 0, 0, 0, 1, 0, 0, 0}) // markPersonOnly, allow, deny
	f.Add([]byte{1, 1, 0, 0, 0, 1, 2, 0, 0, 0, 2, 0, 0, 0, 0}) // timeout(121999), timeout(122000), hookGone
	f.Add([]byte{3, 0, 0, 0, 0, 2, 0, 0, 0, 0})                // appQuit, hookGone

	f.Fuzz(func(t *testing.T, data []byte) {
		gs := approvals.InitState()
		ls, err := leanoracle.InitApproval()
		if err != nil {
			t.Fatalf("InitApproval: %v", err)
		}
		assertStatesEqual(t, -1, gs, ls)

		const stride = 5
		for step := 0; step+stride <= len(data) && step/stride < 64; step += stride {
			op := data[step]
			arg0 := data[step+1]
			arg1 := data[step+2]
			extra := binary.LittleEndian.Uint16(data[step+3 : step+5])

			ga, la := decodeOracleAction(op, arg0, arg1, extra)
			nextG, gErr := gs.Step(ga)
			nextL, lCode, lErr := leanoracle.StepApproval(ls, la)
			if lErr != nil {
				t.Fatalf("step %d oracle transport error for %+v: %v", step/stride, la, lErr)
			}
			if gCode := toLeanErrCode(gErr); gCode != lCode {
				t.Fatalf("step %d error mismatch for action %+v: go=%q (%v), lean=%q", step/stride, la, gCode, gErr, lCode)
			}
			if gErr == nil {
				gs = nextG
				ls = nextL
				assertStatesEqual(t, step/stride, gs, ls)
				if err := gs.CheckInvariant(); err != nil {
					t.Fatalf("step %d invariant violated: %v", step/stride, err)
				}
			}
		}
	})
}
