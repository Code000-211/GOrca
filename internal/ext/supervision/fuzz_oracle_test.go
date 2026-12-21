//go:build leanoracle

package supervision

import (
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toOracleState(s State) leanoracle.PluginState {
	return leanoracle.PluginState{
		Supervisor:         leanoracle.SupervisorStatus(s.Supervisor),
		MaxCrashesInWindow: uint64(s.MaxCrashesInWindow),
		CrashesInWindow:    uint64(s.CrashesInWindow),
		MaxSlots:           uint64(s.MaxSlots),
		ActiveSlots:        uint64(s.ActiveSlots),
		Waiters:            uint64(s.Waiters),
		Draining:           s.Draining,
		PendingJournal:     leanoracle.JournalOp(s.PendingJournal),
		InstallLockHeld:    s.InstallLockHeld,
	}
}

func fromOracleState(s leanoracle.PluginState) State {
	return State{
		Supervisor:         SupervisorStatus(s.Supervisor),
		MaxCrashesInWindow: int(s.MaxCrashesInWindow),
		CrashesInWindow:    int(s.CrashesInWindow),
		MaxSlots:           int(s.MaxSlots),
		ActiveSlots:        int(s.ActiveSlots),
		Waiters:            int(s.Waiters),
		Draining:           s.Draining,
		PendingJournal:     JournalOp(s.PendingJournal),
		InstallLockHeld:    s.InstallLockHeld,
	}
}

func toOracleAction(a Action) leanoracle.PluginAction {
	return leanoracle.PluginAction{
		Kind: leanoracle.PluginActionKind(a.Kind),
		Op:   leanoracle.JournalOp(a.Op),
	}
}

func decodeOracleAction(b byte) Action {
	ops := []JournalOp{JournalNone, JournalInstall, JournalRemoval, JournalPlacement, JournalDelete}
	switch int(b) % 18 {
	case 0:
		return StartPlugin()
	case 1:
		return CompleteRestart()
	case 2:
		return CleanExit()
	case 3:
		return CrashPlugin()
	case 4:
		return ExpireCrashWindow()
	case 5:
		return ManualReset()
	case 6:
		return AcquireSlot()
	case 7:
		return ReleaseSlot()
	case 8:
		return AbortWaiter()
	case 9:
		return StartDrain()
	case 10, 11, 12, 13, 14:
		return BeginSkillJournal(ops[(int(b)%18)-10])
	case 15:
		return CommitSkillJournal()
	case 16:
		return CrashDuringJournal()
	default:
		return ReconcileJournal()
	}
}

func assertOracleStepMatch(t testing.TB, goState State, leanState leanoracle.PluginState, a Action) (State, leanoracle.PluginState) {
	t.Helper()
	goNext, goErr := Step(goState, a)
	leanNext, leanCode, err := leanoracle.StepPlugins(leanState, toOracleAction(a))
	if err != nil {
		t.Fatalf("leanoracle.StepPlugins transport error on %s: %v", a, err)
	}
	goCode := ErrCode(goErr)
	if goCode != leanCode {
		t.Fatalf("error mismatch on %s from %+v: go=%q lean=%q", a, goState, goCode, leanCode)
	}
	if leanCode != "" {
		if goNext != goState {
			t.Fatalf("Go mutated state on failed step %s: before=%+v after=%+v", a, goState, goNext)
		}
		return goState, leanState
	}
	if goNext != fromOracleState(leanNext) {
		t.Fatalf("state mismatch on %s: go=%+v lean=%+v", a, goNext, leanNext)
	}
	if !Invariant(goNext) {
		t.Fatalf("invariant violated after %s: %+v", a, goNext)
	}
	return goNext, leanNext
}

func TestOracleInitAndWitnessesParity(t *testing.T) {
	leanInit, err := leanoracle.InitPlugins()
	if err != nil {
		t.Fatalf("InitPlugins: %v", err)
	}
	goInit := Init()
	if goInit != fromOracleState(leanInit) {
		t.Fatalf("init mismatch: go=%+v lean=%+v", goInit, leanInit)
	}
	if toOracleState(goInit) != leanInit {
		t.Fatalf("roundtrip init mismatch: go=%+v lean=%+v", goInit, leanInit)
	}

	sequences := [][]Action{
		// Witness 1: crash loop -> errored -> blocked -> manualReset.
		{StartPlugin(), CrashPlugin(), CompleteRestart(), CrashPlugin(), CompleteRestart(), CrashPlugin(), StartPlugin(), CompleteRestart(), CrashPlugin(), ExpireCrashWindow(), ManualReset()},
		// Witness 2: bounded pool + waiter + drain + abort + release.
		{AcquireSlot(), AcquireSlot(), AcquireSlot(), StartDrain(), AcquireSlot(), AbortWaiter(), ReleaseSlot(), ReleaseSlot(), ReleaseSlot()},
		// Witness 3: install lock blocks concurrent mutation & reconcile.
		{BeginSkillJournal(JournalInstall), BeginSkillJournal(JournalRemoval), ReconcileJournal(), CommitSkillJournal(), CommitSkillJournal()},
		// Witness 4: crash during placement blocks delete until reconcile.
		{BeginSkillJournal(JournalPlacement), CrashDuringJournal(), BeginSkillJournal(JournalDelete), ReconcileJournal(), ReconcileJournal()},
	}
	for idx, seq := range sequences {
		gs, ls := goInit, leanInit
		for _, a := range seq {
			gs, ls = assertOracleStepMatch(t, gs, ls, a)
		}
		if gs != fromOracleState(ls) {
			t.Fatalf("sequence %d final mismatch: go=%+v lean=%+v", idx, gs, ls)
		}
	}
}

func FuzzPluginSupervisionOracle(f *testing.F) {
	f.Add([]byte{0, 3, 1, 3, 1, 3, 0, 5, 6, 6, 6, 9, 6, 8, 7, 7})
	f.Add([]byte{10, 11, 12, 16, 13, 14, 17, 15, 16, 17})
	f.Add([]byte{0, 2, 3, 1, 4, 5, 6, 7, 8, 9, 11, 15})

	f.Fuzz(func(t *testing.T, raw []byte) {
		leanState, err := leanoracle.InitPlugins()
		if err != nil {
			t.Fatalf("InitPlugins: %v", err)
		}
		goState := Init()
		for _, b := range raw {
			goState, leanState = assertOracleStepMatch(t, goState, leanState, decodeOracleAction(b))
		}
	})
}
