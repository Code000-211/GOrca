package worktree_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/workspace/worktree"
)

// --- In-memory durable Store double ---

type memStore struct {
	mu      sync.Mutex
	snaps   map[string]worktree.Snapshot
	failErr error
	saves   int
}

func newMemStore() *memStore {
	return &memStore{snaps: make(map[string]worktree.Snapshot)}
}

func (s *memStore) LoadAll(_ context.Context) ([]worktree.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]worktree.Snapshot, 0, len(s.snaps))
	for _, snap := range s.snaps {
		out = append(out, snap.Clone())
	}
	return out, nil
}

func (s *memStore) Save(_ context.Context, snap worktree.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return s.failErr
	}
	s.saves++
	s.snaps[snap.ID] = snap.Clone()
	return nil
}

func (s *memStore) setFail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failErr = err
}

func (s *memStore) saveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves
}

func ptrUint64(v uint64) *uint64 { return &v }
func ptrBool(v bool) *bool       { return &v }

func allStatuses() []worktree.WorktreeStatus {
	return []worktree.WorktreeStatus{
		worktree.StatusCreating,
		worktree.StatusActive,
		worktree.StatusDraining,
		worktree.StatusArchivedCheckout,
		worktree.StatusDeleteFailed,
		worktree.StatusDeleted,
	}
}

func allActions() []worktree.Action {
	actions := []worktree.Action{
		{Kind: worktree.ActionFinishCreate},
		{Kind: worktree.ActionFailCreate},
		{Kind: worktree.ActionSpawnPty},
		{Kind: worktree.ActionExitPty},
		{Kind: worktree.ActionOpenBrowser},
		{Kind: worktree.ActionCloseBrowser},
		{Kind: worktree.ActionAttachStructuredSession},
		{Kind: worktree.ActionCloseStructuredSession},
		{Kind: worktree.ActionSetStructuredSessionsVerifiable, Verifiable: false},
		{Kind: worktree.ActionSetStructuredSessionsVerifiable, Verifiable: true},
		{Kind: worktree.ActionSetProtection, IsPinned: true, IsMainWorktree: false},
		{Kind: worktree.ActionSetProtection, IsPinned: false, IsMainWorktree: true},
		{Kind: worktree.ActionSetProtection, IsPinned: false, IsMainWorktree: false},
		{Kind: worktree.ActionSetArchiveHookResult, Passed: false},
		{Kind: worktree.ActionSetArchiveHookResult, Passed: true},
		{Kind: worktree.ActionSetCheckoutIdentityValid, Valid: false},
		{Kind: worktree.ActionSetCheckoutIdentityValid, Valid: true},
		{Kind: worktree.ActionArchiveCheckout, BranchID: 42},
		{Kind: worktree.ActionRestoreArchived},
		{Kind: worktree.ActionRequestDelete, Force: false},
		{Kind: worktree.ActionRequestDelete, Force: true},
		{Kind: worktree.ActionRequestDeleteWith, Force: false, DeleteBranch: false, AllowHookFailure: false},
		{Kind: worktree.ActionRequestDeleteWith, Force: false, DeleteBranch: true, AllowHookFailure: false},
		{Kind: worktree.ActionRequestDeleteWith, Force: true, DeleteBranch: true, AllowHookFailure: true},
		{Kind: worktree.ActionJoinDelete, DeleteBranch: false},
		{Kind: worktree.ActionJoinDelete, DeleteBranch: true},
		{Kind: worktree.ActionFinalizeDeleteOk},
		{Kind: worktree.ActionFinalizeDeleteFail},
		{Kind: worktree.ActionRetryFinalizeDeleteOk},
		{Kind: worktree.ActionRecoverToActive},
		{Kind: worktree.ActionStartupReconcile, DiskStillExists: false},
		{Kind: worktree.ActionStartupReconcile, DiskStillExists: true},
	}
	return actions
}

// --- Lean theorem seam tests (11/11 public theorems) ---

// Guards Lean theorem: init_invariant
func TestTheoremInitInvariant(t *testing.T) {
	s := worktree.NewState()
	if err := worktree.CheckInvariant(s); err != nil {
		t.Fatalf("init state violates invariant: %v", err)
	}
	if s.Status != worktree.StatusCreating || !s.DiskPresent || !s.StructuredSessionsVerifiable || !s.ArchiveHookPassed || !s.CheckoutIdentityValid {
		t.Fatalf("unexpected init state: %+v", s)
	}
	if worktree.LiveChildren(s) != 0 || worktree.AllLiveResources(s) != 0 {
		t.Fatalf("expected zero live resources at init: %+v", s)
	}
}

// Guards Lean theorem: step_preserves_invariant
func TestTheoremStepPreservesInvariant(t *testing.T) {
	seeds := []worktree.State{
		worktree.NewState(),
		{Status: worktree.StatusCreating, DiskPresent: false, StructuredSessionsVerifiable: true, ArchiveHookPassed: true, CheckoutIdentityValid: true},
		{Status: worktree.StatusActive, DiskPresent: true, StructuredSessionsVerifiable: true, ArchiveHookPassed: true, CheckoutIdentityValid: true},
		{Status: worktree.StatusActive, LivePtys: 1, LiveBrowsers: 1, StructuredSessionsLive: 1, DiskPresent: true, IsPinned: true, ArchiveHookPassed: false, StructuredSessionsVerifiable: false, CheckoutIdentityValid: false},
		{Status: worktree.StatusDraining, DiskPresent: true, AcceptedDeleteBranch: ptrBool(true), StructuredSessionsVerifiable: true, ArchiveHookPassed: true, CheckoutIdentityValid: true},
		{Status: worktree.StatusDraining, LivePtys: 1, LiveBrowsers: 1, StructuredSessionsLive: 1, DiskPresent: true, AcceptedDeleteBranch: ptrBool(false), StructuredSessionsVerifiable: false, CheckoutIdentityValid: false},
		{Status: worktree.StatusArchivedCheckout, DiskPresent: false, ArchivedBranch: ptrUint64(99), StructuredSessionsVerifiable: true, ArchiveHookPassed: true, CheckoutIdentityValid: true},
		{Status: worktree.StatusDeleteFailed, DiskPresent: true, StructuredSessionsVerifiable: true, ArchiveHookPassed: true, CheckoutIdentityValid: true},
		{Status: worktree.StatusDeleteFailed, DiskPresent: true, AcceptedDeleteBranch: ptrBool(true), StructuredSessionsVerifiable: false, CheckoutIdentityValid: false},
		{Status: worktree.StatusDeleted, DiskPresent: false, StructuredSessionsVerifiable: true, ArchiveHookPassed: true, CheckoutIdentityValid: true},
	}

	for i, s := range seeds {
		if err := worktree.CheckInvariant(s); err != nil {
			t.Fatalf("seed %d violates invariant: %v (%+v)", i, err, s)
		}
		for _, a := range allActions() {
			next, err := worktree.Step(s, a)
			if err != nil {
				continue
			}
			if invErr := worktree.CheckInvariant(next); invErr != nil {
				t.Fatalf("seed %d + action %+v produced invalid state %+v: %v", i, a, next, invErr)
			}
		}
	}
}

// Guards Lean theorem: delete_without_force_rejects_active_children
func TestTheoremDeleteWithoutForceRejectsActiveChildren(t *testing.T) {
	cases := []struct {
		name     string
		ptys     uint64
		browsers uint64
	}{
		{"live_pty", 1, 0},
		{"live_browser", 0, 1},
		{"both_live", 2, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := worktree.State{
				Status:                       worktree.StatusActive,
				LivePtys:                     tc.ptys,
				LiveBrowsers:                 tc.browsers,
				DiskPresent:                  true,
				StructuredSessionsVerifiable: true,
				ArchiveHookPassed:            true,
				CheckoutIdentityValid:        true,
			}
			_, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionRequestDelete, Force: false})
			if !errors.Is(err, worktree.ErrActiveChildren) {
				t.Fatalf("got err=%v, want ErrActiveChildren", err)
			}
		})
	}
}

// Guards Lean theorem: no_spawn_when_not_active
func TestTheoremNoSpawnWhenNotActive(t *testing.T) {
	for _, st := range allStatuses() {
		if st == worktree.StatusActive {
			continue
		}
		s := worktree.NewState()
		s.Status = st
		if _, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionSpawnPty}); !errors.Is(err, worktree.ErrInvalidState) {
			t.Fatalf("status=%s spawnPty err=%v, want ErrInvalidState", st, err)
		}
		if _, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionOpenBrowser}); !errors.Is(err, worktree.ErrInvalidState) {
			t.Fatalf("status=%s openBrowser err=%v, want ErrInvalidState", st, err)
		}
	}
}

// Guards Lean theorem: no_finalize_delete_with_live_children
func TestTheoremNoFinalizeDeleteWithLiveChildren(t *testing.T) {
	for _, tc := range []struct {
		ptys, browsers uint64
	}{{1, 0}, {0, 1}, {1, 2}} {
		s := worktree.State{
			Status:                       worktree.StatusDraining,
			LivePtys:                     tc.ptys,
			LiveBrowsers:                 tc.browsers,
			DiskPresent:                  true,
			AcceptedDeleteBranch:         ptrBool(false),
			StructuredSessionsVerifiable: true,
			CheckoutIdentityValid:        true,
		}
		_, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionFinalizeDeleteOk})
		if !errors.Is(err, worktree.ErrActiveChildren) {
			t.Fatalf("ptys=%d browsers=%d got err=%v, want ErrActiveChildren", tc.ptys, tc.browsers, err)
		}
	}
}

// Guards Lean theorem: no_orphan_under_terminal_worktree
func TestTheoremNoOrphanUnderTerminalWorktree(t *testing.T) {
	traces := [][]worktree.Action{
		{{Kind: worktree.ActionFailCreate}},
		{{Kind: worktree.ActionFinishCreate}, {Kind: worktree.ActionSpawnPty}, {Kind: worktree.ActionRequestDelete, Force: true}, {Kind: worktree.ActionExitPty}, {Kind: worktree.ActionFinalizeDeleteOk}},
		{{Kind: worktree.ActionFinishCreate}, {Kind: worktree.ActionRequestDelete, Force: false}, {Kind: worktree.ActionFinalizeDeleteFail}, {Kind: worktree.ActionRetryFinalizeDeleteOk}},
		{{Kind: worktree.ActionFinishCreate}, {Kind: worktree.ActionSpawnPty}, {Kind: worktree.ActionStartupReconcile, DiskStillExists: false}},
	}
	for i, tr := range traces {
		s, err := worktree.RunTrace(worktree.NewState(), tr)
		if err != nil {
			t.Fatalf("trace %d failed: %v", i, err)
		}
		if s.Status != worktree.StatusDeleted {
			t.Fatalf("trace %d ended in %s, want deleted", i, s.Status)
		}
		if worktree.LiveChildren(s) != 0 || worktree.AllLiveResources(s) != 0 || s.DiskPresent {
			t.Fatalf("trace %d left orphans or disk state: %+v", i, s)
		}
	}
}

// Guards Lean theorem: protected_worktree_rejects_non_forced_delete
func TestTheoremProtectedWorktreeRejectsNonForcedDelete(t *testing.T) {
	for _, tc := range []struct {
		name     string
		isPinned bool
		isMain   bool
	}{
		{"pinned", true, false},
		{"main", false, true},
		{"both", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := worktree.State{
				Status:                       worktree.StatusActive,
				DiskPresent:                  true,
				IsPinned:                     tc.isPinned,
				IsMainWorktree:               tc.isMain,
				StructuredSessionsVerifiable: true,
				ArchiveHookPassed:            true,
				CheckoutIdentityValid:        true,
			}
			if _, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionRequestDelete, Force: false}); !errors.Is(err, worktree.ErrProtectedWorktree) {
				t.Fatalf("requestDelete(false) err=%v, want ErrProtectedWorktree", err)
			}
			if _, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionArchiveCheckout, BranchID: 7}); !errors.Is(err, worktree.ErrProtectedWorktree) {
				t.Fatalf("archiveCheckout err=%v, want ErrProtectedWorktree", err)
			}
		})
	}
}

// Guards Lean theorem: archive_hook_gate_blocks_drain
func TestTheoremArchiveHookGateBlocksDrain(t *testing.T) {
	for _, force := range []bool{false, true} {
		for _, delBranch := range []bool{false, true} {
			s := worktree.State{
				Status:                       worktree.StatusActive,
				DiskPresent:                  true,
				ArchiveHookPassed:            false,
				StructuredSessionsVerifiable: true,
				CheckoutIdentityValid:        true,
			}
			_, err := worktree.Step(s, worktree.Action{
				Kind:             worktree.ActionRequestDeleteWith,
				Force:            force,
				DeleteBranch:     delBranch,
				AllowHookFailure: false,
			})
			if !errors.Is(err, worktree.ErrArchiveHookFailed) {
				t.Fatalf("force=%t delBranch=%t err=%v, want ErrArchiveHookFailed", force, delBranch, err)
			}
			next, err := worktree.Step(s, worktree.Action{
				Kind:             worktree.ActionRequestDeleteWith,
				Force:            force,
				DeleteBranch:     delBranch,
				AllowHookFailure: true,
			})
			if err != nil || next.Status != worktree.StatusDraining {
				t.Fatalf("override failed: next=%+v err=%v", next, err)
			}
		}
	}
}

// Guards Lean theorem: branch_choice_conflict_rejected
func TestTheoremBranchChoiceConflictRejected(t *testing.T) {
	for _, accepted := range []bool{false, true} {
		s := worktree.State{
			Status:                       worktree.StatusDraining,
			DiskPresent:                  true,
			AcceptedDeleteBranch:         ptrBool(accepted),
			StructuredSessionsVerifiable: true,
			CheckoutIdentityValid:        true,
		}
		if _, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionJoinDelete, DeleteBranch: !accepted}); !errors.Is(err, worktree.ErrBranchChoiceConflict) {
			t.Fatalf("accepted=%t requested=%t err=%v, want ErrBranchChoiceConflict", accepted, !accepted, err)
		}
		if _, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionJoinDelete, DeleteBranch: accepted}); err != nil {
			t.Fatalf("matching join rejected: %v", err)
		}
	}
}

// Guards Lean theorem: checkout_identity_fence_blocks_finalize
func TestTheoremCheckoutIdentityFenceBlocksFinalize(t *testing.T) {
	s := worktree.State{
		Status:                       worktree.StatusDraining,
		DiskPresent:                  true,
		AcceptedDeleteBranch:         ptrBool(false),
		StructuredSessionsVerifiable: true,
		CheckoutIdentityValid:        false,
	}
	_, err := worktree.Step(s, worktree.Action{Kind: worktree.ActionFinalizeDeleteOk})
	if !errors.Is(err, worktree.ErrCheckoutIdentityMismatch) {
		t.Fatalf("err=%v, want ErrCheckoutIdentityMismatch", err)
	}
}

// Guards Lean theorem: structured_session_refusal_blocks_finalize
func TestTheoremStructuredSessionRefusalBlocksFinalize(t *testing.T) {
	unver := worktree.State{
		Status:                       worktree.StatusDraining,
		DiskPresent:                  true,
		AcceptedDeleteBranch:         ptrBool(false),
		StructuredSessionsVerifiable: false,
		CheckoutIdentityValid:        true,
	}
	_, err := worktree.Step(unver, worktree.Action{Kind: worktree.ActionFinalizeDeleteOk})
	var refErr *worktree.StructuredSessionRefusedError
	if !errors.As(err, &refErr) || refErr.Observation != worktree.ObservationUnverifiable {
		t.Fatalf("got err=%v, want StructuredSessionRefusedError(unverifiable)", err)
	}
	if !errors.Is(err, contracts.ErrStructuredTeardownRefused) {
		t.Fatalf("expected unwrap to contracts.ErrStructuredTeardownRefused, got %v", err)
	}

	live := worktree.State{
		Status:                       worktree.StatusDraining,
		DiskPresent:                  true,
		AcceptedDeleteBranch:         ptrBool(false),
		StructuredSessionsVerifiable: true,
		StructuredSessionsLive:       2,
		CheckoutIdentityValid:        true,
	}
	_, err = worktree.Step(live, worktree.Action{Kind: worktree.ActionFinalizeDeleteOk})
	refErr = nil
	if !errors.As(err, &refErr) || refErr.Observation != worktree.ObservationLive {
		t.Fatalf("got err=%v, want StructuredSessionRefusedError(live)", err)
	}
}

// --- All 6 non-vacuity witnesses from formal/WorktreeLifecycle.lean ---

func TestNonVacuityWitnesses(t *testing.T) {
	// Witness 1: Happy force-drain
	s1, err := worktree.RunTrace(worktree.NewState(), []worktree.Action{
		{Kind: worktree.ActionFinishCreate},
		{Kind: worktree.ActionSpawnPty},
		{Kind: worktree.ActionOpenBrowser},
		{Kind: worktree.ActionRequestDelete, Force: true},
		{Kind: worktree.ActionExitPty},
		{Kind: worktree.ActionCloseBrowser},
		{Kind: worktree.ActionFinalizeDeleteOk},
	})
	if err != nil {
		t.Fatalf("witness 1: %v", err)
	}
	if s1.Status != worktree.StatusDeleted || s1.LivePtys != 0 || s1.LiveBrowsers != 0 || s1.DiskPresent || s1.AcceptedDeleteBranch != nil {
		t.Fatalf("witness 1 unexpected: %+v", s1)
	}

	// Witness 2: Archive checkout keeping branch metadata, then restore
	arch, err := worktree.RunTrace(worktree.NewState(), []worktree.Action{
		{Kind: worktree.ActionFinishCreate},
		{Kind: worktree.ActionArchiveCheckout, BranchID: 42},
	})
	if err != nil {
		t.Fatalf("witness 2 archive: %v", err)
	}
	if arch.Status != worktree.StatusArchivedCheckout || arch.DiskPresent || arch.ArchivedBranch == nil || *arch.ArchivedBranch != 42 {
		t.Fatalf("witness 2 archive unexpected: %+v", arch)
	}
	rest, err := worktree.Step(arch, worktree.Action{Kind: worktree.ActionRestoreArchived})
	if err != nil {
		t.Fatalf("witness 2 restore: %v", err)
	}
	if rest.Status != worktree.StatusActive || !rest.DiskPresent || rest.ArchivedBranch != nil {
		t.Fatalf("witness 2 restore unexpected: %+v", rest)
	}

	// Witness 3: Archive-hook gate refuses drain until overridden
	hookFail, err := worktree.RunTrace(worktree.NewState(), []worktree.Action{
		{Kind: worktree.ActionFinishCreate},
		{Kind: worktree.ActionSetArchiveHookResult, Passed: false},
	})
	if err != nil {
		t.Fatalf("witness 3 setup: %v", err)
	}
	if _, err := worktree.Step(hookFail, worktree.Action{Kind: worktree.ActionRequestDelete, Force: true}); !errors.Is(err, worktree.ErrArchiveHookFailed) {
		t.Fatalf("witness 3 refused got %v, want ErrArchiveHookFailed", err)
	}
	overridden, err := worktree.Step(hookFail, worktree.Action{Kind: worktree.ActionRequestDeleteWith, Force: true, DeleteBranch: false, AllowHookFailure: true})
	if err != nil || overridden.Status != worktree.StatusDraining || overridden.AcceptedDeleteBranch == nil || *overridden.AcceptedDeleteBranch != false {
		t.Fatalf("witness 3 override unexpected: state=%+v err=%v", overridden, err)
	}

	// Witness 4: Two-phase acceptance rejects conflicting deleteBranch, allows matching join
	draining, err := worktree.RunTrace(worktree.NewState(), []worktree.Action{
		{Kind: worktree.ActionFinishCreate},
		{Kind: worktree.ActionRequestDeleteWith, Force: false, DeleteBranch: true, AllowHookFailure: false},
	})
	if err != nil {
		t.Fatalf("witness 4 setup: %v", err)
	}
	if _, err := worktree.Step(draining, worktree.Action{Kind: worktree.ActionJoinDelete, DeleteBranch: false}); !errors.Is(err, worktree.ErrBranchChoiceConflict) {
		t.Fatalf("witness 4 conflict got %v", err)
	}
	joined, err := worktree.Step(draining, worktree.Action{Kind: worktree.ActionJoinDelete, DeleteBranch: true})
	if err != nil || joined.Status != worktree.StatusDraining || joined.AcceptedDeleteBranch == nil || !*joined.AcceptedDeleteBranch {
		t.Fatalf("witness 4 join unexpected: state=%+v err=%v", joined, err)
	}

	// Witness 5: Crash during Draining -> StartupReconciler resumes Draining -> FinalizeDeleteOk
	w5, err := worktree.RunTrace(worktree.NewState(), []worktree.Action{
		{Kind: worktree.ActionFinishCreate},
		{Kind: worktree.ActionSpawnPty},
		{Kind: worktree.ActionRequestDelete, Force: true},
		{Kind: worktree.ActionStartupReconcile, DiskStillExists: true},
		{Kind: worktree.ActionFinalizeDeleteOk},
	})
	if err != nil {
		t.Fatalf("witness 5: %v", err)
	}
	if w5.Status != worktree.StatusDeleted || w5.LivePtys != 0 || w5.LiveBrowsers != 0 || w5.DiskPresent {
		t.Fatalf("witness 5 unexpected: %+v", w5)
	}

	// Witness 6: Checkout identity fence fails closed on finalizeDeleteOk
	w6, err := worktree.RunTrace(worktree.NewState(), []worktree.Action{
		{Kind: worktree.ActionFinishCreate},
		{Kind: worktree.ActionRequestDelete, Force: false},
		{Kind: worktree.ActionSetCheckoutIdentityValid, Valid: false},
	})
	if err != nil {
		t.Fatalf("witness 6 setup: %v", err)
	}
	if _, err := worktree.Step(w6, worktree.Action{Kind: worktree.ActionFinalizeDeleteOk}); !errors.Is(err, worktree.ErrCheckoutIdentityMismatch) {
		t.Fatalf("witness 6 got %v, want ErrCheckoutIdentityMismatch", err)
	}
}

// --- Production seam tests ---

func TestRunArchiveHookGate(t *testing.T) {
	ctx := context.Background()
	wt := contracts.WorktreeRecord{ID: "wt-1", Path: "/tmp/wt-1"}

	// nil runner passes
	if ov, err := worktree.RunArchiveHookGate(ctx, wt, nil, false); err != nil || ov != nil {
		t.Fatalf("nil runner = (%+v, %v), want (nil, nil)", ov, err)
	}

	// success passes
	passRunner := func(context.Context, contracts.WorktreeRecord) (worktree.ArchiveHookResult, error) {
		return worktree.ArchiveHookResult{Success: true}, nil
	}
	if ov, err := worktree.RunArchiveHookGate(ctx, wt, passRunner, false); err != nil || ov != nil {
		t.Fatalf("pass runner = (%+v, %v), want (nil, nil)", ov, err)
	}

	// failure without override fails closed
	failRunner := func(context.Context, contracts.WorktreeRecord) (worktree.ArchiveHookResult, error) {
		return worktree.ArchiveHookResult{Success: false, ExitCode: 2, Output: "dirty cache"}, nil
	}
	if _, err := worktree.RunArchiveHookGate(ctx, wt, failRunner, false); !errors.Is(err, worktree.ErrArchiveHookFailed) {
		t.Fatalf("fail runner err=%v, want ErrArchiveHookFailed", err)
	}

	// failure with override returns override
	ov, err := worktree.RunArchiveHookGate(ctx, wt, failRunner, true)
	if err != nil || ov == nil || !ov.Overridden || ov.ExitCode != 2 {
		t.Fatalf("override = (%+v, %v), want overridden exit=2", ov, err)
	}

	// runner error fails closed unless overridden
	errRunner := func(context.Context, contracts.WorktreeRecord) (worktree.ArchiveHookResult, error) {
		return worktree.ArchiveHookResult{TimedOut: true}, errors.New("hook timed out")
	}
	if _, err := worktree.RunArchiveHookGate(ctx, wt, errRunner, false); !errors.Is(err, worktree.ErrArchiveHookFailed) {
		t.Fatalf("err runner err=%v, want ErrArchiveHookFailed", err)
	}
}

func TestReadStructuredSessionTeardownRefusal(t *testing.T) {
	if r, ok := worktree.ReadStructuredSessionTeardownRefusal(map[string]any{
		"kind":        worktree.StructuredSessionTeardownRefusalKind,
		"observation": "live",
	}); !ok || r.Observation != worktree.ObservationLive {
		t.Fatalf("expected live refusal, got (%+v, %t)", r, ok)
	}
	if r, ok := worktree.ReadStructuredSessionTeardownRefusal(map[string]any{
		"kind":        worktree.StructuredSessionTeardownRefusalKind,
		"observation": "unverifiable",
	}); !ok || r.Observation != worktree.ObservationUnverifiable {
		t.Fatalf("expected unverifiable refusal, got (%+v, %t)", r, ok)
	}
	for _, bad := range []map[string]any{
		nil,
		{"kind": "other", "observation": "live"},
		{"kind": worktree.StructuredSessionTeardownRefusalKind, "observation": "maybe"},
		{"kind": worktree.StructuredSessionTeardownRefusalKind},
	} {
		if _, ok := worktree.ReadStructuredSessionTeardownRefusal(bad); ok {
			t.Fatalf("expected invalid refusal %v to fail strict decode", bad)
		}
	}
}

func TestVerifyCheckoutIdentity(t *testing.T) {
	dir := t.TempDir()
	ident, err := worktree.DefaultIdentityProbe(dir)
	if err != nil {
		t.Fatalf("probe failed: %v", err)
	}
	ok, err := worktree.VerifyCheckoutIdentity(dir, ident)
	if err != nil || !ok {
		t.Fatalf("expected identity match, got (%t, %v)", ok, err)
	}

	// Wrong inode fails closed
	badInode := ident
	badInode.Inode++
	if ok, err := worktree.VerifyCheckoutIdentity(dir, badInode); ok || !errors.Is(err, worktree.ErrCheckoutIdentityMismatch) {
		t.Fatalf("expected mismatch on inode, got (%t, %v)", ok, err)
	}

	// Wrong path fails closed
	otherDir := t.TempDir()
	if ok, err := worktree.VerifyCheckoutIdentity(otherDir, ident); ok || !errors.Is(err, worktree.ErrCheckoutIdentityMismatch) {
		t.Fatalf("expected mismatch on path, got (%t, %v)", ok, err)
	}

	// Missing directory fails closed
	if ok, err := worktree.VerifyCheckoutIdentity(filepath.Join(dir, "missing"), ident); ok || !errors.Is(err, worktree.ErrCheckoutIdentityMismatch) {
		t.Fatalf("expected mismatch on missing dir, got (%t, %v)", ok, err)
	}

	// Regular file fails closed
	f := filepath.Join(dir, "file")
	if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if ok, err := worktree.VerifyCheckoutIdentity(f, ident); ok || !errors.Is(err, worktree.ErrCheckoutIdentityMismatch) {
		t.Fatalf("expected mismatch on non-dir, got (%t, %v)", ok, err)
	}
}

func TestManagerLifecycleArchiveRestoreAndPersistenceRollback(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	var events atomic.Int64
	sink := contracts.EventSinkFunc[worktree.Event](func(ev worktree.Event) bool {
		events.Add(1)
		return true
	})
	mgr := worktree.NewManager(worktree.WithStore(store), worktree.WithEventSink(sink))

	dir := t.TempDir()
	rec, err := mgr.Create(ctx, "wt-1", dir, "feat/alpha")
	if err != nil || rec.Status != contracts.WorktreeCreating {
		t.Fatalf("Create = (%+v, %v)", rec, err)
	}
	rec, err = mgr.FinishCreate(ctx, "wt-1")
	if err != nil || rec.Status != contracts.WorktreeActive {
		t.Fatalf("FinishCreate = (%+v, %v)", rec, err)
	}

	// Persistence failure must fail closed and leave in-memory state unchanged.
	store.setFail(errors.New("disk full"))
	if err := mgr.SpawnPty(ctx, "wt-1"); err == nil {
		t.Fatal("expected Save error to abort SpawnPty")
	}
	if st, _ := mgr.GetState("wt-1"); st.LivePtys != 0 {
		t.Fatalf("expected livePtys to stay 0 after failed persist, got %d", st.LivePtys)
	}
	store.setFail(nil)

	// Archive checkout retains branch metadata and restores cleanly.
	rec, err = mgr.ArchiveCheckout(ctx, "wt-1", 101)
	if err != nil || rec.Status != contracts.WorktreeArchivedCheckout || rec.ArchivedBranch != "feat/alpha" {
		t.Fatalf("ArchiveCheckout = (%+v, %v)", rec, err)
	}
	// Spawn rejected while archived.
	if err := mgr.SpawnPty(ctx, "wt-1"); !errors.Is(err, worktree.ErrInvalidState) {
		t.Fatalf("expected ErrInvalidState spawning under archived, got %v", err)
	}

	restoredDir := t.TempDir()
	rec, err = mgr.RestoreArchived(ctx, "wt-1", restoredDir)
	if err != nil || rec.Status != contracts.WorktreeActive || rec.Branch != "feat/alpha" || rec.ArchivedBranch != "" || rec.Path != restoredDir {
		t.Fatalf("RestoreArchived = (%+v, %v)", rec, err)
	}

	// Record deleteFailed -> recoverToActive -> requestDelete -> finalizeDelete
	if _, err := mgr.RequestDelete(ctx, contracts.WorktreeDeleteRequest{WorktreeID: "wt-1", DeleteBranch: true}); err != nil {
		t.Fatalf("RequestDelete: %v", err)
	}
	if err := mgr.FinalizeDeleteFail(ctx, "wt-1"); err != nil {
		t.Fatalf("FinalizeDeleteFail: %v", err)
	}
	if err := mgr.RecoverToActive(ctx, "wt-1"); err != nil {
		t.Fatalf("RecoverToActive: %v", err)
	}
	if _, err := mgr.RequestDelete(ctx, contracts.WorktreeDeleteRequest{WorktreeID: "wt-1", DeleteBranch: false}); err != nil {
		t.Fatalf("second RequestDelete: %v", err)
	}
	// Invalid identity fence blocks finalize.
	if err := mgr.FinalizeDelete(ctx, "wt-1", false); !errors.Is(err, worktree.ErrCheckoutIdentityMismatch) {
		t.Fatalf("FinalizeDelete(false) err=%v, want ErrCheckoutIdentityMismatch", err)
	}
	if err := mgr.FinalizeDelete(ctx, "wt-1", true); err != nil {
		t.Fatalf("FinalizeDelete(true): %v", err)
	}
	if rec, _ = mgr.Get("wt-1"); rec.Status != contracts.WorktreeDeleted {
		t.Fatalf("final status=%s, want deleted", rec.Status)
	}
	if events.Load() == 0 || store.saveCount() == 0 {
		t.Fatalf("expected events (%d) and saves (%d) > 0", events.Load(), store.saveCount())
	}
}

func TestManagerConcurrentJoinDeleteAndHostIsolation(t *testing.T) {
	ctx := context.Background()
	mgr := worktree.NewManager(worktree.WithHostID("host-a"))
	if _, err := mgr.Create(ctx, "wt-race", "/tmp/wt-race", "main"); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.FinishCreate(ctx, "wt-race"); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.RequestDelete(ctx, contracts.WorktreeDeleteRequest{
		WorktreeID:   "wt-race",
		DeleteBranch: true,
	}); err != nil {
		t.Fatal(err)
	}

	// Host-local settlement check: another host cannot join.
	if _, ok := mgr.SettlementFor("host-b", "wt-race"); ok {
		t.Fatal("expected foreign host lookup to return false")
	}
	settle, ok := mgr.SettlementFor("host-a", "wt-race")
	if !ok {
		t.Fatal("expected local settlement to exist")
	}

	const workers = 32
	var wg sync.WaitGroup
	var conflicts atomic.Int32
	var matched atomic.Int32

	for i := 0; i < workers; i++ {
		wg.Add(1)
		wantBranch := i%2 == 0
		go func(db bool) {
			defer wg.Done()
			err := settle.Join(db)
			if db {
				if err != nil {
					t.Errorf("matching join(true) failed: %v", err)
				} else {
					matched.Add(1)
				}
			} else {
				if !errors.Is(err, worktree.ErrBranchChoiceConflict) {
					t.Errorf("conflicting join(false) got err=%v, want ErrBranchChoiceConflict", err)
				} else {
					conflicts.Add(1)
				}
			}
		}(wantBranch)
	}
	wg.Wait()

	if matched.Load() != workers/2 || conflicts.Load() != workers/2 {
		t.Fatalf("matched=%d conflicts=%d, want %d each", matched.Load(), conflicts.Load(), workers/2)
	}

	// Finalize resolves the settlement waiters.
	waitDone := make(chan error, 1)
	go func() { waitDone <- settle.Wait(ctx) }()
	if err := mgr.FinalizeDelete(ctx, "wt-race", true); err != nil {
		t.Fatal(err)
	}
	if err := <-waitDone; err != nil {
		t.Fatalf("settlement.Wait returned %v, want nil", err)
	}
}

func TestManagerArchiveHookGateAbortsDrain(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	var hookCalls atomic.Int32
	mgr := worktree.NewManager(
		worktree.WithStore(store),
		worktree.WithArchiveHookRunner(func(context.Context, contracts.WorktreeRecord) (worktree.ArchiveHookResult, error) {
			hookCalls.Add(1)
			return worktree.ArchiveHookResult{Success: false, ExitCode: 1, Output: "hook failed"}, nil
		}),
	)
	if _, err := mgr.Create(ctx, "wt-hook", "/tmp/wt-hook", "feat/h"); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.FinishCreate(ctx, "wt-hook"); err != nil {
		t.Fatal(err)
	}

	// Without AllowHookFailure, drain is aborted and worktree remains active.
	_, err := mgr.RequestDelete(ctx, contracts.WorktreeDeleteRequest{WorktreeID: "wt-hook", Force: true, AllowHookFailure: false})
	if !errors.Is(err, worktree.ErrArchiveHookFailed) {
		t.Fatalf("expected ErrArchiveHookFailed, got %v", err)
	}
	if rec, _ := mgr.Get("wt-hook"); rec.Status != contracts.WorktreeActive {
		t.Fatalf("expected active after refused hook, got %s", rec.Status)
	}

	// Protected worktree short-circuits before executing hook.
	if err := mgr.SetProtection(ctx, "wt-hook", true, false); err != nil {
		t.Fatal(err)
	}
	before := hookCalls.Load()
	if _, err := mgr.RequestDelete(ctx, contracts.WorktreeDeleteRequest{WorktreeID: "wt-hook", Force: false, AllowHookFailure: true}); !errors.Is(err, worktree.ErrProtectedWorktree) {
		t.Fatalf("expected ErrProtectedWorktree, got %v", err)
	}
	if hookCalls.Load() != before {
		t.Fatal("archive hook must not run when protection rejects non-forced delete")
	}

	// Explicit AllowHookFailure overrides hook failure even when forced.
	rec, err := mgr.RequestDelete(ctx, contracts.WorktreeDeleteRequest{WorktreeID: "wt-hook", Force: true, DeleteBranch: true, AllowHookFailure: true})
	if err != nil || rec.Status != contracts.WorktreeDraining {
		t.Fatalf("expected draining with AllowHookFailure, got (%+v, %v)", rec, err)
	}
}

func TestStartupReconcilerAllSixStatuses(t *testing.T) {
	cases := []struct {
		name           string
		initial        worktree.State
		diskExists     bool
		wantStatus     worktree.WorktreeStatus
		wantDisk       bool
		wantAccepted   *bool
		wantArchBranch *uint64
	}{
		{
			name:       "creating_disk_exists_becomes_deleteFailed",
			initial:    worktree.State{Status: worktree.StatusCreating, LivePtys: 1, DiskPresent: true, StructuredSessionsVerifiable: true},
			diskExists: true,
			wantStatus: worktree.StatusDeleteFailed,
			wantDisk:   true,
		},
		{
			name:       "creating_disk_missing_becomes_deleted",
			initial:    worktree.State{Status: worktree.StatusCreating, DiskPresent: true, StructuredSessionsVerifiable: true},
			diskExists: false,
			wantStatus: worktree.StatusDeleted,
			wantDisk:   false,
		},
		{
			name:       "active_disk_exists_clears_children",
			initial:    worktree.State{Status: worktree.StatusActive, LivePtys: 3, LiveBrowsers: 2, StructuredSessionsLive: 1, DiskPresent: true, StructuredSessionsVerifiable: true},
			diskExists: true,
			wantStatus: worktree.StatusActive,
			wantDisk:   true,
		},
		{
			name:       "active_disk_missing_becomes_deleted",
			initial:    worktree.State{Status: worktree.StatusActive, LivePtys: 1, DiskPresent: true, StructuredSessionsVerifiable: true},
			diskExists: false,
			wantStatus: worktree.StatusDeleted,
			wantDisk:   false,
		},
		{
			name:         "draining_disk_exists_retains_true",
			initial:      worktree.State{Status: worktree.StatusDraining, LivePtys: 2, DiskPresent: true, AcceptedDeleteBranch: ptrBool(true), StructuredSessionsVerifiable: true},
			diskExists:   true,
			wantStatus:   worktree.StatusDraining,
			wantDisk:     true,
			wantAccepted: ptrBool(true),
		},
		{
			name:         "draining_disk_exists_defaults_nil_to_false",
			initial:      worktree.State{Status: worktree.StatusDraining, DiskPresent: true, AcceptedDeleteBranch: nil, StructuredSessionsVerifiable: true},
			diskExists:   true,
			wantStatus:   worktree.StatusDraining,
			wantDisk:     true,
			wantAccepted: ptrBool(false),
		},
		{
			name:       "draining_disk_missing_becomes_deleted",
			initial:    worktree.State{Status: worktree.StatusDraining, DiskPresent: true, AcceptedDeleteBranch: ptrBool(true), StructuredSessionsVerifiable: true},
			diskExists: false,
			wantStatus: worktree.StatusDeleted,
			wantDisk:   false,
		},
		{
			name:           "archived_with_branch_stays_archived",
			initial:        worktree.State{Status: worktree.StatusArchivedCheckout, DiskPresent: false, ArchivedBranch: ptrUint64(55), StructuredSessionsVerifiable: true},
			diskExists:     true, // ignored when archived with branch metadata
			wantStatus:     worktree.StatusArchivedCheckout,
			wantDisk:       false,
			wantArchBranch: ptrUint64(55),
		},
		{
			name:       "archived_without_branch_becomes_deleted",
			initial:    worktree.State{Status: worktree.StatusArchivedCheckout, DiskPresent: false, ArchivedBranch: nil, StructuredSessionsVerifiable: true},
			diskExists: false,
			wantStatus: worktree.StatusDeleted,
			wantDisk:   false,
		},
		{
			name:       "deleteFailed_disk_exists_stays_deleteFailed",
			initial:    worktree.State{Status: worktree.StatusDeleteFailed, LivePtys: 1, DiskPresent: true, StructuredSessionsVerifiable: true},
			diskExists: true,
			wantStatus: worktree.StatusDeleteFailed,
			wantDisk:   true,
		},
		{
			name:       "deleteFailed_disk_missing_becomes_deleted",
			initial:    worktree.State{Status: worktree.StatusDeleteFailed, DiskPresent: true, StructuredSessionsVerifiable: true},
			diskExists: false,
			wantStatus: worktree.StatusDeleted,
			wantDisk:   false,
		},
		{
			name:       "deleted_stays_deleted",
			initial:    worktree.State{Status: worktree.StatusDeleted, LivePtys: 2, DiskPresent: true, AcceptedDeleteBranch: ptrBool(true), StructuredSessionsVerifiable: true},
			diskExists: true,
			wantStatus: worktree.StatusDeleted,
			wantDisk:   false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMemStore()
			snap := worktree.Snapshot{
				ID:    tc.name,
				Path:  "/fake/" + tc.name,
				State: tc.initial,
			}
			if err := store.Save(context.Background(), snap); err != nil {
				t.Fatal(err)
			}
			mgr := worktree.NewManager(worktree.WithStore(store))
			rec := worktree.NewReconciler(mgr, store, func(string) (bool, error) {
				return tc.diskExists, nil
			})
			if err := rec.Run(context.Background(), store); err != nil {
				t.Fatalf("Reconciler.Run failed: %v", err)
			}
			got, err := mgr.GetState(tc.name)
			if err != nil {
				t.Fatal(err)
			}
			if got.Status != tc.wantStatus || got.DiskPresent != tc.wantDisk {
				t.Fatalf("got status=%s disk=%t, want status=%s disk=%t", got.Status, got.DiskPresent, tc.wantStatus, tc.wantDisk)
			}
			if worktree.AllLiveResources(got) != 0 {
				t.Fatalf("expected all live resources cleared, got %+v", got)
			}
			if (got.AcceptedDeleteBranch == nil) != (tc.wantAccepted == nil) ||
				(got.AcceptedDeleteBranch != nil && *got.AcceptedDeleteBranch != *tc.wantAccepted) {
				t.Fatalf("acceptedDeleteBranch got=%v want=%v", got.AcceptedDeleteBranch, tc.wantAccepted)
			}
			if (got.ArchivedBranch == nil) != (tc.wantArchBranch == nil) ||
				(got.ArchivedBranch != nil && *got.ArchivedBranch != *tc.wantArchBranch) {
				t.Fatalf("archivedBranch got=%v want=%v", got.ArchivedBranch, tc.wantArchBranch)
			}
			if err := worktree.CheckInvariant(got); err != nil {
				t.Fatalf("reconciled state violated invariant: %v", err)
			}
			// Post-crash draining worktrees must expose a fenced settlement.
			if tc.wantStatus == worktree.StatusDraining {
				settle, ok := mgr.SettlementFor(worktree.DefaultHostID, tc.name)
				if !ok {
					t.Fatal("expected post-reconcile settlement for draining worktree")
				}
				if err := settle.Join(!*tc.wantAccepted); !errors.Is(err, worktree.ErrBranchChoiceConflict) {
					t.Fatalf("expected conflict on mismatched post-reconcile join, got %v", err)
				}
			}
		})
	}
}
