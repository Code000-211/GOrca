//go:build leanoracle

package worktree_test

import (
	"errors"
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
	"github.com/Code000-211/GORCA/internal/workspace/worktree"
)

func goErrToLeanCode(err error) string {
	if err == nil {
		return ""
	}
	var refErr *worktree.StructuredSessionRefusedError
	if errors.As(err, &refErr) {
		return "structuredSessionRefused:" + string(refErr.Observation)
	}
	switch {
	case errors.Is(err, worktree.ErrInvalidState):
		return "invalidState"
	case errors.Is(err, worktree.ErrActiveChildren):
		return "activeChildren"
	case errors.Is(err, worktree.ErrDiskNotPresent):
		return "diskNotPresent"
	case errors.Is(err, worktree.ErrProtectedWorktree):
		return "protectedWorktree"
	case errors.Is(err, worktree.ErrArchiveHookFailed):
		return "archiveHookFailed"
	case errors.Is(err, worktree.ErrBranchChoiceConflict):
		return "branchChoiceConflict"
	case errors.Is(err, worktree.ErrCheckoutIdentityMismatch):
		return "checkoutIdentityMismatch"
	case errors.Is(err, worktree.ErrNoArchivedBranch):
		return "noArchivedBranch"
	default:
		return "UNKNOWN:" + err.Error()
	}
}

func assertStatesEqual(t *testing.T, step int, gs worktree.State, ls leanoracle.WorktreeState) {
	t.Helper()
	if string(gs.Status) != string(ls.Status) ||
		gs.LivePtys != ls.LivePtys ||
		gs.LiveBrowsers != ls.LiveBrowsers ||
		gs.StructuredSessionsLive != ls.StructuredSessionsLive ||
		gs.StructuredSessionsVerifiable != ls.StructuredSessionsVerifiable ||
		gs.DiskPresent != ls.DiskPresent ||
		gs.IsPinned != ls.IsPinned ||
		gs.IsMainWorktree != ls.IsMainWorktree ||
		gs.ArchiveHookPassed != ls.ArchiveHookPassed ||
		gs.CheckoutIdentityValid != ls.CheckoutIdentityValid {
		t.Fatalf("step %d state mismatch:\n  go:   %+v\n  lean: %+v", step, gs, ls)
	}
	if (gs.ArchivedBranch == nil) != (ls.ArchivedBranch == nil) ||
		(gs.ArchivedBranch != nil && *gs.ArchivedBranch != *ls.ArchivedBranch) {
		t.Fatalf("step %d archivedBranch mismatch: go=%v lean=%v", step, gs.ArchivedBranch, ls.ArchivedBranch)
	}
	if (gs.AcceptedDeleteBranch == nil) != (ls.AcceptedDeleteBranch == nil) ||
		(gs.AcceptedDeleteBranch != nil && *gs.AcceptedDeleteBranch != *ls.AcceptedDeleteBranch) {
		t.Fatalf("step %d acceptedDeleteBranch mismatch: go=%v lean=%v", step, gs.AcceptedDeleteBranch, ls.AcceptedDeleteBranch)
	}
}

func decodeFuzzAction(op, flags byte, branch uint64) (worktree.Action, leanoracle.WorktreeAction) {
	b0 := (flags & 1) != 0
	b1 := (flags & 2) != 0
	b2 := (flags & 4) != 0

	switch op % 22 {
	case 0:
		return worktree.Action{Kind: worktree.ActionFinishCreate},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeFinishCreate}
	case 1:
		return worktree.Action{Kind: worktree.ActionFailCreate},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeFailCreate}
	case 2:
		return worktree.Action{Kind: worktree.ActionSpawnPty},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeSpawnPty}
	case 3:
		return worktree.Action{Kind: worktree.ActionExitPty},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeExitPty}
	case 4:
		return worktree.Action{Kind: worktree.ActionOpenBrowser},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeOpenBrowser}
	case 5:
		return worktree.Action{Kind: worktree.ActionCloseBrowser},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeCloseBrowser}
	case 6:
		return worktree.Action{Kind: worktree.ActionAttachStructuredSession},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeAttachStructuredSession}
	case 7:
		return worktree.Action{Kind: worktree.ActionCloseStructuredSession},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeCloseStructuredSession}
	case 8:
		return worktree.Action{Kind: worktree.ActionSetStructuredSessionsVerifiable, Verifiable: b0},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeSetStructuredSessionsVerifiable, Verifiable: b0}
	case 9:
		return worktree.Action{Kind: worktree.ActionSetProtection, IsPinned: b0, IsMainWorktree: b1},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeSetProtection, IsPinned: b0, IsMainWorktree: b1}
	case 10:
		return worktree.Action{Kind: worktree.ActionSetArchiveHookResult, Passed: b0},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeSetArchiveHookResult, Passed: b0}
	case 11:
		return worktree.Action{Kind: worktree.ActionSetCheckoutIdentityValid, Valid: b0},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeSetCheckoutIdentityValid, Valid: b0}
	case 12:
		return worktree.Action{Kind: worktree.ActionArchiveCheckout, BranchID: branch},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeArchiveCheckout, BranchID: branch}
	case 13:
		return worktree.Action{Kind: worktree.ActionRestoreArchived},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeRestoreArchived}
	case 14:
		return worktree.Action{Kind: worktree.ActionRequestDelete, Force: b0},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeRequestDelete, Force: b0}
	case 15:
		return worktree.Action{Kind: worktree.ActionRequestDeleteWith, Force: b0, DeleteBranch: b1, AllowHookFailure: b2},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeRequestDeleteWith, Force: b0, DeleteBranch: b1, AllowHookFailure: b2}
	case 16:
		return worktree.Action{Kind: worktree.ActionJoinDelete, DeleteBranch: b0},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeJoinDelete, DeleteBranch: b0}
	case 17:
		return worktree.Action{Kind: worktree.ActionFinalizeDeleteOk},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeFinalizeDeleteOk}
	case 18:
		return worktree.Action{Kind: worktree.ActionFinalizeDeleteFail},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeFinalizeDeleteFail}
	case 19:
		return worktree.Action{Kind: worktree.ActionRetryFinalizeDeleteOk},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeRetryFinalizeDeleteOk}
	case 20:
		return worktree.Action{Kind: worktree.ActionRecoverToActive},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeRecoverToActive}
	default:
		return worktree.Action{Kind: worktree.ActionStartupReconcile, DiskStillExists: b0},
			leanoracle.WorktreeAction{Kind: leanoracle.WorktreeStartupReconcile, DiskStillExists: b0}
	}
}

func FuzzWorktreeLifecycleOracle(f *testing.F) {
	// Seed covering create -> spawn -> archive-hook -> delete -> join -> reconcile -> finalize.
	f.Add([]byte{
		0, 0, 1,
		2, 0, 2,
		4, 0, 3,
		15, 7, 4,
		16, 1, 5,
		16, 0, 6,
		3, 0, 7,
		5, 0, 8,
		17, 0, 9,
	})
	f.Add([]byte{
		0, 0, 0,
		8, 0, 0,
		12, 0, 42,
		13, 0, 0,
		9, 1, 0,
		14, 0, 0,
		21, 1, 0,
	})

	f.Fuzz(func(t *testing.T, data []byte) {
		gs := worktree.NewState()
		ls, err := leanoracle.InitWorktree()
		if err != nil {
			t.Fatalf("InitWorktree failed: %v", err)
		}
		assertStatesEqual(t, 0, gs, ls)

		for i := 0; i+2 < len(data); i += 3 {
			ga, la := decodeFuzzAction(data[i], data[i+1], uint64(data[i+2]))
			gNext, gErr := worktree.Step(gs, ga)
			lNext, lCode, lErr := leanoracle.StepWorktree(ls, la)
			if lErr != nil {
				t.Fatalf("step %d oracle transport error for %+v: %v", i/3, la, lErr)
			}
			gCode := goErrToLeanCode(gErr)
			if gCode != lCode {
				t.Fatalf("step %d error mismatch on %+v:\n  state=%+v\n  go=%q (%v)\n  lean=%q",
					i/3, ga, gs, gCode, gErr, lCode)
			}
			if gErr == nil {
				gs = gNext
				ls = lNext
				assertStatesEqual(t, i/3, gs, ls)
				if invErr := worktree.CheckInvariant(gs); invErr != nil {
					t.Fatalf("step %d invariant violated after %+v: %v", i/3, ga, invErr)
				}
			}
		}
	})
}
