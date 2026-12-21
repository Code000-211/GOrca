package fs

import (
	"context"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

type fakeWorktreeManager struct {
	deleted   []contracts.WorktreeDeleteRequest
	finalized []string
}

func (f *fakeWorktreeManager) Get(id string) (contracts.WorktreeRecord, error) {
	return contracts.WorktreeRecord{ID: id}, nil
}
func (f *fakeWorktreeManager) Create(ctx context.Context, id, path, branch string) (contracts.WorktreeRecord, error) {
	return contracts.WorktreeRecord{ID: id, Path: path, Branch: branch, Status: contracts.WorktreeActive}, nil
}
func (f *fakeWorktreeManager) RequestDelete(ctx context.Context, req contracts.WorktreeDeleteRequest) (contracts.WorktreeRecord, error) {
	f.deleted = append(f.deleted, req)
	return contracts.WorktreeRecord{ID: req.WorktreeID, Status: contracts.WorktreeDraining}, nil
}
func (f *fakeWorktreeManager) FinalizeDelete(ctx context.Context, id string, checkoutIdentityValid bool) error {
	f.finalized = append(f.finalized, id)
	return nil
}
func (f *fakeWorktreeManager) RetryFinalizeDelete(ctx context.Context, id string, checkoutIdentityValid bool) error {
	return nil
}
func (f *fakeWorktreeManager) RecoverToActive(ctx context.Context, id string) error { return nil }
func (f *fakeWorktreeManager) RestoreArchived(ctx context.Context, id, path string) (contracts.WorktreeRecord, error) {
	return contracts.WorktreeRecord{ID: id, Path: path, Status: contracts.WorktreeActive}, nil
}
func (f *fakeWorktreeManager) StartupReconcile(ctx context.Context) error { return nil }

func TestCleanupEvaluationAndDelegation(t *testing.T) {
	now := time.Now()
	old := now.Add(-10 * 24 * time.Hour)
	recent := now.Add(-1 * time.Hour)

	candidates := []CleanupCandidate{
		{Record: contracts.WorktreeRecord{ID: "wt-ok", Path: "/wt/ok", Branch: "feat/old", Status: contracts.WorktreeActive}, LastActivityAt: old, SizeBytes: 4096},
		{Record: contracts.WorktreeRecord{ID: "wt-pin", Path: "/wt/pin", Status: contracts.WorktreeActive, IsPinned: true}, LastActivityAt: old},
		{Record: contracts.WorktreeRecord{ID: "wt-main", Path: "/wt/main", Status: contracts.WorktreeActive, IsMainWorktree: true}, LastActivityAt: old},
		{Record: contracts.WorktreeRecord{ID: "wt-pty", Path: "/wt/pty", Status: contracts.WorktreeActive, LivePtys: 1}, LastActivityAt: old},
		{Record: contracts.WorktreeRecord{ID: "wt-hold", Path: "/wt/hold", Status: contracts.WorktreeActive}, LastActivityAt: old, ActiveHolds: []string{"approval-1"}},
		{Record: contracts.WorktreeRecord{ID: "wt-dirty", Path: "/wt/dirty", Status: contracts.WorktreeActive}, LastActivityAt: old, Dirty: true},
		{Record: contracts.WorktreeRecord{ID: "wt-new", Path: "/wt/new", Status: contracts.WorktreeActive}, LastActivityAt: recent},
	}

	rules := CleanupRules{
		Enabled:      true,
		MinAge:       24 * time.Hour,
		DeleteBranch: true,
		SkipDirty:    true,
		SkipUnmerged: true,
	}

	mgr := &fakeWorktreeManager{}
	runner := NewCleanupRunner(mgr, func(path string) bool { return path == "/wt/ok" })
	runner.now = func() time.Time { return now }

	// Dry run must not invoke WorktreeManager.
	dryReport, err := runner.Run(context.Background(), rules, candidates, true)
	if err != nil {
		t.Fatalf("dry run failed: %v", err)
	}
	if len(mgr.deleted) != 0 {
		t.Fatalf("dry run must not delete worktrees, got %d", len(mgr.deleted))
	}
	if dryReport.Preview.EligibleCount != 1 || dryReport.Preview.EstimatedReclaimedBytes != 4096 {
		t.Fatalf("unexpected preview totals: %+v", dryReport.Preview)
	}

	wantReasons := map[string]CleanupReason{
		"wt-ok":    ReasonEligible,
		"wt-pin":   ReasonProtectedPinned,
		"wt-main":  ReasonProtectedMainWorktree,
		"wt-pty":   ReasonLivePtys,
		"wt-hold":  ReasonActiveHold,
		"wt-dirty": ReasonDirtyWorktree,
		"wt-new":   ReasonBelowMinAge,
	}
	for _, d := range dryReport.Preview.Decisions {
		if got := d.Reason; got != wantReasons[d.WorktreeID] {
			t.Errorf("worktree %s: got reason %q, want %q", d.WorktreeID, got, wantReasons[d.WorktreeID])
		}
	}

	// Execute run delegates exclusively to WorktreeManager.
	execReport, err := runner.Run(context.Background(), rules, candidates, false)
	if err != nil {
		t.Fatalf("exec run failed: %v", err)
	}
	if execReport.Removed != 1 || len(mgr.deleted) != 1 || mgr.deleted[0].WorktreeID != "wt-ok" || !mgr.deleted[0].DeleteBranch {
		t.Fatalf("unexpected delegation result: report=%+v deleted=%+v", execReport, mgr.deleted)
	}
	if len(mgr.finalized) != 1 || mgr.finalized[0] != "wt-ok" {
		t.Fatalf("expected FinalizeDelete for wt-ok, got %v", mgr.finalized)
	}
}
