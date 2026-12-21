package worktree

import (
	"context"
	"fmt"
)

// Reconciler executes Orca.WorktreeLifecycle.Action.startupReconcile across
// all persisted worktrees at daemon startup, strictly before opening the IPC
// listener (single-threaded startup assumption).
type Reconciler struct {
	Manager   *Manager
	Store     Store
	DiskProbe DiskProbe
}

// NewReconciler creates a crash-recovery Reconciler for mgr.
func NewReconciler(mgr *Manager, store Store, probe DiskProbe) *Reconciler {
	if probe == nil {
		probe = DefaultDiskProbe
	}
	return &Reconciler{
		Manager:   mgr,
		Store:     store,
		DiskProbe: probe,
	}
}

// Run reconciles every persisted worktree in repoStore (falling back to
// r.Store) against live disk state. If no Store is supplied, it reconciles
// in-memory entries currently registered on r.Manager.
//
// Transient live child counts (PTYs, Browsers, structured sessions) are zeroed
// by startupReconcile; disk-present `creating` worktrees become `deleteFailed`;
// disk-present `draining` worktrees stay `draining` and retain their
// `acceptedDeleteBranch` (defaulting nil -> false).
func (r *Reconciler) Run(ctx context.Context, repoStore Store) error {
	store := repoStore
	if store == nil {
		store = r.Store
	}
	probe := r.DiskProbe
	if probe == nil {
		probe = DefaultDiskProbe
	}

	var snapshots []Snapshot
	if store != nil {
		loaded, err := store.LoadAll(ctx)
		if err != nil {
			return err
		}
		snapshots = loaded
	} else if r.Manager != nil {
		r.Manager.mu.Lock()
		snapshots = make([]Snapshot, 0, len(r.Manager.entries))
		for _, e := range r.Manager.entries {
			snapshots = append(snapshots, e.snap.Clone())
		}
		r.Manager.mu.Unlock()
	}

	for _, snap := range snapshots {
		if err := ctx.Err(); err != nil {
			return err
		}
		diskExists, err := probe(snap.Path)
		if err != nil {
			return fmt.Errorf("startup reconcile probe %q (%s): %w", snap.ID, snap.Path, err)
		}
		nextState, err := Step(snap.State, Action{
			Kind:            ActionStartupReconcile,
			DiskStillExists: diskExists,
		})
		if err != nil {
			return fmt.Errorf("startup reconcile step %q: %w", snap.ID, err)
		}
		nextSnap := snap.Clone()
		nextSnap.State = nextState
		if nextState.Status == StatusDeleted {
			nextSnap.ArchivedBranchName = ""
		}
		if store != nil {
			if err := store.Save(ctx, nextSnap.Clone()); err != nil {
				return fmt.Errorf("startup reconcile persist %q: %w", snap.ID, err)
			}
		}
		if r.Manager != nil {
			var staleSettlement *Settlement
			var prevStatus WorktreeStatus
			r.Manager.mu.Lock()
			if existing, ok := r.Manager.entries[nextSnap.ID]; ok {
				prevStatus = existing.snap.State.Status
				staleSettlement = existing.settlement
				existing.snap = nextSnap
				existing.settlement = nil
				if nextState.Status == StatusDraining && nextState.AcceptedDeleteBranch != nil {
					s := NewSettlement(nextSnap.ID, nextSnap.Path, r.Manager.hostID, *nextState.AcceptedDeleteBranch)
					id := nextSnap.ID
					s.managerJoin = func(deleteBranch bool) error {
						_, jErr := r.Manager.JoinDelete(context.Background(), id, deleteBranch)
						return jErr
					}
					s.Accept()
					existing.settlement = s
				}
			} else {
				e := &entry{snap: nextSnap}
				if nextState.Status == StatusDraining && nextState.AcceptedDeleteBranch != nil {
					s := NewSettlement(nextSnap.ID, nextSnap.Path, r.Manager.hostID, *nextState.AcceptedDeleteBranch)
					id := nextSnap.ID
					s.managerJoin = func(deleteBranch bool) error {
						_, jErr := r.Manager.JoinDelete(context.Background(), id, deleteBranch)
						return jErr
					}
					s.Accept()
					e.settlement = s
				}
				r.Manager.entries[nextSnap.ID] = e
			}
			r.Manager.mu.Unlock()

			if staleSettlement != nil {
				staleSettlement.Resolve(fmt.Errorf("%w: superseded by startup reconcile", ErrInvalidState))
			}
			r.Manager.emit(Event{
				WorktreeID: nextSnap.ID,
				Action:     ActionStartupReconcile,
				From:       prevStatus,
				To:         nextState.Status,
			})
		}
	}
	return nil
}
