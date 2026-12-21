package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// IndeterminateError marks a write failure where it is unknown whether SQLite
// durably committed the transaction (e.g., Commit failure, Rollback failure, or
// post-commit acknowledgment loss). Any IndeterminateError forces StateAuthority
// into needsReconciliation = true until ReconcileFromDisk runs.
type IndeterminateError struct {
	Cause error
}

// Error implements error.
func (e *IndeterminateError) Error() string {
	if e == nil || e.Cause == nil {
		return "indeterminate_write_failure"
	}
	return fmt.Sprintf("indeterminate_write_failure: %v", e.Cause)
}

// Unwrap supports errors.Is and errors.As.
func (e *IndeterminateError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// WrapIndeterminate wraps err as an IndeterminateError if it is not already one.
func WrapIndeterminate(err error) error {
	if err == nil {
		return nil
	}
	if IsIndeterminateError(err) {
		return err
	}
	return &IndeterminateError{Cause: err}
}

// IsIndeterminateError reports whether err (or anything in its unwrap chain)
// represents an indeterminate persistence failure.
func IsIndeterminateError(err error) bool {
	if err == nil {
		return false
	}
	var ind *IndeterminateError
	return errors.As(err, &ind)
}

// StateAuthority guards the pure PersistenceCutover State transitions under
// store.mu (contracts.RankStore). It performs zero disk I/O while holding mu.
type StateAuthority struct {
	mu    sync.Mutex
	state State
}

// NewStateAuthority creates a clean StateAuthority seeded at initialVersion.
func NewStateAuthority(initialVersion uint64) *StateAuthority {
	s := NewState()
	s.CommittedVersion = initialVersion
	s.InMemoryVersion = initialVersion
	return &StateAuthority{state: s}
}

// SetMaxBatchSize adjusts the batch cap (1..MaxBatchSize) before work exceeds it.
func (a *StateAuthority) SetMaxBatchSize(size uint64) error {
	if size == 0 || size > MaxBatchSize {
		return fmt.Errorf("%w: maxBatchSize %d out of range [1..%d]", contracts.ErrInvalidParams, size, MaxBatchSize)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.PendingBatch > size || a.state.InFlightBatch > size {
		return fmt.Errorf("%w: current batch exceeds requested maxBatchSize %d", contracts.ErrInvalidState, size)
	}
	a.state.MaxBatchSize = size
	return nil
}

// Snapshot returns a value copy of the current State.
func (a *StateAuthority) Snapshot() State {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.state
}

// NeedsReconciliation reports whether writes are fail-closed pending disk reconciliation.
func (a *StateAuthority) NeedsReconciliation() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.state.NeedsReconciliation
}

// CommittedVersion returns the last durably confirmed mutation version.
func (a *StateAuthority) CommittedVersion() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.state.CommittedVersion
}

// InMemoryVersion returns the highest admitted (pending, in-flight, or committed) version.
func (a *StateAuthority) InMemoryVersion() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.state.InMemoryVersion
}

// PendingBatch returns the number of queued mutations not yet in flight.
func (a *StateAuthority) PendingBatch() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.state.PendingBatch
}

// InFlightBatch returns the number of mutations currently inside an active commit.
func (a *StateAuthority) InFlightBatch() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.state.InFlightBatch
}

// Enqueue admits one mutation into pendingBatch and returns its assigned InMemoryVersion.
func (a *StateAuthority) Enqueue() (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, err := Step(a.state, Action{Kind: ActionEnqueueMutation})
	if err != nil {
		return 0, err
	}
	a.state = next
	return next.InMemoryVersion, nil
}

// BeginFlush promotes pendingBatch to inFlightBatch and returns its size.
func (a *StateAuthority) BeginFlush() (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, err := Step(a.state, Action{Kind: ActionBeginFlush})
	if err != nil {
		return 0, err
	}
	a.state = next
	return next.InFlightBatch, nil
}

// RecordFlushSuccess commits inFlightBatch and returns the new CommittedVersion.
func (a *StateAuthority) RecordFlushSuccess() (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, err := Step(a.state, Action{Kind: ActionFlushSuccess})
	if err != nil {
		return 0, err
	}
	a.state = next
	return next.CommittedVersion, nil
}

// RecordFlushCleanFailure rolls inMemoryVersion back to committedVersion and clears
// both inFlightBatch and pendingBatch without setting needsReconciliation.
func (a *StateAuthority) RecordFlushCleanFailure() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, err := Step(a.state, Action{Kind: ActionFlushCleanFailure})
	if err != nil {
		return err
	}
	a.state = next
	return nil
}

// RecordFlushIndeterminateFailure clears inFlightBatch and sets needsReconciliation=true.
func (a *StateAuthority) RecordFlushIndeterminateFailure() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, err := Step(a.state, Action{Kind: ActionFlushIndeterminateFailure})
	if err != nil {
		return err
	}
	a.state = next
	return nil
}

// ReconcileFromDisk clears needsReconciliation and resets both committedVersion and
// inMemoryVersion to diskVersion.
func (a *StateAuthority) ReconcileFromDisk(diskVersion uint64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, err := Step(a.state, Action{
		Kind:        ActionReconcileFromDisk,
		DiskVersion: diskVersion,
	})
	if err != nil {
		return err
	}
	a.state = next
	return nil
}

// RecordWalProbe records the probed SQLite version and updates walResetUnsafe.
func (a *StateAuthority) RecordWalProbe(ver SqliteVersion) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, _ := Step(a.state, Action{
		Kind:  ActionProbeSqliteVersion,
		Major: uint64(max(ver.Major, 0)),
		Minor: uint64(max(ver.Minor, 0)),
		Patch: uint64(max(ver.Patch, 0)),
	})
	a.state = next
	return next.WalResetUnsafe
}

// RecordWalCheckpoint updates lastCheckpointMode using WalCheckpointSafe.
func (a *StateAuthority) RecordWalCheckpoint(requested WalCheckpointMode) (WalCheckpointMode, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, err := Step(a.state, Action{
		Kind:      ActionRunWalCheckpoint,
		Requested: requested,
	})
	if err != nil {
		return "", err
	}
	a.state = next
	return next.LastCheckpointMode.Mode, nil
}

// ReadDiskCommittedVersion reads store_meta.committed_version from SQLite outside any mutex.
func ReadDiskCommittedVersion(ctx context.Context, db *sql.DB) (uint64, error) {
	if db == nil {
		return 0, fmt.Errorf("%w: nil db", contracts.ErrInvalidParams)
	}
	var raw string
	err := db.QueryRowContext(ctx, "SELECT value FROM store_meta WHERE key = 'committed_version'").Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read committed_version: %w", err)
	}
	ver, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: corrupt committed_version %q: %v", contracts.ErrInvalidState, raw, err)
	}
	return ver, nil
}
