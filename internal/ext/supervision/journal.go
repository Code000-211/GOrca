package supervision

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

type persistedJournal struct {
	Op   JournalOp `json:"op"`
	TxID string    `json:"txId,omitempty"`
}

// TransactionJournal serializes skill install/removal/placement/delete mutations behind
// a persistent crash-recovery journal and install lock under the leaf lock plugins.mu.
// Every Begin writes and fsyncs the pending journal via atomic temp-file + rename before returning.
type TransactionJournal struct {
	mu      sync.Mutex // plugins.mu (leaf lock)
	path    string
	state   State
	txID    string
	corrupt bool
}

var _ contracts.SkillJournal = (*TransactionJournal)(nil)

// NewTransactionJournal creates a TransactionJournal backed by journalPath (or in-memory when empty).
// If journalPath already exists on disk, the pending transaction is loaded in recovery mode
// (installLockHeld = false, pendingJournal != none) so fresh mutations fail closed with
// ErrJournalPending until Reconcile clears it. Unreadable or corrupt files also fail closed.
func NewTransactionJournal(journalPath string) *TransactionJournal {
	j := &TransactionJournal{
		path:  journalPath,
		state: Init(),
	}
	if journalPath == "" {
		return j
	}
	data, err := os.ReadFile(journalPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return j
		}
		// Fail closed on unreadable journal file.
		j.corrupt = true
		j.state.PendingJournal = JournalInstall
		j.state.InstallLockHeld = false
		return j
	}
	var rec persistedJournal
	if err := json.Unmarshal(data, &rec); err != nil || !rec.Op.Valid() || rec.Op == JournalNone {
		// Fail closed on corrupt or invalid journal content.
		j.corrupt = true
		j.state.PendingJournal = JournalInstall
		j.state.InstallLockHeld = false
		return j
	}
	j.state.PendingJournal = rec.Op
	j.state.InstallLockHeld = false
	j.txID = rec.TxID
	return j
}

// Begin starts a serialized skill journal transaction for op.
func (j *TransactionJournal) Begin(op JournalOp) error {
	return j.BeginWithID("", op)
}

// BeginWithID starts a serialized skill journal transaction with an optional txID.
// The pending journal is atomically persisted and fsynced before in-memory state transitions.
func (j *TransactionJournal) BeginWithID(txID string, op JournalOp) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	next, err := Step(j.state, BeginSkillJournal(op))
	if err != nil {
		return err
	}
	if j.path != "" {
		payload, err := json.Marshal(persistedJournal{Op: op, TxID: txID})
		if err != nil {
			return fmt.Errorf("marshal skill journal: %w", err)
		}
		if err := writeFileAtomic(j.path, payload); err != nil {
			return fmt.Errorf("persist skill journal: %w", err)
		}
	}
	j.state = next
	j.txID = txID
	j.corrupt = false
	return nil
}

// BeginTransaction implements contracts.SkillJournal using JournalInstall.
func (j *TransactionJournal) BeginTransaction(txID string) error {
	return j.BeginWithID(txID, JournalInstall)
}

// Commit finalizes the active skill journal transaction, removes the journal file,
// and releases the install lock.
func (j *TransactionJournal) Commit() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.commitLocked("")
}

// CommitTransaction implements contracts.SkillJournal. If txID is non-empty and does not
// match the active transaction's txID, it fails closed with ErrInvalidJournalOp.
func (j *TransactionJournal) CommitTransaction(txID string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.commitLocked(txID)
}

func (j *TransactionJournal) commitLocked(txID string) error {
	next, err := Step(j.state, CommitSkillJournal())
	if err != nil {
		return err
	}
	if txID != "" && j.txID != "" && j.txID != txID {
		return ErrInvalidJournalOp
	}
	if j.path != "" {
		if err := removeIfExists(j.path); err != nil {
			return fmt.Errorf("remove skill journal: %w", err)
		}
	}
	j.state = next
	j.txID = ""
	j.corrupt = false
	return nil
}

// SimulateCrashForTest models a process crash during an active journal operation:
// installLockHeld becomes false while pendingJournal remains persisted on disk.
func (j *TransactionJournal) SimulateCrashForTest() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	next, err := Step(j.state, CrashDuringJournal())
	if err != nil {
		return err
	}
	j.state = next
	return nil
}

// Reconcile replays and clears a crashed pending journal on disk.
// Fails closed with ErrInstallLockHeld while a live transaction holds the lock,
// or ErrNoJournalToReconcile when no pending journal exists.
func (j *TransactionJournal) Reconcile(ctx context.Context) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	next, err := Step(j.state, ReconcileJournal())
	if err != nil {
		return err
	}
	if j.path != "" {
		if err := removeIfExists(j.path); err != nil {
			return fmt.Errorf("clear skill journal during reconcile: %w", err)
		}
	}
	j.state = next
	j.txID = ""
	j.corrupt = false
	return nil
}

// Pending returns the current pending JournalOp.
func (j *TransactionJournal) Pending() JournalOp {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.state.PendingJournal
}

// NeedsRecovery implements contracts.SkillJournal. It reports true when a pending or
// corrupt journal exists without an active install lock.
func (j *TransactionJournal) NeedsRecovery() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.corrupt || (j.state.PendingJournal != JournalNone && !j.state.InstallLockHeld)
}

// Snapshot returns a copy of the underlying supervision State under plugins.mu.
func (j *TransactionJournal) Snapshot() State {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.state
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".skill-journal-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false

	// Best-effort parent directory fsync for rename durability.
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
