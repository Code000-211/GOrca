package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	cutoverJournalSchemaVersion = 1
	maxCutoverSidecarBytes      = 1 << 20 // 1 MiB
	defaultOwnerLabel           = "owner-1"
)

// ErrCutoverJournalUnreadable is returned when an existing cutover journal sidecar
// is corrupt, oversized, mismatched, or not owner-only. The journal fails closed.
var ErrCutoverJournalUnreadable = fmt.Errorf("%w: cutover_journal_unreadable", contracts.ErrInvalidState)

type cutoverJournalRecord struct {
	Version   int          `json:"version"`
	OwnerID   string       `json:"ownerId"`
	OwnerNum  uint64       `json:"ownerNum"`
	Phase     CutoverPhase `json:"phase"`
	Epoch     uint64       `json:"epoch"`
	UpdatedAt string       `json:"updatedAt"`
}

// CutoverJournalOptions configures a CutoverJournal.
type CutoverJournalOptions struct {
	// OwnerID is the sole actor permitted to initiate, commit, or roll back cutovers.
	// Defaults to "owner-1" when empty.
	OwnerID string
	// SidecarPath persists the cutover journal outside SQLite schema migrations as an
	// owner-only (0600) JSON file so older builds cannot silently drop downgrade fences.
	// Empty keeps the journal in memory only (intended for :memory: stores/tests).
	SidecarPath string
	// Authority optionally supplies NeedsReconciliation() state to AssertLegacyWriteAllowed.
	Authority *StateAuthority
}

// CutoverJournal implements contracts.CutoverJournal and enforces owner-only catalog
// cutover transitions, monotonic epoch fencing, and absorbing downgrade fencing.
type CutoverJournal struct {
	ownerID     string
	ownerNum    uint64
	sidecarPath string
	authority   *StateAuthority

	mu         sync.Mutex
	state      State
	corruptErr error
}

// NewCutoverJournal creates or loads a CutoverJournal. If SidecarPath exists and is
// corrupt, oversized, has non-owner permissions, or names a different owner, the journal
// fails closed on all write and cutover operations.
func NewCutoverJournal(opts CutoverJournalOptions) (*CutoverJournal, error) {
	ownerID := opts.OwnerID
	if ownerID == "" {
		ownerID = defaultOwnerLabel
	}
	s := NewState()
	j := &CutoverJournal{
		ownerID:     ownerID,
		ownerNum:    s.OwnerID,
		sidecarPath: opts.SidecarPath,
		authority:   opts.Authority,
		state:       s,
	}
	if opts.SidecarPath != "" {
		if err := j.loadFromSidecar(); err != nil {
			j.corruptErr = err
			return j, err
		}
	}
	return j, nil
}

// Phase implements contracts.CutoverJournal by mapping the 4-state Lean phase
// onto contracts.CutoverPhase.
func (j *CutoverJournal) Phase() contracts.CutoverPhase {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.state.CutoverPhase.ContractPhase()
}

// JournalPhase returns the exact 4-state Lean CutoverPhase.
func (j *CutoverJournal) JournalPhase() CutoverPhase {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.state.CutoverPhase
}

// Epoch returns the current monotonic cutover epoch.
func (j *CutoverJournal) Epoch() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.state.CutoverEpoch
}

// BeginCutover implements contracts.CutoverJournal.
func (j *CutoverJournal) BeginCutover(ctx context.Context, ownerID string) error {
	_, err := j.BeginCutoverEpoch(ctx, ownerID)
	return err
}

// BeginCutoverEpoch transitions legacy/rolledBack -> journaling and returns the new epoch.
func (j *CutoverJournal) BeginCutoverEpoch(ctx context.Context, actorID string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.corruptErr != nil {
		return 0, j.corruptErr
	}
	next, err := Step(j.state, Action{
		Kind:    ActionBeginCutover,
		ActorID: j.actorNum(actorID),
	})
	if err != nil {
		return 0, err
	}
	if err := j.persistLocked(next); err != nil {
		return 0, err
	}
	j.state = next
	return next.CutoverEpoch, nil
}

// CommitCutover implements contracts.CutoverJournal using the current active epoch.
func (j *CutoverJournal) CommitCutover(ctx context.Context, ownerID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.corruptErr != nil {
		return j.corruptErr
	}
	next, err := Step(j.state, Action{
		Kind:    ActionCommitCutover,
		ActorID: j.actorNum(ownerID),
		Epoch:   j.state.CutoverEpoch,
	})
	if err != nil {
		return err
	}
	if err := j.persistLocked(next); err != nil {
		return err
	}
	j.state = next
	return nil
}

// CommitCutoverEpoch transitions journaling -> cutoverCommitted only when actorID is
// the owner and epoch matches the active cutoverEpoch.
func (j *CutoverJournal) CommitCutoverEpoch(ctx context.Context, actorID string, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.corruptErr != nil {
		return j.corruptErr
	}
	next, err := Step(j.state, Action{
		Kind:    ActionCommitCutover,
		ActorID: j.actorNum(actorID),
		Epoch:   epoch,
	})
	if err != nil {
		return err
	}
	if err := j.persistLocked(next); err != nil {
		return err
	}
	j.state = next
	return nil
}

// RollbackCutover transitions journaling -> rolledBack only when actorID is the owner
// and epoch matches the active cutoverEpoch.
func (j *CutoverJournal) RollbackCutover(ctx context.Context, actorID string, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.corruptErr != nil {
		return j.corruptErr
	}
	next, err := Step(j.state, Action{
		Kind:    ActionRollbackCutover,
		ActorID: j.actorNum(actorID),
		Epoch:   epoch,
	})
	if err != nil {
		return err
	}
	if err := j.persistLocked(next); err != nil {
		return err
	}
	j.state = next
	return nil
}

// CheckLegacyWriteAllowed implements contracts.CutoverJournal for the configured owner.
func (j *CutoverJournal) CheckLegacyWriteAllowed() error {
	return j.AssertLegacyWriteAllowed(j.ownerID)
}

// AssertLegacyWriteAllowed checks whether actorID may perform a legacy write.
// Once cutoverCommitted, every actor (including the owner) is rejected with ErrDowngradeFenced.
func (j *CutoverJournal) AssertLegacyWriteAllowed(actorID string) error {
	// Read authority reconciliation state before acquiring j.mu to avoid nested locks.
	needsRec := j.authority != nil && j.authority.NeedsReconciliation()

	j.mu.Lock()
	defer j.mu.Unlock()
	if j.corruptErr != nil {
		return j.corruptErr
	}
	snapshot := j.state
	snapshot.NeedsReconciliation = needsRec
	_, err := Step(snapshot, Action{
		Kind:    ActionLegacyWriteAttempt,
		ActorID: j.actorNum(actorID),
	})
	return err
}

func (j *CutoverJournal) actorNum(actorID string) uint64 {
	if actorID == j.ownerID {
		return j.ownerNum
	}
	return j.ownerNum + 1
}

func (j *CutoverJournal) loadFromSidecar() error {
	info, err := os.Stat(j.sidecarPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: stat %s: %v", ErrCutoverJournalUnreadable, j.sidecarPath, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is not a regular file", ErrCutoverJournalUnreadable, j.sidecarPath)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%w: %s permissions %o are not owner-only", ErrCutoverJournalUnreadable, j.sidecarPath, info.Mode().Perm())
	}
	if info.Size() > maxCutoverSidecarBytes {
		return fmt.Errorf("%w: %s exceeds %d bytes", ErrCutoverJournalUnreadable, j.sidecarPath, maxCutoverSidecarBytes)
	}
	f, err := os.Open(j.sidecarPath)
	if err != nil {
		return fmt.Errorf("%w: open %s: %v", ErrCutoverJournalUnreadable, j.sidecarPath, err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxCutoverSidecarBytes+1))
	if err != nil {
		return fmt.Errorf("%w: read %s: %v", ErrCutoverJournalUnreadable, j.sidecarPath, err)
	}
	if len(data) > maxCutoverSidecarBytes {
		return fmt.Errorf("%w: %s grew past %d bytes", ErrCutoverJournalUnreadable, j.sidecarPath, maxCutoverSidecarBytes)
	}
	var rec cutoverJournalRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return fmt.Errorf("%w: parse %s: %v", ErrCutoverJournalUnreadable, j.sidecarPath, err)
	}
	if rec.Version != cutoverJournalSchemaVersion {
		return fmt.Errorf("%w: unsupported schema version %d", ErrCutoverJournalUnreadable, rec.Version)
	}
	if !rec.Phase.IsValid() {
		return fmt.Errorf("%w: invalid cutover phase %q", ErrCutoverJournalUnreadable, rec.Phase)
	}
	if rec.OwnerID != j.ownerID || rec.OwnerNum != j.ownerNum {
		return fmt.Errorf("%w: owner mismatch (file=%q/%d want=%q/%d)",
			ErrCutoverJournalUnreadable, rec.OwnerID, rec.OwnerNum, j.ownerID, j.ownerNum)
	}
	j.state.CutoverPhase = rec.Phase
	j.state.CutoverEpoch = rec.Epoch
	return nil
}

func (j *CutoverJournal) persistLocked(next State) error {
	if j.sidecarPath == "" {
		return nil
	}
	rec := cutoverJournalRecord{
		Version:   cutoverJournalSchemaVersion,
		OwnerID:   j.ownerID,
		OwnerNum:  j.ownerNum,
		Phase:     next.CutoverPhase,
		Epoch:     next.CutoverEpoch,
		UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	payload, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal cutover journal: %w", err)
	}
	payload = append(payload, '\n')
	if len(payload) > maxCutoverSidecarBytes {
		return fmt.Errorf("%w: cutover journal payload too large", contracts.ErrMessageTooLarge)
	}
	return writeOwnerOnlyAtomic(j.sidecarPath, payload)
}

func writeOwnerOnlyAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create cutover journal dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temp cutover journal: %w", err)
	}
	tmpPath := tmp.Name()
	cleanupTmp := func() {
		_ = os.Remove(tmpPath)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		cleanupTmp()
		return fmt.Errorf("chmod temp cutover journal: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanupTmp()
		return fmt.Errorf("write temp cutover journal: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanupTmp()
		return fmt.Errorf("sync temp cutover journal: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanupTmp()
		return fmt.Errorf("close temp cutover journal: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		cleanupTmp()
		return fmt.Errorf("rename cutover journal: %w", err)
	}
	if err := syncDirectory(dir); err != nil {
		return fmt.Errorf("sync cutover journal dir: %w", err)
	}
	return nil
}

func syncDirectory(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
