package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func TestGroupCommitCoalescesMaxBatch64(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "batch64.db")
	db, err := OpenWAL(dbPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer db.Close()
	if err := applyMigrations(ctx, db); err != nil {
		t.Fatalf("applyMigrations: %v", err)
	}

	var txCount atomic.Int32
	var lastBatchLen atomic.Int32
	authority := NewStateAuthority(0)
	writer, err := NewGroupCommitWriter(db, authority, WriterOptions{
		MaxBatchSize:  MaxBatchSize,
		MaxBatchApply: 500 * time.Millisecond, // rely on full-batch trigger, not timer
		PreCommitHook: func(_ context.Context, _ *sql.Tx, batch []PendingMutation) error {
			txCount.Add(1)
			lastBatchLen.Store(int32(len(batch)))
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewGroupCommitWriter: %v", err)
	}
	// Enqueue all 64 before starting FlushLoop so the entire batch coalesces deterministically.
	var wg sync.WaitGroup
	errs := make([]error, MaxBatchSize)
	vers := make([]uint64, MaxBatchSize)
	for i := 0; i < MaxBatchSize; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			v, err := writer.Enqueue(ctx, contracts.Mutation{Key: "k", Payload: []byte{byte(idx)}})
			vers[idx] = v
			errs[idx] = err
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for authority.PendingBatch() < MaxBatchSize && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if authority.PendingBatch() != MaxBatchSize {
		t.Fatalf("expected %d pending mutations, got %d", MaxBatchSize, authority.PendingBatch())
	}

	// 65th enqueue must fail closed with ErrBatchFull (Lean: batch_size_bounded).
	if _, err := writer.Enqueue(ctx, contracts.Mutation{Key: "overflow", Payload: []byte("x")}); !errors.Is(err, ErrBatchFull) {
		t.Fatalf("65th enqueue err = %v, want ErrBatchFull", err)
	}

	writer.Start(ctx)
	wg.Wait()
	if err := writer.Close(); err != nil {
		t.Fatalf("writer.Close: %v", err)
	}

	for i, err := range errs {
		if err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
		if vers[i] == 0 || vers[i] > MaxBatchSize {
			t.Fatalf("enqueue %d version=%d out of [1..%d]", i, vers[i], MaxBatchSize)
		}
	}
	if txCount.Load() != 1 || lastBatchLen.Load() != MaxBatchSize {
		t.Fatalf("expected 1 coalesced tx of %d, got txCount=%d batchLen=%d", MaxBatchSize, txCount.Load(), lastBatchLen.Load())
	}
	if got := authority.CommittedVersion(); got != MaxBatchSize {
		t.Fatalf("committedVersion = %d, want %d", got, MaxBatchSize)
	}
	if err := authority.Snapshot().Invariant(); err != nil {
		t.Fatalf("invariant violated: %v", err)
	}
}

func TestGroupCommitTimerAutoFlush(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := Open(ctx, filepath.Join(t.TempDir(), "timer.db"), Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	ver, err := st.EnqueueMutation(ctx, contracts.Mutation{Key: "auto", Payload: []byte("v1")})
	if err != nil {
		t.Fatalf("EnqueueMutation: %v", err)
	}
	if ver != 1 {
		t.Fatalf("version = %d, want 1", ver)
	}
	got, diskVer, ok, err := st.GetMutationValue(ctx, "auto")
	if err != nil || !ok || diskVer != 1 || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("GetMutationValue = (%q, %d, %v, %v), want (\"v1\", 1, true, nil)", got, diskVer, ok, err)
	}
}

// Guards Lean theorem: clean_failure_restores_committed_version
func TestGroupCommitCleanFailureRollsBackWithoutReconciliation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "cleanfail.db")
	db, err := OpenWAL(dbPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer db.Close()
	if err := applyMigrations(ctx, db); err != nil {
		t.Fatalf("applyMigrations: %v", err)
	}

	var failNext atomic.Bool
	enteredHook := make(chan struct{}, 1)
	releaseHook := make(chan struct{})
	boom := errors.New("injected pre-commit failure")

	authority := NewStateAuthority(0)
	writer, err := NewGroupCommitWriter(db, authority, WriterOptions{
		MaxBatchApply: 10 * time.Millisecond,
		PreCommitHook: func(_ context.Context, _ *sql.Tx, _ []PendingMutation) error {
			if failNext.Load() {
				select {
				case enteredHook <- struct{}{}:
				default:
				}
				<-releaseHook
				return boom
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewGroupCommitWriter: %v", err)
	}
	writer.Start(ctx)
	defer writer.Close()

	// Commit version 1 cleanly.
	if v, err := writer.Enqueue(ctx, contracts.Mutation{Key: "k1", Payload: []byte("ok")}); err != nil || v != 1 {
		t.Fatalf("initial enqueue = (%d, %v), want (1, nil)", v, err)
	}

	// Next flush enters PreCommitHook, while a second mutation arrives in pendingBatch.
	failNext.Store(true)
	errCh := make(chan error, 2)
	go func() {
		_, err := writer.Enqueue(ctx, contracts.Mutation{Key: "k2", Payload: []byte("bad")})
		errCh <- err
	}()
	<-enteredHook

	go func() {
		_, err := writer.Enqueue(ctx, contracts.Mutation{Key: "k3", Payload: []byte("midflight")})
		errCh <- err
	}()
	deadline := time.Now().Add(time.Second)
	for authority.PendingBatch() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(releaseHook)

	for i := 0; i < 2; i++ {
		if got := <-errCh; !errors.Is(got, boom) {
			t.Fatalf("clean failure waiter %d err = %v, want %v", i, got, boom)
		}
	}

	if authority.NeedsReconciliation() {
		t.Fatal("clean failure must NOT set needsReconciliation")
	}
	if authority.InMemoryVersion() != 1 || authority.CommittedVersion() != 1 {
		t.Fatalf("expected rollback to version 1, got inMem=%d committed=%d", authority.InMemoryVersion(), authority.CommittedVersion())
	}
	if authority.PendingBatch() != 0 || authority.InFlightBatch() != 0 {
		t.Fatalf("expected empty batches after clean failure: %+v", authority.Snapshot())
	}
	if err := authority.Snapshot().Invariant(); err != nil {
		t.Fatalf("invariant violated: %v", err)
	}

	// Verify k2 and k3 were rolled back from SQLite, and subsequent write gets version 2.
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM mutations").Scan(&count); err != nil || count != 1 {
		t.Fatalf("mutations count = (%d, %v), want (1, nil)", count, err)
	}
	failNext.Store(false)
	if v, err := writer.Enqueue(ctx, contracts.Mutation{Key: "k4", Payload: []byte("recovered")}); err != nil || v != 2 {
		t.Fatalf("post-rollback enqueue = (%d, %v), want (2, nil)", v, err)
	}
}

// Guards Lean theorem: indeterminate_write_blocks_new_mutations
func TestStoreIndeterminatePostCommitBlocksUntilReconcileFromDisk(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var loseAck atomic.Bool
	lostAckErr := errors.New("lost commit acknowledgment")

	st, err := Open(ctx, filepath.Join(t.TempDir(), "indeterminate.db"), Options{
		Writer: WriterOptions{
			MaxBatchApply: 5 * time.Millisecond,
			PostCommitHook: func(_ context.Context, _ []PendingMutation) error {
				if loseAck.CompareAndSwap(true, false) {
					return lostAckErr
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Commit version 1 cleanly.
	if v, err := st.EnqueueMutation(ctx, contracts.Mutation{Key: "a", Payload: []byte("1")}); err != nil || v != 1 {
		t.Fatalf("v1 = (%d, %v)", v, err)
	}

	// Commit version 2 succeeds on disk, then PostCommitHook drops the ACK -> indeterminate.
	loseAck.Store(true)
	_, err = st.EnqueueMutation(ctx, contracts.Mutation{Key: "b", Payload: []byte("2")})
	if !IsIndeterminateError(err) || !errors.Is(err, lostAckErr) {
		t.Fatalf("expected wrapped IndeterminateError(lostAckErr), got %v", err)
	}
	if !st.NeedsReconciliation() {
		t.Fatal("expected NeedsReconciliation() == true")
	}

	// Fail closed on EnqueueMutation, Flush, and domain CRUD writes.
	if _, err := st.EnqueueMutation(ctx, contracts.Mutation{Key: "c", Payload: []byte("3")}); !errors.Is(err, ErrReconciliationRequired) {
		t.Fatalf("blocked enqueue err = %v, want ErrReconciliationRequired", err)
	}
	if _, err := st.Flush(ctx); !errors.Is(err, ErrReconciliationRequired) {
		t.Fatalf("blocked flush err = %v, want ErrReconciliationRequired", err)
	}
	if err := st.SetSetting(ctx, "theme", `"dark"`); !errors.Is(err, ErrReconciliationRequired) {
		t.Fatalf("blocked setting write err = %v, want ErrReconciliationRequired", err)
	}
	if err := st.Cutover().CheckLegacyWriteAllowed(); !errors.Is(err, ErrReconciliationRequired) {
		t.Fatalf("blocked legacy write check err = %v, want ErrReconciliationRequired", err)
	}

	// Reconcile from disk discovers version 2 was actually committed.
	if err := st.ReconcileFromDisk(ctx); err != nil {
		t.Fatalf("ReconcileFromDisk: %v", err)
	}
	if st.NeedsReconciliation() {
		t.Fatal("expected NeedsReconciliation() == false after reconcile")
	}
	if st.Authority().CommittedVersion() != 2 || st.Authority().InMemoryVersion() != 2 {
		t.Fatalf("expected reconciled version 2, got %+v", st.Authority().Snapshot())
	}

	// Next write cleanly receives version 3 with no PK collision.
	if v, err := st.EnqueueMutation(ctx, contracts.Mutation{Key: "c", Payload: []byte("3")}); err != nil || v != 3 {
		t.Fatalf("post-reconcile enqueue = (%d, %v), want (3, nil)", v, err)
	}
}

func TestStoreIndeterminatePreCommitUncommittedReconcilesToZero(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var trigger atomic.Bool
	st, err := Open(ctx, filepath.Join(t.TempDir(), "indeterminate-pre.db"), Options{
		Writer: WriterOptions{
			MaxBatchApply: 5 * time.Millisecond,
			PreCommitHook: func(_ context.Context, _ *sql.Tx, _ []PendingMutation) error {
				if trigger.CompareAndSwap(true, false) {
					return WrapIndeterminate(errors.New("ambiguous io error"))
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	trigger.Store(true)
	_, err = st.EnqueueMutation(ctx, contracts.Mutation{Key: "x", Payload: []byte("1")})
	if !IsIndeterminateError(err) {
		t.Fatalf("expected IndeterminateError, got %v", err)
	}
	if err := st.ReconcileFromDisk(ctx); err != nil {
		t.Fatalf("ReconcileFromDisk: %v", err)
	}
	if st.Authority().CommittedVersion() != 0 || st.Authority().InMemoryVersion() != 0 {
		t.Fatalf("expected reconciled version 0, got %+v", st.Authority().Snapshot())
	}
	if v, err := st.EnqueueMutation(ctx, contracts.Mutation{Key: "x", Payload: []byte("1")}); err != nil || v != 1 {
		t.Fatalf("post-reconcile enqueue = (%d, %v), want (1, nil)", v, err)
	}
}

func TestStoreConcurrentEnqueueFlushRaceSafe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	st, err := Open(ctx, filepath.Join(t.TempDir(), "concurrent.db"), Options{
		Writer: WriterOptions{MaxBatchApply: 2 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	const workers = 16
	const perWorker = 10
	var committed atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				_, err := st.EnqueueMutation(ctx, contracts.Mutation{
					Key:     "k",
					Payload: []byte{byte(id), byte(i)},
				})
				if err == nil {
					committed.Add(1)
				} else if !errors.Is(err, ErrBatchFull) {
					t.Errorf("unexpected enqueue error: %v", err)
				}
				if i%3 == 0 {
					if _, ferr := st.Flush(ctx); ferr != nil {
						t.Errorf("unexpected flush error: %v", ferr)
					}
				}
				if invErr := st.Authority().Snapshot().Invariant(); invErr != nil {
					t.Errorf("invariant violated under concurrency: %v", invErr)
				}
			}
		}(w)
	}
	wg.Wait()
	if _, err := st.Flush(ctx); err != nil {
		t.Fatalf("final Flush: %v", err)
	}
	if got := int64(st.Authority().CommittedVersion()); got != committed.Load() {
		t.Fatalf("committedVersion=%d != succeeded enqueues=%d", got, committed.Load())
	}
}

// Guards Lean theorems: downgrade_fenced_after_cutover, cutover_committed_is_absorbing, non_owner_cannot_cutover
func TestCutoverJournalPersistencePermissionsAndFailClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	sidecar := filepath.Join(dir, "orca.db.cutover.json")

	j, err := NewCutoverJournal(CutoverJournalOptions{
		OwnerID:     "orcad-owner",
		SidecarPath: sidecar,
	})
	if err != nil {
		t.Fatalf("NewCutoverJournal: %v", err)
	}
	if j.Phase() != contracts.CutoverIdle || j.JournalPhase() != CutoverLegacy {
		t.Fatalf("unexpected initial phase: %s / %s", j.Phase(), j.JournalPhase())
	}

	if err := j.BeginCutover(ctx, "intruder"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("non-owner BeginCutover err = %v, want ErrNotOwner", err)
	}
	epoch, err := j.BeginCutoverEpoch(ctx, "orcad-owner")
	if err != nil || epoch != 1 || j.Phase() != contracts.CutoverPreparing {
		t.Fatalf("BeginCutoverEpoch = (%d, %v, %s)", epoch, err, j.Phase())
	}
	if err := j.RollbackCutover(ctx, "orcad-owner", 99); !errors.Is(err, ErrStaleCutoverEpoch) {
		t.Fatalf("stale rollback err = %v, want ErrStaleCutoverEpoch", err)
	}
	if err := j.RollbackCutover(ctx, "orcad-owner", epoch); err != nil || j.JournalPhase() != CutoverRolledBack {
		t.Fatalf("RollbackCutover err = %v, phase = %s", err, j.JournalPhase())
	}
	if j.Phase() != contracts.CutoverIdle {
		t.Fatalf("expected contracts.CutoverIdle after rollback, got %s", j.Phase())
	}

	epoch2, err := j.BeginCutoverEpoch(ctx, "orcad-owner")
	if err != nil || epoch2 != 2 {
		t.Fatalf("second BeginCutoverEpoch = (%d, %v), want (2, nil)", epoch2, err)
	}
	if err := j.CommitCutoverEpoch(ctx, "orcad-owner", epoch); !errors.Is(err, ErrStaleCutoverEpoch) {
		t.Fatalf("stale commit err = %v, want ErrStaleCutoverEpoch", err)
	}
	if err := j.CommitCutover(ctx, "orcad-owner"); err != nil {
		t.Fatalf("CommitCutover: %v", err)
	}

	// Verify owner-only file permissions (0600).
	info, err := os.Stat(sidecar)
	if err != nil {
		t.Fatalf("stat sidecar: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("sidecar perm = %o, want 0600", perm)
	}

	// Reopen from disk: cutoverCommitted and downgrade fence must survive restarts.
	j2, err := NewCutoverJournal(CutoverJournalOptions{
		OwnerID:     "orcad-owner",
		SidecarPath: sidecar,
	})
	if err != nil {
		t.Fatalf("reopen NewCutoverJournal: %v", err)
	}
	if j2.Phase() != contracts.CutoverCommitted || j2.JournalPhase() != CutoverCommitted || j2.Epoch() != 2 {
		t.Fatalf("reopened state mismatch: %s / %s / epoch=%d", j2.Phase(), j2.JournalPhase(), j2.Epoch())
	}
	if err := j2.CheckLegacyWriteAllowed(); !errors.Is(err, ErrDowngradeFenced) {
		t.Fatalf("CheckLegacyWriteAllowed err = %v, want ErrDowngradeFenced", err)
	}
	if err := j2.AssertLegacyWriteAllowed("other"); !errors.Is(err, ErrDowngradeFenced) {
		t.Fatalf("AssertLegacyWriteAllowed(other) err = %v, want ErrDowngradeFenced", err)
	}
	if err := j2.BeginCutover(ctx, "orcad-owner"); !errors.Is(err, ErrInvalidCutoverTransition) {
		t.Fatalf("re-begin after commit err = %v, want ErrInvalidCutoverTransition", err)
	}

	// Corrupt sidecar fails closed.
	corruptPath := filepath.Join(dir, "corrupt.cutover.json")
	if err := os.WriteFile(corruptPath, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	jc, err := NewCutoverJournal(CutoverJournalOptions{OwnerID: "orcad-owner", SidecarPath: corruptPath})
	if !errors.Is(err, ErrCutoverJournalUnreadable) {
		t.Fatalf("corrupt sidecar err = %v, want ErrCutoverJournalUnreadable", err)
	}
	if err := jc.CheckLegacyWriteAllowed(); !errors.Is(err, ErrCutoverJournalUnreadable) {
		t.Fatalf("corrupt journal must fail closed on legacy write check, got %v", err)
	}

	// Non-owner-only permissions fail closed.
	widePath := filepath.Join(dir, "wide.cutover.json")
	data, err := os.ReadFile(sidecar)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(widePath, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(widePath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := NewCutoverJournal(CutoverJournalOptions{OwnerID: "orcad-owner", SidecarPath: widePath}); !errors.Is(err, ErrCutoverJournalUnreadable) {
		t.Fatalf("0644 sidecar err = %v, want ErrCutoverJournalUnreadable", err)
	}

	// Mismatched owner fails closed.
	if _, err := NewCutoverJournal(CutoverJournalOptions{OwnerID: "different-owner", SidecarPath: sidecar}); !errors.Is(err, ErrCutoverJournalUnreadable) {
		t.Fatalf("mismatched owner err = %v, want ErrCutoverJournalUnreadable", err)
	}
}

// Guards Lean theorem: unsafe_sqlite_never_runs_destructive_wal_reset
func TestSqliteWALOpenProbeAndCheckpointGuards(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "nested", "wal.db")
	st, err := Open(ctx, dbPath, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	var jm string
	if err := st.DB().QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&jm); err != nil || jm != "wal" {
		t.Fatalf("PRAGMA journal_mode = (%q, %v), want (\"wal\", nil)", jm, err)
	}
	ver := st.SqliteVersion()
	if ver.Major < 3 {
		t.Fatalf("unexpected SQLite version: %+v", ver)
	}

	// Force unsafe=true path against real SQLite to prove downgrade to PASSIVE executes cleanly.
	for _, req := range []WalCheckpointMode{WalPassive, WalRestart, WalTruncate} {
		eff, err := CheckpointWithUnsafe(ctx, st.DB(), true, req)
		if err != nil || eff != WalPassive {
			t.Fatalf("CheckpointWithUnsafe(true, %s) = (%s, %v), want (passive, nil)", req, eff, err)
		}
	}
	for _, req := range []contracts.WALCheckpointMode{
		contracts.WALCheckpointPassive,
		contracts.WALCheckpointFull,
		contracts.WALCheckpointRestart,
		contracts.WALCheckpointTruncate,
	} {
		eff, err := CheckpointContractMode(ctx, st.DB(), true, req)
		if err != nil || eff != contracts.WALCheckpointPassive {
			t.Fatalf("CheckpointContractMode(true, %s) = (%s, %v), want (PASSIVE, nil)", req, eff, err)
		}
	}
	// Invalid mode fails closed.
	if _, err := Checkpoint(ctx, st.DB(), WalCheckpointMode("INVALID")); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("invalid checkpoint mode err = %v, want ErrInvalidParams", err)
	}
	// Real Checkpoint() through Store works on live DB.
	eff, err := st.Checkpoint(ctx, contracts.WALCheckpointTruncate)
	if err != nil {
		t.Fatalf("Store.Checkpoint: %v", err)
	}
	if st.WalResetUnsafe() && eff != contracts.WALCheckpointPassive {
		t.Fatalf("unsafe runtime ran non-PASSIVE checkpoint: %s", eff)
	}

	if _, err := ParseSqliteVersion("3.51"); !errors.Is(err, contracts.ErrInvalidState) {
		t.Fatalf("malformed version should fail: %v", err)
	}
	v, err := ParseSqliteVersion("3.51.2-rc1")
	if err != nil || v.Major != 3 || v.Minor != 51 || v.Patch != 2 || !v.IsWalResetUnsafe() {
		t.Fatalf("ParseSqliteVersion(3.51.2-rc1) = (%+v, %v)", v, err)
	}
}

func TestStoreSchemaMigrationsCRUDAndReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "crud.db")
	st, err := Open(ctx, dbPath, Options{OwnerID: "owner-a"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if sv, err := st.SchemaVersion(ctx); err != nil || sv != 1 {
		t.Fatalf("SchemaVersion = (%d, %v), want (1, nil)", sv, err)
	}

	if err := st.UpsertRepo(ctx, RepoRecord{ID: "r1", Name: "orca", Path: "/tmp/orca"}); err != nil {
		t.Fatalf("UpsertRepo: %v", err)
	}
	if err := st.UpsertWorktree(ctx, WorktreeRow{
		ID: "wt1", RepoID: "r1", Path: "/tmp/orca-wt1", Branch: "feat/a", Status: "active", IsPinned: true,
	}); err != nil {
		t.Fatalf("UpsertWorktree: %v", err)
	}
	if err := st.UpsertProfile(ctx, ProfileRecord{ID: "p1", Name: "default", ConfigJSON: `{"a":1}`, IsDefault: true}); err != nil {
		t.Fatalf("UpsertProfile: %v", err)
	}
	if err := st.SetSetting(ctx, "font.size", "13"); err != nil {
		t.Fatalf("SetSetting: %v", err)
	}
	if err := st.UpsertSession(ctx, SessionRecord{
		ID: "s1", WorktreeID: "wt1", Kind: "pty", State: "alive", IncarnationID: 7,
	}); err != nil {
		t.Fatalf("UpsertSession: %v", err)
	}
	if v, err := st.EnqueueMutation(ctx, contracts.Mutation{Key: "k", Payload: []byte("persisted")}); err != nil || v != 1 {
		t.Fatalf("EnqueueMutation = (%d, %v), want (1, nil)", v, err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify persistence + idempotent migration + monotonic version resume.
	st2, err := Open(ctx, dbPath, Options{OwnerID: "owner-a"})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()

	if sv, err := st2.SchemaVersion(ctx); err != nil || sv != 1 {
		t.Fatalf("reopened SchemaVersion = (%d, %v), want (1, nil)", sv, err)
	}
	if r, ok, err := st2.GetRepo(ctx, "r1"); err != nil || !ok || r.Name != "orca" {
		t.Fatalf("GetRepo = (%+v, %v, %v)", r, ok, err)
	}
	if w, ok, err := st2.GetWorktree(ctx, "wt1"); err != nil || !ok || !w.IsPinned {
		t.Fatalf("GetWorktree = (%+v, %v, %v)", w, ok, err)
	}
	if p, ok, err := st2.GetProfile(ctx, "p1"); err != nil || !ok || !p.IsDefault {
		t.Fatalf("GetProfile = (%+v, %v, %v)", p, ok, err)
	}
	if set, ok, err := st2.GetSetting(ctx, "font.size"); err != nil || !ok || set.ValueJSON != "13" {
		t.Fatalf("GetSetting = (%+v, %v, %v)", set, ok, err)
	}
	if sess, ok, err := st2.GetSession(ctx, "s1"); err != nil || !ok || sess.IncarnationID != 7 {
		t.Fatalf("GetSession = (%+v, %v, %v)", sess, ok, err)
	}
	if v, err := st2.EnqueueMutation(ctx, contracts.Mutation{Key: "k", Payload: []byte("second")}); err != nil || v != 2 {
		t.Fatalf("reopened EnqueueMutation = (%d, %v), want (2, nil)", v, err)
	}
	// Deleting repo cascades to worktrees and sessions (PRAGMA foreign_keys = ON).
	if err := st2.DeleteRepo(ctx, "r1"); err != nil {
		t.Fatalf("DeleteRepo: %v", err)
	}
	if _, ok, err := st2.GetWorktree(ctx, "wt1"); err != nil || ok {
		t.Fatalf("expected worktree cascade delete, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := st2.GetSession(ctx, "s1"); err != nil || ok {
		t.Fatalf("expected session cascade delete, got ok=%v err=%v", ok, err)
	}
}
