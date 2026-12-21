package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Compile-time interface assertions.
var (
	_ contracts.Store          = (*Store)(nil)
	_ contracts.CutoverJournal = (*CutoverJournal)(nil)
)

// Options configures Open.
type Options struct {
	WAL     OpenWALOptions
	Writer  WriterOptions
	OwnerID string
	// CutoverSidecarPath overrides the default `<path>.cutover.json` sidecar path.
	CutoverSidecarPath string
	// DisableCutoverSidecar keeps the cutover journal in memory (tests only).
	DisableCutoverSidecar bool
}

// Store is the pure-Go SQLite WAL persistence engine implementing contracts.Store.
type Store struct {
	db             *sql.DB
	authority      *StateAuthority
	writer         *GroupCommitWriter
	cutover        *CutoverJournal
	sqliteVersion  SqliteVersion
	walResetUnsafe bool
}

// Open opens a SQLite WAL database, probes the SQLite version for the 3.51.0–3.51.2
// WAL-reset hazard, applies forward-only schema migrations, loads the owner-only
// cutover sidecar, and starts the dedicated GroupCommitWriter goroutine.
func Open(ctx context.Context, dsn string, opts Options) (*Store, error) {
	db, err := OpenWALWithOptions(ctx, dsn, opts.WAL)
	if err != nil {
		return nil, err
	}
	closeDB := func(e error) (*Store, error) {
		_ = db.Close()
		return nil, e
	}

	ver, unsafe, err := ProbeSqliteVersion(ctx, db)
	if err != nil {
		return closeDB(err)
	}
	if err := applyMigrations(ctx, db); err != nil {
		return closeDB(err)
	}
	initialVer, err := ReadDiskCommittedVersion(ctx, db)
	if err != nil {
		return closeDB(err)
	}

	authority := NewStateAuthority(initialVer)
	authority.RecordWalProbe(ver)

	sidecarPath := opts.CutoverSidecarPath
	isMemory := dsn == ":memory:" || strings.Contains(dsn, "mode=memory")
	if sidecarPath == "" && !opts.DisableCutoverSidecar && !isMemory && !strings.HasPrefix(dsn, "file:") {
		sidecarPath = dsn + ".cutover.json"
	}
	cutover, err := NewCutoverJournal(CutoverJournalOptions{
		OwnerID:     opts.OwnerID,
		SidecarPath: sidecarPath,
		Authority:   authority,
	})
	if err != nil {
		return closeDB(err)
	}

	writer, err := NewGroupCommitWriter(db, authority, opts.Writer)
	if err != nil {
		return closeDB(err)
	}
	writer.Start(context.Background())

	return &Store{
		db:             db,
		authority:      authority,
		writer:         writer,
		cutover:        cutover,
		sqliteVersion:  ver,
		walResetUnsafe: unsafe,
	}, nil
}

// DB returns the underlying SQLite handle for read queries or diagnostics.
func (s *Store) DB() *sql.DB { return s.db }

// Authority returns the store's StateAuthority.
func (s *Store) Authority() *StateAuthority { return s.authority }

// Writer returns the store's dedicated GroupCommitWriter.
func (s *Store) Writer() *GroupCommitWriter { return s.writer }

// Cutover returns the store's owner-only CutoverJournal.
func (s *Store) Cutover() *CutoverJournal { return s.cutover }

// SqliteVersion returns the probed runtime SQLite version.
func (s *Store) SqliteVersion() SqliteVersion { return s.sqliteVersion }

// WalResetUnsafe reports whether SQLite 3.51.0–3.51.2 WAL-reset hazard protection is active.
func (s *Store) WalResetUnsafe() bool { return s.walResetUnsafe }

// EnqueueMutation implements contracts.Store.
func (s *Store) EnqueueMutation(ctx context.Context, mut contracts.Mutation) (uint64, error) {
	return s.writer.Enqueue(ctx, mut)
}

// Flush implements contracts.Store.
func (s *Store) Flush(ctx context.Context) (uint64, error) {
	return s.writer.Flush(ctx)
}

// NeedsReconciliation implements contracts.Store.
func (s *Store) NeedsReconciliation() bool {
	return s.authority.NeedsReconciliation()
}

// ReconcileFromDisk implements contracts.Store by reading committed_version from SQLite
// and resetting StateAuthority and GroupCommitWriter.
func (s *Store) ReconcileFromDisk(ctx context.Context) error {
	diskVer, err := ReadDiskCommittedVersion(ctx, s.db)
	if err != nil {
		return err
	}
	return s.writer.ReconcileFromDisk(diskVer)
}

// Checkpoint implements contracts.Store, enforcing the SQLite 3.51.0–3.51.2 PASSIVE fallback.
func (s *Store) Checkpoint(ctx context.Context, mode contracts.WALCheckpointMode) (contracts.WALCheckpointMode, error) {
	effective, err := CheckpointContractMode(ctx, s.db, s.walResetUnsafe, mode)
	if err != nil {
		return "", err
	}
	switch effective {
	case contracts.WALCheckpointPassive:
		_, _ = s.authority.RecordWalCheckpoint(WalPassive)
	case contracts.WALCheckpointRestart:
		_, _ = s.authority.RecordWalCheckpoint(WalRestart)
	case contracts.WALCheckpointTruncate:
		_, _ = s.authority.RecordWalCheckpoint(WalTruncate)
	}
	return effective, nil
}

// Close implements contracts.Store by stopping the writer goroutine and closing SQLite.
func (s *Store) Close() error {
	wErr := s.writer.Close()
	dbErr := s.db.Close()
	return errors.Join(wErr, dbErr)
}
