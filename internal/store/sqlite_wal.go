package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	_ "modernc.org/sqlite"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// DefaultBusyTimeoutMs is the default SQLite busy_timeout for WAL connections.
	DefaultBusyTimeoutMs = 5000
)

// SqliteVersion holds a parsed runtime SQLite semantic version triple.
type SqliteVersion struct {
	Major int
	Minor int
	Patch int
	Raw   string
}

// String returns the canonical "major.minor.patch" representation.
func (v SqliteVersion) String() string {
	return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
}

// IsWalResetUnsafe reports whether this version is affected by the SQLite 3.51.0–3.51.2 WAL-reset hazard.
func (v SqliteVersion) IsWalResetUnsafe() bool {
	return IsSqliteWalResetUnsafe(v.Major, v.Minor, v.Patch)
}

// ParseSqliteVersion parses the output of `SELECT sqlite_version()`.
func ParseSqliteVersion(raw string) (SqliteVersion, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return SqliteVersion{}, fmt.Errorf("%w: empty sqlite_version()", contracts.ErrInvalidState)
	}
	parts := strings.Split(trimmed, ".")
	if len(parts) < 3 {
		return SqliteVersion{}, fmt.Errorf("%w: malformed sqlite_version() %q", contracts.ErrInvalidState, raw)
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil || major < 0 {
		return SqliteVersion{}, fmt.Errorf("%w: invalid sqlite major version in %q", contracts.ErrInvalidState, raw)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil || minor < 0 {
		return SqliteVersion{}, fmt.Errorf("%w: invalid sqlite minor version in %q", contracts.ErrInvalidState, raw)
	}
	patchStr := parts[2]
	if idx := strings.IndexAny(patchStr, "-+"); idx >= 0 {
		patchStr = patchStr[:idx]
	}
	patch, err := strconv.Atoi(patchStr)
	if err != nil || patch < 0 {
		return SqliteVersion{}, fmt.Errorf("%w: invalid sqlite patch version in %q", contracts.ErrInvalidState, raw)
	}
	return SqliteVersion{
		Major: major,
		Minor: minor,
		Patch: patch,
		Raw:   trimmed,
	}, nil
}

// ProbeSqliteVersion queries `SELECT sqlite_version()` and classifies whether destructive
// WAL resets (RESTART/TRUNCATE) are unsafe on this SQLite runtime.
func ProbeSqliteVersion(ctx context.Context, db *sql.DB) (SqliteVersion, bool, error) {
	if db == nil {
		return SqliteVersion{}, false, fmt.Errorf("%w: nil db", contracts.ErrInvalidParams)
	}
	var raw string
	if err := db.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&raw); err != nil {
		return SqliteVersion{}, false, fmt.Errorf("probe sqlite_version: %w", err)
	}
	ver, err := ParseSqliteVersion(raw)
	if err != nil {
		return SqliteVersion{}, false, err
	}
	return ver, ver.IsWalResetUnsafe(), nil
}

// OpenWALOptions configures OpenWALWithOptions.
type OpenWALOptions struct {
	BusyTimeoutMs int
	Synchronous   string // OFF, NORMAL, FULL, EXTRA (default NORMAL)
	ForeignKeys   *bool  // default true
	MaxOpenConns  int    // default 1 for deterministic in-process write serialization
}

// OpenWAL opens a pure-Go SQLite database configured in WAL mode with safe defaults.
func OpenWAL(dsn string) (*sql.DB, error) {
	return OpenWALWithOptions(context.Background(), dsn, OpenWALOptions{})
}

// OpenWALWithOptions opens a pure-Go SQLite database and configures WAL mode, busy_timeout,
// synchronous level, and foreign key enforcement.
func OpenWALWithOptions(ctx context.Context, dsn string, opts OpenWALOptions) (*sql.DB, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: empty sqlite dsn", contracts.ErrInvalidParams)
	}
	busyTimeout := opts.BusyTimeoutMs
	if busyTimeout <= 0 {
		busyTimeout = DefaultBusyTimeoutMs
	}
	syncMode := strings.ToUpper(strings.TrimSpace(opts.Synchronous))
	if syncMode == "" {
		syncMode = "NORMAL"
	}
	switch syncMode {
	case "OFF", "NORMAL", "FULL", "EXTRA":
	default:
		return nil, fmt.Errorf("%w: invalid PRAGMA synchronous mode %q", contracts.ErrInvalidParams, syncMode)
	}
	foreignKeys := true
	if opts.ForeignKeys != nil {
		foreignKeys = *opts.ForeignKeys
	}
	maxConns := opts.MaxOpenConns
	if maxConns <= 0 {
		maxConns = 1
	}

	isMemory := dsn == ":memory:" || strings.Contains(dsn, "mode=memory")
	if !isMemory && !strings.HasPrefix(dsn, "file:") {
		dir := filepath.Dir(dsn)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return nil, fmt.Errorf("create sqlite directory: %w", err)
			}
		}
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)

	cleanup := func(err error) (*sql.DB, error) {
		_ = db.Close()
		return nil, err
	}

	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode = WAL").Scan(&mode); err != nil {
		return cleanup(fmt.Errorf("enable sqlite WAL mode: %w", err))
	}
	modeLower := strings.ToLower(strings.TrimSpace(mode))
	if modeLower != "wal" && !(isMemory && modeLower == "memory") {
		return cleanup(fmt.Errorf("%w: expected WAL journal mode, got %q", contracts.ErrInvalidState, mode))
	}
	if _, err := db.ExecContext(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", busyTimeout)); err != nil {
		return cleanup(fmt.Errorf("set sqlite busy_timeout: %w", err))
	}
	if _, err := db.ExecContext(ctx, "PRAGMA synchronous = "+syncMode); err != nil {
		return cleanup(fmt.Errorf("set sqlite synchronous=%s: %w", syncMode, err))
	}
	fkVal := "OFF"
	if foreignKeys {
		fkVal = "ON"
	}
	if _, err := db.ExecContext(ctx, "PRAGMA foreign_keys = "+fkVal); err != nil {
		return cleanup(fmt.Errorf("set sqlite foreign_keys=%s: %w", fkVal, err))
	}
	return db, nil
}

// Checkpoint probes the runtime SQLite version and executes a safe WAL checkpoint,
// downgrading RESTART/TRUNCATE to PASSIVE on SQLite 3.51.0–3.51.2.
func Checkpoint(ctx context.Context, db *sql.DB, requested WalCheckpointMode) (WalCheckpointMode, error) {
	if db == nil {
		return "", fmt.Errorf("%w: nil db", contracts.ErrInvalidParams)
	}
	if !requested.IsValid() {
		return "", fmt.Errorf("%w: invalid wal checkpoint mode %q", contracts.ErrInvalidParams, requested)
	}
	_, unsafe, err := ProbeSqliteVersion(ctx, db)
	if err != nil {
		return "", err
	}
	return CheckpointWithUnsafe(ctx, db, unsafe, requested)
}

// CheckpointWithUnsafe executes a WAL checkpoint using WalCheckpointSafe(walResetUnsafe, requested).
func CheckpointWithUnsafe(ctx context.Context, db *sql.DB, walResetUnsafe bool, requested WalCheckpointMode) (WalCheckpointMode, error) {
	if db == nil {
		return "", fmt.Errorf("%w: nil db", contracts.ErrInvalidParams)
	}
	if !requested.IsValid() {
		return "", fmt.Errorf("%w: invalid wal checkpoint mode %q", contracts.ErrInvalidParams, requested)
	}
	effective := WalCheckpointSafe(walResetUnsafe, requested)
	var stmt string
	switch effective {
	case WalPassive:
		stmt = "PRAGMA wal_checkpoint(PASSIVE)"
	case WalRestart:
		stmt = "PRAGMA wal_checkpoint(RESTART)"
	case WalTruncate:
		stmt = "PRAGMA wal_checkpoint(TRUNCATE)"
	default:
		return "", fmt.Errorf("%w: invalid effective wal checkpoint mode %q", contracts.ErrInvalidParams, effective)
	}
	var busy, logFrames, checkpointed int
	if err := db.QueryRowContext(ctx, stmt).Scan(&busy, &logFrames, &checkpointed); err != nil {
		return "", fmt.Errorf("wal checkpoint %s: %w", effective, err)
	}
	return effective, nil
}

// CheckpointContractMode executes a contracts.WALCheckpointMode, downgrading any
// non-PASSIVE mode (FULL, RESTART, TRUNCATE) to PASSIVE when walResetUnsafe is true.
func CheckpointContractMode(ctx context.Context, db *sql.DB, walResetUnsafe bool, requested contracts.WALCheckpointMode) (contracts.WALCheckpointMode, error) {
	if db == nil {
		return "", fmt.Errorf("%w: nil db", contracts.ErrInvalidParams)
	}
	var effective contracts.WALCheckpointMode
	var stmt string
	switch requested {
	case contracts.WALCheckpointPassive:
		effective = contracts.WALCheckpointPassive
		stmt = "PRAGMA wal_checkpoint(PASSIVE)"
	case contracts.WALCheckpointFull:
		if walResetUnsafe {
			effective = contracts.WALCheckpointPassive
			stmt = "PRAGMA wal_checkpoint(PASSIVE)"
		} else {
			effective = contracts.WALCheckpointFull
			stmt = "PRAGMA wal_checkpoint(FULL)"
		}
	case contracts.WALCheckpointRestart:
		if walResetUnsafe {
			effective = contracts.WALCheckpointPassive
			stmt = "PRAGMA wal_checkpoint(PASSIVE)"
		} else {
			effective = contracts.WALCheckpointRestart
			stmt = "PRAGMA wal_checkpoint(RESTART)"
		}
	case contracts.WALCheckpointTruncate:
		if walResetUnsafe {
			effective = contracts.WALCheckpointPassive
			stmt = "PRAGMA wal_checkpoint(PASSIVE)"
		} else {
			effective = contracts.WALCheckpointTruncate
			stmt = "PRAGMA wal_checkpoint(TRUNCATE)"
		}
	default:
		return "", fmt.Errorf("%w: invalid wal checkpoint mode %q", contracts.ErrInvalidParams, requested)
	}
	var busy, logFrames, checkpointed int
	if err := db.QueryRowContext(ctx, stmt).Scan(&busy, &logFrames, &checkpointed); err != nil {
		return "", fmt.Errorf("wal checkpoint %s: %w", effective, err)
	}
	return effective, nil
}
