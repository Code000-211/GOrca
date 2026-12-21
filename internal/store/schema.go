package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

type schemaMigration struct {
	version int
	name    string
	ddl     string
}

var schemaMigrations = []schemaMigration{
	{
		version: 1,
		name:    "core_persistence_and_domain_tables",
		ddl: `
CREATE TABLE IF NOT EXISTS store_meta (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mutations (
	version    INTEGER PRIMARY KEY,
	key        TEXT NOT NULL,
	payload    BLOB NOT NULL,
	applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS kv_state (
	key        TEXT PRIMARY KEY,
	payload    BLOB NOT NULL,
	version    INTEGER NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS repos (
	id             TEXT PRIMARY KEY,
	name           TEXT NOT NULL,
	path           TEXT NOT NULL,
	default_branch TEXT NOT NULL DEFAULT 'main',
	meta_json      TEXT NOT NULL DEFAULT '{}',
	created_at     TEXT NOT NULL,
	updated_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS worktrees (
	id              TEXT PRIMARY KEY,
	repo_id         TEXT NOT NULL REFERENCES repos(id) ON DELETE CASCADE,
	path            TEXT NOT NULL,
	branch          TEXT NOT NULL,
	archived_branch TEXT NOT NULL DEFAULT '',
	status          TEXT NOT NULL,
	is_pinned       INTEGER NOT NULL DEFAULT 0,
	is_main         INTEGER NOT NULL DEFAULT 0,
	meta_json       TEXT NOT NULL DEFAULT '{}',
	created_at      TEXT NOT NULL,
	updated_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_worktrees_repo_id ON worktrees(repo_id);

CREATE TABLE IF NOT EXISTS profiles (
	id          TEXT PRIMARY KEY,
	name        TEXT NOT NULL,
	config_json TEXT NOT NULL DEFAULT '{}',
	is_default  INTEGER NOT NULL DEFAULT 0,
	created_at  TEXT NOT NULL,
	updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS settings (
	key        TEXT PRIMARY KEY,
	value_json TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
	id             TEXT PRIMARY KEY,
	worktree_id    TEXT NOT NULL REFERENCES worktrees(id) ON DELETE CASCADE,
	kind           TEXT NOT NULL,
	state          TEXT NOT NULL,
	incarnation_id INTEGER NOT NULL DEFAULT 0,
	meta_json      TEXT NOT NULL DEFAULT '{}',
	created_at     TEXT NOT NULL,
	updated_at     TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessions_worktree_id ON sessions(worktree_id);
`,
	},
}

func applyMigrations(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version    INTEGER PRIMARY KEY,
	name       TEXT NOT NULL,
	applied_at TEXT NOT NULL
)`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}
	for _, m := range schemaMigrations {
		var exists int
		err := db.QueryRowContext(ctx, "SELECT 1 FROM schema_migrations WHERE version = ?", m.version).Scan(&exists)
		if err == nil {
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check migration %d: %w", m.version, err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin migration %d: %w", m.version, err)
		}
		if _, err := tx.ExecContext(ctx, m.ddl); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("apply migration %d (%s): %w", m.version, m.name, err)
		}
		if _, err := tx.ExecContext(
			ctx,
			"INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)",
			m.version, m.name, time.Now().UTC().Format(time.RFC3339Nano),
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %d: %w", m.version, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %d: %w", m.version, err)
		}
	}
	return nil
}

// RepoRecord stores repository catalog metadata.
type RepoRecord struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Path          string `json:"path"`
	DefaultBranch string `json:"defaultBranch"`
	MetaJSON      string `json:"metaJson,omitempty"`
	CreatedAt     string `json:"createdAt"`
	UpdatedAt     string `json:"updatedAt"`
}

// WorktreeRow stores managed worktree metadata.
type WorktreeRow struct {
	ID             string `json:"id"`
	RepoID         string `json:"repoId"`
	Path           string `json:"path"`
	Branch         string `json:"branch"`
	ArchivedBranch string `json:"archivedBranch,omitempty"`
	Status         string `json:"status"`
	IsPinned       bool   `json:"isPinned"`
	IsMain         bool   `json:"isMain"`
	MetaJSON       string `json:"metaJson,omitempty"`
	CreatedAt      string `json:"createdAt"`
	UpdatedAt      string `json:"updatedAt"`
}

// ProfileRecord stores user/runtime profile configuration.
type ProfileRecord struct {
	ID         string
	Name       string
	ConfigJSON string
	IsDefault  bool
	CreatedAt  string
	UpdatedAt  string
}

// SettingRecord stores a JSON setting entry.
type SettingRecord struct {
	Key       string
	ValueJSON string
	UpdatedAt string
}

// SessionRecord stores PTY / agent session metadata.
type SessionRecord struct {
	ID            string
	WorktreeID    string
	Kind          string
	State         string
	IncarnationID uint64
	MetaJSON      string
	CreatedAt     string
	UpdatedAt     string
}

func nowRFC3339() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func defaultJSON(s string) string {
	if s == "" {
		return "{}"
	}
	return s
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// SchemaVersion returns the highest applied schema migration version.
func (s *Store) SchemaVersion(ctx context.Context) (int, error) {
	var v sql.NullInt64
	if err := s.db.QueryRowContext(ctx, "SELECT MAX(version) FROM schema_migrations").Scan(&v); err != nil {
		return 0, fmt.Errorf("query schema version: %w", err)
	}
	if !v.Valid {
		return 0, nil
	}
	return int(v.Int64), nil
}

// GetMutationValue returns the latest durable value persisted for key in kv_state.
func (s *Store) GetMutationValue(ctx context.Context, key string) ([]byte, uint64, bool, error) {
	var payload []byte
	var ver uint64
	err := s.db.QueryRowContext(ctx, "SELECT payload, version FROM kv_state WHERE key = ?", key).Scan(&payload, &ver)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, fmt.Errorf("get kv_state %q: %w", key, err)
	}
	return payload, ver, true, nil
}

func (s *Store) requireWritable() error {
	if s.authority.NeedsReconciliation() {
		return ErrReconciliationRequired
	}
	return nil
}

// --- Repos CRUD ---

func (s *Store) UpsertRepo(ctx context.Context, r RepoRecord) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	if r.ID == "" || r.Name == "" || r.Path == "" {
		return fmt.Errorf("%w: repo id, name, and path are required", contracts.ErrInvalidParams)
	}
	if r.DefaultBranch == "" {
		r.DefaultBranch = "main"
	}
	now := nowRFC3339()
	if r.CreatedAt == "" {
		r.CreatedAt = now
	}
	r.UpdatedAt = now
	r.MetaJSON = defaultJSON(r.MetaJSON)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO repos (id, name, path, default_branch, meta_json, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   name = excluded.name,
		   path = excluded.path,
		   default_branch = excluded.default_branch,
		   meta_json = excluded.meta_json,
		   updated_at = excluded.updated_at`,
		r.ID, r.Name, r.Path, r.DefaultBranch, r.MetaJSON, r.CreatedAt, r.UpdatedAt,
	)
	return err
}

func (s *Store) GetRepo(ctx context.Context, id string) (RepoRecord, bool, error) {
	var r RepoRecord
	err := s.db.QueryRowContext(ctx,
		`SELECT id, name, path, default_branch, meta_json, created_at, updated_at FROM repos WHERE id = ?`, id,
	).Scan(&r.ID, &r.Name, &r.Path, &r.DefaultBranch, &r.MetaJSON, &r.CreatedAt, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return RepoRecord{}, false, nil
	}
	if err != nil {
		return RepoRecord{}, false, err
	}
	return r, true, nil
}

func (s *Store) ListRepos(ctx context.Context) ([]RepoRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, name, path, default_branch, meta_json, created_at, updated_at FROM repos ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepoRecord
	for rows.Next() {
		var r RepoRecord
		if err := rows.Scan(&r.ID, &r.Name, &r.Path, &r.DefaultBranch, &r.MetaJSON, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) DeleteRepo(ctx context.Context, id string) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM repos WHERE id = ?", id)
	return err
}

// --- Worktrees CRUD ---

func (s *Store) UpsertWorktree(ctx context.Context, w WorktreeRow) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	if w.ID == "" || w.RepoID == "" || w.Path == "" {
		return fmt.Errorf("%w: worktree id, repoId, and path are required", contracts.ErrInvalidParams)
	}
	now := nowRFC3339()
	if w.CreatedAt == "" {
		w.CreatedAt = now
	}
	w.UpdatedAt = now
	w.MetaJSON = defaultJSON(w.MetaJSON)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO worktrees (id, repo_id, path, branch, archived_branch, status, is_pinned, is_main, meta_json, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   repo_id = excluded.repo_id,
		   path = excluded.path,
		   branch = excluded.branch,
		   archived_branch = excluded.archived_branch,
		   status = excluded.status,
		   is_pinned = excluded.is_pinned,
		   is_main = excluded.is_main,
		   meta_json = excluded.meta_json,
		   updated_at = excluded.updated_at`,
		w.ID, w.RepoID, w.Path, w.Branch, w.ArchivedBranch, w.Status,
		boolToInt(w.IsPinned), boolToInt(w.IsMain), w.MetaJSON, w.CreatedAt, w.UpdatedAt,
	)
	return err
}

func (s *Store) GetWorktree(ctx context.Context, id string) (WorktreeRow, bool, error) {
	var w WorktreeRow
	var pinned, main int
	err := s.db.QueryRowContext(ctx,
		`SELECT id, repo_id, path, branch, archived_branch, status, is_pinned, is_main, meta_json, created_at, updated_at
		 FROM worktrees WHERE id = ?`, id,
	).Scan(&w.ID, &w.RepoID, &w.Path, &w.Branch, &w.ArchivedBranch, &w.Status, &pinned, &main, &w.MetaJSON, &w.CreatedAt, &w.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return WorktreeRow{}, false, nil
	}
	if err != nil {
		return WorktreeRow{}, false, err
	}
	w.IsPinned = pinned != 0
	w.IsMain = main != 0
	return w, true, nil
}

func (s *Store) ListWorktrees(ctx context.Context, repoID string) ([]WorktreeRow, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if repoID == "" {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, repo_id, path, branch, archived_branch, status, is_pinned, is_main, meta_json, created_at, updated_at
			 FROM worktrees ORDER BY id`)
	} else {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, repo_id, path, branch, archived_branch, status, is_pinned, is_main, meta_json, created_at, updated_at
			 FROM worktrees WHERE repo_id = ? ORDER BY id`, repoID)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WorktreeRow
	for rows.Next() {
		var w WorktreeRow
		var pinned, main int
		if err := rows.Scan(&w.ID, &w.RepoID, &w.Path, &w.Branch, &w.ArchivedBranch, &w.Status, &pinned, &main, &w.MetaJSON, &w.CreatedAt, &w.UpdatedAt); err != nil {
			return nil, err
		}
		w.IsPinned = pinned != 0
		w.IsMain = main != 0
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *Store) DeleteWorktree(ctx context.Context, id string) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM worktrees WHERE id = ?", id)
	return err
}

// --- Profiles CRUD ---

func (s *Store) UpsertProfile(ctx context.Context, p ProfileRecord) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	if p.ID == "" || p.Name == "" {
		return fmt.Errorf("%w: profile id and name are required", contracts.ErrInvalidParams)
	}
	now := nowRFC3339()
	if p.CreatedAt == "" {
		p.CreatedAt = now
	}
	p.UpdatedAt = now
	p.ConfigJSON = defaultJSON(p.ConfigJSON)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO profiles (id, name, config_json, is_default, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   name = excluded.name,
		   config_json = excluded.config_json,
		   is_default = excluded.is_default,
		   updated_at = excluded.updated_at`,
		p.ID, p.Name, p.ConfigJSON, boolToInt(p.IsDefault), p.CreatedAt, p.UpdatedAt,
	)
	return err
}

func (s *Store) GetProfile(ctx context.Context, id string) (ProfileRecord, bool, error) {
	var p ProfileRecord
	var isDef int
	err := s.db.QueryRowContext(ctx,
		`SELECT id, name, config_json, is_default, created_at, updated_at FROM profiles WHERE id = ?`, id,
	).Scan(&p.ID, &p.Name, &p.ConfigJSON, &isDef, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ProfileRecord{}, false, nil
	}
	if err != nil {
		return ProfileRecord{}, false, err
	}
	p.IsDefault = isDef != 0
	return p, true, nil
}

func (s *Store) ListProfiles(ctx context.Context) ([]ProfileRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, name, config_json, is_default, created_at, updated_at FROM profiles ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ProfileRecord
	for rows.Next() {
		var p ProfileRecord
		var isDef int
		if err := rows.Scan(&p.ID, &p.Name, &p.ConfigJSON, &isDef, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return nil, err
		}
		p.IsDefault = isDef != 0
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) DeleteProfile(ctx context.Context, id string) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM profiles WHERE id = ?", id)
	return err
}

// --- Settings CRUD ---

func (s *Store) SetSetting(ctx context.Context, key, valueJSON string) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	if key == "" {
		return fmt.Errorf("%w: setting key is required", contracts.ErrInvalidParams)
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO settings (key, value_json, updated_at)
		 VALUES (?, ?, ?)
		 ON CONFLICT(key) DO UPDATE SET
		   value_json = excluded.value_json,
		   updated_at = excluded.updated_at`,
		key, defaultJSON(valueJSON), nowRFC3339(),
	)
	return err
}

func (s *Store) GetSetting(ctx context.Context, key string) (SettingRecord, bool, error) {
	var r SettingRecord
	err := s.db.QueryRowContext(ctx,
		`SELECT key, value_json, updated_at FROM settings WHERE key = ?`, key,
	).Scan(&r.Key, &r.ValueJSON, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return SettingRecord{}, false, nil
	}
	if err != nil {
		return SettingRecord{}, false, err
	}
	return r, true, nil
}

func (s *Store) ListSettings(ctx context.Context) ([]SettingRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT key, value_json, updated_at FROM settings ORDER BY key`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SettingRecord
	for rows.Next() {
		var r SettingRecord
		if err := rows.Scan(&r.Key, &r.ValueJSON, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) DeleteSetting(ctx context.Context, key string) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM settings WHERE key = ?", key)
	return err
}

// --- Sessions CRUD ---

func (s *Store) UpsertSession(ctx context.Context, sess SessionRecord) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	if sess.ID == "" || sess.WorktreeID == "" || sess.Kind == "" {
		return fmt.Errorf("%w: session id, worktreeId, and kind are required", contracts.ErrInvalidParams)
	}
	now := nowRFC3339()
	if sess.CreatedAt == "" {
		sess.CreatedAt = now
	}
	sess.UpdatedAt = now
	sess.MetaJSON = defaultJSON(sess.MetaJSON)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO sessions (id, worktree_id, kind, state, incarnation_id, meta_json, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   worktree_id = excluded.worktree_id,
		   kind = excluded.kind,
		   state = excluded.state,
		   incarnation_id = excluded.incarnation_id,
		   meta_json = excluded.meta_json,
		   updated_at = excluded.updated_at`,
		sess.ID, sess.WorktreeID, sess.Kind, sess.State, sess.IncarnationID, sess.MetaJSON, sess.CreatedAt, sess.UpdatedAt,
	)
	return err
}

func (s *Store) GetSession(ctx context.Context, id string) (SessionRecord, bool, error) {
	var sess SessionRecord
	err := s.db.QueryRowContext(ctx,
		`SELECT id, worktree_id, kind, state, incarnation_id, meta_json, created_at, updated_at
		 FROM sessions WHERE id = ?`, id,
	).Scan(&sess.ID, &sess.WorktreeID, &sess.Kind, &sess.State, &sess.IncarnationID, &sess.MetaJSON, &sess.CreatedAt, &sess.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return SessionRecord{}, false, nil
	}
	if err != nil {
		return SessionRecord{}, false, err
	}
	return sess, true, nil
}

func (s *Store) ListSessions(ctx context.Context, worktreeID string) ([]SessionRecord, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if worktreeID == "" {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, worktree_id, kind, state, incarnation_id, meta_json, created_at, updated_at
			 FROM sessions ORDER BY id`)
	} else {
		rows, err = s.db.QueryContext(ctx,
			`SELECT id, worktree_id, kind, state, incarnation_id, meta_json, created_at, updated_at
			 FROM sessions WHERE worktree_id = ? ORDER BY id`, worktreeID)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SessionRecord
	for rows.Next() {
		var sess SessionRecord
		if err := rows.Scan(&sess.ID, &sess.WorktreeID, &sess.Kind, &sess.State, &sess.IncarnationID, &sess.MetaJSON, &sess.CreatedAt, &sess.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

func (s *Store) DeleteSession(ctx context.Context, id string) error {
	if err := s.requireWritable(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM sessions WHERE id = ?", id)
	return err
}
