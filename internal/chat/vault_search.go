package chat

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/store"
)

const (
	vaultCursorPrefix        = "ss2."
	vaultMaxCursorChars      = 256 * 1024
	vaultMaxCandidates       = 600
	vaultMaxQueryTokens      = 64
	vaultDefaultLimit        = 20
	vaultTypoMinLen          = 4
	vaultTypoMaxLen          = 40
	vaultTypoLenSlack        = 2
	vaultTypoMinDocFreq      = 2
	vaultTypoMinSimilarity   = 0.82
	vaultTypoMaxVocabSeeks   = 4000
	vaultTypoMaxProbes       = 8
)

// Vault cursor validation errors matching upstream SessionSearchCursorError.
var (
	ErrCursorMalformed       = fmt.Errorf("%w: malformed search cursor", contracts.ErrInvalidParams)
	ErrCursorStaleGeneration = fmt.Errorf("%w: stale search cursor generation", contracts.ErrInvalidState)
	ErrCursorDifferentQuery  = fmt.Errorf("%w: cursor belongs to a different query", contracts.ErrInvalidParams)
)

// VaultSearchRoute reports which retrieval strategy produced search results.
type VaultSearchRoute string

const (
	RoutePhrase     VaultSearchRoute = "phrase"
	RouteAnd        VaultSearchRoute = "and"
	RouteOr         VaultSearchRoute = "or"
	RouteTypoPhrase VaultSearchRoute = "typo+phrase"
	RouteTypoAnd    VaultSearchRoute = "typo+and"
	RouteTypoOr     VaultSearchRoute = "typo+or"
)

// VaultSessionDoc indexes session-level metadata for AI-Vault FTS5 search.
type VaultSessionDoc struct {
	SessionID  string    `json:"sessionId"`
	Title      string    `json:"title"`
	WorktreeID string    `json:"worktreeId,omitempty"`
	Agent      string    `json:"agent,omitempty"`
	UpdatedAt  time.Time `json:"updatedAt"`
}

// VaultMessageDoc indexes one normalized chat message for AI-Vault FTS5 search.
type VaultMessageDoc struct {
	SessionID  string    `json:"sessionId"`
	Seq        uint64    `json:"seq"`
	Role       string    `json:"role"`
	Content    string    `json:"content"`
	WorktreeID string    `json:"worktreeId,omitempty"`
	Agent      string    `json:"agent,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

// VaultSearchScope restricts AI-Vault search hits.
type VaultSearchScope struct {
	WorktreeID string
	Agent      string
	SessionID  string
	Since      time.Time
	Until      time.Time
}

// VaultSearchRequest carries a query, scope, pagination limit, and optional cursor.
type VaultSearchRequest struct {
	Query  string
	Scope  VaultSearchScope
	Limit  int
	Cursor string
}

// VaultSearchHit represents one ranked session hit with snippet and route metadata.
type VaultSearchHit struct {
	SessionID  string    `json:"sessionId"`
	Title      string    `json:"title"`
	WorktreeID string    `json:"worktreeId,omitempty"`
	Agent      string    `json:"agent,omitempty"`
	Snippet    string    `json:"snippet"`
	Score      float64   `json:"score"`
	Duplicates int       `json:"duplicates"`
	UpdatedAt  time.Time `json:"updatedAt"`
}

// VaultSearchResponse is one page of ranked AI-Vault results.
type VaultSearchResponse struct {
	Hits           []VaultSearchHit `json:"hits"`
	NextCursor     string           `json:"nextCursor,omitempty"`
	Route          VaultSearchRoute `json:"route"`
	RepairedTerms  []string         `json:"repairedTerms,omitempty"`
	QueryTruncated bool             `json:"queryTruncated,omitempty"`
	Incomplete     bool             `json:"incomplete,omitempty"`
}

// PlannedQuery is the parsed and sanitized FTS5 query plan.
type PlannedQuery struct {
	Literal   bool     `json:"literal"`
	Truncated bool     `json:"truncated"`
	Terms     []string `json:"terms"`
	Body      []string `json:"body"`
	Phrase    []string `json:"phrase"`
}

type frozenCursorHit struct {
	SessionID string  `json:"s"`
	Score     float64 `json:"score"`
	Dups      int     `json:"d"`
}

type vaultRankedCursor struct {
	V              int               `json:"v"`
	Incarnation    string            `json:"i"`
	Generation     int64             `json:"g"`
	Revision       int64             `json:"r"`
	Key            string            `json:"k"`
	Offset         int               `json:"o"`
	Hits           []frozenCursorHit `json:"hits"`
	Route          VaultSearchRoute  `json:"route"`
	RepairedTerms  []string          `json:"repairedTerms,omitempty"`
	Incomplete     bool              `json:"incomplete"`
	QueryTruncated bool              `json:"queryTruncated"`
}

// VaultSearchEngine provides direct pure-Go SQLite FTS5 AI-Vault indexing and ranked search.
// All mutations verify store write readiness and record durable intent via internal/store.
type VaultSearchEngine struct {
	mu          sync.Mutex
	store       *store.Store
	db          *sql.DB
	incarnation string
	revision    int64
}

// NewVaultSearchEngine initializes the FTS5 tables on the store's SQLite database.
func NewVaultSearchEngine(ctx context.Context, st *store.Store) (*VaultSearchEngine, error) {
	if st == nil {
		return nil, fmt.Errorf("%w: store is required", contracts.ErrInvalidParams)
	}
	db := st.DB()
	if db == nil {
		return nil, fmt.Errorf("%w: store db is nil", contracts.ErrInvalidState)
	}
	schema := `
CREATE TABLE IF NOT EXISTS chat_vault_sessions (
	session_id  TEXT PRIMARY KEY,
	title       TEXT NOT NULL DEFAULT '',
	worktree_id TEXT NOT NULL DEFAULT '',
	agent       TEXT NOT NULL DEFAULT '',
	updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS chat_vault_messages (
	id           INTEGER PRIMARY KEY AUTOINCREMENT,
	session_id   TEXT NOT NULL,
	seq          INTEGER NOT NULL,
	role         TEXT NOT NULL,
	content      TEXT NOT NULL,
	content_hash TEXT NOT NULL,
	worktree_id  TEXT NOT NULL DEFAULT '',
	agent        TEXT NOT NULL DEFAULT '',
	timestamp    TEXT NOT NULL,
	UNIQUE(session_id, content_hash)
);

CREATE INDEX IF NOT EXISTS idx_chat_vault_messages_session ON chat_vault_messages(session_id);
CREATE INDEX IF NOT EXISTS idx_chat_vault_messages_updated ON chat_vault_messages(timestamp);

CREATE VIRTUAL TABLE IF NOT EXISTS chat_vault_fts USING fts5(
	session_id UNINDEXED,
	msg_id UNINDEXED,
	title,
	content,
	worktree_id UNINDEXED,
	agent UNINDEXED,
	tokenize = 'porter unicode61'
);
`
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return nil, fmt.Errorf("init chat vault fts5 schema: %w", err)
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d", time.Now().UnixNano())))
	return &VaultSearchEngine{
		store:       st,
		db:          db,
		incarnation: hex.EncodeToString(sum[:8]),
	}, nil
}

// ContentHash computes the canonical deduplication hash for normalized content.
func ContentHash(content string) string {
	norm := strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(content))), " ")
	sum := sha256.Sum256([]byte(norm))
	return hex.EncodeToString(sum[:])
}

// UpsertSession indexes or updates session title and scope metadata.
func (v *VaultSearchEngine) UpsertSession(ctx context.Context, doc VaultSessionDoc) error {
	if strings.TrimSpace(doc.SessionID) == "" {
		return fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
	}
	if v.store.NeedsReconciliation() {
		return contracts.ErrReconciliationRequired
	}
	if doc.UpdatedAt.IsZero() {
		doc.UpdatedAt = time.Now().UTC()
	}
	payload, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	if _, err := v.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     "vault.session." + doc.SessionID,
		Payload: payload,
	}); err != nil {
		return err
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	tx, err := v.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO chat_vault_sessions (session_id, title, worktree_id, agent, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(session_id) DO UPDATE SET
			title = excluded.title,
			worktree_id = excluded.worktree_id,
			agent = excluded.agent,
			updated_at = excluded.updated_at`,
		doc.SessionID, doc.Title, doc.WorktreeID, doc.Agent, doc.UpdatedAt.UTC().Format(time.RFC3339Nano),
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM chat_vault_fts WHERE session_id = ? AND msg_id = 0`, doc.SessionID); err != nil {
		return err
	}
	if strings.TrimSpace(doc.Title) != "" {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO chat_vault_fts (session_id, msg_id, title, content, worktree_id, agent)
			VALUES (?, 0, ?, '', ?, ?)`,
			doc.SessionID, doc.Title, doc.WorktreeID, doc.Agent,
		); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	v.revision++
	return nil
}

// IndexMessage inserts a message into SQLite and FTS5, deduplicating by content hash per session.
// Returns deduped=true when identical normalized content was already indexed for the session.
func (v *VaultSearchEngine) IndexMessage(ctx context.Context, msg VaultMessageDoc) (deduped bool, err error) {
	if strings.TrimSpace(msg.SessionID) == "" {
		return false, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
	}
	if v.store.NeedsReconciliation() {
		return false, contracts.ErrReconciliationRequired
	}
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now().UTC()
	}
	hash := ContentHash(msg.Content)
	payload, err := json.Marshal(struct {
		VaultMessageDoc
		ContentHash string `json:"contentHash"`
	}{msg, hash})
	if err != nil {
		return false, err
	}
	if _, err := v.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     fmt.Sprintf("vault.msg.%s.%s", msg.SessionID, hash[:16]),
		Payload: payload,
	}); err != nil {
		return false, err
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	tx, err := v.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	// Ensure session row exists.
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO chat_vault_sessions (session_id, title, worktree_id, agent, updated_at)
		VALUES (?, '', ?, ?, ?)
		ON CONFLICT(session_id) DO UPDATE SET
			updated_at = CASE WHEN excluded.updated_at > chat_vault_sessions.updated_at THEN excluded.updated_at ELSE chat_vault_sessions.updated_at END,
			worktree_id = CASE WHEN chat_vault_sessions.worktree_id = '' THEN excluded.worktree_id ELSE chat_vault_sessions.worktree_id END,
			agent = CASE WHEN chat_vault_sessions.agent = '' THEN excluded.agent ELSE chat_vault_sessions.agent END`,
		msg.SessionID, msg.WorktreeID, msg.Agent, msg.Timestamp.UTC().Format(time.RFC3339Nano),
	); err != nil {
		return false, err
	}

	var existingID int64
	err = tx.QueryRowContext(ctx,
		`SELECT id FROM chat_vault_messages WHERE session_id = ? AND content_hash = ?`,
		msg.SessionID, hash,
	).Scan(&existingID)
	if err == nil {
		return true, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}

	res, err := tx.ExecContext(ctx, `
		INSERT INTO chat_vault_messages (session_id, seq, role, content, content_hash, worktree_id, agent, timestamp)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		msg.SessionID, msg.Seq, msg.Role, msg.Content, hash, msg.WorktreeID, msg.Agent,
		msg.Timestamp.UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return false, err
	}
	msgID, err := res.LastInsertId()
	if err != nil {
		return false, err
	}
	var title, wtID, agent string
	_ = tx.QueryRowContext(ctx, `SELECT title, worktree_id, agent FROM chat_vault_sessions WHERE session_id = ?`, msg.SessionID).Scan(&title, &wtID, &agent)
	if wtID == "" {
		wtID = msg.WorktreeID
	}
	if agent == "" {
		agent = msg.Agent
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO chat_vault_fts (session_id, msg_id, title, content, worktree_id, agent)
		VALUES (?, ?, ?, ?, ?, ?)`,
		msg.SessionID, msgID, title, msg.Content, wtID, agent,
	); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	v.revision++
	return false, nil
}

// DeleteSession removes all indexed rows for sessionID.
func (v *VaultSearchEngine) DeleteSession(ctx context.Context, sessionID string) error {
	if v.store.NeedsReconciliation() {
		return contracts.ErrReconciliationRequired
	}
	if _, err := v.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     "vault.session.delete." + sessionID,
		Payload: []byte(sessionID),
	}); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	tx, err := v.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `DELETE FROM chat_vault_fts WHERE session_id = ?`, sessionID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM chat_vault_messages WHERE session_id = ?`, sessionID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM chat_vault_sessions WHERE session_id = ?`, sessionID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	v.revision++
	return nil
}

// PruneOlderThan removes indexed messages and empty sessions older than cutoff.
func (v *VaultSearchEngine) PruneOlderThan(ctx context.Context, cutoff time.Time) (int64, error) {
	if v.store.NeedsReconciliation() {
		return 0, contracts.ErrReconciliationRequired
	}
	cutoffStr := cutoff.UTC().Format(time.RFC3339Nano)
	if _, err := v.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     "vault.prune." + cutoffStr,
		Payload: []byte(cutoffStr),
	}); err != nil {
		return 0, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	tx, err := v.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chat_vault_fts WHERE msg_id IN (
			SELECT id FROM chat_vault_messages WHERE timestamp < ?
		)`, cutoffStr); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM chat_vault_messages WHERE timestamp < ?`, cutoffStr)
	if err != nil {
		return 0, err
	}
	deleted, _ := res.RowsAffected()
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chat_vault_fts WHERE msg_id = 0 AND session_id IN (
			SELECT session_id FROM chat_vault_sessions
			WHERE updated_at < ? AND session_id NOT IN (SELECT DISTINCT session_id FROM chat_vault_messages)
		)`, cutoffStr); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chat_vault_sessions
		WHERE updated_at < ? AND session_id NOT IN (SELECT DISTINCT session_id FROM chat_vault_messages)`,
		cutoffStr); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	if deleted > 0 {
		v.revision++
	}
	return deleted, nil
}

// PlanSearchQuery parses user input into a safe FTS5 query plan with truncation cap.
func PlanSearchQuery(raw string) PlannedQuery {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return PlannedQuery{}
	}
	var plan PlannedQuery
	if strings.HasPrefix(trimmed, `"`) && strings.HasSuffix(trimmed, `"`) && len(trimmed) >= 2 {
		inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
		if inner != "" {
			plan.Literal = true
			plan.Phrase = tokenizeSearch(inner)
			plan.Terms = append([]string(nil), plan.Phrase...)
			plan.Body = append([]string(nil), plan.Phrase...)
		}
	} else {
		tokens := tokenizeSearch(trimmed)
		plan.Terms = tokens
		plan.Body = append([]string(nil), tokens...)
		if len(tokens) >= 2 {
			plan.Phrase = append([]string(nil), tokens...)
		}
	}
	if len(plan.Terms) > vaultMaxQueryTokens {
		plan.Terms = plan.Terms[:vaultMaxQueryTokens]
		plan.Body = plan.Body[:min(len(plan.Body), vaultMaxQueryTokens)]
		plan.Phrase = plan.Phrase[:min(len(plan.Phrase), vaultMaxQueryTokens)]
		plan.Truncated = true
	}
	return plan
}

func tokenizeSearch(s string) []string {
	var out []string
	var buf strings.Builder
	flush := func() {
		if buf.Len() > 0 {
			out = append(out, buf.String())
			buf.Reset()
		}
	}
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			buf.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return out
}

// QuoteFTSTerm safely quotes a single token as an FTS5 string literal.
func QuoteFTSTerm(term string) string {
	return `"` + strings.ReplaceAll(term, `"`, `""`) + `"`
}

func buildPhraseExpr(tokens []string) string {
	if len(tokens) == 0 {
		return ""
	}
	quoted := make([]string, len(tokens))
	for i, t := range tokens {
		quoted[i] = strings.ReplaceAll(t, `"`, `""`)
	}
	return `"` + strings.Join(quoted, " ") + `"`
}

func buildAndExpr(tokens []string) string {
	quoted := make([]string, len(tokens))
	for i, t := range tokens {
		quoted[i] = QuoteFTSTerm(t)
	}
	return strings.Join(quoted, " AND ")
}

func buildOrExpr(tokens []string) string {
	quoted := make([]string, len(tokens))
	for i, t := range tokens {
		quoted[i] = QuoteFTSTerm(t)
	}
	return strings.Join(quoted, " OR ")
}

func queryKey(query string, scope VaultSearchScope) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%s|%s|%d|%d",
		strings.TrimSpace(query),
		scope.WorktreeID,
		scope.Agent,
		scope.SessionID,
		scope.Since.UnixNano(),
		scope.Until.UnixNano(),
	)
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// Search executes a scoped FTS5 search with route fallback, typo repair, ranked cursor
// pagination, title retrieval, and snippet generation.
func (v *VaultSearchEngine) Search(ctx context.Context, req VaultSearchRequest) (VaultSearchResponse, error) {
	if err := ctx.Err(); err != nil {
		return VaultSearchResponse{}, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = vaultDefaultLimit
	}
	if limit > vaultMaxCandidates {
		limit = vaultMaxCandidates
	}

	v.mu.Lock()
	rev := v.revision
	inc := v.incarnation
	v.mu.Unlock()

	key := queryKey(req.Query, req.Scope)
	if req.Cursor != "" {
		cur, err := decodeVaultCursor(req.Cursor, rev, key, inc)
		if err != nil {
			return VaultSearchResponse{}, err
		}
		return v.hydratePage(ctx, cur, limit)
	}

	plan := PlanSearchQuery(req.Query)
	if len(plan.Terms) == 0 {
		return VaultSearchResponse{Hits: []VaultSearchHit{}, Route: RouteAnd}, nil
	}

	var (
		hits          []frozenCursorHit
		route         VaultSearchRoute
		repairedTerms []string
	)
	tryRoute := func(r VaultSearchRoute, expr string) (bool, error) {
		if expr == "" {
			return false, nil
		}
		found, err := v.queryFTS(ctx, expr, req.Scope)
		if err != nil {
			return false, err
		}
		if len(found) > 0 {
			hits = found
			route = r
			return true, nil
		}
		return false, nil
	}

	// 1. Exact phrase -> AND (appending unique non-phrase matches for unquoted queries) -> OR.
	if len(plan.Phrase) > 0 {
		if ok, err := tryRoute(RoutePhrase, buildPhraseExpr(plan.Phrase)); err != nil {
			return VaultSearchResponse{}, err
		} else if ok {
			if !plan.Literal && len(plan.Body) > 1 {
				if extra, err := v.queryFTS(ctx, buildAndExpr(plan.Body), req.Scope); err == nil && len(extra) > 0 {
					hits = mergeUniqueHits(hits, extra)
				}
			}
			return v.buildFirstPage(ctx, hits, route, plan, nil, rev, key, inc, limit)
		}
	}
	if !plan.Literal && len(plan.Body) > 0 {
		if ok, err := tryRoute(RouteAnd, buildAndExpr(plan.Body)); err != nil {
			return VaultSearchResponse{}, err
		} else if ok {
			return v.buildFirstPage(ctx, hits, route, plan, nil, rev, key, inc, limit)
		}
		if len(plan.Body) > 1 {
			if ok, err := tryRoute(RouteOr, buildOrExpr(plan.Body)); err != nil {
				return VaultSearchResponse{}, err
			} else if ok {
				return v.buildFirstPage(ctx, hits, route, plan, nil, rev, key, inc, limit)
			}
		}
	}

	// 2. Typo repair fallback against live vocabulary.
	repaired, changed := v.repairTerms(ctx, plan.Terms, req.Scope)
	if changed {
		repairedTerms = repaired
		if len(repaired) >= 2 {
			if ok, err := tryRoute(RouteTypoPhrase, buildPhraseExpr(repaired)); err != nil {
				return VaultSearchResponse{}, err
			} else if ok {
				return v.buildFirstPage(ctx, hits, route, plan, repairedTerms, rev, key, inc, limit)
			}
		}
		if ok, err := tryRoute(RouteTypoAnd, buildAndExpr(repaired)); err != nil {
			return VaultSearchResponse{}, err
		} else if ok {
			return v.buildFirstPage(ctx, hits, route, plan, repairedTerms, rev, key, inc, limit)
		}
		if len(repaired) > 1 {
			if ok, err := tryRoute(RouteTypoOr, buildOrExpr(repaired)); err != nil {
				return VaultSearchResponse{}, err
			} else if ok {
				return v.buildFirstPage(ctx, hits, route, plan, repairedTerms, rev, key, inc, limit)
			}
		}
	}

	return VaultSearchResponse{
		Hits:           []VaultSearchHit{},
		Route:          RouteAnd,
		RepairedTerms:  repairedTerms,
		QueryTruncated: plan.Truncated,
	}, nil
}

func mergeUniqueHits(primary, secondary []frozenCursorHit) []frozenCursorHit {
	seen := make(map[string]struct{}, len(primary))
	for _, h := range primary {
		seen[h.SessionID] = struct{}{}
	}
	out := append([]frozenCursorHit(nil), primary...)
	for _, h := range secondary {
		if _, exists := seen[h.SessionID]; exists {
			continue
		}
		seen[h.SessionID] = struct{}{}
		out = append(out, h)
		if len(out) >= vaultMaxCandidates {
			break
		}
	}
	return out
}

func (v *VaultSearchEngine) queryFTS(ctx context.Context, matchExpr string, scope VaultSearchScope) ([]frozenCursorHit, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var conds []string
	var args []any
	conds = append(conds, "chat_vault_fts MATCH ?")
	args = append(args, matchExpr)
	if scope.WorktreeID != "" {
		conds = append(conds, "worktree_id = ?")
		args = append(args, scope.WorktreeID)
	}
	if scope.Agent != "" {
		conds = append(conds, "agent = ?")
		args = append(args, scope.Agent)
	}
	if scope.SessionID != "" {
		conds = append(conds, "session_id = ?")
		args = append(args, scope.SessionID)
	}

	// Execute bm25() directly on the FTS5 virtual table without GROUP BY/JOIN
	// flattening so SQLite always has the FTS5 cursor context for bm25().
	query := `
		SELECT session_id, bm25(chat_vault_fts, 0.0, 0.0, 5.0, 1.0, 0.0, 0.0) AS rank_val
		FROM chat_vault_fts
		WHERE ` + strings.Join(conds, " AND ") + `
		ORDER BY rank_val ASC
		LIMIT ?`
	args = append(args, vaultMaxCandidates*4)

	rows, err := v.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("fts5 query failed: %w", err)
	}

	type aggHit struct {
		score     float64
		dups      int
		updatedAt string
	}
	bySession := make(map[string]*aggHit)
	for rows.Next() {
		var sid string
		var bm25Val float64
		if err := rows.Scan(&sid, &bm25Val); err != nil {
			_ = rows.Close()
			return nil, err
		}
		score := -bm25Val
		if cur, ok := bySession[sid]; ok {
			cur.dups++
			if score > cur.score {
				cur.score = score
			}
		} else {
			bySession[sid] = &aggHit{score: score, dups: 1}
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	sinceStr := ""
	if !scope.Since.IsZero() {
		sinceStr = scope.Since.UTC().Format(time.RFC3339Nano)
	}
	untilStr := ""
	if !scope.Until.IsZero() {
		untilStr = scope.Until.UTC().Format(time.RFC3339Nano)
	}

	var out []frozenCursorHit
	for sid, agg := range bySession {
		var updatedStr string
		err := v.db.QueryRowContext(ctx,
			`SELECT updated_at FROM chat_vault_sessions WHERE session_id = ?`, sid,
		).Scan(&updatedStr)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if sinceStr != "" && updatedStr < sinceStr {
			continue
		}
		if untilStr != "" && updatedStr > untilStr {
			continue
		}
		agg.updatedAt = updatedStr
		out = append(out, frozenCursorHit{
			SessionID: sid,
			Score:     agg.score,
			Dups:      agg.dups,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		ui := bySession[out[i].SessionID].updatedAt
		uj := bySession[out[j].SessionID].updatedAt
		if ui != uj {
			return ui > uj
		}
		return out[i].SessionID < out[j].SessionID
	})
	if len(out) > vaultMaxCandidates {
		out = out[:vaultMaxCandidates]
	}
	return out, nil
}

func (v *VaultSearchEngine) buildFirstPage(
	ctx context.Context,
	hits []frozenCursorHit,
	route VaultSearchRoute,
	plan PlannedQuery,
	repairedTerms []string,
	rev int64,
	key string,
	inc string,
	limit int,
) (VaultSearchResponse, error) {
	cur := vaultRankedCursor{
		V:              2,
		Incarnation:    inc,
		Generation:     rev,
		Revision:       rev,
		Key:            key,
		Offset:         0,
		Hits:           hits,
		Route:          route,
		RepairedTerms:  repairedTerms,
		QueryTruncated: plan.Truncated,
	}
	return v.hydratePage(ctx, cur, limit)
}

func (v *VaultSearchEngine) hydratePage(ctx context.Context, cur vaultRankedCursor, limit int) (VaultSearchResponse, error) {
	if err := ctx.Err(); err != nil {
		return VaultSearchResponse{}, err
	}
	end := min(cur.Offset+limit, len(cur.Hits))
	slice := cur.Hits[cur.Offset:end]
	out := make([]VaultSearchHit, 0, len(slice))
	for _, fh := range slice {
		var title, wtID, agent, updatedStr string
		err := v.db.QueryRowContext(ctx,
			`SELECT title, worktree_id, agent, updated_at FROM chat_vault_sessions WHERE session_id = ?`,
			fh.SessionID,
		).Scan(&title, &wtID, &agent, &updatedStr)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return VaultSearchResponse{}, err
		}
		updatedAt, _ := time.Parse(time.RFC3339Nano, updatedStr)
		var content string
		_ = v.db.QueryRowContext(ctx,
			`SELECT content FROM chat_vault_messages WHERE session_id = ? ORDER BY seq DESC LIMIT 1`,
			fh.SessionID,
		).Scan(&content)
		out = append(out, VaultSearchHit{
			SessionID:  fh.SessionID,
			Title:      title,
			WorktreeID: wtID,
			Agent:      agent,
			Snippet:    BuildSnippet(content, cur.RepairedTerms, 180),
			Score:      fh.Score,
			Duplicates: fh.Dups,
			UpdatedAt:  updatedAt,
		})
	}
	var nextCursor string
	if end < len(cur.Hits) {
		next := cur
		next.Offset = end
		nextCursor = encodeVaultCursor(next)
	}
	return VaultSearchResponse{
		Hits:           out,
		NextCursor:     nextCursor,
		Route:          cur.Route,
		RepairedTerms:  cur.RepairedTerms,
		QueryTruncated: cur.QueryTruncated,
		Incomplete:     cur.Incomplete,
	}, nil
}

// BuildSnippet extracts a concise snippet centered around the first matching term.
func BuildSnippet(content string, terms []string, maxLen int) string {
	clean := strings.Join(strings.Fields(content), " ")
	if maxLen <= 0 {
		maxLen = 180
	}
	if len(clean) <= maxLen {
		return clean
	}
	lower := strings.ToLower(clean)
	pos := -1
	for _, t := range terms {
		if t == "" {
			continue
		}
		if idx := strings.Index(lower, strings.ToLower(t)); idx >= 0 {
			pos = idx
			break
		}
	}
	if pos < 0 {
		return truncateUTF8(clean, maxLen) + "..."
	}
	start := max(0, pos-maxLen/3)
	end := min(len(clean), start+maxLen)
	snippet := clean[start:end]
	if start > 0 {
		snippet = "..." + snippet
	}
	if end < len(clean) {
		snippet = snippet + "..."
	}
	return snippet
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}

func encodeVaultCursor(c vaultRankedCursor) string {
	b, _ := json.Marshal(c)
	return vaultCursorPrefix + base64.RawURLEncoding.EncodeToString(b)
}

func decodeVaultCursor(raw string, revision int64, key, incarnation string) (vaultRankedCursor, error) {
	if !strings.HasPrefix(raw, vaultCursorPrefix) || len(raw) > vaultMaxCursorChars {
		return vaultRankedCursor{}, ErrCursorMalformed
	}
	data, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(raw, vaultCursorPrefix))
	if err != nil {
		return vaultRankedCursor{}, ErrCursorMalformed
	}
	var c vaultRankedCursor
	if err := json.Unmarshal(data, &c); err != nil {
		return vaultRankedCursor{}, ErrCursorMalformed
	}
	if c.V != 2 || c.Incarnation == "" || c.Offset < 0 || c.Offset >= len(c.Hits) || len(c.Hits) > vaultMaxCandidates {
		return vaultRankedCursor{}, ErrCursorMalformed
	}
	seen := make(map[string]struct{}, len(c.Hits))
	for _, h := range c.Hits {
		if h.SessionID == "" || h.Dups <= 0 {
			return vaultRankedCursor{}, ErrCursorMalformed
		}
		if _, dup := seen[h.SessionID]; dup {
			return vaultRankedCursor{}, ErrCursorMalformed
		}
		seen[h.SessionID] = struct{}{}
	}
	if c.Revision != revision || c.Incarnation != incarnation {
		return vaultRankedCursor{}, ErrCursorStaleGeneration
	}
	if c.Key != key {
		return vaultRankedCursor{}, ErrCursorDifferentQuery
	}
	return c, nil
}

// repairTerms attempts typo repair matching upstream SessionSearchTypoRepair:
// indel/LCS similarity >= 0.82, prefix widening ([:2], swapped[:2], [:1]),
// minimum doc frequency >= 2, validated against live scoped rows.
func (v *VaultSearchEngine) repairTerms(ctx context.Context, terms []string, scope VaultSearchScope) ([]string, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if _, err := v.db.ExecContext(ctx,
		`CREATE VIRTUAL TABLE IF NOT EXISTS temp.chat_vault_vocab USING fts5vocab(main, chat_vault_fts, 'instance')`,
	); err != nil {
		return terms, false
	}

	repaired := make([]string, len(terms))
	copy(repaired, terms)
	changed := false
	budget := vaultTypoMaxVocabSeeks

	for i, term := range terms {
		lower := strings.ToLower(term)
		l := utf8.RuneCountInString(lower)
		if l < vaultTypoMinLen || l > vaultTypoMaxLen {
			continue
		}
		// Keep exact terms that already match live scoped rows.
		if found, err := v.queryFTS(ctx, QuoteFTSTerm(lower), scope); err == nil && len(found) > 0 {
			continue
		}
		runes := []rune(lower)
		prefixes := []string{
			string(runes[:2]),
			string([]rune{runes[1], runes[0]}),
			string(runes[:1]),
		}
		for _, prefix := range prefixes {
			if best := v.bestTypoCandidate(ctx, lower, prefix, scope, &budget); best != "" {
				repaired[i] = best
				changed = true
				break
			}
		}
	}
	return repaired, changed
}

type typoCandidate struct {
	term  string
	score float64
}

func (v *VaultSearchEngine) bestTypoCandidate(ctx context.Context, lowered, prefix string, scope VaultSearchScope, budget *int) string {
	targetLen := utf8.RuneCountInString(lowered)
	var candidates []typoCandidate
	next := prefix
	for *budget > 0 {
		*budget--
		var term string
		err := v.db.QueryRowContext(ctx,
			`SELECT term FROM temp.chat_vault_vocab WHERE term >= ? ORDER BY term LIMIT 1`,
			next,
		).Scan(&term)
		if err != nil || !strings.HasPrefix(term, prefix) {
			break
		}
		next = term + "\x00"
		tLen := utf8.RuneCountInString(term)
		if tLen >= max(vaultTypoMinLen-1, targetLen-vaultTypoLenSlack) && tLen <= targetLen+vaultTypoLenSlack {
			score := indelSimilarity(lowered, term)
			if score >= vaultTypoMinSimilarity {
				candidates = append(candidates, typoCandidate{term: term, score: score})
			}
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		return candidates[i].term < candidates[j].term
	})
	if len(candidates) > vaultTypoMaxProbes {
		candidates = candidates[:vaultTypoMaxProbes]
	}
	var best string
	var bestScore float64
	var bestRows int
	for _, cand := range candidates {
		rows := v.countScopedRows(ctx, QuoteFTSTerm(cand.term), scope)
		if rows < vaultTypoMinDocFreq {
			continue
		}
		if best == "" || cand.score > bestScore || (cand.score == bestScore && rows > bestRows) {
			best = cand.term
			bestScore = cand.score
			bestRows = rows
		}
	}
	return best
}

func (v *VaultSearchEngine) countScopedRows(ctx context.Context, expr string, scope VaultSearchScope) int {
	conds := []string{"chat_vault_fts MATCH ?"}
	args := []any{expr}
	if scope.WorktreeID != "" {
		conds = append(conds, "worktree_id = ?")
		args = append(args, scope.WorktreeID)
	}
	if scope.Agent != "" {
		conds = append(conds, "agent = ?")
		args = append(args, scope.Agent)
	}
	if scope.SessionID != "" {
		conds = append(conds, "session_id = ?")
		args = append(args, scope.SessionID)
	}
	var count int
	_ = v.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM chat_vault_fts WHERE `+strings.Join(conds, " AND "),
		args...,
	).Scan(&count)
	return count
}

// indelSimilarity computes normalized LCS similarity: 2*LCS(a,b) / (|a|+|b|).
func indelSimilarity(a, b string) float64 {
	ra, rb := []rune(a), []rune(b)
	if len(ra) == 0 && len(rb) == 0 {
		return 1
	}
	start := 0
	for start < len(ra) && start < len(rb) && ra[start] == rb[start] {
		start++
	}
	row := make([]int, len(ra)+1)
	for i := start; i < len(rb); i++ {
		diag := 0
		for j := start; j < len(ra); j++ {
			above := row[j+1]
			if ra[j] == rb[i] {
				row[j+1] = diag + 1
			} else if above > row[j] {
				row[j+1] = above
			} else {
				row[j+1] = row[j]
			}
			diag = above
		}
	}
	return float64(2*(start+row[len(ra)])) / float64(len(ra)+len(rb))
}
