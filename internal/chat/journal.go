package chat

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/store"
)

// Journal sentinel errors.
var (
	ErrSessionNotFound    = fmt.Errorf("%w: chat session not found", contracts.ErrInvalidState)
	ErrCheckpointNotFound = fmt.Errorf("%w: checkpoint not found", contracts.ErrInvalidState)
	ErrAttachmentNotFound = fmt.Errorf("%w: attachment not found", contracts.ErrInvalidState)
	ErrPathTraversal      = fmt.Errorf("%w: path traversal rejected", contracts.ErrInvalidParams)
)

// ChatRole identifies the author role of a journal event.
type ChatRole string

const (
	RoleSystem    ChatRole = "system"
	RoleUser      ChatRole = "user"
	RoleAssistant ChatRole = "assistant"
	RoleTool      ChatRole = "tool"
)

// JournalEventKind classifies an append-only native chat event.
type JournalEventKind string

const (
	EventMessage    JournalEventKind = "message"
	EventToolCall   JournalEventKind = "tool_call"
	EventToolResult JournalEventKind = "tool_result"
	EventCheckpoint JournalEventKind = "checkpoint"
	EventAdoption   JournalEventKind = "adoption"
	EventRename     JournalEventKind = "rename"
	EventAttachment JournalEventKind = "attachment"
)

// JournalEvent is one immutable append-only event inside a chat session.
type JournalEvent struct {
	SessionID  string            `json:"sessionId"`
	Seq        uint64            `json:"seq"`
	EntryID    string            `json:"entryId,omitempty"`
	SubagentID string            `json:"subagentId,omitempty"`
	Role       ChatRole          `json:"role"`
	Kind       JournalEventKind  `json:"kind"`
	Content    string            `json:"content"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	Timestamp  time.Time         `json:"timestamp"`
}

// EventQuery constrains JournalStore.Events reads, including subagent entry-ID bounds.
type EventQuery struct {
	AfterSeq   uint64
	Limit      int
	SubagentID string
	MinEntryID string
	MaxEntryID string
}

// ChatSession stores metadata for a native chat session.
type ChatSession struct {
	ID            string    `json:"id"`
	Title         string    `json:"title"`
	WorktreeID    string    `json:"worktreeId,omitempty"`
	Agent         string    `json:"agent,omitempty"`
	AdoptedFrom   string    `json:"adoptedFrom,omitempty"`
	NextSeq       uint64    `json:"nextSeq"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
	RetainedUntil time.Time `json:"retainedUntil,omitempty"`
}

// ChatCheckpoint captures a named rollback/bookmark point in a session journal.
type ChatCheckpoint struct {
	ID          string    `json:"id"`
	SessionID   string    `json:"sessionId"`
	Seq         uint64    `json:"seq"`
	Label       string    `json:"label"`
	ContentHash string    `json:"contentHash"`
	CreatedAt   time.Time `json:"createdAt"`
}

// AttachmentRecord stores metadata for a chat attachment or paste-file.
type AttachmentRecord struct {
	ID          string    `json:"id"`
	SessionID   string    `json:"sessionId"`
	Name        string    `json:"name"`
	MimeType    string    `json:"mimeType"`
	Size        int64     `json:"size"`
	ContentHash string    `json:"contentHash"`
	RelPath     string    `json:"relPath"`
	CreatedAt   time.Time `json:"createdAt"`
}

// JournalStore manages append-only native chat sessions, checkpoints, attachments,
// conversation naming/adoption, and retention cleanup. Every durable write flows
// through internal/store.
type JournalStore struct {
	mu            sync.RWMutex
	store         *store.Store
	attachmentDir string
	now           func() time.Time
	sessions      map[string]*ChatSession
	events        map[string][]JournalEvent
	checkpoints   map[string][]ChatCheckpoint
	attachments   map[string]map[string]AttachmentRecord
}

// NewJournalStore creates a JournalStore backed by st. If attachmentDir is empty,
// attachment byte persistence returns ErrInvalidParams.
func NewJournalStore(st *store.Store, attachmentDir string) (*JournalStore, error) {
	if st == nil {
		return nil, fmt.Errorf("%w: store is required", contracts.ErrInvalidParams)
	}
	if attachmentDir != "" {
		if err := os.MkdirAll(attachmentDir, 0o700); err != nil {
			return nil, fmt.Errorf("create attachment dir: %w", err)
		}
	}
	return &JournalStore{
		store:         st,
		attachmentDir: attachmentDir,
		now:           func() time.Time { return time.Now().UTC() },
		sessions:      make(map[string]*ChatSession),
		events:        make(map[string][]JournalEvent),
		checkpoints:   make(map[string][]ChatCheckpoint),
		attachments:   make(map[string]map[string]AttachmentRecord),
	}, nil
}

func (j *JournalStore) persist(ctx context.Context, key string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if _, err := j.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     key,
		Payload: payload,
	}); err != nil {
		return err
	}
	return nil
}

// Flush commits all pending journal mutations through the store's group-commit writer.
func (j *JournalStore) Flush(ctx context.Context) error {
	_, err := j.store.Flush(ctx)
	return err
}

// HydrateFromStore reloads persisted chat sessions, events, checkpoints, and attachments
// from SQLite kv_state (skipping deleted or pruned sessions). It is idempotent.
func (j *JournalStore) HydrateFromStore(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	type kvEntry struct {
		key     string
		payload []byte
	}
	var entries []kvEntry

	rows, err := j.store.DB().QueryContext(ctx, `SELECT key, payload FROM kv_state WHERE key LIKE 'chat.%' ORDER BY key`)
	if err != nil {
		return fmt.Errorf("hydrate chat kv_state: %w", err)
	}
	for rows.Next() {
		var e kvEntry
		if err := rows.Scan(&e.key, &e.payload); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan chat kv_state: %w", err)
		}
		entries = append(entries, e)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close chat kv_state rows: %w", err)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate chat kv_state: %w", err)
	}

	deleted := make(map[string]struct{})
	sessions := make(map[string]*ChatSession)
	events := make(map[string]map[uint64]JournalEvent)
	checkpoints := make(map[string]map[string]ChatCheckpoint)
	attachments := make(map[string]map[string]AttachmentRecord)

	for _, e := range entries {
		switch {
		case strings.HasPrefix(e.key, "chat.session.deleted."):
			deleted[strings.TrimPrefix(e.key, "chat.session.deleted.")] = struct{}{}
		case strings.HasPrefix(e.key, "chat.session.pruned."):
			deleted[strings.TrimPrefix(e.key, "chat.session.pruned.")] = struct{}{}
		case strings.HasPrefix(e.key, "chat.session."):
			var sess ChatSession
			if err := json.Unmarshal(e.payload, &sess); err != nil || sess.ID == "" {
				continue
			}
			cp := sess
			sessions[sess.ID] = &cp
		case strings.HasPrefix(e.key, "chat.event."):
			var ev JournalEvent
			if err := json.Unmarshal(e.payload, &ev); err != nil || ev.SessionID == "" {
				continue
			}
			if events[ev.SessionID] == nil {
				events[ev.SessionID] = make(map[uint64]JournalEvent)
			}
			events[ev.SessionID][ev.Seq] = ev
		case strings.HasPrefix(e.key, "chat.checkpoint."):
			var cp ChatCheckpoint
			if err := json.Unmarshal(e.payload, &cp); err != nil || cp.SessionID == "" || cp.ID == "" {
				continue
			}
			if checkpoints[cp.SessionID] == nil {
				checkpoints[cp.SessionID] = make(map[string]ChatCheckpoint)
			}
			checkpoints[cp.SessionID][cp.ID] = cp
		case strings.HasPrefix(e.key, "chat.attachment."):
			var att AttachmentRecord
			if err := json.Unmarshal(e.payload, &att); err != nil || att.SessionID == "" || att.ID == "" {
				continue
			}
			if attachments[att.SessionID] == nil {
				attachments[att.SessionID] = make(map[string]AttachmentRecord)
			}
			attachments[att.SessionID][att.ID] = att
		}
	}

	j.mu.Lock()
	defer j.mu.Unlock()
	for id := range deleted {
		delete(sessions, id)
		delete(events, id)
		delete(checkpoints, id)
		delete(attachments, id)
	}
	for id, sess := range sessions {
		if bySeq := events[id]; len(bySeq) > 0 {
			seqs := make([]uint64, 0, len(bySeq))
			for seq := range bySeq {
				seqs = append(seqs, seq)
			}
			slices.Sort(seqs)
			evs := make([]JournalEvent, 0, len(seqs))
			for _, seq := range seqs {
				evs = append(evs, bySeq[seq])
				if seq > sess.NextSeq {
					sess.NextSeq = seq
				}
			}
			j.events[id] = evs
		}
		if byID := checkpoints[id]; len(byID) > 0 {
			ids := make([]string, 0, len(byID))
			for cpID := range byID {
				ids = append(ids, cpID)
			}
			slices.Sort(ids)
			cps := make([]ChatCheckpoint, 0, len(ids))
			for _, cpID := range ids {
				cps = append(cps, byID[cpID])
			}
			j.checkpoints[id] = cps
		}
		if byID := attachments[id]; len(byID) > 0 {
			j.attachments[id] = byID
		}
		j.sessions[id] = sess
	}
	return nil
}

// CreateSession registers a new chat session and persists its metadata via store.
func (j *JournalStore) CreateSession(ctx context.Context, sess ChatSession) (ChatSession, error) {
	if strings.TrimSpace(sess.ID) == "" {
		return ChatSession{}, fmt.Errorf("%w: session id is required", contracts.ErrInvalidParams)
	}
	now := j.now()
	if sess.CreatedAt.IsZero() {
		sess.CreatedAt = now
	}
	sess.UpdatedAt = now
	sess.NextSeq = 0

	j.mu.Lock()
	defer j.mu.Unlock()
	if _, exists := j.sessions[sess.ID]; exists {
		return ChatSession{}, fmt.Errorf("%w: session %q already exists", contracts.ErrInvalidState, sess.ID)
	}
	if err := j.persist(ctx, "chat.session."+sess.ID, sess); err != nil {
		return ChatSession{}, err
	}
	cp := sess
	j.sessions[sess.ID] = &cp
	return cp, nil
}

// GetSession returns a copy of the named session.
func (j *JournalStore) GetSession(sessionID string) (ChatSession, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	sess, ok := j.sessions[sessionID]
	if !ok {
		return ChatSession{}, ErrSessionNotFound
	}
	return *sess, nil
}

// ListSessions returns all known sessions sorted by ID.
func (j *JournalStore) ListSessions() []ChatSession {
	j.mu.RLock()
	defer j.mu.RUnlock()
	ids := make([]string, 0, len(j.sessions))
	for id := range j.sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]ChatSession, 0, len(ids))
	for _, id := range ids {
		out = append(out, *j.sessions[id])
	}
	return out
}

// RenameSession updates a session title and appends a rename event.
func (j *JournalStore) RenameSession(ctx context.Context, sessionID, title string) (ChatSession, error) {
	title = strings.TrimSpace(title)
	if title == "" {
		return ChatSession{}, fmt.Errorf("%w: title is required", contracts.ErrInvalidParams)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	sess, ok := j.sessions[sessionID]
	if !ok {
		return ChatSession{}, ErrSessionNotFound
	}
	updated := *sess
	updated.Title = title
	updated.UpdatedAt = j.now()
	updated.NextSeq++
	ev := JournalEvent{
		SessionID: sessionID,
		Seq:       updated.NextSeq,
		Role:      RoleSystem,
		Kind:      EventRename,
		Content:   title,
		Timestamp: updated.UpdatedAt,
	}
	if err := j.persist(ctx, "chat.session."+sessionID, updated); err != nil {
		return ChatSession{}, err
	}
	if err := j.persist(ctx, fmt.Sprintf("chat.event.%s.%012d", sessionID, ev.Seq), ev); err != nil {
		return ChatSession{}, err
	}
	*sess = updated
	j.events[sessionID] = append(j.events[sessionID], ev)
	return updated, nil
}

// AdoptSession records adoption of an existing external conversation into a target session.
func (j *JournalStore) AdoptSession(ctx context.Context, sessionID, sourceID string) (ChatSession, error) {
	sourceID = strings.TrimSpace(sourceID)
	if sourceID == "" {
		return ChatSession{}, fmt.Errorf("%w: sourceId is required", contracts.ErrInvalidParams)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	sess, ok := j.sessions[sessionID]
	if !ok {
		return ChatSession{}, ErrSessionNotFound
	}
	updated := *sess
	updated.AdoptedFrom = sourceID
	updated.UpdatedAt = j.now()
	updated.NextSeq++
	ev := JournalEvent{
		SessionID: sessionID,
		Seq:       updated.NextSeq,
		Role:      RoleSystem,
		Kind:      EventAdoption,
		Content:   sourceID,
		Timestamp: updated.UpdatedAt,
	}
	if err := j.persist(ctx, "chat.session."+sessionID, updated); err != nil {
		return ChatSession{}, err
	}
	if err := j.persist(ctx, fmt.Sprintf("chat.event.%s.%012d", sessionID, ev.Seq), ev); err != nil {
		return ChatSession{}, err
	}
	*sess = updated
	j.events[sessionID] = append(j.events[sessionID], ev)
	return updated, nil
}

// AppendEvent appends an immutable event with a strictly monotonic sequence number.
func (j *JournalStore) AppendEvent(ctx context.Context, ev JournalEvent) (JournalEvent, error) {
	if strings.TrimSpace(ev.SessionID) == "" {
		return JournalEvent{}, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
	}
	if ev.Kind == "" {
		ev.Kind = EventMessage
	}
	if ev.Role == "" {
		ev.Role = RoleUser
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	sess, ok := j.sessions[ev.SessionID]
	if !ok {
		return JournalEvent{}, ErrSessionNotFound
	}
	now := j.now()
	if ev.Timestamp.IsZero() {
		ev.Timestamp = now
	}
	nextSeq := sess.NextSeq + 1
	ev.Seq = nextSeq
	if ev.Metadata != nil {
		ev.Metadata = cloneStringMap(ev.Metadata)
	}
	updated := *sess
	updated.NextSeq = nextSeq
	updated.UpdatedAt = now
	if err := j.persist(ctx, fmt.Sprintf("chat.event.%s.%012d", ev.SessionID, ev.Seq), ev); err != nil {
		return JournalEvent{}, err
	}
	if err := j.persist(ctx, "chat.session."+ev.SessionID, updated); err != nil {
		return JournalEvent{}, err
	}
	*sess = updated
	j.events[ev.SessionID] = append(j.events[ev.SessionID], ev)
	return ev, nil
}

// Events returns events matching q in sequence order.
func (j *JournalStore) Events(sessionID string, q EventQuery) ([]JournalEvent, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if _, ok := j.sessions[sessionID]; !ok {
		return nil, ErrSessionNotFound
	}
	evs := j.events[sessionID]
	out := make([]JournalEvent, 0, len(evs))
	for _, ev := range evs {
		if ev.Seq <= q.AfterSeq {
			continue
		}
		if q.SubagentID != "" && ev.SubagentID != q.SubagentID {
			continue
		}
		if q.MinEntryID != "" && ev.EntryID < q.MinEntryID {
			continue
		}
		if q.MaxEntryID != "" && (ev.EntryID == "" || ev.EntryID > q.MaxEntryID) {
			continue
		}
		cp := ev
		if ev.Metadata != nil {
			cp.Metadata = cloneStringMap(ev.Metadata)
		}
		out = append(out, cp)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out, nil
}

// CreateCheckpoint bookmarks the current session sequence with a deterministic content hash.
func (j *JournalStore) CreateCheckpoint(ctx context.Context, sessionID, checkpointID, label string) (ChatCheckpoint, error) {
	if strings.TrimSpace(checkpointID) == "" {
		return ChatCheckpoint{}, fmt.Errorf("%w: checkpoint id is required", contracts.ErrInvalidParams)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	sess, ok := j.sessions[sessionID]
	if !ok {
		return ChatCheckpoint{}, ErrSessionNotFound
	}
	h := sha256.New()
	for _, ev := range j.events[sessionID] {
		_, _ = fmt.Fprintf(h, "%d:%s:%s:%s\n", ev.Seq, ev.Role, ev.Kind, ev.Content)
	}
	cp := ChatCheckpoint{
		ID:          checkpointID,
		SessionID:   sessionID,
		Seq:         sess.NextSeq,
		Label:       label,
		ContentHash: hex.EncodeToString(h.Sum(nil)),
		CreatedAt:   j.now(),
	}
	if err := j.persist(ctx, fmt.Sprintf("chat.checkpoint.%s.%s", sessionID, checkpointID), cp); err != nil {
		return ChatCheckpoint{}, err
	}
	j.checkpoints[sessionID] = append(j.checkpoints[sessionID], cp)
	return cp, nil
}

// ListCheckpoints returns checkpoints recorded for sessionID.
func (j *JournalStore) ListCheckpoints(sessionID string) ([]ChatCheckpoint, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if _, ok := j.sessions[sessionID]; !ok {
		return nil, ErrSessionNotFound
	}
	src := j.checkpoints[sessionID]
	out := make([]ChatCheckpoint, len(src))
	copy(out, src)
	return out, nil
}

// RestoreCheckpoint returns the event log prefix up to the named checkpoint sequence
// without mutating the append-only journal.
func (j *JournalStore) RestoreCheckpoint(sessionID, checkpointID string) (ChatCheckpoint, []JournalEvent, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if _, ok := j.sessions[sessionID]; !ok {
		return ChatCheckpoint{}, nil, ErrSessionNotFound
	}
	var target *ChatCheckpoint
	for i := range j.checkpoints[sessionID] {
		if j.checkpoints[sessionID][i].ID == checkpointID {
			target = &j.checkpoints[sessionID][i]
			break
		}
	}
	if target == nil {
		return ChatCheckpoint{}, nil, ErrCheckpointNotFound
	}
	out := make([]JournalEvent, 0)
	for _, ev := range j.events[sessionID] {
		if ev.Seq <= target.Seq {
			out = append(out, ev)
		}
	}
	return *target, out, nil
}

// SaveAttachment writes attachment bytes securely inside attachmentDir and records
// its metadata via store.
func (j *JournalStore) SaveAttachment(ctx context.Context, sessionID, attachmentID, name, mimeType string, data []byte) (AttachmentRecord, error) {
	if j.attachmentDir == "" {
		return AttachmentRecord{}, fmt.Errorf("%w: attachment directory not configured", contracts.ErrInvalidParams)
	}
	if err := validateSafeID(sessionID); err != nil {
		return AttachmentRecord{}, err
	}
	if err := validateSafeID(attachmentID); err != nil {
		return AttachmentRecord{}, err
	}
	cleanName := filepath.Base(strings.TrimSpace(name))
	if cleanName == "" || cleanName == "." || cleanName == ".." {
		return AttachmentRecord{}, fmt.Errorf("%w: invalid attachment name", contracts.ErrInvalidParams)
	}
	sum := sha256.Sum256(data)
	relPath := filepath.Join(sessionID, attachmentID+"-"+cleanName)
	absPath, err := ResolveSafePath(j.attachmentDir, relPath)
	if err != nil {
		return AttachmentRecord{}, err
	}

	j.mu.Lock()
	defer j.mu.Unlock()
	if _, ok := j.sessions[sessionID]; !ok {
		return AttachmentRecord{}, ErrSessionNotFound
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return AttachmentRecord{}, err
	}
	if err := guardedWriteFile(absPath, data, 0o600); err != nil {
		return AttachmentRecord{}, err
	}
	rec := AttachmentRecord{
		ID:          attachmentID,
		SessionID:   sessionID,
		Name:        cleanName,
		MimeType:    mimeType,
		Size:        int64(len(data)),
		ContentHash: hex.EncodeToString(sum[:]),
		RelPath:     relPath,
		CreatedAt:   j.now(),
	}
	if err := j.persist(ctx, fmt.Sprintf("chat.attachment.%s.%s", sessionID, attachmentID), rec); err != nil {
		_ = os.Remove(absPath)
		return AttachmentRecord{}, err
	}
	if j.attachments[sessionID] == nil {
		j.attachments[sessionID] = make(map[string]AttachmentRecord)
	}
	j.attachments[sessionID][attachmentID] = rec
	return rec, nil
}

// GetAttachment returns metadata and raw bytes for an attachment.
func (j *JournalStore) GetAttachment(sessionID, attachmentID string) (AttachmentRecord, []byte, error) {
	j.mu.RLock()
	recs := j.attachments[sessionID]
	rec, ok := recs[attachmentID]
	j.mu.RUnlock()
	if !ok {
		return AttachmentRecord{}, nil, ErrAttachmentNotFound
	}
	absPath, err := ResolveSafePath(j.attachmentDir, rec.RelPath)
	if err != nil {
		return AttachmentRecord{}, nil, err
	}
	data, err := os.ReadFile(absPath)
	if err != nil {
		return AttachmentRecord{}, nil, err
	}
	return rec, data, nil
}

// DeleteSession removes a session, its events, checkpoints, and attachment files.
func (j *JournalStore) DeleteSession(ctx context.Context, sessionID string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, ok := j.sessions[sessionID]; !ok {
		return ErrSessionNotFound
	}
	if err := j.persist(ctx, "chat.session.deleted."+sessionID, map[string]any{
		"sessionId": sessionID,
		"deletedAt": j.now(),
	}); err != nil {
		return err
	}
	j.removeSessionLocked(sessionID)
	return nil
}

func (j *JournalStore) removeSessionLocked(sessionID string) {
	if j.attachmentDir != "" {
		for _, rec := range j.attachments[sessionID] {
			if abs, err := ResolveSafePath(j.attachmentDir, rec.RelPath); err == nil {
				_ = os.Remove(abs)
			}
		}
		if dir, err := ResolveSafePath(j.attachmentDir, sessionID); err == nil {
			_ = os.Remove(dir)
		}
	}
	delete(j.sessions, sessionID)
	delete(j.events, sessionID)
	delete(j.checkpoints, sessionID)
	delete(j.attachments, sessionID)
}

// PruneExpired deletes sessions whose RetainedUntil is non-zero and strictly before now,
// returning the deleted session IDs.
func (j *JournalStore) PruneExpired(ctx context.Context, now time.Time) ([]string, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	var expired []string
	for id, sess := range j.sessions {
		if !sess.RetainedUntil.IsZero() && sess.RetainedUntil.Before(now) {
			expired = append(expired, id)
		}
	}
	slices.Sort(expired)
	for _, id := range expired {
		if err := j.persist(ctx, "chat.session.pruned."+id, map[string]any{
			"sessionId": id,
			"prunedAt":  now.UTC(),
		}); err != nil {
			return nil, err
		}
		j.removeSessionLocked(id)
	}
	return expired, nil
}

// NormalizeTranscriptLine converts a raw JSONL transcript entry from Claude, Codex,
// OpenCode, or Muse into a normalized JournalEvent. Returns ok=false for blank or
// non-message heartbeat lines.
func NormalizeTranscriptLine(sessionID string, line []byte) (JournalEvent, bool, error) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return JournalEvent{}, false, nil
	}
	var raw map[string]any
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return JournalEvent{}, false, fmt.Errorf("decode transcript line: %w", err)
	}
	ev := JournalEvent{
		SessionID: sessionID,
		Kind:      EventMessage,
		Role:      RoleAssistant,
		Timestamp: time.Now().UTC(),
	}
	if id := firstString(raw, "entryId", "entry_id", "uuid", "id"); id != "" {
		ev.EntryID = id
	}
	if sub := firstString(raw, "subagentId", "subagent_id", "parentToolUseId"); sub != "" {
		ev.SubagentID = sub
	}
	if ts := firstString(raw, "timestamp", "createdAt", "created_at"); ts != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, ts); err == nil {
			ev.Timestamp = parsed.UTC()
		}
	}

	// Support both top-level role/content and nested message.{role,content}.
	src := raw
	if nested, ok := raw["message"].(map[string]any); ok {
		src = nested
	}
	role := strings.ToLower(firstString(src, "role"))
	if role == "" {
		role = strings.ToLower(firstString(raw, "type", "role"))
	}
	switch role {
	case "user", "human":
		ev.Role = RoleUser
	case "assistant", "agent", "model":
		ev.Role = RoleAssistant
	case "system":
		ev.Role = RoleSystem
	case "tool", "tool_result":
		ev.Role = RoleTool
		ev.Kind = EventToolResult
	case "tool_call", "function_call":
		ev.Role = RoleAssistant
		ev.Kind = EventToolCall
	case "heartbeat", "ping", "summary":
		return JournalEvent{}, false, nil
	}
	ev.Content = extractTranscriptContent(src["content"])
	if ev.Content == "" {
		ev.Content = extractTranscriptContent(raw["text"])
	}
	if ev.Content == "" {
		ev.Content = extractTranscriptContent(raw["content"])
	}
	if ev.Content == "" && ev.Kind == EventMessage {
		return JournalEvent{}, false, nil
	}
	return ev, true, nil
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func extractTranscriptContent(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, item := range c {
			switch block := item.(type) {
			case string:
				if block != "" {
					parts = append(parts, block)
				}
			case map[string]any:
				if text, ok := block["text"].(string); ok && text != "" {
					parts = append(parts, text)
				} else if content, ok := block["content"].(string); ok && content != "" {
					parts = append(parts, content)
				}
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

// TranscriptTailReader incrementally tails a JSONL transcript file from a byte offset,
// enforcing optional subagent entry-ID bounds.
type TranscriptTailReader struct {
	mu           sync.Mutex
	path         string
	sessionID    string
	offset       int64
	partial      []byte
	minEntryID   string
	maxEntryID   string
	subagentOnly string
}

// TailOptions configures a TranscriptTailReader.
type TailOptions struct {
	StartOffset  int64
	SubagentID   string
	MinEntryID   string
	MaxEntryID   string
}

// NewTranscriptTailReader opens a tail reader for path.
func NewTranscriptTailReader(path, sessionID string, opts TailOptions) *TranscriptTailReader {
	return &TranscriptTailReader{
		path:         path,
		sessionID:    sessionID,
		offset:       opts.StartOffset,
		minEntryID:   opts.MinEntryID,
		maxEntryID:   opts.MaxEntryID,
		subagentOnly: opts.SubagentID,
	}
}

// Offset returns the current committed byte offset.
func (r *TranscriptTailReader) Offset() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.offset
}

// ReadNew reads newly appended complete lines since the last call, retaining any
// incomplete trailing line until a newline arrives.
func (r *TranscriptTailReader) ReadNew(ctx context.Context) ([]JournalEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	f, err := os.Open(r.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	// Handle file truncation / rotation cleanly.
	if info.Size() < r.offset {
		r.offset = 0
		r.partial = nil
	}
	if info.Size() == r.offset {
		return nil, nil
	}
	if _, err := f.Seek(r.offset, io.SeekStart); err != nil {
		return nil, err
	}
	chunk, err := io.ReadAll(bufio.NewReader(f))
	if err != nil {
		return nil, err
	}
	r.offset += int64(len(chunk))

	combined := append(r.partial, chunk...)
	r.partial = nil

	var out []JournalEvent
	for len(combined) > 0 {
		idx := bytes.IndexByte(combined, '\n')
		if idx < 0 {
			r.partial = append([]byte(nil), combined...)
			break
		}
		line := combined[:idx]
		combined = combined[idx+1:]
		ev, ok, err := NormalizeTranscriptLine(r.sessionID, line)
		if err != nil {
			return out, err
		}
		if !ok {
			continue
		}
		if r.subagentOnly != "" && ev.SubagentID != r.subagentOnly {
			continue
		}
		if r.minEntryID != "" && ev.EntryID < r.minEntryID {
			continue
		}
		if r.maxEntryID != "" && (ev.EntryID == "" || ev.EntryID > r.maxEntryID) {
			continue
		}
		out = append(out, ev)
	}
	return out, nil
}

// TranscriptWatcher watches a transcript file via fsnotify and pushes normalized
// incremental events to a caller-supplied callback.
type TranscriptWatcher struct {
	watcher *fsnotify.Watcher
	reader  *TranscriptTailReader
	done    chan struct{}
	once    sync.Once
}

// StartTranscriptWatcher starts watching path using fsnotify until ctx is cancelled or Close is called.
func StartTranscriptWatcher(ctx context.Context, path, sessionID string, opts TailOptions, onEvents func([]JournalEvent)) (*TranscriptWatcher, error) {
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(path)
	if err := w.Add(dir); err != nil {
		_ = w.Close()
		return nil, err
	}
	tw := &TranscriptWatcher{
		watcher: w,
		reader:  NewTranscriptTailReader(path, sessionID, opts),
		done:    make(chan struct{}),
	}
	cleanTarget := filepath.Clean(path)
	go func() {
		defer close(tw.done)
		// Initial catch-up read.
		if evs, err := tw.reader.ReadNew(ctx); err == nil && len(evs) > 0 && onEvents != nil {
			onEvents(evs)
		}
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-w.Events:
				if !ok {
					return
				}
				if filepath.Clean(ev.Name) != cleanTarget {
					continue
				}
				if ev.Has(fsnotify.Write) || ev.Has(fsnotify.Create) {
					if evs, err := tw.reader.ReadNew(ctx); err == nil && len(evs) > 0 && onEvents != nil {
						onEvents(evs)
					}
				}
			case _, ok := <-w.Errors:
				if !ok {
					return
				}
			}
		}
	}()
	return tw, nil
}

// Close stops the watcher and waits for its goroutine to exit.
func (tw *TranscriptWatcher) Close() error {
	var err error
	tw.once.Do(func() {
		err = tw.watcher.Close()
		<-tw.done
	})
	return err
}

func validateSafeID(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return fmt.Errorf("%w: empty identifier", contracts.ErrInvalidParams)
	}
	if strings.ContainsAny(id, "/\\") || strings.Contains(id, "..") || strings.ContainsRune(id, 0) {
		return ErrPathTraversal
	}
	return nil
}

func cloneStringMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
