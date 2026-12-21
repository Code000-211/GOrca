package chat

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/store"
)

// ArtifactIntentStatus tracks the create-intent lifecycle for crash-safe publishing.
type ArtifactIntentStatus string

const (
	ArtifactIntentPending   ArtifactIntentStatus = "pending"
	ArtifactIntentCommitted ArtifactIntentStatus = "committed"
	ArtifactIntentFailed    ArtifactIntentStatus = "failed"
)

// ErrArtifactNotFound indicates an unknown artifact share record.
var ErrArtifactNotFound = fmt.Errorf("%w: artifact share record not found", contracts.ErrInvalidState)

// ErrArtifactRateLimited indicates the cloud artifact publisher enforced Retry-After.
var ErrArtifactRateLimited = fmt.Errorf("%w: artifact publish rate limited", contracts.ErrUnavailable)

// ArtifactCreateIntent journals a pending publish operation before writing/uploading.
type ArtifactCreateIntent struct {
	ID             string               `json:"id"`
	IdempotencyKey string               `json:"idempotencyKey"`
	Title          string               `json:"title"`
	Filename       string               `json:"filename"`
	ContentHash    string               `json:"contentHash"`
	Size           int64                `json:"size"`
	Status         ArtifactIntentStatus `json:"status"`
	Error          string               `json:"error,omitempty"`
	CreatedAt      time.Time            `json:"createdAt"`
	UpdatedAt      time.Time            `json:"updatedAt"`
}

// ArtifactShareRecord represents a published artifact share record.
type ArtifactShareRecord struct {
	ID          string    `json:"id"`
	IntentID    string    `json:"intentId"`
	Title       string    `json:"title"`
	Filename    string    `json:"filename"`
	LocalPath   string    `json:"localPath"`
	ShareURL    string    `json:"shareUrl,omitempty"`
	ContentHash string    `json:"contentHash"`
	Size        int64     `json:"size"`
	MimeType    string    `json:"mimeType"`
	Revoked     bool      `json:"revoked"`
	CreatedAt   time.Time `json:"createdAt"`
	ExpiresAt   time.Time `json:"expiresAt,omitempty"`
}

// PublishArtifactRequest requests secure local persistence and optional cloud publishing.
type PublishArtifactRequest struct {
	IntentID       string
	IdempotencyKey string
	Title          string
	Filename       string
	MimeType       string
	Content        []byte
	TTL            time.Duration
}

// ArtifactCloudResult is returned by an optional cloud artifact publisher.
type ArtifactCloudResult struct {
	ShareID    string
	ShareURL   string
	RetryAfter time.Duration
}

// ArtifactCloudPublisher abstracts remote artifact publishing.
type ArtifactCloudPublisher interface {
	Publish(ctx context.Context, intent ArtifactCreateIntent, data []byte, mimeType string) (ArtifactCloudResult, error)
}

// ArtifactService manages guarded secure writes, create-intent journaling, share-record
// persistence (all routed through internal/store), rate-limit backoff, and retention pruning.
type ArtifactService struct {
	mu            sync.RWMutex
	store         *store.Store
	rootDir       string
	cloud         ArtifactCloudPublisher
	now           func() time.Time
	intents       map[string]ArtifactCreateIntent
	byIdempotency map[string]string
	shares        map[string]ArtifactShareRecord
	nextAllowedAt time.Time
}

// NewArtifactService creates an ArtifactService rooted at rootDir and backed by st.
func NewArtifactService(st *store.Store, rootDir string, cloud ArtifactCloudPublisher) (*ArtifactService, error) {
	if st == nil {
		return nil, fmt.Errorf("%w: store is required", contracts.ErrInvalidParams)
	}
	if rootDir == "" {
		return nil, fmt.Errorf("%w: artifact rootDir is required", contracts.ErrInvalidParams)
	}
	if err := os.MkdirAll(rootDir, 0o700); err != nil {
		return nil, fmt.Errorf("create artifact dir: %w", err)
	}
	return &ArtifactService{
		store:         st,
		rootDir:       rootDir,
		cloud:         cloud,
		now:           func() time.Time { return time.Now().UTC() },
		intents:       make(map[string]ArtifactCreateIntent),
		byIdempotency: make(map[string]string),
		shares:        make(map[string]ArtifactShareRecord),
	}, nil
}

func (a *ArtifactService) persist(ctx context.Context, key string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = a.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     key,
		Payload: payload,
	})
	return err
}

// HydrateFromStore reloads persisted artifact create-intents and share records
// from SQLite kv_state (skipping pruned shares). It is idempotent.
func (a *ArtifactService) HydrateFromStore(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	type kvEntry struct {
		key     string
		payload []byte
	}
	var entries []kvEntry

	rows, err := a.store.DB().QueryContext(ctx, `SELECT key, payload FROM kv_state WHERE key LIKE 'artifact.%' ORDER BY key`)
	if err != nil {
		return fmt.Errorf("hydrate artifact kv_state: %w", err)
	}
	for rows.Next() {
		var e kvEntry
		if err := rows.Scan(&e.key, &e.payload); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan artifact kv_state: %w", err)
		}
		entries = append(entries, e)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close artifact kv_state rows: %w", err)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate artifact kv_state: %w", err)
	}

	intents := make(map[string]ArtifactCreateIntent)
	shares := make(map[string]ArtifactShareRecord)
	pruned := make(map[string]struct{})

	for _, e := range entries {
		switch {
		case strings.HasPrefix(e.key, "artifact.intent."):
			var intent ArtifactCreateIntent
			if err := json.Unmarshal(e.payload, &intent); err != nil || intent.ID == "" {
				continue
			}
			intents[intent.ID] = intent
		case strings.HasPrefix(e.key, "artifact.share.pruned."):
			pruned[strings.TrimPrefix(e.key, "artifact.share.pruned.")] = struct{}{}
		case strings.HasPrefix(e.key, "artifact.share."):
			var rec ArtifactShareRecord
			if err := json.Unmarshal(e.payload, &rec); err != nil || rec.ID == "" {
				continue
			}
			shares[rec.ID] = rec
		}
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	for id, intent := range intents {
		a.intents[id] = intent
	}
	for id := range pruned {
		delete(shares, id)
		delete(a.shares, id)
	}
	for id, rec := range shares {
		a.shares[id] = rec
		idem := rec.IntentID
		if intent, ok := a.intents[rec.IntentID]; ok && intent.IdempotencyKey != "" {
			idem = intent.IdempotencyKey
		}
		if idem != "" {
			a.byIdempotency[idem] = rec.ID
		}
	}
	return nil
}

// Publish executes the guarded create-intent -> atomic secure write -> optional cloud upload
// -> committed share record flow. Duplicate idempotency keys return the existing record.
func (a *ArtifactService) Publish(ctx context.Context, req PublishArtifactRequest) (ArtifactShareRecord, error) {
	if err := validateSafeID(req.IntentID); err != nil {
		return ArtifactShareRecord{}, err
	}
	cleanName := filepath.Base(strings.TrimSpace(req.Filename))
	if cleanName == "" || cleanName == "." || cleanName == ".." {
		return ArtifactShareRecord{}, ErrPathTraversal
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = req.IntentID
	}
	sum := sha256.Sum256(req.Content)
	hash := hex.EncodeToString(sum[:])

	now := a.now()
	a.mu.Lock()
	if existingID, ok := a.byIdempotency[req.IdempotencyKey]; ok {
		if rec, found := a.shares[existingID]; found {
			a.mu.Unlock()
			return rec, nil
		}
	}
	if !a.nextAllowedAt.IsZero() && now.Before(a.nextAllowedAt) {
		wait := a.nextAllowedAt.Sub(now)
		a.mu.Unlock()
		return ArtifactShareRecord{}, fmt.Errorf("%w: retry after %s", ErrArtifactRateLimited, wait.Round(time.Second))
	}
	intent := ArtifactCreateIntent{
		ID:             req.IntentID,
		IdempotencyKey: req.IdempotencyKey,
		Title:          req.Title,
		Filename:       cleanName,
		ContentHash:    hash,
		Size:           int64(len(req.Content)),
		Status:         ArtifactIntentPending,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if err := a.persist(ctx, "artifact.intent."+intent.ID, intent); err != nil {
		a.mu.Unlock()
		return ArtifactShareRecord{}, err
	}
	a.intents[intent.ID] = intent
	a.mu.Unlock()

	// Guarded atomic write inside rootDir.
	relPath := intent.ID + "-" + cleanName
	targetPath, err := ResolveSafePath(a.rootDir, relPath)
	if err != nil {
		a.failIntent(ctx, intent.ID, err)
		return ArtifactShareRecord{}, err
	}
	if err := guardedWriteFile(targetPath, req.Content, 0o600); err != nil {
		a.failIntent(ctx, intent.ID, err)
		return ArtifactShareRecord{}, err
	}

	shareID := intent.ID
	var shareURL string
	if a.cloud != nil {
		res, err := a.cloud.Publish(ctx, intent, req.Content, req.MimeType)
		if err != nil {
			if res.RetryAfter > 0 {
				a.mu.Lock()
				a.nextAllowedAt = a.now().Add(min(res.RetryAfter, MaxUsageRetryAfter))
				a.mu.Unlock()
			}
			a.failIntent(ctx, intent.ID, err)
			return ArtifactShareRecord{}, err
		}
		if res.ShareID != "" {
			shareID = res.ShareID
		}
		shareURL = res.ShareURL
	}

	now = a.now()
	var expiresAt time.Time
	if req.TTL > 0 {
		expiresAt = now.Add(req.TTL)
	}
	rec := ArtifactShareRecord{
		ID:          shareID,
		IntentID:    intent.ID,
		Title:       req.Title,
		Filename:    cleanName,
		LocalPath:   relPath,
		ShareURL:    shareURL,
		ContentHash: hash,
		Size:        int64(len(req.Content)),
		MimeType:    req.MimeType,
		CreatedAt:   now,
		ExpiresAt:   expiresAt,
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	intent.Status = ArtifactIntentCommitted
	intent.UpdatedAt = now
	if err := a.persist(ctx, "artifact.intent."+intent.ID, intent); err != nil {
		return ArtifactShareRecord{}, err
	}
	if err := a.persist(ctx, "artifact.share."+rec.ID, rec); err != nil {
		return ArtifactShareRecord{}, err
	}
	a.intents[intent.ID] = intent
	a.shares[rec.ID] = rec
	a.byIdempotency[req.IdempotencyKey] = rec.ID
	return rec, nil
}

func (a *ArtifactService) failIntent(ctx context.Context, intentID string, cause error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	intent, ok := a.intents[intentID]
	if !ok {
		return
	}
	intent.Status = ArtifactIntentFailed
	intent.Error = cause.Error()
	intent.UpdatedAt = a.now()
	_ = a.persist(ctx, "artifact.intent."+intent.ID, intent)
	a.intents[intentID] = intent
}

// GetIntent returns the create-intent journal record for intentID.
func (a *ArtifactService) GetIntent(intentID string) (ArtifactCreateIntent, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	i, ok := a.intents[intentID]
	return i, ok
}

// GetShareRecord returns a published share record by ID.
func (a *ArtifactService) GetShareRecord(shareID string) (ArtifactShareRecord, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	rec, ok := a.shares[shareID]
	if !ok {
		return ArtifactShareRecord{}, ErrArtifactNotFound
	}
	return rec, nil
}

// ListShareRecords returns all share records sorted by ID.
func (a *ArtifactService) ListShareRecords() []ArtifactShareRecord {
	a.mu.RLock()
	defer a.mu.RUnlock()
	ids := make([]string, 0, len(a.shares))
	for id := range a.shares {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]ArtifactShareRecord, 0, len(ids))
	for _, id := range ids {
		out = append(out, a.shares[id])
	}
	return out
}

// RevokeShareRecord marks a share record revoked and persists the change via store.
func (a *ArtifactService) RevokeShareRecord(ctx context.Context, shareID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	rec, ok := a.shares[shareID]
	if !ok {
		return ErrArtifactNotFound
	}
	rec.Revoked = true
	if err := a.persist(ctx, "artifact.share."+rec.ID, rec); err != nil {
		return err
	}
	a.shares[shareID] = rec
	return nil
}

// PruneExpired removes share records (and their local files) whose ExpiresAt is before now.
func (a *ArtifactService) PruneExpired(ctx context.Context, now time.Time) ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var expired []string
	for id, rec := range a.shares {
		if !rec.ExpiresAt.IsZero() && rec.ExpiresAt.Before(now) {
			expired = append(expired, id)
		}
	}
	slices.Sort(expired)
	for _, id := range expired {
		rec := a.shares[id]
		if err := a.persist(ctx, "artifact.share.pruned."+id, map[string]any{
			"id":       id,
			"prunedAt": now.UTC(),
		}); err != nil {
			return nil, err
		}
		if p, err := ResolveSafePath(a.rootDir, rec.LocalPath); err == nil {
			_ = os.Remove(p)
		}
		delete(a.shares, id)
	}
	return expired, nil
}

// guardedWriteFile writes data via temp file + 0600 mode + fsync + atomic rename,
// refusing to overwrite symlinks.
func guardedWriteFile(targetPath string, data []byte, perm os.FileMode) error {
	if fi, err := os.Lstat(targetPath); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return ErrPathTraversal
	}
	dir := filepath.Dir(targetPath)
	tmp, err := os.CreateTemp(dir, ".orca-write-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(perm); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, targetPath); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}
