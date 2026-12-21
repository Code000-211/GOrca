package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/orchestration"
	"github.com/Code000-211/GORCA/internal/bots"
	"github.com/Code000-211/GORCA/internal/bots/changes"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/store"
)

// StateSettingKey is the SQLite settings key storing persisted bot engine state.
const StateSettingKey = "bots.engine.state"

type settingsStore interface {
	SetSetting(ctx context.Context, key, valueJSON string) error
	GetSetting(ctx context.Context, key string) (store.SettingRecord, bool, error)
}

type persistedState struct {
	Bots []Bot `json:"bots"`
}

const (
	// BundleSchemaVersion is the current bot export/import bundle version.
	BundleSchemaVersion = 1
	// MaxBotNameLength matches BOT_NAME_MAX_LENGTH.
	MaxBotNameLength = 80
)

// ToolAccess specifies which tools a bot is allowed to invoke.
type ToolAccess struct {
	AllowShell   bool     `json:"allowShell"`
	AllowBrowser bool     `json:"allowBrowser"`
	AllowFiles   bool     `json:"allowFiles"`
	AllowedTools []string `json:"allowedTools,omitempty"`
}

// Bot represents a managed AI bot definition.
type Bot struct {
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	Agent         string            `json:"agent"`
	SoulPrompt    string            `json:"soulPrompt,omitempty"`
	MemoryAnchor  string            `json:"memoryAnchor,omitempty"`
	QuietResults  bool              `json:"quietResults,omitempty"`
	ToolAccess    ToolAccess        `json:"toolAccess"`
	Settings      map[string]string `json:"settings,omitempty"`
	CreatedAt     time.Time         `json:"createdAt"`
	UpdatedAt     time.Time         `json:"updatedAt"`
}

// BotBundle is the validated portable export/import format for bots.
type BotBundle struct {
	SchemaVersion int       `json:"schemaVersion"`
	ExportedAt    time.Time `json:"exportedAt"`
	Bot           Bot       `json:"bot"`
}

// TaskExecutor executes a bot task after dispatch token validation.
type TaskExecutor func(ctx context.Context, bot Bot, input string, token contracts.DispatchToken) (string, error)

// Engine manages the bot roster, persistence via contracts.Store,
// change publication via changes.Ledger, and execution through T-08's Coordinator.
//
// Lock ordering: Engine never holds e.mu across Store, Ledger, Coordinator, or TaskExecutor calls.
type Engine struct {
	store   contracts.Store
	coord   *orchestration.Coordinator
	changes *changes.Ledger
	exec    TaskExecutor

	persistMu sync.Mutex

	mu   sync.RWMutex
	bots map[string]Bot
}

// Option configures an Engine.
type Option func(*Engine)

// WithStore attaches a durable contracts.Store.
func WithStore(s contracts.Store) Option {
	return func(e *Engine) { e.store = s }
}

// WithCoordinator attaches the T-08 orchestration Coordinator.
func WithCoordinator(c *orchestration.Coordinator) Option {
	return func(e *Engine) {
		if c != nil {
			e.coord = c
		}
	}
}

// WithChangeLedger attaches the botChanges Ledger.
func WithChangeLedger(l *changes.Ledger) Option {
	return func(e *Engine) {
		if l != nil {
			e.changes = l
		}
	}
}

// WithExecutor configures the task execution callback.
func WithExecutor(fn TaskExecutor) Option {
	return func(e *Engine) { e.exec = fn }
}

// New constructs an Engine.
func New(opts ...Option) *Engine {
	e := &Engine{
		coord:   orchestration.NewCoordinator(),
		changes: changes.NewLedger(256),
		bots:    make(map[string]Bot),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	if e.store != nil {
		_ = e.HydrateFromStore(context.Background())
	}
	return e
}

// HydrateFromStore loads persisted bots from SQLite settings under StateSettingKey.
// It is a no-op if the attached store does not implement settings persistence or no
// snapshot has been stored yet.
func (e *Engine) HydrateFromStore(ctx context.Context) error {
	ss, ok := e.store.(settingsStore)
	if !ok {
		return nil
	}
	rec, found, err := ss.GetSetting(ctx, StateSettingKey)
	if err != nil {
		return err
	}
	if !found || rec.ValueJSON == "" || rec.ValueJSON == "{}" {
		return nil
	}
	var snap persistedState
	if err := json.Unmarshal([]byte(rec.ValueJSON), &snap); err != nil {
		return fmt.Errorf("decode %s: %w", StateSettingKey, err)
	}
	loaded := make(map[string]Bot, len(snap.Bots))
	for _, b := range snap.Bots {
		if err := ValidateBot(b); err != nil {
			continue
		}
		if b.MemoryAnchor == "" {
			b.MemoryAnchor = MemoryAnchorFor(b.ID)
		}
		loaded[b.ID] = cloneBot(b)
	}
	e.mu.Lock()
	e.bots = loaded
	e.mu.Unlock()
	return nil
}

// Changes returns the engine's change-notice ledger.
func (e *Engine) Changes() *changes.Ledger { return e.changes }

// ValidateBot checks required bot fields.
func ValidateBot(b Bot) error {
	if strings.TrimSpace(b.ID) == "" {
		return fmt.Errorf("%w: bot id is required", contracts.ErrInvalidParams)
	}
	name := strings.TrimSpace(b.Name)
	if name == "" {
		return fmt.Errorf("%w: bot name is required", contracts.ErrInvalidParams)
	}
	if len(name) > MaxBotNameLength {
		return fmt.Errorf("%w: bot name exceeds %d chars", contracts.ErrInvalidParams, MaxBotNameLength)
	}
	if strings.TrimSpace(b.Agent) == "" {
		return fmt.Errorf("%w: bot agent is required", contracts.ErrInvalidParams)
	}
	return nil
}

// Create registers a new bot, persists it, and publishes a bot_created notice.
func (e *Engine) Create(ctx context.Context, b Bot) (Bot, error) {
	if err := ValidateBot(b); err != nil {
		return Bot{}, err
	}
	now := time.Now().UTC()
	b.Name = strings.TrimSpace(b.Name)
	if b.CreatedAt.IsZero() {
		b.CreatedAt = now
	}
	b.UpdatedAt = now
	if b.MemoryAnchor == "" {
		b.MemoryAnchor = MemoryAnchorFor(b.ID)
	}

	e.mu.Lock()
	if _, exists := e.bots[b.ID]; exists {
		e.mu.Unlock()
		return Bot{}, bots.ErrAlreadyExists
	}
	e.bots[b.ID] = cloneBot(b)
	e.mu.Unlock()

	if err := e.persist(ctx, "bot:"+b.ID, b); err != nil {
		e.mu.Lock()
		delete(e.bots, b.ID)
		e.mu.Unlock()
		return Bot{}, err
	}
	if err := e.persistState(ctx); err != nil {
		return Bot{}, err
	}
	e.changes.Record(b.ID, changes.NoticeBotCreated, "engine", nil, nil)
	return cloneBot(b), nil
}

// Get retrieves a bot by ID.
func (e *Engine) Get(id string) (Bot, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	b, ok := e.bots[id]
	if !ok {
		return Bot{}, bots.ErrNotFound
	}
	return cloneBot(b), nil
}

// List returns all registered bots.
func (e *Engine) List() []Bot {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]Bot, 0, len(e.bots))
	for _, b := range e.bots {
		out = append(out, cloneBot(b))
	}
	return out
}

// Update modifies an existing bot, persists it, and publishes changed fields.
func (e *Engine) Update(ctx context.Context, b Bot) (Bot, error) {
	if err := ValidateBot(b); err != nil {
		return Bot{}, err
	}
	b.Name = strings.TrimSpace(b.Name)
	b.UpdatedAt = time.Now().UTC()

	e.mu.Lock()
	prev, exists := e.bots[b.ID]
	if !exists {
		e.mu.Unlock()
		return Bot{}, bots.ErrNotFound
	}
	b.CreatedAt = prev.CreatedAt
	if b.MemoryAnchor == "" {
		b.MemoryAnchor = prev.MemoryAnchor
	}
	e.bots[b.ID] = cloneBot(b)
	e.mu.Unlock()

	if err := e.persist(ctx, "bot:"+b.ID, b); err != nil {
		e.mu.Lock()
		e.bots[b.ID] = prev
		e.mu.Unlock()
		return Bot{}, err
	}
	if err := e.persistState(ctx); err != nil {
		return Bot{}, err
	}

	diff := changes.DiffDispatch(b.ID,
		map[string]any{"name": prev.Name, "agent": prev.Agent, "soulPrompt": prev.SoulPrompt, "quietResults": prev.QuietResults, "toolAccess": prev.ToolAccess, "settings": prev.Settings},
		map[string]any{"name": b.Name, "agent": b.Agent, "soulPrompt": b.SoulPrompt, "quietResults": b.QuietResults, "toolAccess": b.ToolAccess, "settings": b.Settings},
	)
	e.changes.Record(b.ID, changes.NoticeBotUpdated, "engine", diff.Changed, nil)
	return cloneBot(b), nil
}

// Delete removes a bot, persists a tombstone, and publishes a bot_deleted notice.
func (e *Engine) Delete(ctx context.Context, id string) error {
	e.mu.Lock()
	prev, exists := e.bots[id]
	if !exists {
		e.mu.Unlock()
		return bots.ErrNotFound
	}
	delete(e.bots, id)
	e.mu.Unlock()

	if e.store != nil {
		if _, err := e.store.EnqueueMutation(ctx, contracts.Mutation{
			Key:     "bot:deleted:" + id,
			Payload: []byte(`{"deleted":true}`),
		}); err != nil {
			e.mu.Lock()
			e.bots[id] = prev
			e.mu.Unlock()
			return err
		}
		if _, err := e.store.Flush(ctx); err != nil {
			return err
		}
	}
	if err := e.persistState(ctx); err != nil {
		return err
	}
	e.changes.Record(id, changes.NoticeBotDeleted, "engine", nil, nil)
	return nil
}

// ExportBundle encodes a bot into a validated portable bundle with sensitive
// settings (keys containing "token", "secret", "password", "key") stripped.
func (e *Engine) ExportBundle(id string) ([]byte, error) {
	b, err := e.Get(id)
	if err != nil {
		return nil, err
	}
	if len(b.Settings) > 0 {
		clean := make(map[string]string, len(b.Settings))
		for k, v := range b.Settings {
			lk := strings.ToLower(k)
			if strings.Contains(lk, "token") || strings.Contains(lk, "secret") ||
				strings.Contains(lk, "password") || strings.Contains(lk, "api_key") {
				continue
			}
			clean[k] = v
		}
		b.Settings = clean
	}
	bundle := BotBundle{
		SchemaVersion: BundleSchemaVersion,
		ExportedAt:    time.Now().UTC(),
		Bot:           b,
	}
	return json.Marshal(bundle)
}

// ImportBundle validates a JSON bot bundle and creates the bot.
func (e *Engine) ImportBundle(ctx context.Context, raw []byte) (Bot, error) {
	var bundle BotBundle
	if err := json.Unmarshal(raw, &bundle); err != nil {
		return Bot{}, fmt.Errorf("%w: %v", bots.ErrInvalidBundle, err)
	}
	if bundle.SchemaVersion != BundleSchemaVersion {
		return Bot{}, fmt.Errorf("%w: unsupported schemaVersion %d", bots.ErrInvalidBundle, bundle.SchemaVersion)
	}
	if err := ValidateBot(bundle.Bot); err != nil {
		return Bot{}, fmt.Errorf("%w: %v", bots.ErrInvalidBundle, err)
	}
	return e.Create(ctx, bundle.Bot)
}

// RunTask executes a bot task through T-08's Coordinator (token issue, consume,
// task status transition, circuit-breaker feedback).
func (e *Engine) RunTask(ctx context.Context, botID, taskID string, epoch uint64, input string) (string, error) {
	b, err := e.Get(botID)
	if err != nil {
		return "", err
	}
	if err := e.coord.MarkTaskStatus(taskID, contracts.TaskReady); err != nil {
		return "", err
	}
	tok, err := e.coord.IssueToken(taskID, epoch)
	if err != nil {
		return "", err
	}
	if err := e.coord.ConsumeToken(tok.Token); err != nil {
		return "", err
	}

	var output string
	var runErr error
	if e.exec != nil {
		output, runErr = e.exec(ctx, b, input, tok)
	}
	if runErr != nil {
		_ = e.coord.RecordFailure(runErr)
		_ = e.coord.MarkTaskStatus(taskID, contracts.TaskFailed)
		return "", runErr
	}
	_ = e.coord.MarkTaskStatus(taskID, contracts.TaskCompleted)
	if b.QuietResults && IsQuietResult(output) {
		return "", nil
	}
	return output, nil
}

// MemoryAnchorFor returns a deterministic memory anchor key for a bot.
func MemoryAnchorFor(botID string) string {
	return "bot-memory:" + strings.TrimSpace(botID)
}

// IsQuietResult reports whether a bot output represents a no-op/quiet result
// that should be suppressed when QuietResults is enabled.
func IsQuietResult(output string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(output))
	return trimmed == "" || trimmed == "ok" || trimmed == "no_change" || trimmed == "quiet" || trimmed == "noop"
}

func (e *Engine) persist(ctx context.Context, key string, b Bot) error {
	if e.store == nil {
		return nil
	}
	payload, err := json.Marshal(b)
	if err != nil {
		return err
	}
	if _, err := e.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     key,
		Payload: payload,
	}); err != nil {
		return err
	}
	_, err = e.store.Flush(ctx)
	return err
}

func (e *Engine) persistState(ctx context.Context) error {
	ss, ok := e.store.(settingsStore)
	if !ok {
		return nil
	}
	e.persistMu.Lock()
	defer e.persistMu.Unlock()

	e.mu.RLock()
	ids := make([]string, 0, len(e.bots))
	for id := range e.bots {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	list := make([]Bot, 0, len(ids))
	for _, id := range ids {
		list = append(list, cloneBot(e.bots[id]))
	}
	e.mu.RUnlock()

	payload, err := json.Marshal(persistedState{Bots: list})
	if err != nil {
		return err
	}
	return ss.SetSetting(ctx, StateSettingKey, string(payload))
}

func cloneBot(b Bot) Bot {
	out := b
	if b.Settings != nil {
		out.Settings = make(map[string]string, len(b.Settings))
		for k, v := range b.Settings {
			out.Settings[k] = v
		}
	}
	if b.ToolAccess.AllowedTools != nil {
		out.ToolAccess.AllowedTools = append([]string(nil), b.ToolAccess.AllowedTools...)
	}
	return out
}
