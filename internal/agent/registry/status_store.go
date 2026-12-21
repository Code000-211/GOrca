package registry

import (
	"errors"
	"sort"
	"sync"
	"time"
)

// DefaultMaxTombstones bounds retained tombstones when callers do not configure a limit.
const DefaultMaxTombstones = 4096

// Status store sentinel errors.
var (
	ErrEmptyPaneKey = errors.New("empty_pane_key")
)

// AgentState represents the normalized lifecycle state of an agent in a pane.
type AgentState string

const (
	AgentStateUnknown    AgentState = "unknown"
	AgentStateIdle       AgentState = "idle"
	AgentStateWorking    AgentState = "working"
	AgentStateWaiting    AgentState = "waiting"
	AgentStatePermission AgentState = "permission"
	AgentStateExited     AgentState = "exited"
)

// TombstoneReason records why a pane status entry was cleared or exited.
type TombstoneReason string

const (
	TombstonePaneExit          TombstoneReason = "pane_exit"
	TombstoneExplicitClear     TombstoneReason = "explicit_clear"
	TombstoneDeadTerminalSweep TombstoneReason = "dead_terminal_sweep"
)

// StatusEntry is a snapshot of a pane's revisioned agent status row.
type StatusEntry struct {
	PaneKey       string            `json:"paneKey"`
	ProviderID    string            `json:"providerId"`
	ProviderKey   AgentProviderKey  `json:"providerKey"`
	State         AgentState        `json:"state"`
	Revision      uint64            `json:"revision"`
	IncarnationID uint64            `json:"incarnationId"`
	PTYID         string            `json:"ptyId,omitempty"`
	ConnectionID  string            `json:"connectionId,omitempty"`
	WorktreeID    string            `json:"worktreeId,omitempty"`
	ParentPaneKey string            `json:"parentPaneKey,omitempty"`
	ChildPaneKeys []string          `json:"childPaneKeys,omitempty"`
	Aliases       []string          `json:"aliases,omitempty"`
	Facts         map[string]string `json:"facts,omitempty"`
	Restored      bool              `json:"restored,omitempty"`
	ResumeKept    bool              `json:"resumeKept,omitempty"`
	EndedByUser   bool              `json:"endedByUser,omitempty"`
	UpdatedAt     time.Time         `json:"updatedAt"`
}

func (e StatusEntry) clone() StatusEntry {
	cp := e
	if e.ChildPaneKeys != nil {
		cp.ChildPaneKeys = append([]string(nil), e.ChildPaneKeys...)
	}
	if e.Aliases != nil {
		cp.Aliases = append([]string(nil), e.Aliases...)
	}
	if e.Facts != nil {
		cp.Facts = make(map[string]string, len(e.Facts))
		for k, v := range e.Facts {
			cp.Facts[k] = v
		}
	}
	return cp
}

// Tombstone records a cleared/exited pane so stale updates cannot resurrect it.
type Tombstone struct {
	PaneKey       string          `json:"paneKey"`
	Revision      uint64          `json:"revision"`
	IncarnationID uint64          `json:"incarnationId"`
	Reason        TombstoneReason `json:"reason"`
	ResumeKept    bool            `json:"resumeKept,omitempty"`
	EndedByUser   bool            `json:"endedByUser,omitempty"`
	CreatedAt     time.Time       `json:"createdAt"`
}

// StatusUpdate describes an incoming revisioned status mutation.
// If Revision == 0, the store assigns the next monotonic revision for the pane.
// If Revision > 0, it acts as a compare-and-set fence: updates with
// Revision <= currentRevision are dropped as stale.
type StatusUpdate struct {
	PaneKey       string
	ProviderID    string
	ProviderKey   AgentProviderKey
	State         AgentState
	Revision      uint64
	IncarnationID uint64
	PTYID         string
	ConnectionID  string
	WorktreeID    string
	ParentPaneKey string
	Facts         map[string]string
	Restored      bool
	ResumeKept    bool
	EndedByUser   bool
	UpdatedAt     time.Time
}

// StatusEventKind classifies subscriber notifications emitted by AgentStatusStore.
type StatusEventKind string

const (
	StatusEventUpdated    StatusEventKind = "updated"
	StatusEventTombstoned StatusEventKind = "tombstoned"
	StatusEventCompacted  StatusEventKind = "compacted"
)

// StatusEvent is delivered non-blockingly to subscribers after store mutations.
type StatusEvent struct {
	Kind      StatusEventKind
	PaneKey   string
	Entry     *StatusEntry
	Tombstone *Tombstone
	Compacted int
}

// StatusStoreOption configures an AgentStatusStore.
type StatusStoreOption func(*AgentStatusStore)

// WithMaxTombstones sets the maximum number of retained tombstones before oldest eviction.
func WithMaxTombstones(max int) StatusStoreOption {
	return func(s *AgentStatusStore) {
		if max > 0 {
			s.maxTombstones = max
		}
	}
}

// WithStatusStoreClock overrides time.Now for deterministic tests.
func WithStatusStoreClock(now func() time.Time) StatusStoreOption {
	return func(s *AgentStatusStore) {
		if now != nil {
			s.now = now
		}
	}
}

type subscriber struct {
	ch chan StatusEvent
}

// AgentStatusStore maintains a monotonic, revisioned status map with tombstones,
// parent/child relationships, pane-key aliases, arbitrary facts, and non-blocking
// subscriber notifications.
//
// Lock discipline: single leaf mutex s.mu; never performs blocking sends or callbacks under lock.
type AgentStatusStore struct {
	mu            sync.RWMutex
	now           func() time.Time
	maxTombstones int

	entries    map[string]*StatusEntry
	tombstones map[string]Tombstone
	revisions  map[string]uint64
	aliases    map[string]string
	children   map[string]map[string]struct{}

	nextSubID uint64
	subs      map[uint64]*subscriber
}

// NewAgentStatusStore creates an initialized AgentStatusStore.
func NewAgentStatusStore(opts ...StatusStoreOption) *AgentStatusStore {
	s := &AgentStatusStore{
		now:           time.Now,
		maxTombstones: DefaultMaxTombstones,
		entries:       make(map[string]*StatusEntry),
		tombstones:    make(map[string]Tombstone),
		revisions:     make(map[string]uint64),
		aliases:       make(map[string]string),
		children:      make(map[string]map[string]struct{}),
		subs:          make(map[uint64]*subscriber),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func (s *AgentStatusStore) resolveAliasLocked(paneKey string) string {
	seen := 0
	curr := paneKey
	for seen < 16 {
		next, ok := s.aliases[curr]
		if !ok || next == curr {
			return curr
		}
		curr = next
		seen++
	}
	return curr
}

func (s *AgentStatusStore) nextRevLocked(paneKey string, explicit uint64) (uint64, bool) {
	curr := s.revisions[paneKey]
	if explicit > 0 {
		if explicit <= curr {
			return curr, false
		}
		s.revisions[paneKey] = explicit
		return explicit, true
	}
	next := curr + 1
	s.revisions[paneKey] = next
	return next, true
}

func (s *AgentStatusStore) aliasesOfLocked(canonical string) []string {
	var out []string
	for alias, target := range s.aliases {
		if s.resolveAliasLocked(target) == canonical {
			out = append(out, alias)
		}
	}
	if len(out) > 1 {
		sort.Strings(out)
	}
	return out
}

func (s *AgentStatusStore) childrenOfLocked(parent string) []string {
	set := s.children[parent]
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for child := range set {
		out = append(out, child)
	}
	sort.Strings(out)
	return out
}

func (s *AgentStatusStore) broadcast(ev StatusEvent) {
	s.mu.RLock()
	subs := make([]*subscriber, 0, len(s.subs))
	for _, sub := range s.subs {
		subs = append(subs, sub)
	}
	s.mu.RUnlock()

	for _, sub := range subs {
		select {
		case sub.ch <- ev:
		default:
			// Non-blocking drop when subscriber falls behind.
		}
	}
}

// Apply attempts to insert or update a pane status entry.
// Returns (entry, applied, err). When applied is false and err is nil, the update
// was dropped because it was stale (revision <= current) or blocked by a tombstone
// from an equal or newer incarnation.
func (s *AgentStatusStore) Apply(u StatusUpdate) (StatusEntry, bool, error) {
	if u.PaneKey == "" {
		return StatusEntry{}, false, ErrEmptyPaneKey
	}

	s.mu.Lock()
	paneKey := s.resolveAliasLocked(u.PaneKey)

	// Check tombstone fencing first: never resurrect a tombstoned pane unless
	// a strictly newer spawn/incarnation arrives.
	if tomb, hasTomb := s.tombstones[paneKey]; hasTomb {
		if u.IncarnationID <= tomb.IncarnationID {
			s.mu.Unlock()
			return StatusEntry{}, false, nil
		}
		if u.Revision > 0 && u.Revision <= tomb.Revision {
			s.mu.Unlock()
			return StatusEntry{}, false, nil
		}
	}

	existing, hasExisting := s.entries[paneKey]
	if hasExisting && u.IncarnationID < existing.IncarnationID {
		s.mu.Unlock()
		return StatusEntry{}, false, nil
	}

	rev, ok := s.nextRevLocked(paneKey, u.Revision)
	if !ok {
		s.mu.Unlock()
		return StatusEntry{}, false, nil
	}

	// Strictly newer incarnation supersedes the tombstone.
	delete(s.tombstones, paneKey)

	now := u.UpdatedAt
	if now.IsZero() {
		now = s.now()
	}

	var entry StatusEntry
	if hasExisting && (u.IncarnationID == existing.IncarnationID || u.IncarnationID == 0) {
		entry = existing.clone()
	} else {
		entry = StatusEntry{
			PaneKey: paneKey,
			Facts:   make(map[string]string),
		}
	}

	entry.PaneKey = paneKey
	entry.Revision = rev
	if u.ProviderID != "" {
		entry.ProviderID = u.ProviderID
	}
	if u.ProviderKey != (AgentProviderKey{}) {
		entry.ProviderKey = NormalizeProviderKey(u.ProviderKey)
	}
	if u.State != "" {
		entry.State = u.State
	}
	if u.IncarnationID > entry.IncarnationID {
		entry.IncarnationID = u.IncarnationID
	}
	if u.PTYID != "" {
		entry.PTYID = u.PTYID
	}
	if u.ConnectionID != "" {
		entry.ConnectionID = u.ConnectionID
	}
	if u.WorktreeID != "" {
		entry.WorktreeID = u.WorktreeID
	}
	if u.ParentPaneKey != "" {
		parent := s.resolveAliasLocked(u.ParentPaneKey)
		if entry.ParentPaneKey != "" && entry.ParentPaneKey != parent {
			if prev := s.children[entry.ParentPaneKey]; prev != nil {
				delete(prev, paneKey)
				if len(prev) == 0 {
					delete(s.children, entry.ParentPaneKey)
				}
			}
		}
		entry.ParentPaneKey = parent
		set := s.children[parent]
		if set == nil {
			set = make(map[string]struct{})
			s.children[parent] = set
		}
		set[paneKey] = struct{}{}
	}
	if len(u.Facts) > 0 {
		if entry.Facts == nil {
			entry.Facts = make(map[string]string, len(u.Facts))
		}
		for k, v := range u.Facts {
			entry.Facts[k] = v
		}
	}
	entry.Restored = u.Restored
	entry.ResumeKept = u.ResumeKept
	entry.EndedByUser = u.EndedByUser
	entry.UpdatedAt = now
	entry.Aliases = s.aliasesOfLocked(paneKey)
	entry.ChildPaneKeys = s.childrenOfLocked(paneKey)

	stored := entry.clone()
	s.entries[paneKey] = &stored
	evCopy := entry.clone()
	s.mu.Unlock()

	s.broadcast(StatusEvent{
		Kind:    StatusEventUpdated,
		PaneKey: paneKey,
		Entry:   &evCopy,
	})
	return evCopy, true, nil
}

// Get returns a copy of the status entry for paneKey (resolving aliases).
func (s *AgentStatusStore) Get(paneKey string) (StatusEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	canonical := s.resolveAliasLocked(paneKey)
	entry, ok := s.entries[canonical]
	if !ok {
		return StatusEntry{}, false
	}
	cp := entry.clone()
	cp.Aliases = s.aliasesOfLocked(canonical)
	cp.ChildPaneKeys = s.childrenOfLocked(canonical)
	return cp, true
}

// GetTombstone returns the tombstone for paneKey (resolving aliases), if present.
func (s *AgentStatusStore) GetTombstone(paneKey string) (Tombstone, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	canonical := s.resolveAliasLocked(paneKey)
	tomb, ok := s.tombstones[canonical]
	return tomb, ok
}

// RegisterAlias maps alias -> canonicalPaneKey so lookups, updates, and tombstones converge.
func (s *AgentStatusStore) RegisterAlias(alias, canonicalPaneKey string) error {
	if alias == "" || canonicalPaneKey == "" {
		return ErrEmptyPaneKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	target := s.resolveAliasLocked(canonicalPaneKey)
	if alias == target {
		return nil
	}
	s.aliases[alias] = target
	return nil
}

// SetParentChild links childPaneKey under parentPaneKey.
func (s *AgentStatusStore) SetParentChild(parentPaneKey, childPaneKey string) error {
	if parentPaneKey == "" || childPaneKey == "" {
		return ErrEmptyPaneKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	parent := s.resolveAliasLocked(parentPaneKey)
	child := s.resolveAliasLocked(childPaneKey)
	set := s.children[parent]
	if set == nil {
		set = make(map[string]struct{})
		s.children[parent] = set
	}
	set[child] = struct{}{}
	if entry, ok := s.entries[child]; ok {
		entry.ParentPaneKey = parent
	}
	return nil
}

// SetFact sets a metadata key/value fact on an existing pane entry.
func (s *AgentStatusStore) SetFact(paneKey, key, value string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	canonical := s.resolveAliasLocked(paneKey)
	entry, ok := s.entries[canonical]
	if !ok {
		return false
	}
	if entry.Facts == nil {
		entry.Facts = make(map[string]string)
	}
	entry.Facts[key] = value
	return true
}

// Clear removes a pane's active status entry and records a tombstone preventing resurrection
// until a strictly newer incarnation arrives.
func (s *AgentStatusStore) Clear(
	paneKey string,
	incarnationID uint64,
	reason TombstoneReason,
	preserveResume bool,
	endedByUser bool,
) (Tombstone, error) {
	if paneKey == "" {
		return Tombstone{}, ErrEmptyPaneKey
	}

	s.mu.Lock()
	canonical := s.resolveAliasLocked(paneKey)
	if entry, ok := s.entries[canonical]; ok {
		if incarnationID < entry.IncarnationID {
			incarnationID = entry.IncarnationID
		}
		if entry.ParentPaneKey != "" {
			if prev := s.children[entry.ParentPaneKey]; prev != nil {
				delete(prev, canonical)
				if len(prev) == 0 {
					delete(s.children, entry.ParentPaneKey)
				}
			}
		}
		delete(s.entries, canonical)
	}
	if existing, ok := s.tombstones[canonical]; ok && existing.IncarnationID > incarnationID {
		incarnationID = existing.IncarnationID
	}

	rev, _ := s.nextRevLocked(canonical, 0)
	tomb := Tombstone{
		PaneKey:       canonical,
		Revision:      rev,
		IncarnationID: incarnationID,
		Reason:        reason,
		ResumeKept:    preserveResume,
		EndedByUser:   endedByUser,
		CreatedAt:     s.now(),
	}
	s.tombstones[canonical] = tomb
	s.enforceMaxTombstonesLocked()
	s.mu.Unlock()

	tCopy := tomb
	s.broadcast(StatusEvent{
		Kind:      StatusEventTombstoned,
		PaneKey:   canonical,
		Tombstone: &tCopy,
	})
	return tomb, nil
}

// TombstonePaneExit records an agent/pane exit tombstone.
func (s *AgentStatusStore) TombstonePaneExit(paneKey string, incarnationID uint64, endedByUser, preserveResume bool) (Tombstone, error) {
	return s.Clear(paneKey, incarnationID, TombstonePaneExit, preserveResume, endedByUser)
}

func (s *AgentStatusStore) enforceMaxTombstonesLocked() int {
	if s.maxTombstones <= 0 || len(s.tombstones) <= s.maxTombstones {
		return 0
	}
	type tombItem struct {
		key string
		ts  Tombstone
	}
	items := make([]tombItem, 0, len(s.tombstones))
	for k, v := range s.tombstones {
		items = append(items, tombItem{key: k, ts: v})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].ts.CreatedAt.Equal(items[j].ts.CreatedAt) {
			return items[i].ts.Revision < items[j].ts.Revision
		}
		return items[i].ts.CreatedAt.Before(items[j].ts.CreatedAt)
	})
	toDrop := len(items) - s.maxTombstones
	for i := 0; i < toDrop; i++ {
		delete(s.tombstones, items[i].key)
	}
	return toDrop
}

// CompactTombstones evicts tombstones older than maxAge (when maxAge > 0) and enforces maxTombstones.
func (s *AgentStatusStore) CompactTombstones(maxAge time.Duration, now time.Time) int {
	if now.IsZero() {
		now = s.now()
	}
	s.mu.Lock()
	removed := 0
	if maxAge > 0 {
		for k, t := range s.tombstones {
			if now.Sub(t.CreatedAt) >= maxAge {
				delete(s.tombstones, k)
				removed++
			}
		}
	}
	removed += s.enforceMaxTombstonesLocked()
	s.mu.Unlock()

	if removed > 0 {
		s.broadcast(StatusEvent{
			Kind:      StatusEventCompacted,
			Compacted: removed,
		})
	}
	return removed
}

// TombstoneCount returns the number of retained tombstones.
func (s *AgentStatusStore) TombstoneCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.tombstones)
}

// ListAll returns snapshots of all active status entries sorted by PaneKey.
func (s *AgentStatusStore) ListAll() []StatusEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]StatusEntry, 0, len(s.entries))
	for canonical, entry := range s.entries {
		cp := entry.clone()
		cp.Aliases = s.aliasesOfLocked(canonical)
		cp.ChildPaneKeys = s.childrenOfLocked(canonical)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].PaneKey < out[j].PaneKey
	})
	return out
}

// ListUnconfirmedRestored returns active entries restored from persistence and awaiting confirmation.
func (s *AgentStatusStore) ListUnconfirmedRestored() []StatusEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []StatusEntry
	for canonical, entry := range s.entries {
		if !entry.Restored {
			continue
		}
		cp := entry.clone()
		cp.Aliases = s.aliasesOfLocked(canonical)
		cp.ChildPaneKeys = s.childrenOfLocked(canonical)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].PaneKey < out[j].PaneKey
	})
	return out
}

// Subscribe registers a non-blocking buffered event channel and returns an unsubscribe func.
func (s *AgentStatusStore) Subscribe(buffer int) (<-chan StatusEvent, func()) {
	if buffer <= 0 {
		buffer = 16
	}
	sub := &subscriber{ch: make(chan StatusEvent, buffer)}
	s.mu.Lock()
	id := s.nextSubID
	s.nextSubID++
	s.subs[id] = sub
	s.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.subs, id)
			s.mu.Unlock()
		})
	}
	return sub.ch, cancel
}
