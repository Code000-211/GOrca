package things

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// GlobalPlaceID is the canonical string ID of the immutable Global root place (NumID 0).
const GlobalPlaceID = "place:global"

// SnapshotStore persists and restores serialized Manager state (e.g. via SQLite settings).
type SnapshotStore interface {
	Load(ctx context.Context) ([]byte, error)
	Save(ctx context.Context, data []byte) error
}

// Caller identifies a string-addressed principal invoking Manager operations.
type Caller struct {
	Kind           PrincipalKind `json:"kind"`
	PersonID       string        `json:"personId,omitempty"`
	SessionPlaceID string        `json:"sessionPlaceId,omitempty"`
}

// OwnerCaller returns the workspace owner caller.
func OwnerCaller() Caller { return Caller{Kind: PrincipalOwner} }

// PersonCaller returns a person caller identified by string ID.
func PersonCaller(personID string) Caller {
	return Caller{Kind: PrincipalPerson, PersonID: strings.TrimSpace(personID)}
}

// SessionAgentCaller returns a session-agent caller scoped to sessionPlaceID.
func SessionAgentCaller(sessionPlaceID string) Caller {
	return Caller{Kind: PrincipalSessionAgent, SessionPlaceID: strings.TrimSpace(sessionPlaceID)}
}

// PlaceRecord is the rich metadata for a Place backed by the Lean-verified State.
type PlaceRecord struct {
	ID          string    `json:"id"`
	NumID       uint64    `json:"numId"`
	ParentID    string    `json:"parentId,omitempty"`
	Kind        PlaceKind `json:"kind"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	IsPrivate   bool      `json:"isPrivate"`
	SourceRef   string    `json:"sourceRef,omitempty"`
	Managed     bool      `json:"managed,omitempty"`
	CreatedAt   int64     `json:"createdAt"`
	UpdatedAt   int64     `json:"updatedAt"`
}

// ThingRecord is the rich metadata for a Thing backed by the Lean-verified State.
type ThingRecord struct {
	ID               string                    `json:"id"`
	NumID            uint64                    `json:"numId"`
	PlaceID          string                    `json:"placeId"`
	Kind             ThingKind                 `json:"kind"`
	Name             string                    `json:"name"`
	Description      string                    `json:"description,omitempty"`
	Payload          map[string]any            `json:"payload,omitempty"`
	Revision         uint64                    `json:"revision"`
	DisabledInPlaces []string                  `json:"disabledInPlaces,omitempty"`
	Overrides        map[string]map[string]any `json:"overrides,omitempty"`
	SourceRef        string                    `json:"sourceRef,omitempty"`
	Managed          bool                      `json:"managed,omitempty"`
	CreatedAt        int64                     `json:"createdAt"`
	UpdatedAt        int64                     `json:"updatedAt"`
}

// PlaceGrantRecord is a human-readable role grant on a Place.
type PlaceGrantRecord struct {
	PlaceID  string `json:"placeId"`
	PersonID string `json:"personId"`
	Role     Role   `json:"role"`
}

// ThingGrantRecord is a human-readable direct role grant on a Thing.
type ThingGrantRecord struct {
	ThingID  string `json:"thingId"`
	PersonID string `json:"personId"`
	Role     Role   `json:"role"`
}

// ResolvedThing is the effective view of a Thing at a specific Place, including
// inheritance provenance, nearest local override, disable state, and computed ticks.
type ResolvedThing struct {
	Thing            ThingRecord    `json:"thing"`
	EffectivePayload map[string]any `json:"effectivePayload,omitempty"`
	Inherited        bool           `json:"inherited"`
	Overridden       bool           `json:"overridden"`
	OverridePlaceID  string         `json:"overridePlaceId,omitempty"`
	DisabledHere     bool           `json:"disabledHere"`
	SourcePlaceID    string         `json:"sourcePlaceId"`
	SourcePlaceName  string         `json:"sourcePlaceName"`
	Depth            int            `json:"depth"`
	EffectiveRole    Role           `json:"effectiveRole"`
	Ticks            map[Tick]bool  `json:"ticks"`
}

// PlaceTreeNode represents a node in the hierarchical Place tree.
type PlaceTreeNode struct {
	Place      PlaceRecord      `json:"place"`
	LocalCount int              `json:"localCount"`
	Children   []*PlaceTreeNode `json:"children,omitempty"`
}

// AccessAnswer summarizes the effective role and ticks for a caller on a place or thing.
type AccessAnswer struct {
	Allowed       bool          `json:"allowed"`
	EffectiveRole Role          `json:"effectiveRole"`
	Ticks         map[Tick]bool `json:"ticks"`
	Reason        string        `json:"reason,omitempty"`
}

type persistedSnapshot struct {
	Version      int                     `json:"version"`
	State        State                   `json:"state"`
	NextPlaceNum uint64                  `json:"nextPlaceNum"`
	NextThingNum uint64                  `json:"nextThingNum"`
	NextPerson   uint64                  `json:"nextPerson"`
	Places       map[string]*PlaceRecord `json:"places"`
	Things       map[string]*ThingRecord `json:"things"`
	PersonNums   map[string]uint64       `json:"personNums"`
}

// Manager is the thread-safe production manager for Places, Things, and Roles.
// It delegates every authorization and structural transition to the Lean-verified Step() core.
// Lock rank: leaf lock (never invokes external callbacks under mu).
type Manager struct {
	mu           sync.RWMutex
	store        SnapshotStore
	state        State
	nextPlaceNum uint64
	nextThingNum uint64
	nextPerson   uint64

	places     map[string]*PlaceRecord
	placeByNum map[uint64]string
	things     map[string]*ThingRecord
	thingByNum map[uint64]string
	personNums map[string]uint64
	personByNo map[uint64]string
}

// NewManager creates a new Manager initialized with the immutable Global root place,
// loading any persisted snapshot from store if provided.
func NewManager(ctx context.Context, st SnapshotStore) (*Manager, error) {
	now := time.Now().UnixMilli()
	m := &Manager{
		store:        st,
		state:        Init(),
		nextPlaceNum: 1,
		nextThingNum: 1,
		nextPerson:   1,
		places:       make(map[string]*PlaceRecord),
		placeByNum:   make(map[uint64]string),
		things:       make(map[string]*ThingRecord),
		thingByNum:   make(map[uint64]string),
		personNums:   make(map[string]uint64),
		personByNo:   make(map[uint64]string),
	}
	m.places[GlobalPlaceID] = &PlaceRecord{
		ID:          GlobalPlaceID,
		NumID:       0,
		Kind:        PlaceGlobal,
		Name:        "Global",
		Description: "Default workspace root. Inheritable Things placed here flow down to all Projects, Worktrees, and Sessions unless overridden or disabled.",
		IsPrivate:   false,
		Managed:     true,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	m.placeByNum[0] = GlobalPlaceID

	if st != nil {
		raw, err := st.Load(ctx)
		if err != nil {
			return nil, fmt.Errorf("things: load snapshot: %w", err)
		}
		if len(raw) > 0 {
			if err := m.restoreSnapshot(raw); err != nil {
				return nil, fmt.Errorf("things: restore snapshot: %w", err)
			}
		}
	}
	return m, nil
}

func (m *Manager) restoreSnapshot(raw []byte) error {
	var snap persistedSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return err
	}
	if err := snap.State.Invariant(); err != nil {
		return fmt.Errorf("persisted state violates invariant: %w", err)
	}
	m.state = snap.State
	m.nextPlaceNum = max(snap.NextPlaceNum, 1)
	m.nextThingNum = max(snap.NextThingNum, 1)
	m.nextPerson = max(snap.NextPerson, 1)
	m.places = make(map[string]*PlaceRecord, len(snap.Places))
	m.placeByNum = make(map[uint64]string, len(snap.Places))
	for id, rec := range snap.Places {
		if rec == nil {
			continue
		}
		cp := clonePlaceRecord(rec)
		m.places[id] = &cp
		m.placeByNum[cp.NumID] = id
		if cp.NumID >= m.nextPlaceNum {
			m.nextPlaceNum = cp.NumID + 1
		}
	}
	if _, ok := m.places[GlobalPlaceID]; !ok {
		now := time.Now().UnixMilli()
		m.places[GlobalPlaceID] = &PlaceRecord{
			ID:        GlobalPlaceID,
			NumID:     0,
			Kind:      PlaceGlobal,
			Name:      "Global",
			Managed:   true,
			CreatedAt: now,
			UpdatedAt: now,
		}
		m.placeByNum[0] = GlobalPlaceID
	}
	m.things = make(map[string]*ThingRecord, len(snap.Things))
	m.thingByNum = make(map[uint64]string, len(snap.Things))
	for id, rec := range snap.Things {
		if rec == nil {
			continue
		}
		cp := cloneThingRecord(rec)
		m.things[id] = &cp
		m.thingByNum[cp.NumID] = id
		if cp.NumID >= m.nextThingNum {
			m.nextThingNum = cp.NumID + 1
		}
	}
	m.personNums = make(map[string]uint64, len(snap.PersonNums))
	m.personByNo = make(map[uint64]string, len(snap.PersonNums))
	for pid, num := range snap.PersonNums {
		m.personNums[pid] = num
		m.personByNo[num] = pid
		if num >= m.nextPerson {
			m.nextPerson = num + 1
		}
	}
	return nil
}

func (m *Manager) marshalSnapshotLocked() ([]byte, error) {
	snap := persistedSnapshot{
		Version:      1,
		State:        m.state.Clone(),
		NextPlaceNum: m.nextPlaceNum,
		NextThingNum: m.nextThingNum,
		NextPerson:   m.nextPerson,
		Places:       m.places,
		Things:       m.things,
		PersonNums:   m.personNums,
	}
	return json.Marshal(snap)
}

func (m *Manager) persist(ctx context.Context, data []byte) error {
	if m.store == nil || len(data) == 0 {
		return nil
	}
	return m.store.Save(ctx, data)
}

func (m *Manager) resolveCallerLocked(c Caller) (Principal, bool) {
	switch c.Kind {
	case "", PrincipalOwner:
		return OwnerPrincipal(), true
	case PrincipalPerson:
		pid := strings.TrimSpace(c.PersonID)
		if pid == "" {
			return Principal{}, false
		}
		num, ok := m.personNums[pid]
		if !ok {
			// Unregistered person has no grants; use a non-zero sentinel that matches no grant.
			return PersonPrincipal(^uint64(0)), true
		}
		return PersonPrincipal(num), true
	case PrincipalSessionAgent:
		sp, ok := m.places[strings.TrimSpace(c.SessionPlaceID)]
		if !ok {
			return Principal{}, false
		}
		return SessionAgentPrincipal(sp.NumID), true
	default:
		return Principal{}, false
	}
}

func (m *Manager) internPersonLocked(personID string) (uint64, error) {
	pid := strings.TrimSpace(personID)
	if pid == "" {
		return 0, fmt.Errorf("personId is required")
	}
	if num, ok := m.personNums[pid]; ok {
		return num, nil
	}
	num := m.nextPerson
	m.nextPerson++
	m.personNums[pid] = num
	m.personByNo[num] = pid
	return num, nil
}

func newRandomID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + ":" + hex.EncodeToString(b[:])
}

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	raw, err := json.Marshal(src)
	if err != nil {
		out := make(map[string]any, len(src))
		maps.Copy(out, src)
		return out
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		out = make(map[string]any, len(src))
		maps.Copy(out, src)
	}
	return out
}

func clonePlaceRecord(p *PlaceRecord) PlaceRecord {
	if p == nil {
		return PlaceRecord{}
	}
	return *p
}

func cloneThingRecord(t *ThingRecord) ThingRecord {
	if t == nil {
		return ThingRecord{}
	}
	cp := *t
	cp.Payload = cloneMap(t.Payload)
	if len(t.DisabledInPlaces) > 0 {
		cp.DisabledInPlaces = slices.Clone(t.DisabledInPlaces)
	}
	if len(t.Overrides) > 0 {
		cp.Overrides = make(map[string]map[string]any, len(t.Overrides))
		for k, v := range t.Overrides {
			cp.Overrides[k] = cloneMap(v)
		}
	}
	return cp
}

// CreatePlaceInput configures creation of a new Place.
type CreatePlaceInput struct {
	ID          string    `json:"id,omitempty"`
	ParentID    string    `json:"parentId,omitempty"`
	Kind        PlaceKind `json:"kind"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	IsPrivate   bool      `json:"isPrivate,omitempty"`
	SourceRef   string    `json:"sourceRef,omitempty"`
	Managed     bool      `json:"managed,omitempty"`
}

// CreatePlace creates a child Place under ParentID (defaults to GlobalPlaceID).
func (m *Manager) CreatePlace(ctx context.Context, caller Caller, in CreatePlaceInput) (PlaceRecord, error) {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return PlaceRecord{}, ErrAccessDenied
	}
	parentID := strings.TrimSpace(in.ParentID)
	if parentID == "" {
		parentID = GlobalPlaceID
	}
	parentRec, ok := m.places[parentID]
	if !ok {
		m.mu.Unlock()
		return PlaceRecord{}, ErrParentNotFound
	}
	kind := in.Kind
	if kind == "" {
		kind = PlaceCustom
	}
	if !kind.Valid() || kind == PlaceGlobal {
		m.mu.Unlock()
		return PlaceRecord{}, fmt.Errorf("invalid place kind %q", kind)
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = newRandomID("place")
	}
	if id == GlobalPlaceID {
		m.mu.Unlock()
		return PlaceRecord{}, ErrInvalidPlaceID
	}
	if _, dup := m.places[id]; dup {
		m.mu.Unlock()
		return PlaceRecord{}, ErrDuplicatePlaceID
	}
	numID := m.nextPlaceNum
	nextState, err := Step(m.state, Action{
		Kind:      ActionCreatePlace,
		Caller:    principal,
		ID:        numID,
		ParentID:  parentRec.NumID,
		PlaceKind: kind,
		IsPrivate: in.IsPrivate,
	})
	if err != nil {
		m.mu.Unlock()
		return PlaceRecord{}, err
	}
	m.nextPlaceNum++
	m.state = nextState
	now := time.Now().UnixMilli()
	name := strings.TrimSpace(in.Name)
	if name == "" {
		name = id
	}
	rec := &PlaceRecord{
		ID:          id,
		NumID:       numID,
		ParentID:    parentID,
		Kind:        kind,
		Name:        name,
		Description: strings.TrimSpace(in.Description),
		IsPrivate:   in.IsPrivate,
		SourceRef:   strings.TrimSpace(in.SourceRef),
		Managed:     in.Managed,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	m.places[id] = rec
	m.placeByNum[numID] = id
	out := clonePlaceRecord(rec)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return out, nil
}

// UpsertProjectedPlace idempotently creates or updates a GORCA-managed Place
// (Global -> Project -> Worktree -> Session) without overwriting user privacy settings.
func (m *Manager) UpsertProjectedPlace(ctx context.Context, in CreatePlaceInput) (PlaceRecord, error) {
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return PlaceRecord{}, fmt.Errorf("projected place requires deterministic id")
	}
	m.mu.Lock()
	if existing, ok := m.places[id]; ok {
		changed := false
		if name := strings.TrimSpace(in.Name); name != "" && existing.Name != name {
			existing.Name = name
			changed = true
		}
		if desc := strings.TrimSpace(in.Description); desc != "" && existing.Description != desc {
			existing.Description = desc
			changed = true
		}
		if ref := strings.TrimSpace(in.SourceRef); ref != "" && existing.SourceRef != ref {
			existing.SourceRef = ref
			changed = true
		}
		if changed {
			existing.UpdatedAt = time.Now().UnixMilli()
		}
		out := clonePlaceRecord(existing)
		var snap []byte
		if changed {
			snap, _ = m.marshalSnapshotLocked()
		}
		m.mu.Unlock()
		if len(snap) > 0 {
			_ = m.persist(ctx, snap)
		}
		return out, nil
	}
	m.mu.Unlock()
	in.Managed = true
	return m.CreatePlace(ctx, OwnerCaller(), in)
}

// UpdatePlace updates name, description, or privacy flag on an existing Place.
func (m *Manager) UpdatePlace(ctx context.Context, caller Caller, placeID string, name, description *string, isPrivate *bool) (PlaceRecord, error) {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return PlaceRecord{}, ErrAccessDenied
	}
	rec, ok := m.places[strings.TrimSpace(placeID)]
	if !ok {
		m.mu.Unlock()
		return PlaceRecord{}, ErrPlaceNotFound
	}
	if isPrivate != nil {
		nextState, err := Step(m.state, Action{
			Kind:      ActionSetPlacePrivate,
			Caller:    principal,
			ID:        rec.NumID,
			IsPrivate: *isPrivate,
		})
		if err != nil {
			m.mu.Unlock()
			return PlaceRecord{}, err
		}
		m.state = nextState
		rec.IsPrivate = *isPrivate
	} else {
		if !canAdminPlace(m.state, principal, rec.NumID) {
			m.mu.Unlock()
			return PlaceRecord{}, ErrAccessDenied
		}
	}
	if name != nil && strings.TrimSpace(*name) != "" {
		rec.Name = strings.TrimSpace(*name)
	}
	if description != nil {
		rec.Description = strings.TrimSpace(*description)
	}
	rec.UpdatedAt = time.Now().UnixMilli()
	out := clonePlaceRecord(rec)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return out, nil
}

// MovePlace reparents a Place (enforcing cycle prevention and root immutability via Lean Step).
func (m *Manager) MovePlace(ctx context.Context, caller Caller, placeID, newParentID string) (PlaceRecord, error) {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return PlaceRecord{}, ErrAccessDenied
	}
	rec, ok := m.places[strings.TrimSpace(placeID)]
	if !ok {
		m.mu.Unlock()
		return PlaceRecord{}, ErrPlaceNotFound
	}
	parentRec, ok := m.places[strings.TrimSpace(newParentID)]
	if !ok {
		m.mu.Unlock()
		return PlaceRecord{}, ErrParentNotFound
	}
	nextState, err := Step(m.state, Action{
		Kind:     ActionMovePlace,
		Caller:   principal,
		ID:       rec.NumID,
		ParentID: parentRec.NumID,
	})
	if err != nil {
		m.mu.Unlock()
		return PlaceRecord{}, err
	}
	m.state = nextState
	rec.ParentID = parentRec.ID
	rec.UpdatedAt = time.Now().UnixMilli()
	out := clonePlaceRecord(rec)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return out, nil
}

// DeletePlace deletes a non-root empty Place (no child places and no local things).
func (m *Manager) DeletePlace(ctx context.Context, caller Caller, placeID string) error {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ErrAccessDenied
	}
	rec, ok := m.places[strings.TrimSpace(placeID)]
	if !ok {
		m.mu.Unlock()
		return ErrPlaceNotFound
	}
	if rec.NumID == 0 {
		m.mu.Unlock()
		return ErrRootImmutable
	}
	if !canAdminPlace(m.state, principal, rec.NumID) {
		m.mu.Unlock()
		return ErrAccessDenied
	}
	for _, p := range m.state.Places {
		if p.ParentID != nil && *p.ParentID == rec.NumID {
			m.mu.Unlock()
			return fmt.Errorf("cannot delete place %q: still has child places", rec.ID)
		}
	}
	for _, t := range m.state.Things {
		if t.PlaceID == rec.NumID {
			m.mu.Unlock()
			return fmt.Errorf("cannot delete place %q: still contains things", rec.ID)
		}
	}
	next := m.state.Clone()
	keptP := make([]Place, 0, len(next.Places))
	for _, p := range next.Places {
		if p.ID != rec.NumID {
			keptP = append(keptP, p)
		}
	}
	next.Places = keptP
	keptPG := make([]PlaceGrant, 0, len(next.PlaceGrants))
	for _, g := range next.PlaceGrants {
		if g.PlaceID != rec.NumID {
			keptPG = append(keptPG, g)
		}
	}
	next.PlaceGrants = keptPG
	m.state = next
	delete(m.places, rec.ID)
	delete(m.placeByNum, rec.NumID)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return nil
}

// GetPlace returns a single Place visible to caller.
func (m *Manager) GetPlace(caller Caller, placeID string) (PlaceRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		return PlaceRecord{}, ErrAccessDenied
	}
	rec, ok := m.places[strings.TrimSpace(placeID)]
	if !ok {
		return PlaceRecord{}, ErrAccessDenied
	}
	if EffectivePlaceRole(m.state, principal, rec.NumID) == RoleNone {
		return PlaceRecord{}, ErrAccessDenied
	}
	return clonePlaceRecord(rec), nil
}

// ListPlaces lists all Places visible to caller, ordered Global -> depth -> name.
func (m *Manager) ListPlaces(caller Caller) []PlaceRecord {
	m.mu.RLock()
	defer m.mu.RUnlock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		return nil
	}
	out := make([]PlaceRecord, 0, len(m.places))
	for _, rec := range m.places {
		if EffectivePlaceRole(m.state, principal, rec.NumID) != RoleNone {
			out = append(out, clonePlaceRecord(rec))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].NumID == 0 {
			return true
		}
		if out[j].NumID == 0 {
			return false
		}
		if out[i].Kind != out[j].Kind {
			return placeKindOrder(out[i].Kind) < placeKindOrder(out[j].Kind)
		}
		if out[i].Name != out[j].Name {
			return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func placeKindOrder(k PlaceKind) int {
	switch k {
	case PlaceGlobal:
		return 0
	case PlaceProject:
		return 1
	case PlaceWorktree:
		return 2
	case PlaceSession:
		return 3
	default:
		return 4
	}
}

// PlaceTree builds a hierarchical tree of all Places visible to caller.
func (m *Manager) PlaceTree(caller Caller) []*PlaceTreeNode {
	m.mu.RLock()
	defer m.mu.RUnlock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		return nil
	}
	localCounts := make(map[string]int)
	for _, t := range m.things {
		localCounts[t.PlaceID]++
	}
	nodes := make(map[string]*PlaceTreeNode, len(m.places))
	for id, rec := range m.places {
		if EffectivePlaceRole(m.state, principal, rec.NumID) == RoleNone {
			continue
		}
		nodes[id] = &PlaceTreeNode{
			Place:      clonePlaceRecord(rec),
			LocalCount: localCounts[id],
		}
	}
	var roots []*PlaceTreeNode
	for _, node := range nodes {
		if node.Place.ParentID != "" {
			if parent, ok := nodes[node.Place.ParentID]; ok {
				parent.Children = append(parent.Children, node)
				continue
			}
		}
		roots = append(roots, node)
	}
	var sortNodes func(xs []*PlaceTreeNode)
	sortNodes = func(xs []*PlaceTreeNode) {
		sort.Slice(xs, func(i, j int) bool {
			if xs[i].Place.NumID == 0 {
				return true
			}
			if xs[j].Place.NumID == 0 {
				return false
			}
			if xs[i].Place.Kind != xs[j].Place.Kind {
				return placeKindOrder(xs[i].Place.Kind) < placeKindOrder(xs[j].Place.Kind)
			}
			return strings.ToLower(xs[i].Place.Name) < strings.ToLower(xs[j].Place.Name)
		})
		for _, n := range xs {
			sortNodes(n.Children)
		}
	}
	sortNodes(roots)
	return roots
}

// CreateThingInput configures creation of a new Thing in a Place.
type CreateThingInput struct {
	ID          string         `json:"id,omitempty"`
	PlaceID     string         `json:"placeId,omitempty"`
	Kind        ThingKind      `json:"kind"`
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Payload     map[string]any `json:"payload,omitempty"`
	SourceRef   string         `json:"sourceRef,omitempty"`
	Managed     bool           `json:"managed,omitempty"`
}

// CreateThing creates a Thing in in.PlaceID (defaults to GlobalPlaceID).
func (m *Manager) CreateThing(ctx context.Context, caller Caller, in CreateThingInput) (ThingRecord, error) {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	placeID := strings.TrimSpace(in.PlaceID)
	if placeID == "" {
		placeID = GlobalPlaceID
	}
	placeRec, ok := m.places[placeID]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrPlaceNotFound
	}
	if !in.Kind.Valid() {
		m.mu.Unlock()
		return ThingRecord{}, fmt.Errorf("invalid thing kind %q", in.Kind)
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = newRandomID("thing")
	}
	if _, dup := m.things[id]; dup {
		m.mu.Unlock()
		return ThingRecord{}, ErrDuplicateThingID
	}
	numID := m.nextThingNum
	nextState, err := Step(m.state, Action{
		Kind:      ActionCreateThing,
		Caller:    principal,
		ID:        numID,
		PlaceID:   placeRec.NumID,
		ThingKind: in.Kind,
	})
	if err != nil {
		m.mu.Unlock()
		return ThingRecord{}, err
	}
	m.nextThingNum++
	m.state = nextState
	now := time.Now().UnixMilli()
	name := strings.TrimSpace(in.Name)
	if name == "" {
		name = id
	}
	rec := &ThingRecord{
		ID:          id,
		NumID:       numID,
		PlaceID:     placeID,
		Kind:        in.Kind,
		Name:        name,
		Description: strings.TrimSpace(in.Description),
		Payload:     cloneMap(in.Payload),
		Revision:    1,
		SourceRef:   strings.TrimSpace(in.SourceRef),
		Managed:     in.Managed,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	m.things[id] = rec
	m.thingByNum[numID] = id
	out := cloneThingRecord(rec)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return out, nil
}

// UpsertProjectedThing idempotently projects a live GORCA resource into a Place as a Thing
// without clobbering user Overrides or DisabledInPlaces.
func (m *Manager) UpsertProjectedThing(ctx context.Context, in CreateThingInput) (ThingRecord, error) {
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return ThingRecord{}, fmt.Errorf("projected thing requires deterministic id")
	}
	m.mu.Lock()
	if existing, ok := m.things[id]; ok {
		changed := false
		if name := strings.TrimSpace(in.Name); name != "" && existing.Name != name {
			existing.Name = name
			changed = true
		}
		if desc := strings.TrimSpace(in.Description); desc != "" && existing.Description != desc {
			existing.Description = desc
			changed = true
		}
		if ref := strings.TrimSpace(in.SourceRef); ref != "" && existing.SourceRef != ref {
			existing.SourceRef = ref
			changed = true
		}
		oldRaw, _ := json.Marshal(existing.Payload)
		newRaw, _ := json.Marshal(in.Payload)
		if string(oldRaw) != string(newRaw) {
			existing.Payload = cloneMap(in.Payload)
			changed = true
		}
		if changed {
			existing.UpdatedAt = time.Now().UnixMilli()
		}
		out := cloneThingRecord(existing)
		var snap []byte
		if changed {
			snap, _ = m.marshalSnapshotLocked()
		}
		m.mu.Unlock()
		if len(snap) > 0 {
			_ = m.persist(ctx, snap)
		}
		return out, nil
	}
	m.mu.Unlock()
	in.Managed = true
	return m.CreateThing(ctx, OwnerCaller(), in)
}

// UpdateThing updates a Thing's name, description, or payload.
// viewPlaceID is the Place context from which caller acts (enforcing Lean Thing-Rung Cap!).
func (m *Manager) UpdateThing(ctx context.Context, caller Caller, thingID, viewPlaceID string, name, description *string, payload map[string]any) (ThingRecord, error) {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	rec, ok := m.things[strings.TrimSpace(thingID)]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	vp := strings.TrimSpace(viewPlaceID)
	if vp == "" {
		vp = rec.PlaceID
	}
	viewRec, ok := m.places[vp]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	nextState, err := Step(m.state, Action{
		Kind:        ActionUpdateThing,
		Caller:      principal,
		ThingID:     rec.NumID,
		ViewPlaceID: viewRec.NumID,
	})
	if err != nil {
		m.mu.Unlock()
		return ThingRecord{}, err
	}
	m.state = nextState
	if name != nil && strings.TrimSpace(*name) != "" {
		rec.Name = strings.TrimSpace(*name)
	}
	if description != nil {
		rec.Description = strings.TrimSpace(*description)
	}
	if payload != nil {
		rec.Payload = cloneMap(payload)
	}
	rec.Revision++
	rec.UpdatedAt = time.Now().UnixMilli()
	out := cloneThingRecord(rec)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return out, nil
}

// MoveThing moves a Thing to a different Place.
func (m *Manager) MoveThing(ctx context.Context, caller Caller, thingID, targetPlaceID string) (ThingRecord, error) {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	rec, ok := m.things[strings.TrimSpace(thingID)]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	targetRec, ok := m.places[strings.TrimSpace(targetPlaceID)]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrPlaceNotFound
	}
	nextState, err := Step(m.state, Action{
		Kind:          ActionMoveThing,
		Caller:        principal,
		ThingID:       rec.NumID,
		TargetPlaceID: targetRec.NumID,
	})
	if err != nil {
		m.mu.Unlock()
		return ThingRecord{}, err
	}
	m.state = nextState
	rec.PlaceID = targetRec.ID
	rec.Revision++
	rec.UpdatedAt = time.Now().UnixMilli()
	out := cloneThingRecord(rec)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return out, nil
}

// DeleteThing removes a Thing and its direct grants.
func (m *Manager) DeleteThing(ctx context.Context, caller Caller, thingID string) error {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ErrAccessDenied
	}
	rec, ok := m.things[strings.TrimSpace(thingID)]
	if !ok {
		m.mu.Unlock()
		return ErrAccessDenied
	}
	nextState, err := Step(m.state, Action{
		Kind:    ActionDeleteThing,
		Caller:  principal,
		ThingID: rec.NumID,
	})
	if err != nil {
		m.mu.Unlock()
		return err
	}
	m.state = nextState
	delete(m.things, rec.ID)
	delete(m.thingByNum, rec.NumID)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return nil
}

// SetThingDisabledInPlace toggles whether an inherited or local Thing is disabled at placeID
// without modifying the parent Thing (requires TickHide at placeID).
func (m *Manager) SetThingDisabledInPlace(ctx context.Context, caller Caller, thingID, placeID string, disabled bool) (ThingRecord, error) {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	rec, ok := m.things[strings.TrimSpace(thingID)]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	placeRec, ok := m.places[strings.TrimSpace(placeID)]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrPlaceNotFound
	}
	nextState, err := Step(m.state, Action{
		Kind:     ActionSetThingDisabledInPlace,
		Caller:   principal,
		ThingID:  rec.NumID,
		PlaceID:  placeRec.NumID,
		Disabled: disabled,
	})
	if err != nil {
		m.mu.Unlock()
		return ThingRecord{}, err
	}
	m.state = nextState
	t, _ := FindThing(m.state.Things, rec.NumID)
	disStrs := make([]string, 0, len(t.DisabledInPlaces))
	for _, num := range t.DisabledInPlaces {
		if sid, ok := m.placeByNum[num]; ok {
			disStrs = append(disStrs, sid)
		}
	}
	rec.DisabledInPlaces = disStrs
	rec.UpdatedAt = time.Now().UnixMilli()
	out := cloneThingRecord(rec)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return out, nil
}

// OverrideThingHere stores a local override payload for an inherited Thing at placeID
// (requires TickHide at placeID, preserving the parent Thing untouched).
func (m *Manager) OverrideThingHere(ctx context.Context, caller Caller, thingID, placeID string, overridePayload map[string]any) (ThingRecord, error) {
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	rec, ok := m.things[strings.TrimSpace(thingID)]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	placeRec, ok := m.places[strings.TrimSpace(placeID)]
	if !ok {
		m.mu.Unlock()
		return ThingRecord{}, ErrPlaceNotFound
	}
	lt, ok := FindThing(m.state.Things, rec.NumID)
	if !ok || !HasTick(m.state, principal, lt, placeRec.NumID, TickHide) {
		m.mu.Unlock()
		return ThingRecord{}, ErrAccessDenied
	}
	if rec.Overrides == nil {
		rec.Overrides = make(map[string]map[string]any)
	}
	if overridePayload == nil {
		delete(rec.Overrides, placeRec.ID)
	} else {
		rec.Overrides[placeRec.ID] = cloneMap(overridePayload)
	}
	rec.UpdatedAt = time.Now().UnixMilli()
	out := cloneThingRecord(rec)
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return out, nil
}

// ClearOverrideHere removes a local override for thingID at placeID.
func (m *Manager) ClearOverrideHere(ctx context.Context, caller Caller, thingID, placeID string) (ThingRecord, error) {
	return m.OverrideThingHere(ctx, caller, thingID, placeID, nil)
}

// GrantPlaceRole assigns or revokes (role == RoleNone) a Place role for personID.
func (m *Manager) GrantPlaceRole(ctx context.Context, caller Caller, placeID, personID string, role Role) error {
	if !role.Valid() {
		return fmt.Errorf("invalid role %q", role)
	}
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ErrAccessDenied
	}
	placeRec, ok := m.places[strings.TrimSpace(placeID)]
	if !ok {
		m.mu.Unlock()
		return ErrPlaceNotFound
	}
	personNum, err := m.internPersonLocked(personID)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	nextState, err := Step(m.state, Action{
		Kind:     ActionGrantPlaceRole,
		Caller:   principal,
		PlaceID:  placeRec.NumID,
		PersonID: personNum,
		Role:     role,
	})
	if err != nil {
		m.mu.Unlock()
		return err
	}
	m.state = nextState
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return nil
}

// GrantThingRole assigns or revokes (role == RoleNone) a direct Thing role for personID.
func (m *Manager) GrantThingRole(ctx context.Context, caller Caller, thingID, personID string, role Role) error {
	if !role.Valid() {
		return fmt.Errorf("invalid role %q", role)
	}
	m.mu.Lock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		m.mu.Unlock()
		return ErrAccessDenied
	}
	rec, ok := m.things[strings.TrimSpace(thingID)]
	if !ok {
		m.mu.Unlock()
		return ErrAccessDenied
	}
	personNum, err := m.internPersonLocked(personID)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	nextState, err := Step(m.state, Action{
		Kind:     ActionGrantThingRole,
		Caller:   principal,
		ThingID:  rec.NumID,
		PersonID: personNum,
		Role:     role,
	})
	if err != nil {
		m.mu.Unlock()
		return err
	}
	m.state = nextState
	snap, snapErr := m.marshalSnapshotLocked()
	m.mu.Unlock()
	if snapErr == nil {
		_ = m.persist(ctx, snap)
	}
	return nil
}

// ListGrants returns direct place and thing grants visible to caller.
func (m *Manager) ListGrants(caller Caller, placeID, thingID string) ([]PlaceGrantRecord, []ThingGrantRecord) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		return nil, nil
	}
	var pg []PlaceGrantRecord
	for _, g := range m.state.PlaceGrants {
		pid, ok := m.placeByNum[g.PlaceID]
		if !ok {
			continue
		}
		if placeID != "" && pid != placeID {
			continue
		}
		if EffectivePlaceRole(m.state, principal, g.PlaceID) == RoleNone {
			continue
		}
		pg = append(pg, PlaceGrantRecord{
			PlaceID:  pid,
			PersonID: m.personByNo[g.PersonID],
			Role:     g.Role,
		})
	}
	var tg []ThingGrantRecord
	for _, g := range m.state.ThingGrants {
		tid, ok := m.thingByNum[g.ThingID]
		if !ok {
			continue
		}
		if thingID != "" && tid != thingID {
			continue
		}
		trec, ok := m.things[tid]
		if !ok {
			continue
		}
		if lt, ok := FindThing(m.state.Things, trec.NumID); ok {
			if !HasTick(m.state, principal, lt, lt.PlaceID, TickRead) {
				continue
			}
		}
		tg = append(tg, ThingGrantRecord{
			ThingID:  tid,
			PersonID: m.personByNo[g.PersonID],
			Role:     g.Role,
		})
	}
	return pg, tg
}

// CheckAccess evaluates a caller's effective role and ticks on a Place or Thing.
func (m *Manager) CheckAccess(caller Caller, placeID, thingID string, requiredTick Tick) AccessAnswer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		return AccessAnswer{Allowed: false, EffectiveRole: RoleNone, Ticks: map[Tick]bool{}, Reason: "unknown caller"}
	}
	if thingID != "" {
		rec, ok := m.things[strings.TrimSpace(thingID)]
		if !ok {
			return AccessAnswer{Allowed: false, EffectiveRole: RoleNone, Ticks: map[Tick]bool{}, Reason: "access denied"}
		}
		lt, ok := FindThing(m.state.Things, rec.NumID)
		if !ok {
			return AccessAnswer{Allowed: false, EffectiveRole: RoleNone, Ticks: map[Tick]bool{}, Reason: "access denied"}
		}
		vp := strings.TrimSpace(placeID)
		if vp == "" {
			vp = rec.PlaceID
		}
		viewRec, ok := m.places[vp]
		if !ok {
			return AccessAnswer{Allowed: false, EffectiveRole: RoleNone, Ticks: map[Tick]bool{}, Reason: "access denied"}
		}
		role := EffectiveThingRole(m.state, principal, lt, viewRec.NumID)
		ticks := make(map[Tick]bool, len(AllTicks))
		for _, tk := range AllTicks {
			ticks[tk] = HasTick(m.state, principal, lt, viewRec.NumID, tk)
		}
		allowed := role != RoleNone
		if requiredTick != "" {
			allowed = ticks[requiredTick]
		}
		return AccessAnswer{Allowed: allowed, EffectiveRole: role, Ticks: ticks}
	}
	vp := strings.TrimSpace(placeID)
	if vp == "" {
		vp = GlobalPlaceID
	}
	placeRec, ok := m.places[vp]
	if !ok {
		return AccessAnswer{Allowed: false, EffectiveRole: RoleNone, Ticks: map[Tick]bool{}, Reason: "access denied"}
	}
	role := EffectivePlaceRole(m.state, principal, placeRec.NumID)
	ticks := make(map[Tick]bool, len(AllTicks))
	for _, tk := range AllTicks {
		ticks[tk] = RoleHasOwnTick(role, tk)
	}
	allowed := role != RoleNone
	if requiredTick != "" {
		allowed = ticks[requiredTick]
	}
	return AccessAnswer{Allowed: allowed, EffectiveRole: role, Ticks: ticks}
}

// GetThing returns a single Thing if caller has TickRead at viewPlaceID (defaults to Thing's own place).
func (m *Manager) GetThing(caller Caller, thingID, viewPlaceID string) (ThingRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		return ThingRecord{}, ErrAccessDenied
	}
	rec, ok := m.things[strings.TrimSpace(thingID)]
	if !ok {
		return ThingRecord{}, ErrAccessDenied
	}
	lt, ok := FindThing(m.state.Things, rec.NumID)
	if !ok {
		return ThingRecord{}, ErrAccessDenied
	}
	vp := strings.TrimSpace(viewPlaceID)
	if vp == "" {
		vp = rec.PlaceID
	}
	viewRec, ok := m.places[vp]
	if !ok {
		return ThingRecord{}, ErrAccessDenied
	}
	if !HasTick(m.state, principal, lt, viewRec.NumID, TickRead) {
		return ThingRecord{}, ErrAccessDenied
	}
	return cloneThingRecord(rec), nil
}

// ResolveOptions filters Resolve output.
type ResolveOptions struct {
	Kind            ThingKind `json:"kind,omitempty"`
	IncludeDisabled bool      `json:"includeDisabled,omitempty"`
	LocalOnly       bool      `json:"localOnly,omitempty"`
}

// Resolve returns all Things visible at placeID for caller, walking up the Place chain
// (stopping at Private boundaries for inherited Things), applying nearest Override-here
// payloads, marking DisabledHere, and attaching computed Ticks.
func (m *Manager) Resolve(caller Caller, placeID string, opts ResolveOptions) ([]ResolvedThing, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	principal, ok := m.resolveCallerLocked(caller)
	if !ok {
		return nil, ErrAccessDenied
	}
	vp := strings.TrimSpace(placeID)
	if vp == "" {
		vp = GlobalPlaceID
	}
	viewRec, ok := m.places[vp]
	if !ok {
		return nil, ErrPlaceNotFound
	}
	if EffectivePlaceRole(m.state, principal, viewRec.NumID) == RoleNone {
		return nil, ErrAccessDenied
	}

	// Build ancestor path from viewRec up to root (ordered child -> parent -> ... -> global).
	chain := make([]*PlaceRecord, 0, 8)
	depthByNum := make(map[uint64]int)
	cur := viewRec
	for depth := 0; cur != nil && depth <= len(m.places)+1; depth++ {
		chain = append(chain, cur)
		depthByNum[cur.NumID] = depth
		if cur.ParentID == "" {
			break
		}
		cur = m.places[cur.ParentID]
	}

	out := make([]ResolvedThing, 0, len(m.things))
	for _, rec := range m.things {
		if opts.Kind != "" && rec.Kind != opts.Kind {
			continue
		}
		if opts.LocalOnly && rec.PlaceID != viewRec.ID {
			continue
		}
		lt, ok := FindThing(m.state.Things, rec.NumID)
		if !ok {
			continue
		}
		if !HasTick(m.state, principal, lt, viewRec.NumID, TickRead) {
			continue
		}
		disabledHere := IsThingDisabledAt(m.state, lt, viewRec.NumID)
		if disabledHere && !opts.IncludeDisabled {
			continue
		}

		// Compute effective payload: start with Thing.Payload, then apply overrides from
		// source place down to viewRec (nearest descendant wins).
		effPayload := cloneMap(rec.Payload)
		overridden := false
		overridePlaceID := ""
		if len(rec.Overrides) > 0 {
			// Walk from highest ancestor below/at source down to viewRec.
			srcDepth, hasDepth := depthByNum[lt.PlaceID]
			if hasDepth {
				for d := srcDepth; d >= 0; d-- {
					p := chain[d]
					if patch, ok := rec.Overrides[p.ID]; ok && patch != nil {
						if effPayload == nil {
							effPayload = make(map[string]any)
						}
						for k, v := range patch {
							effPayload[k] = v
						}
						overridden = true
						overridePlaceID = p.ID
					}
				}
			}
		}

		ticks := make(map[Tick]bool, len(AllTicks))
		for _, tk := range AllTicks {
			ticks[tk] = HasTick(m.state, principal, lt, viewRec.NumID, tk)
		}
		srcPlaceName := rec.PlaceID
		if sp, ok := m.places[rec.PlaceID]; ok {
			srcPlaceName = sp.Name
		}
		out = append(out, ResolvedThing{
			Thing:            cloneThingRecord(rec),
			EffectivePayload: effPayload,
			Inherited:        rec.PlaceID != viewRec.ID,
			Overridden:       overridden,
			OverridePlaceID:  overridePlaceID,
			DisabledHere:     disabledHere,
			SourcePlaceID:    rec.PlaceID,
			SourcePlaceName:  srcPlaceName,
			Depth:            depthByNum[lt.PlaceID],
			EffectiveRole:    EffectiveThingRole(m.state, principal, lt, viewRec.NumID),
			Ticks:            ticks,
		})
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Depth != out[j].Depth {
			return out[i].Depth < out[j].Depth
		}
		if out[i].Thing.Kind != out[j].Thing.Kind {
			return out[i].Thing.Kind < out[j].Thing.Kind
		}
		if out[i].Thing.Name != out[j].Thing.Name {
			return strings.ToLower(out[i].Thing.Name) < strings.ToLower(out[j].Thing.Name)
		}
		return out[i].Thing.ID < out[j].Thing.ID
	})
	return out, nil
}
