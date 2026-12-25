// Package things implements GORCA's Places / Things / Roles hierarchy and
// capability-tick access control, formally specified in formal/PlacesThingsRoles.lean.
package things

import (
	"errors"
	"fmt"
	"slices"
)

// Role mirrors Orca.PlacesThingsRoles.Role.
type Role string

const (
	RoleNone        Role = "none"
	RoleViewer      Role = "viewer"
	RoleParticipant Role = "participant"
	RoleEditor      Role = "editor"
	RoleAdmin       Role = "admin"
)

// Rank returns the total-order numeric rank of a role.
func (r Role) Rank() uint8 {
	switch r {
	case RoleViewer:
		return 1
	case RoleParticipant:
		return 2
	case RoleEditor:
		return 3
	case RoleAdmin:
		return 4
	default:
		return 0
	}
}

// Valid reports whether r is a recognized Role.
func (r Role) Valid() bool {
	switch r {
	case RoleNone, RoleViewer, RoleParticipant, RoleEditor, RoleAdmin:
		return true
	default:
		return false
	}
}

// RoleMax returns the higher of two roles in the lattice.
func RoleMax(a, b Role) Role {
	if a.Rank() >= b.Rank() {
		return a
	}
	return b
}

// RoleMin returns the lower of two roles in the lattice.
func RoleMin(a, b Role) Role {
	if a.Rank() <= b.Rank() {
		return a
	}
	return b
}

// Tick mirrors Orca.PlacesThingsRoles.Tick. Code checks ticks, never raw roles.
type Tick string

const (
	TickRead  Tick = "read"
	TickUse   Tick = "use"
	TickWrite Tick = "write"
	TickHide  Tick = "hide"
	TickAdmin Tick = "admin"
)

// AllTicks lists every capability tick in canonical order.
var AllTicks = []Tick{TickRead, TickUse, TickWrite, TickHide, TickAdmin}

// ThingKind mirrors Orca.PlacesThingsRoles.ThingKind.
type ThingKind string

const (
	KindInstructions    ThingKind = "instructions"
	KindSkill           ThingKind = "skill"
	KindMCPServer       ThingKind = "mcpServer"
	KindSSHHost         ThingKind = "sshHost"
	KindProviderAccount ThingKind = "providerAccount"
	KindSecret          ThingKind = "secret"
	KindSessionDefaults ThingKind = "sessionDefaults"
	KindDocument        ThingKind = "document"
	KindPluginThing     ThingKind = "pluginThing"
)

// AllThingKinds lists all supported Thing kinds.
var AllThingKinds = []ThingKind{
	KindInstructions,
	KindSkill,
	KindMCPServer,
	KindSSHHost,
	KindProviderAccount,
	KindSecret,
	KindSessionDefaults,
	KindDocument,
	KindPluginThing,
}

// Valid reports whether k is a recognized ThingKind.
func (k ThingKind) Valid() bool {
	return slices.Contains(AllThingKinds, k)
}

// InheritsDown reports whether things of kind k inherit down the Place hierarchy.
func (k ThingKind) InheritsDown() bool {
	switch k {
	case KindDocument:
		return false
	case KindInstructions, KindSkill, KindMCPServer, KindSSHHost,
		KindProviderAccount, KindSecret, KindSessionDefaults, KindPluginThing:
		return true
	default:
		return false
	}
}

// PlaceKind mirrors Orca.PlacesThingsRoles.PlaceKind.
type PlaceKind string

const (
	PlaceGlobal   PlaceKind = "global"
	PlaceProject  PlaceKind = "project"
	PlaceWorktree PlaceKind = "worktree"
	PlaceSession  PlaceKind = "session"
	PlaceCustom   PlaceKind = "custom"
)

// Valid reports whether k is a recognized PlaceKind.
func (k PlaceKind) Valid() bool {
	switch k {
	case PlaceGlobal, PlaceProject, PlaceWorktree, PlaceSession, PlaceCustom:
		return true
	default:
		return false
	}
}

// PrincipalKind identifies the caller class.
type PrincipalKind string

const (
	PrincipalOwner        PrincipalKind = "owner"
	PrincipalPerson       PrincipalKind = "person"
	PrincipalSessionAgent PrincipalKind = "sessionAgent"
)

// Principal mirrors Orca.PlacesThingsRoles.Principal.
type Principal struct {
	Kind PrincipalKind `json:"kind"`
	ID   uint64        `json:"id,omitempty"`
}

// OwnerPrincipal returns the workspace owner principal.
func OwnerPrincipal() Principal { return Principal{Kind: PrincipalOwner} }

// PersonPrincipal returns a named person principal.
func PersonPrincipal(id uint64) Principal { return Principal{Kind: PrincipalPerson, ID: id} }

// SessionAgentPrincipal returns a session-scoped agent principal.
func SessionAgentPrincipal(sessionPlaceID uint64) Principal {
	return Principal{Kind: PrincipalSessionAgent, ID: sessionPlaceID}
}

// Place mirrors Orca.PlacesThingsRoles.Place.
type Place struct {
	ID        uint64    `json:"id"`
	ParentID  *uint64   `json:"parentId,omitempty"`
	Kind      PlaceKind `json:"kind"`
	IsPrivate bool      `json:"isPrivate"`
}

// Thing mirrors Orca.PlacesThingsRoles.Thing.
type Thing struct {
	ID               uint64    `json:"id"`
	PlaceID          uint64    `json:"placeId"`
	Kind             ThingKind `json:"kind"`
	Revision         uint64    `json:"revision"`
	DisabledInPlaces []uint64  `json:"disabledInPlaces,omitempty"`
}

// PlaceGrant mirrors Orca.PlacesThingsRoles.PlaceGrant.
type PlaceGrant struct {
	PlaceID  uint64 `json:"placeId"`
	PersonID uint64 `json:"personId"`
	Role     Role   `json:"role"`
}

// ThingGrant mirrors Orca.PlacesThingsRoles.ThingGrant.
type ThingGrant struct {
	ThingID  uint64 `json:"thingId"`
	PersonID uint64 `json:"personId"`
	Role     Role   `json:"role"`
}

// State mirrors Orca.PlacesThingsRoles.State.
type State struct {
	Places      []Place      `json:"places"`
	Things      []Thing      `json:"things"`
	PlaceGrants []PlaceGrant `json:"placeGrants"`
	ThingGrants []ThingGrant `json:"thingGrants"`
}

// Clone deep-copies State so callers cannot mutate internal slices.
func (s State) Clone() State {
	var out State
	if len(s.Places) > 0 {
		out.Places = make([]Place, len(s.Places))
		for i, p := range s.Places {
			cp := p
			if p.ParentID != nil {
				v := *p.ParentID
				cp.ParentID = &v
			}
			out.Places[i] = cp
		}
	}
	if len(s.Things) > 0 {
		out.Things = make([]Thing, len(s.Things))
		for i, t := range s.Things {
			ct := t
			if len(t.DisabledInPlaces) > 0 {
				ct.DisabledInPlaces = slices.Clone(t.DisabledInPlaces)
			}
			out.Things[i] = ct
		}
	}
	if len(s.PlaceGrants) > 0 {
		out.PlaceGrants = slices.Clone(s.PlaceGrants)
	}
	if len(s.ThingGrants) > 0 {
		out.ThingGrants = slices.Clone(s.ThingGrants)
	}
	return out
}

// Typed errors mirroring Orca.PlacesThingsRoles.Err.
var (
	ErrAccessDenied     = errors.New("accessDenied")
	ErrPlaceNotFound    = errors.New("placeNotFound")
	ErrParentNotFound   = errors.New("parentNotFound")
	ErrThingNotFound    = errors.New("thingNotFound")
	ErrDuplicatePlaceID = errors.New("duplicatePlaceId")
	ErrDuplicateThingID = errors.New("duplicateThingId")
	ErrRootImmutable    = errors.New("rootImmutable")
	ErrCycleDetected    = errors.New("cycleDetected")
	ErrInvalidPlaceID   = errors.New("invalidPlaceId")
)

// LeanErrorCode maps an error from Step to the exact Lean constructor name.
func LeanErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrAccessDenied):
		return "accessDenied"
	case errors.Is(err, ErrPlaceNotFound):
		return "placeNotFound"
	case errors.Is(err, ErrParentNotFound):
		return "parentNotFound"
	case errors.Is(err, ErrThingNotFound):
		return "thingNotFound"
	case errors.Is(err, ErrDuplicatePlaceID):
		return "duplicatePlaceId"
	case errors.Is(err, ErrDuplicateThingID):
		return "duplicateThingId"
	case errors.Is(err, ErrRootImmutable):
		return "rootImmutable"
	case errors.Is(err, ErrCycleDetected):
		return "cycleDetected"
	case errors.Is(err, ErrInvalidPlaceID):
		return "invalidPlaceId"
	default:
		return err.Error()
	}
}

// GlobalPlace is the immutable root place (id 0).
func GlobalPlace() Place {
	return Place{ID: 0, ParentID: nil, Kind: PlaceGlobal, IsPrivate: false}
}

// Init returns Orca.PlacesThingsRoles.init.
func Init() State {
	return State{
		Places:      []Place{GlobalPlace()},
		Things:      nil,
		PlaceGrants: nil,
		ThingGrants: nil,
	}
}

// FindPlace looks up a place by numeric ID.
func FindPlace(places []Place, id uint64) (Place, bool) {
	for _, p := range places {
		if p.ID == id {
			return p, true
		}
	}
	return Place{}, false
}

// FindThing looks up a thing by numeric ID.
func FindThing(things []Thing, id uint64) (Thing, bool) {
	for _, t := range things {
		if t.ID == id {
			return t, true
		}
	}
	return Thing{}, false
}

func isAncestorFuel(fuel int, places []Place, ancID, nodeID uint64) bool {
	for fuel > 0 {
		fuel--
		if ancID == nodeID {
			return true
		}
		p, ok := FindPlace(places, nodeID)
		if !ok || p.ParentID == nil {
			return false
		}
		nodeID = *p.ParentID
	}
	return false
}

// IsAncestor reports whether ancID is nodeID or an ancestor of nodeID.
func IsAncestor(places []Place, ancID, nodeID uint64) bool {
	return isAncestorFuel(len(places)+1, places, ancID, nodeID)
}

// IsStrictAncestor reports whether ancID != nodeID and IsAncestor(places, ancID, nodeID).
func IsStrictAncestor(places []Place, ancID, nodeID uint64) bool {
	return ancID != nodeID && IsAncestor(places, ancID, nodeID)
}

// DirectPlaceRole returns the direct grant for personId on placeId, or RoleNone.
func DirectPlaceRole(grants []PlaceGrant, personID, placeID uint64) Role {
	for _, g := range grants {
		if g.PlaceID == placeID && g.PersonID == personID {
			return g.Role
		}
	}
	return RoleNone
}

// DirectThingRole returns the direct grant for personId on thingId, or RoleNone.
func DirectThingRole(grants []ThingGrant, personID, thingID uint64) Role {
	for _, g := range grants {
		if g.ThingID == thingID && g.PersonID == personID {
			return g.Role
		}
	}
	return RoleNone
}

func inheritedPersonRoleFuel(fuel int, places []Place, grants []PlaceGrant, personID, placeID uint64) Role {
	if fuel <= 0 {
		return RoleNone
	}
	localRole := DirectPlaceRole(grants, personID, placeID)
	p, ok := FindPlace(places, placeID)
	if !ok {
		return RoleNone
	}
	if p.IsPrivate || p.ParentID == nil {
		return localRole
	}
	return RoleMax(localRole, inheritedPersonRoleFuel(fuel-1, places, grants, personID, *p.ParentID))
}

func hasPrivateOnPathFuel(fuel int, places []Place, ancID, nodeID uint64) bool {
	for fuel > 0 {
		fuel--
		if ancID == nodeID {
			return false
		}
		p, ok := FindPlace(places, nodeID)
		if !ok {
			return true
		}
		if p.IsPrivate {
			return true
		}
		if p.ParentID == nil {
			return true
		}
		nodeID = *p.ParentID
	}
	return true
}

// EffectivePlaceRole mirrors Orca.PlacesThingsRoles.effectivePlaceRole.
func EffectivePlaceRole(s State, principal Principal, placeID uint64) Role {
	if _, ok := FindPlace(s.Places, placeID); !ok {
		return RoleNone
	}
	switch principal.Kind {
	case PrincipalOwner:
		return RoleAdmin
	case PrincipalPerson:
		return inheritedPersonRoleFuel(len(s.Places)+1, s.Places, s.PlaceGrants, principal.ID, placeID)
	case PrincipalSessionAgent:
		sessID := principal.ID
		if placeID == sessID {
			return RoleEditor
		}
		if IsStrictAncestor(s.Places, placeID, sessID) {
			if hasPrivateOnPathFuel(len(s.Places)+1, s.Places, placeID, sessID) {
				return RoleNone
			}
			return RoleParticipant
		}
		return RoleNone
	default:
		return RoleNone
	}
}

// RoleHasOwnTick mirrors Orca.PlacesThingsRoles.roleHasOwnTick.
func RoleHasOwnTick(r Role, tick Tick) bool {
	switch tick {
	case TickRead:
		return r.Rank() >= RoleViewer.Rank()
	case TickUse:
		return r.Rank() >= RoleParticipant.Rank()
	case TickWrite:
		return r.Rank() >= RoleEditor.Rank()
	case TickHide:
		return r.Rank() >= RoleEditor.Rank()
	case TickAdmin:
		return r.Rank() >= RoleAdmin.Rank()
	default:
		return false
	}
}

// RoleHasHereTick mirrors Orca.PlacesThingsRoles.roleHasHereTick.
func RoleHasHereTick(r Role, tick Tick) bool {
	if tick == TickHide {
		return r.Rank() >= RoleEditor.Rank()
	}
	return false
}

// EffectiveThingRole mirrors Orca.PlacesThingsRoles.effectiveThingRole.
func EffectiveThingRole(s State, principal Principal, t Thing, viewPlaceID uint64) Role {
	if t.PlaceID == viewPlaceID {
		placeRole := EffectivePlaceRole(s, principal, t.PlaceID)
		switch principal.Kind {
		case PrincipalOwner:
			return RoleAdmin
		case PrincipalPerson:
			return RoleMax(placeRole, DirectThingRole(s.ThingGrants, principal.ID, t.ID))
		case PrincipalSessionAgent:
			return placeRole
		default:
			return RoleNone
		}
	}
	if t.Kind.InheritsDown() && IsStrictAncestor(s.Places, t.PlaceID, viewPlaceID) {
		if hasPrivateOnPathFuel(len(s.Places)+1, s.Places, t.PlaceID, viewPlaceID) {
			return RoleNone
		}
		switch principal.Kind {
		case PrincipalOwner:
			return RoleAdmin
		case PrincipalPerson:
			pr := EffectivePlaceRole(s, principal, viewPlaceID)
			base := RoleMax(pr, DirectThingRole(s.ThingGrants, principal.ID, t.ID))
			return RoleMin(base, RoleParticipant)
		case PrincipalSessionAgent:
			base := EffectivePlaceRole(s, principal, t.PlaceID)
			return RoleMin(base, RoleParticipant)
		default:
			return RoleNone
		}
	}
	return RoleNone
}

// HasTick mirrors Orca.PlacesThingsRoles.hasTick.
func HasTick(s State, principal Principal, t Thing, viewPlaceID uint64, tick Tick) bool {
	tr := EffectiveThingRole(s, principal, t, viewPlaceID)
	if t.PlaceID == viewPlaceID {
		return RoleHasOwnTick(tr, tick)
	}
	if tr != RoleNone {
		localRole := EffectivePlaceRole(s, principal, viewPlaceID)
		return RoleHasOwnTick(tr, tick) || RoleHasHereTick(localRole, tick)
	}
	return false
}

// IsThingDisabledAt mirrors Orca.PlacesThingsRoles.isThingDisabledAt.
func IsThingDisabledAt(s State, t Thing, viewPlaceID uint64) bool {
	fuel := len(s.Places) + 1
	cur := viewPlaceID
	for fuel > 0 {
		fuel--
		if slices.Contains(t.DisabledInPlaces, cur) {
			return true
		}
		if cur == t.PlaceID {
			return false
		}
		p, ok := FindPlace(s.Places, cur)
		if !ok || p.ParentID == nil {
			return false
		}
		cur = *p.ParentID
	}
	return false
}

// ActionKind names constructors of Orca.PlacesThingsRoles.Action.
type ActionKind string

const (
	ActionCreatePlace             ActionKind = "createPlace"
	ActionMovePlace               ActionKind = "movePlace"
	ActionSetPlacePrivate         ActionKind = "setPlacePrivate"
	ActionCreateThing             ActionKind = "createThing"
	ActionUpdateThing             ActionKind = "updateThing"
	ActionMoveThing               ActionKind = "moveThing"
	ActionDeleteThing             ActionKind = "deleteThing"
	ActionSetThingDisabledInPlace ActionKind = "setThingDisabledInPlace"
	ActionGrantPlaceRole          ActionKind = "grantPlaceRole"
	ActionGrantThingRole          ActionKind = "grantThingRole"
)

// Action mirrors Orca.PlacesThingsRoles.Action.
type Action struct {
	Kind          ActionKind
	Caller        Principal
	ID            uint64
	ParentID      uint64
	PlaceID       uint64
	ThingID       uint64
	ViewPlaceID   uint64
	TargetPlaceID uint64
	PersonID      uint64
	PlaceKind     PlaceKind
	ThingKind     ThingKind
	Role          Role
	IsPrivate     bool
	Disabled      bool
}

func canAdminPlace(s State, caller Principal, placeID uint64) bool {
	return EffectivePlaceRole(s, caller, placeID).Rank() >= RoleAdmin.Rank()
}

func canEditPlace(s State, caller Principal, placeID uint64) bool {
	return EffectivePlaceRole(s, caller, placeID).Rank() >= RoleEditor.Rank()
}

func upsertPlaceGrant(grants []PlaceGrant, placeID, personID uint64, role Role) []PlaceGrant {
	filtered := make([]PlaceGrant, 0, len(grants)+1)
	if role != RoleNone {
		filtered = append(filtered, PlaceGrant{PlaceID: placeID, PersonID: personID, Role: role})
	}
	for _, g := range grants {
		if !(g.PlaceID == placeID && g.PersonID == personID) {
			filtered = append(filtered, g)
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func upsertThingGrant(grants []ThingGrant, thingID, personID uint64, role Role) []ThingGrant {
	filtered := make([]ThingGrant, 0, len(grants)+1)
	if role != RoleNone {
		filtered = append(filtered, ThingGrant{ThingID: thingID, PersonID: personID, Role: role})
	}
	for _, g := range grants {
		if !(g.ThingID == thingID && g.PersonID == personID) {
			filtered = append(filtered, g)
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func setDisabledList(xs []uint64, placeID uint64, disabled bool) []uint64 {
	out := make([]uint64, 0, len(xs)+1)
	if disabled {
		out = append(out, placeID)
	}
	for _, x := range xs {
		if x != placeID {
			out = append(out, x)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Step mirrors Orca.PlacesThingsRoles.step with exact error and state parity.
func Step(s State, a Action) (State, error) {
	switch a.Kind {
	case ActionCreatePlace:
		if a.ID == 0 {
			return s, ErrInvalidPlaceID
		}
		if !canAdminPlace(s, a.Caller, a.ParentID) {
			return s, ErrAccessDenied
		}
		if _, ok := FindPlace(s.Places, a.ParentID); !ok {
			return s, ErrParentNotFound
		}
		if _, ok := FindPlace(s.Places, a.ID); ok {
			return s, ErrDuplicatePlaceID
		}
		next := s.Clone()
		pid := a.ParentID
		next.Places = append(next.Places, Place{
			ID:        a.ID,
			ParentID:  &pid,
			Kind:      a.PlaceKind,
			IsPrivate: a.IsPrivate,
		})
		return next, nil

	case ActionMovePlace:
		if a.ID == 0 {
			return s, ErrRootImmutable
		}
		if !canAdminPlace(s, a.Caller, a.ID) || !canAdminPlace(s, a.Caller, a.ParentID) {
			return s, ErrAccessDenied
		}
		if _, ok := FindPlace(s.Places, a.ID); !ok {
			return s, ErrPlaceNotFound
		}
		if _, ok := FindPlace(s.Places, a.ParentID); !ok {
			return s, ErrParentNotFound
		}
		if IsAncestor(s.Places, a.ID, a.ParentID) {
			return s, ErrCycleDetected
		}
		next := s.Clone()
		for i := range next.Places {
			if next.Places[i].ID == a.ID {
				pid := a.ParentID
				next.Places[i].ParentID = &pid
			}
		}
		return next, nil

	case ActionSetPlacePrivate:
		if a.ID == 0 {
			return s, ErrRootImmutable
		}
		if !canAdminPlace(s, a.Caller, a.ID) {
			return s, ErrAccessDenied
		}
		if _, ok := FindPlace(s.Places, a.ID); !ok {
			return s, ErrPlaceNotFound
		}
		next := s.Clone()
		for i := range next.Places {
			if next.Places[i].ID == a.ID {
				next.Places[i].IsPrivate = a.IsPrivate
			}
		}
		return next, nil

	case ActionCreateThing:
		if !canEditPlace(s, a.Caller, a.PlaceID) {
			return s, ErrAccessDenied
		}
		if _, ok := FindPlace(s.Places, a.PlaceID); !ok {
			return s, ErrPlaceNotFound
		}
		if _, ok := FindThing(s.Things, a.ID); ok {
			return s, ErrDuplicateThingID
		}
		next := s.Clone()
		next.Things = append(next.Things, Thing{
			ID:       a.ID,
			PlaceID:  a.PlaceID,
			Kind:     a.ThingKind,
			Revision: 1,
		})
		return next, nil

	case ActionUpdateThing:
		t, ok := FindThing(s.Things, a.ThingID)
		if !ok {
			return s, ErrAccessDenied
		}
		if !HasTick(s, a.Caller, t, a.ViewPlaceID, TickWrite) {
			return s, ErrAccessDenied
		}
		next := s.Clone()
		for i := range next.Things {
			if next.Things[i].ID == a.ThingID {
				next.Things[i].Revision++
			}
		}
		return next, nil

	case ActionMoveThing:
		t, ok := FindThing(s.Things, a.ThingID)
		if !ok {
			return s, ErrAccessDenied
		}
		if !HasTick(s, a.Caller, t, t.PlaceID, TickWrite) || !canEditPlace(s, a.Caller, a.TargetPlaceID) {
			return s, ErrAccessDenied
		}
		if _, ok := FindPlace(s.Places, a.TargetPlaceID); !ok {
			return s, ErrPlaceNotFound
		}
		next := s.Clone()
		for i := range next.Things {
			if next.Things[i].ID == a.ThingID {
				next.Things[i].PlaceID = a.TargetPlaceID
				next.Things[i].Revision++
			}
		}
		return next, nil

	case ActionDeleteThing:
		t, ok := FindThing(s.Things, a.ThingID)
		if !ok {
			return s, ErrAccessDenied
		}
		if !HasTick(s, a.Caller, t, t.PlaceID, TickWrite) {
			return s, ErrAccessDenied
		}
		next := s.Clone()
		kept := make([]Thing, 0, len(next.Things))
		for _, x := range next.Things {
			if x.ID != a.ThingID {
				kept = append(kept, x)
			}
		}
		if len(kept) == 0 {
			next.Things = nil
		} else {
			next.Things = kept
		}
		keptG := make([]ThingGrant, 0, len(next.ThingGrants))
		for _, g := range next.ThingGrants {
			if g.ThingID != a.ThingID {
				keptG = append(keptG, g)
			}
		}
		if len(keptG) == 0 {
			next.ThingGrants = nil
		} else {
			next.ThingGrants = keptG
		}
		return next, nil

	case ActionSetThingDisabledInPlace:
		t, ok := FindThing(s.Things, a.ThingID)
		if !ok {
			return s, ErrAccessDenied
		}
		if !HasTick(s, a.Caller, t, a.PlaceID, TickHide) {
			return s, ErrAccessDenied
		}
		if _, ok := FindPlace(s.Places, a.PlaceID); !ok {
			return s, ErrPlaceNotFound
		}
		next := s.Clone()
		for i := range next.Things {
			if next.Things[i].ID == a.ThingID {
				next.Things[i].DisabledInPlaces = setDisabledList(next.Things[i].DisabledInPlaces, a.PlaceID, a.Disabled)
			}
		}
		return next, nil

	case ActionGrantPlaceRole:
		if !canAdminPlace(s, a.Caller, a.PlaceID) {
			return s, ErrAccessDenied
		}
		if _, ok := FindPlace(s.Places, a.PlaceID); !ok {
			return s, ErrPlaceNotFound
		}
		next := s.Clone()
		next.PlaceGrants = upsertPlaceGrant(next.PlaceGrants, a.PlaceID, a.PersonID, a.Role)
		return next, nil

	case ActionGrantThingRole:
		t, ok := FindThing(s.Things, a.ThingID)
		if !ok {
			return s, ErrAccessDenied
		}
		if !HasTick(s, a.Caller, t, t.PlaceID, TickAdmin) {
			return s, ErrAccessDenied
		}
		next := s.Clone()
		next.ThingGrants = upsertThingGrant(next.ThingGrants, a.ThingID, a.PersonID, a.Role)
		return next, nil

	default:
		return s, fmt.Errorf("things: unknown action kind %q", a.Kind)
	}
}

// Invariant verifies Orca.PlacesThingsRoles.invariant on s.
func (s State) Invariant() error {
	root, ok := FindPlace(s.Places, 0)
	if !ok {
		return fmt.Errorf("missing global root place 0")
	}
	if root.ParentID != nil || root.Kind != PlaceGlobal || root.IsPrivate {
		return fmt.Errorf("global root place 0 corrupted: %+v", root)
	}
	seenPlace := make(map[uint64]struct{}, len(s.Places))
	for _, p := range s.Places {
		if _, dup := seenPlace[p.ID]; dup {
			return fmt.Errorf("duplicate place id %d", p.ID)
		}
		seenPlace[p.ID] = struct{}{}
	}
	seenThing := make(map[uint64]struct{}, len(s.Things))
	for _, t := range s.Things {
		if _, dup := seenThing[t.ID]; dup {
			return fmt.Errorf("duplicate thing id %d", t.ID)
		}
		seenThing[t.ID] = struct{}{}
	}
	for _, p := range s.Places {
		if p.ID == 0 {
			if p.ParentID != nil || p.IsPrivate {
				return fmt.Errorf("root place 0 has parent or private flag")
			}
			continue
		}
		if p.ParentID == nil {
			return fmt.Errorf("non-root place %d has nil parent", p.ID)
		}
		if _, ok := FindPlace(s.Places, *p.ParentID); !ok {
			return fmt.Errorf("place %d references missing parent %d", p.ID, *p.ParentID)
		}
		if IsAncestor(s.Places, p.ID, *p.ParentID) {
			return fmt.Errorf("cycle detected at place %d -> parent %d", p.ID, *p.ParentID)
		}
	}
	for _, t := range s.Things {
		if _, ok := FindPlace(s.Places, t.PlaceID); !ok {
			return fmt.Errorf("thing %d references missing place %d", t.ID, t.PlaceID)
		}
	}
	return nil
}
