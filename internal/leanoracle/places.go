package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// PlaceRole mirrors Orca.PlacesThingsRoles.Role.
type PlaceRole string

const (
	PlaceRoleNone        PlaceRole = "none"
	PlaceRoleViewer      PlaceRole = "viewer"
	PlaceRoleParticipant PlaceRole = "participant"
	PlaceRoleEditor      PlaceRole = "editor"
	PlaceRoleAdmin       PlaceRole = "admin"
)

// ThingKind mirrors Orca.PlacesThingsRoles.ThingKind.
type ThingKind string

const (
	ThingKindInstructions    ThingKind = "instructions"
	ThingKindSkill           ThingKind = "skill"
	ThingKindMCPServer       ThingKind = "mcpServer"
	ThingKindSSHHost         ThingKind = "sshHost"
	ThingKindProviderAccount ThingKind = "providerAccount"
	ThingKindSecret          ThingKind = "secret"
	ThingKindSessionDefaults ThingKind = "sessionDefaults"
	ThingKindDocument        ThingKind = "document"
	ThingKindPluginThing     ThingKind = "pluginThing"
)

// PlaceKind mirrors Orca.PlacesThingsRoles.PlaceKind.
type PlaceKind string

const (
	PlaceKindGlobal   PlaceKind = "global"
	PlaceKindProject  PlaceKind = "project"
	PlaceKindWorktree PlaceKind = "worktree"
	PlaceKindSession  PlaceKind = "session"
	PlaceKindCustom   PlaceKind = "custom"
)

// PrincipalKind mirrors constructors of Orca.PlacesThingsRoles.Principal.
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

// PlaceNode mirrors Orca.PlacesThingsRoles.Place.
type PlaceNode struct {
	ID        uint64    `json:"id"`
	ParentID  *uint64   `json:"parentId,omitempty"`
	Kind      PlaceKind `json:"kind"`
	IsPrivate bool      `json:"isPrivate"`
}

// ThingNode mirrors Orca.PlacesThingsRoles.Thing.
type ThingNode struct {
	ID               uint64    `json:"id"`
	PlaceID          uint64    `json:"placeId"`
	Kind             ThingKind `json:"kind"`
	Revision         uint64    `json:"revision"`
	DisabledInPlaces []uint64  `json:"disabledInPlaces,omitempty"`
}

// PlaceGrantNode mirrors Orca.PlacesThingsRoles.PlaceGrant.
type PlaceGrantNode struct {
	PlaceID  uint64    `json:"placeId"`
	PersonID uint64    `json:"personId"`
	Role     PlaceRole `json:"role"`
}

// ThingGrantNode mirrors Orca.PlacesThingsRoles.ThingGrant.
type ThingGrantNode struct {
	ThingID  uint64    `json:"thingId"`
	PersonID uint64    `json:"personId"`
	Role     PlaceRole `json:"role"`
}

// PlacesState mirrors Orca.PlacesThingsRoles.State.
type PlacesState struct {
	Places      []PlaceNode      `json:"places"`
	Things      []ThingNode      `json:"things"`
	PlaceGrants []PlaceGrantNode `json:"placeGrants"`
	ThingGrants []ThingGrantNode `json:"thingGrants"`
}

// PlacesActionKind names constructors of Orca.PlacesThingsRoles.Action.
type PlacesActionKind string

const (
	PlacesCreatePlace             PlacesActionKind = "createPlace"
	PlacesMovePlace               PlacesActionKind = "movePlace"
	PlacesSetPlacePrivate         PlacesActionKind = "setPlacePrivate"
	PlacesCreateThing             PlacesActionKind = "createThing"
	PlacesUpdateThing             PlacesActionKind = "updateThing"
	PlacesMoveThing               PlacesActionKind = "moveThing"
	PlacesDeleteThing             PlacesActionKind = "deleteThing"
	PlacesSetThingDisabledInPlace PlacesActionKind = "setThingDisabledInPlace"
	PlacesGrantPlaceRole          PlacesActionKind = "grantPlaceRole"
	PlacesGrantThingRole          PlacesActionKind = "grantThingRole"
)

// PlacesAction mirrors Orca.PlacesThingsRoles.Action.
type PlacesAction struct {
	Kind          PlacesActionKind `json:"kind"`
	Caller        Principal        `json:"caller"`
	ID            uint64           `json:"id,omitempty"`
	ParentID      uint64           `json:"parentId,omitempty"`
	PlaceID       uint64           `json:"placeId,omitempty"`
	ThingID       uint64           `json:"thingId,omitempty"`
	ViewPlaceID   uint64           `json:"viewPlaceId,omitempty"`
	TargetPlaceID uint64           `json:"targetPlaceId,omitempty"`
	PersonID      uint64           `json:"personId,omitempty"`
	PlaceKind     PlaceKind        `json:"placeKind,omitempty"`
	ThingKind     ThingKind        `json:"thingKind,omitempty"`
	Role          PlaceRole        `json:"role,omitempty"`
	IsPrivate     bool             `json:"isPrivate,omitempty"`
	Disabled      bool             `json:"disabled,omitempty"`
}

func validPlaceRole(r PlaceRole) bool {
	switch r {
	case PlaceRoleNone, PlaceRoleViewer, PlaceRoleParticipant, PlaceRoleEditor, PlaceRoleAdmin:
		return true
	default:
		return false
	}
}

func validPlaceKind(k PlaceKind) bool {
	switch k {
	case PlaceKindGlobal, PlaceKindProject, PlaceKindWorktree, PlaceKindSession, PlaceKindCustom:
		return true
	default:
		return false
	}
}

func validThingKind(k ThingKind) bool {
	switch k {
	case ThingKindInstructions, ThingKindSkill, ThingKindMCPServer, ThingKindSSHHost,
		ThingKindProviderAccount, ThingKindSecret, ThingKindSessionDefaults,
		ThingKindDocument, ThingKindPluginThing:
		return true
	default:
		return false
	}
}

func encPrincipal(p Principal) (string, error) {
	switch p.Kind {
	case PrincipalOwner:
		return "owner", nil
	case PrincipalPerson:
		return "person:" + strconv.FormatUint(p.ID, 10), nil
	case PrincipalSessionAgent:
		return "sessionAgent:" + strconv.FormatUint(p.ID, 10), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid principal kind %q", p.Kind)
	}
}

func encUintColonList(xs []uint64) string {
	if len(xs) == 0 {
		return "-"
	}
	parts := make([]string, len(xs))
	for i, v := range xs {
		parts[i] = strconv.FormatUint(v, 10)
	}
	return strings.Join(parts, ":")
}

func decUintColonList(s string) ([]uint64, error) {
	if s == "-" {
		return nil, nil
	}
	parts := strings.Split(s, ":")
	out := make([]uint64, len(parts))
	for i, p := range parts {
		v, err := decUint(p)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// EncodePlacesState encodes s to the canonical Lean oracle wire format.
func EncodePlacesState(s PlacesState) (string, error) {
	plWire := "-"
	if len(s.Places) > 0 {
		items := make([]string, len(s.Places))
		for i, p := range s.Places {
			if !validPlaceKind(p.Kind) {
				return "", fmt.Errorf("leanoracle: invalid place kind %q", p.Kind)
			}
			items[i] = strings.Join([]string{
				strconv.FormatUint(p.ID, 10),
				encOptUint(p.ParentID),
				string(p.Kind),
				encBool(p.IsPrivate),
			}, ",")
		}
		plWire = strings.Join(items, ";")
	}

	thWire := "-"
	if len(s.Things) > 0 {
		items := make([]string, len(s.Things))
		for i, t := range s.Things {
			if !validThingKind(t.Kind) {
				return "", fmt.Errorf("leanoracle: invalid thing kind %q", t.Kind)
			}
			items[i] = strings.Join([]string{
				strconv.FormatUint(t.ID, 10),
				strconv.FormatUint(t.PlaceID, 10),
				string(t.Kind),
				strconv.FormatUint(t.Revision, 10),
				encUintColonList(t.DisabledInPlaces),
			}, ",")
		}
		thWire = strings.Join(items, ";")
	}

	pgWire := "-"
	if len(s.PlaceGrants) > 0 {
		items := make([]string, len(s.PlaceGrants))
		for i, g := range s.PlaceGrants {
			if !validPlaceRole(g.Role) {
				return "", fmt.Errorf("leanoracle: invalid place role %q", g.Role)
			}
			items[i] = strings.Join([]string{
				strconv.FormatUint(g.PlaceID, 10),
				strconv.FormatUint(g.PersonID, 10),
				string(g.Role),
			}, ",")
		}
		pgWire = strings.Join(items, ";")
	}

	tgWire := "-"
	if len(s.ThingGrants) > 0 {
		items := make([]string, len(s.ThingGrants))
		for i, g := range s.ThingGrants {
			if !validPlaceRole(g.Role) {
				return "", fmt.Errorf("leanoracle: invalid thing role %q", g.Role)
			}
			items[i] = strings.Join([]string{
				strconv.FormatUint(g.ThingID, 10),
				strconv.FormatUint(g.PersonID, 10),
				string(g.Role),
			}, ",")
		}
		tgWire = strings.Join(items, ";")
	}

	return strings.Join([]string{plWire, thWire, pgWire, tgWire}, "|"), nil
}

// DecodePlacesState parses the canonical Lean oracle wire format.
func DecodePlacesState(wire string) (PlacesState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 4 {
		return PlacesState{}, fmt.Errorf("leanoracle: invalid places state %q", wire)
	}
	var s PlacesState
	if parts[0] != "-" {
		for _, item := range strings.Split(parts[0], ";") {
			f := strings.Split(item, ",")
			if len(f) != 4 {
				return PlacesState{}, fmt.Errorf("leanoracle: invalid place item %q", item)
			}
			id, err := decUint(f[0])
			if err != nil {
				return PlacesState{}, err
			}
			pid, err := decOptUint(f[1])
			if err != nil {
				return PlacesState{}, err
			}
			k := PlaceKind(f[2])
			if !validPlaceKind(k) {
				return PlacesState{}, fmt.Errorf("leanoracle: invalid place kind %q", f[2])
			}
			priv, err := decBool(f[3])
			if err != nil {
				return PlacesState{}, err
			}
			s.Places = append(s.Places, PlaceNode{ID: id, ParentID: pid, Kind: k, IsPrivate: priv})
		}
	}
	if parts[1] != "-" {
		for _, item := range strings.Split(parts[1], ";") {
			f := strings.Split(item, ",")
			if len(f) != 5 {
				return PlacesState{}, fmt.Errorf("leanoracle: invalid thing item %q", item)
			}
			id, err := decUint(f[0])
			if err != nil {
				return PlacesState{}, err
			}
			pl, err := decUint(f[1])
			if err != nil {
				return PlacesState{}, err
			}
			k := ThingKind(f[2])
			if !validThingKind(k) {
				return PlacesState{}, fmt.Errorf("leanoracle: invalid thing kind %q", f[2])
			}
			rev, err := decUint(f[3])
			if err != nil {
				return PlacesState{}, err
			}
			dis, err := decUintColonList(f[4])
			if err != nil {
				return PlacesState{}, err
			}
			s.Things = append(s.Things, ThingNode{ID: id, PlaceID: pl, Kind: k, Revision: rev, DisabledInPlaces: dis})
		}
	}
	if parts[2] != "-" {
		for _, item := range strings.Split(parts[2], ";") {
			f := strings.Split(item, ",")
			if len(f) != 3 {
				return PlacesState{}, fmt.Errorf("leanoracle: invalid placeGrant item %q", item)
			}
			pl, err := decUint(f[0])
			if err != nil {
				return PlacesState{}, err
			}
			per, err := decUint(f[1])
			if err != nil {
				return PlacesState{}, err
			}
			r := PlaceRole(f[2])
			if !validPlaceRole(r) {
				return PlacesState{}, fmt.Errorf("leanoracle: invalid place role %q", f[2])
			}
			s.PlaceGrants = append(s.PlaceGrants, PlaceGrantNode{PlaceID: pl, PersonID: per, Role: r})
		}
	}
	if parts[3] != "-" {
		for _, item := range strings.Split(parts[3], ";") {
			f := strings.Split(item, ",")
			if len(f) != 3 {
				return PlacesState{}, fmt.Errorf("leanoracle: invalid thingGrant item %q", item)
			}
			th, err := decUint(f[0])
			if err != nil {
				return PlacesState{}, err
			}
			per, err := decUint(f[1])
			if err != nil {
				return PlacesState{}, err
			}
			r := PlaceRole(f[2])
			if !validPlaceRole(r) {
				return PlacesState{}, fmt.Errorf("leanoracle: invalid thing role %q", f[2])
			}
			s.ThingGrants = append(s.ThingGrants, ThingGrantNode{ThingID: th, PersonID: per, Role: r})
		}
	}
	return s, nil
}

// EncodePlacesAction encodes a to the canonical Lean oracle wire format.
func EncodePlacesAction(a PlacesAction) (string, error) {
	caller, err := encPrincipal(a.Caller)
	if err != nil {
		return "", err
	}
	switch a.Kind {
	case PlacesCreatePlace:
		if !validPlaceKind(a.PlaceKind) {
			return "", fmt.Errorf("leanoracle: invalid place kind %q", a.PlaceKind)
		}
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ID, 10),
			strconv.FormatUint(a.ParentID, 10),
			string(a.PlaceKind),
			encBool(a.IsPrivate),
		}, "|"), nil
	case PlacesMovePlace:
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ID, 10),
			strconv.FormatUint(a.ParentID, 10),
		}, "|"), nil
	case PlacesSetPlacePrivate:
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ID, 10),
			encBool(a.IsPrivate),
		}, "|"), nil
	case PlacesCreateThing:
		if !validThingKind(a.ThingKind) {
			return "", fmt.Errorf("leanoracle: invalid thing kind %q", a.ThingKind)
		}
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ID, 10),
			strconv.FormatUint(a.PlaceID, 10),
			string(a.ThingKind),
		}, "|"), nil
	case PlacesUpdateThing:
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ThingID, 10),
			strconv.FormatUint(a.ViewPlaceID, 10),
		}, "|"), nil
	case PlacesMoveThing:
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ThingID, 10),
			strconv.FormatUint(a.TargetPlaceID, 10),
		}, "|"), nil
	case PlacesDeleteThing:
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ThingID, 10),
		}, "|"), nil
	case PlacesSetThingDisabledInPlace:
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ThingID, 10),
			strconv.FormatUint(a.PlaceID, 10),
			encBool(a.Disabled),
		}, "|"), nil
	case PlacesGrantPlaceRole:
		if !validPlaceRole(a.Role) {
			return "", fmt.Errorf("leanoracle: invalid place role %q", a.Role)
		}
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.PlaceID, 10),
			strconv.FormatUint(a.PersonID, 10),
			string(a.Role),
		}, "|"), nil
	case PlacesGrantThingRole:
		if !validPlaceRole(a.Role) {
			return "", fmt.Errorf("leanoracle: invalid thing role %q", a.Role)
		}
		return strings.Join([]string{
			string(a.Kind), caller,
			strconv.FormatUint(a.ThingID, 10),
			strconv.FormatUint(a.PersonID, 10),
			string(a.Role),
		}, "|"), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid places action kind %q", a.Kind)
	}
}

// InitPlaces returns Orca.PlacesThingsRoles.init from the Lean oracle.
func InitPlaces() (PlacesState, error) {
	wire, err := callInit(modPlaces)
	if err != nil {
		return PlacesState{}, err
	}
	return DecodePlacesState(wire)
}

// StepPlaces executes Orca.PlacesThingsRoles.step in the Lean oracle.
func StepPlaces(s PlacesState, a PlacesAction) (next PlacesState, errCode string, err error) {
	swIn, err := EncodePlacesState(s)
	if err != nil {
		return PlacesState{}, "", err
	}
	aw, err := EncodePlacesAction(a)
	if err != nil {
		return PlacesState{}, "", err
	}
	resp, err := callStep(modPlaces, swIn, aw)
	if err != nil {
		return PlacesState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return PlacesState{}, code, err
	}
	next, err = DecodePlacesState(sw)
	return next, "", err
}

// OraclePlaces wraps the PlacesThingsRoles oracle as a method receiver.
type OraclePlaces struct{}

func (OraclePlaces) Init() (PlacesState, error) { return InitPlaces() }
func (OraclePlaces) Step(s PlacesState, a PlacesAction) (PlacesState, string, error) {
	return StepPlaces(s, a)
}
