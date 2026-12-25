//go:build leanoracle

package things

import (
	"reflect"
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toOraclePrincipal(p Principal) leanoracle.Principal {
	return leanoracle.Principal{
		Kind: leanoracle.PrincipalKind(p.Kind),
		ID:   p.ID,
	}
}

func fromOracleState(ls leanoracle.PlacesState) State {
	s := State{}
	for _, p := range ls.Places {
		var pid *uint64
		if p.ParentID != nil {
			v := *p.ParentID
			pid = &v
		}
		s.Places = append(s.Places, Place{
			ID:        p.ID,
			ParentID:  pid,
			Kind:      PlaceKind(p.Kind),
			IsPrivate: p.IsPrivate,
		})
	}
	for _, t := range ls.Things {
		var dis []uint64
		if len(t.DisabledInPlaces) > 0 {
			dis = append([]uint64(nil), t.DisabledInPlaces...)
		}
		s.Things = append(s.Things, Thing{
			ID:               t.ID,
			PlaceID:          t.PlaceID,
			Kind:             ThingKind(t.Kind),
			Revision:         t.Revision,
			DisabledInPlaces: dis,
		})
	}
	for _, g := range ls.PlaceGrants {
		s.PlaceGrants = append(s.PlaceGrants, PlaceGrant{
			PlaceID:  g.PlaceID,
			PersonID: g.PersonID,
			Role:     Role(g.Role),
		})
	}
	for _, g := range ls.ThingGrants {
		s.ThingGrants = append(s.ThingGrants, ThingGrant{
			ThingID:  g.ThingID,
			PersonID: g.PersonID,
			Role:     Role(g.Role),
		})
	}
	return s
}

func toOracleAction(a Action) leanoracle.PlacesAction {
	return leanoracle.PlacesAction{
		Kind:          leanoracle.PlacesActionKind(a.Kind),
		Caller:        toOraclePrincipal(a.Caller),
		ID:            a.ID,
		ParentID:      a.ParentID,
		PlaceID:       a.PlaceID,
		ThingID:       a.ThingID,
		ViewPlaceID:   a.ViewPlaceID,
		TargetPlaceID: a.TargetPlaceID,
		PersonID:      a.PersonID,
		PlaceKind:     leanoracle.PlaceKind(a.PlaceKind),
		ThingKind:     leanoracle.ThingKind(a.ThingKind),
		Role:          leanoracle.PlaceRole(a.Role),
		IsPrivate:     a.IsPrivate,
		Disabled:      a.Disabled,
	}
}

func decodeFuzzedPrincipal(b byte) Principal {
	switch b % 4 {
	case 0:
		return OwnerPrincipal()
	case 1:
		return PersonPrincipal(uint64(b%3) + 1)
	default:
		return SessionAgentPrincipal(uint64(b % 6))
	}
}

func decodeFuzzedAction(op, b1, b2, b3, b4 byte) Action {
	caller := decodeFuzzedPrincipal(b1)
	placeKinds := []PlaceKind{PlaceGlobal, PlaceProject, PlaceWorktree, PlaceSession, PlaceCustom}
	thingKinds := AllThingKinds
	roles := []Role{RoleNone, RoleViewer, RoleParticipant, RoleEditor, RoleAdmin}

	switch op % 10 {
	case 0:
		return Action{
			Kind:      ActionCreatePlace,
			Caller:    caller,
			ID:        uint64(b2 % 7),
			ParentID:  uint64(b3 % 7),
			PlaceKind: placeKinds[int(b4)%len(placeKinds)],
			IsPrivate: (b4 & 1) == 1,
		}
	case 1:
		return Action{
			Kind:     ActionMovePlace,
			Caller:   caller,
			ID:       uint64(b2 % 7),
			ParentID: uint64(b3 % 7),
		}
	case 2:
		return Action{
			Kind:      ActionSetPlacePrivate,
			Caller:    caller,
			ID:        uint64(b2 % 7),
			IsPrivate: (b3 & 1) == 1,
		}
	case 3:
		return Action{
			Kind:      ActionCreateThing,
			Caller:    caller,
			ID:        uint64(b2 % 8),
			PlaceID:   uint64(b3 % 7),
			ThingKind: thingKinds[int(b4)%len(thingKinds)],
		}
	case 4:
		return Action{
			Kind:        ActionUpdateThing,
			Caller:      caller,
			ThingID:     uint64(b2 % 8),
			ViewPlaceID: uint64(b3 % 7),
		}
	case 5:
		return Action{
			Kind:          ActionMoveThing,
			Caller:        caller,
			ThingID:       uint64(b2 % 8),
			TargetPlaceID: uint64(b3 % 7),
		}
	case 6:
		return Action{
			Kind:    ActionDeleteThing,
			Caller:  caller,
			ThingID: uint64(b2 % 8),
		}
	case 7:
		return Action{
			Kind:     ActionSetThingDisabledInPlace,
			Caller:   caller,
			ThingID:  uint64(b2 % 8),
			PlaceID:  uint64(b3 % 7),
			Disabled: (b4 & 1) == 1,
		}
	case 8:
		return Action{
			Kind:     ActionGrantPlaceRole,
			Caller:   caller,
			PlaceID:  uint64(b2 % 7),
			PersonID: uint64(b3%3) + 1,
			Role:     roles[int(b4)%len(roles)],
		}
	default:
		return Action{
			Kind:     ActionGrantThingRole,
			Caller:   caller,
			ThingID:  uint64(b2 % 8),
			PersonID: uint64(b3%3) + 1,
			Role:     roles[int(b4)%len(roles)],
		}
	}
}

func TestPlacesThingsRolesOracleWitnesses(t *testing.T) {
	leanState, err := leanoracle.InitPlaces()
	if err != nil {
		t.Fatalf("InitPlaces: %v", err)
	}
	goState := Init()
	if !reflect.DeepEqual(goState, fromOracleState(leanState)) {
		t.Fatalf("init mismatch:\n go=%+v\n lean=%+v", goState, fromOracleState(leanState))
	}

	actions := []Action{
		{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 1, ParentID: 0, PlaceKind: PlaceProject},
		{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 2, ParentID: 1, PlaceKind: PlaceWorktree},
		{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 3, ParentID: 2, PlaceKind: PlaceSession},
		{Kind: ActionCreateThing, Caller: OwnerPrincipal(), ID: 10, PlaceID: 0, ThingKind: KindSkill},
		{Kind: ActionSetThingDisabledInPlace, Caller: SessionAgentPrincipal(3), ThingID: 10, PlaceID: 3, Disabled: true},
		{Kind: ActionUpdateThing, Caller: SessionAgentPrincipal(3), ThingID: 10, ViewPlaceID: 3},
		{Kind: ActionGrantPlaceRole, Caller: OwnerPrincipal(), PlaceID: 0, PersonID: 42, Role: RoleAdmin},
		{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 5, ParentID: 0, PlaceKind: PlaceProject, IsPrivate: true},
		{Kind: ActionMovePlace, Caller: OwnerPrincipal(), ID: 0, ParentID: 1},
		{Kind: ActionMovePlace, Caller: OwnerPrincipal(), ID: 1, ParentID: 2},
		{Kind: ActionGrantThingRole, Caller: OwnerPrincipal(), ThingID: 10, PersonID: 42, Role: RoleEditor},
		{Kind: ActionMoveThing, Caller: OwnerPrincipal(), ThingID: 10, TargetPlaceID: 1},
		{Kind: ActionDeleteThing, Caller: OwnerPrincipal(), ThingID: 10},
	}

	for idx, act := range actions {
		nextGo, goErr := Step(goState, act)
		nextLean, leanErrCode, err := leanoracle.StepPlaces(leanState, toOracleAction(act))
		if err != nil {
			t.Fatalf("step %d transport error: %v", idx, err)
		}
		if gotErr := LeanErrorCode(goErr); gotErr != leanErrCode {
			t.Fatalf("step %d (%+v) err mismatch: go=%q lean=%q", idx, act, gotErr, leanErrCode)
		}
		if leanErrCode != "" {
			continue
		}
		if !reflect.DeepEqual(nextGo, fromOracleState(nextLean)) {
			t.Fatalf("step %d (%+v) state mismatch:\n go=%+v\n lean=%+v", idx, act, nextGo, fromOracleState(nextLean))
		}
		if err := nextGo.Invariant(); err != nil {
			t.Fatalf("step %d invariant violated: %v", idx, err)
		}
		goState = nextGo
		leanState = nextLean
	}
}

func FuzzPlacesThingsRolesOracle(f *testing.F) {
	f.Add([]byte{0, 0, 1, 0, 1, 0, 0, 2, 1, 2, 3, 0, 1, 0, 1, 7, 2, 1, 2, 1, 4, 2, 1, 2, 0})
	f.Add([]byte{8, 0, 0, 1, 4, 0, 0, 1, 0, 3, 2, 0, 1, 1, 0, 1, 0, 1, 2, 0, 6, 0, 1, 0, 0})

	f.Fuzz(func(t *testing.T, script []byte) {
		leanState, err := leanoracle.InitPlaces()
		if err != nil {
			t.Fatalf("InitPlaces: %v", err)
		}
		goState := Init()
		for i := 0; i < len(script); i += 5 {
			var b [5]byte
			for j := 0; j < 5 && i+j < len(script); j++ {
				b[j] = script[i+j]
			}
			act := decodeFuzzedAction(b[0], b[1], b[2], b[3], b[4])
			nextGo, goErr := Step(goState, act)
			nextLean, leanErrCode, err := leanoracle.StepPlaces(leanState, toOracleAction(act))
			if err != nil {
				t.Fatalf("StepPlaces transport error: %v", err)
			}
			if gotErr := LeanErrorCode(goErr); gotErr != leanErrCode {
				t.Fatalf("err mismatch on %+v: go=%q lean=%q", act, gotErr, leanErrCode)
			}
			if leanErrCode != "" {
				continue
			}
			if !reflect.DeepEqual(nextGo, fromOracleState(nextLean)) {
				t.Fatalf("state mismatch on %+v:\n go=%+v\n lean=%+v", act, nextGo, fromOracleState(nextLean))
			}
			if err := nextGo.Invariant(); err != nil {
				t.Fatalf("invariant violated after %+v: %v", act, err)
			}
			goState = nextGo
			leanState = nextLean
		}
	})
}
