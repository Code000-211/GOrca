package things

import (
	"context"
	"errors"
	"sync"
	"testing"
)

type memStore struct {
	mu   sync.Mutex
	data []byte
}

func (s *memStore) Load(context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.data...), nil
}

func (s *memStore) Save(_ context.Context, b []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = append([]byte(nil), b...)
	return nil
}

func TestFormalTheoremsAndWitnesses(t *testing.T) {
	// Theorem 1: init_invariant
	s := Init()
	if err := s.Invariant(); err != nil {
		t.Fatalf("init invariant failed: %v", err)
	}

	// Witness 1: Global(0) -> Project(1) -> Worktree(2) -> Session(3), Skill(10) at Global(0).
	var err error
	s, err = Step(s, Action{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 1, ParentID: 0, PlaceKind: PlaceProject})
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	s, err = Step(s, Action{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 2, ParentID: 1, PlaceKind: PlaceWorktree})
	if err != nil {
		t.Fatalf("create worktree: %v", err)
	}
	s, err = Step(s, Action{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 3, ParentID: 2, PlaceKind: PlaceSession})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	s, err = Step(s, Action{Kind: ActionCreateThing, Caller: OwnerPrincipal(), ID: 10, PlaceID: 0, ThingKind: KindSkill})
	if err != nil {
		t.Fatalf("create skill: %v", err)
	}
	if err := s.Invariant(); err != nil {
		t.Fatalf("hierarchy invariant failed: %v", err)
	}

	skill, ok := FindThing(s.Things, 10)
	if !ok {
		t.Fatalf("missing skill 10")
	}
	agent := SessionAgentPrincipal(3)

	// Theorem 2, 3, 4: Session agent gets Read+Use+Hide locally on inherited skill, NEVER Write or Admin.
	if !HasTick(s, agent, skill, 3, TickRead) || !HasTick(s, agent, skill, 3, TickUse) || !HasTick(s, agent, skill, 3, TickHide) {
		t.Fatalf("session agent should have read/use/hide on inherited global skill")
	}
	if HasTick(s, agent, skill, 3, TickWrite) || HasTick(s, agent, skill, 3, TickAdmin) {
		t.Fatalf("session agent must NOT have write/admin on inherited global skill")
	}
	if HasTick(s, agent, skill, 0, TickWrite) || HasTick(s, agent, skill, 0, TickAdmin) {
		t.Fatalf("session agent must NOT have write/admin on global skill directly")
	}

	// Theorem 10 & 11: Session agent can Disable-Here in session(3), cannot mutate global skill(10).
	sDisabled, err := Step(s, Action{Kind: ActionSetThingDisabledInPlace, Caller: agent, ThingID: 10, PlaceID: 3, Disabled: true})
	if err != nil {
		t.Fatalf("session agent disable-here failed: %v", err)
	}
	skillAfter, _ := FindThing(sDisabled.Things, 10)
	if skillAfter.PlaceID != 0 || skillAfter.Revision != skill.Revision {
		t.Fatalf("disable-here mutated parent thing identity: %+v", skillAfter)
	}
	if !IsThingDisabledAt(sDisabled, skillAfter, 3) || IsThingDisabledAt(sDisabled, skillAfter, 2) {
		t.Fatalf("disable-here scope wrong")
	}
	if _, err := Step(s, Action{Kind: ActionUpdateThing, Caller: agent, ThingID: 10, ViewPlaceID: 3}); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected accessDenied on agent updateThing, got %v", err)
	}
	if _, err := Step(s, Action{Kind: ActionDeleteThing, Caller: agent, ThingID: 10}); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected accessDenied on agent deleteThing, got %v", err)
	}

	// Theorem 5: Session agent isolated from sibling worktree/project.
	s, err = Step(s, Action{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 4, ParentID: 0, PlaceKind: PlaceProject})
	if err != nil {
		t.Fatalf("create sibling project: %v", err)
	}
	if role := EffectivePlaceRole(s, agent, 4); role != RoleNone {
		t.Fatalf("session agent leaked into sibling project: role=%s", role)
	}

	// Theorem 6 & Witness 2: Private boundary stops ancestor inheritance.
	s, err = Step(s, Action{Kind: ActionGrantPlaceRole, Caller: OwnerPrincipal(), PlaceID: 0, PersonID: 42, Role: RoleAdmin})
	if err != nil {
		t.Fatalf("grant global admin: %v", err)
	}
	s, err = Step(s, Action{Kind: ActionCreatePlace, Caller: OwnerPrincipal(), ID: 5, ParentID: 0, PlaceKind: PlaceProject, IsPrivate: true})
	if err != nil {
		t.Fatalf("create private project: %v", err)
	}
	if EffectivePlaceRole(s, PersonPrincipal(42), 0) != RoleAdmin {
		t.Fatalf("person 42 should be admin on global")
	}
	if EffectivePlaceRole(s, PersonPrincipal(42), 5) != RoleNone {
		t.Fatalf("person 42 should be blocked by private project")
	}

	// Theorem 7: Root immutability.
	if _, err := Step(s, Action{Kind: ActionMovePlace, Caller: OwnerPrincipal(), ID: 0, ParentID: 1}); !errors.Is(err, ErrRootImmutable) {
		t.Fatalf("expected rootImmutable on movePlace(0), got %v", err)
	}
	if _, err := Step(s, Action{Kind: ActionSetPlacePrivate, Caller: OwnerPrincipal(), ID: 0, IsPrivate: true}); !errors.Is(err, ErrRootImmutable) {
		t.Fatalf("expected rootImmutable on setPlacePrivate(0), got %v", err)
	}

	// Theorem 8: Cycle prevention.
	if _, err := Step(s, Action{Kind: ActionMovePlace, Caller: OwnerPrincipal(), ID: 1, ParentID: 2}); !errors.Is(err, ErrCycleDetected) {
		t.Fatalf("expected cycleDetected moving 1 under 2, got %v", err)
	}

	// Theorem 9: Uniform refusal on missing thing.
	if _, err := Step(s, Action{Kind: ActionUpdateThing, Caller: OwnerPrincipal(), ThingID: 999, ViewPlaceID: 0}); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected accessDenied on missing thing update, got %v", err)
	}
	if _, err := Step(s, Action{Kind: ActionDeleteThing, Caller: OwnerPrincipal(), ThingID: 999}); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected accessDenied on missing thing delete, got %v", err)
	}
}

func TestManagerInheritanceOverrideDisableAndPersistence(t *testing.T) {
	ctx := context.Background()
	st := &memStore{}
	mgr, err := NewManager(ctx, st)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	proj, err := mgr.CreatePlace(ctx, OwnerCaller(), CreatePlaceInput{
		ID: "place:project:gorca", ParentID: GlobalPlaceID, Kind: PlaceProject, Name: "GORCA",
	})
	if err != nil {
		t.Fatalf("CreatePlace project: %v", err)
	}
	wt, err := mgr.CreatePlace(ctx, OwnerCaller(), CreatePlaceInput{
		ID: "place:worktree:main", ParentID: proj.ID, Kind: PlaceWorktree, Name: "main",
	})
	if err != nil {
		t.Fatalf("CreatePlace worktree: %v", err)
	}
	sess, err := mgr.CreatePlace(ctx, OwnerCaller(), CreatePlaceInput{
		ID: "place:session:s1", ParentID: wt.ID, Kind: PlaceSession, Name: "Session 1",
	})
	if err != nil {
		t.Fatalf("CreatePlace session: %v", err)
	}

	// Global defaults + global document (document must NOT inherit down!).
	def, err := mgr.CreateThing(ctx, OwnerCaller(), CreateThingInput{
		ID:      "thing:defaults:global",
		PlaceID: GlobalPlaceID,
		Kind:    KindSessionDefaults,
		Name:    "Default Agent Config",
		Payload: map[string]any{"agent": "codex", "model": "gpt-5", "permissionMode": "ask"},
	})
	if err != nil {
		t.Fatalf("CreateThing defaults: %v", err)
	}
	_, err = mgr.CreateThing(ctx, OwnerCaller(), CreateThingInput{
		ID:      "thing:doc:global-notes",
		PlaceID: GlobalPlaceID,
		Kind:    KindDocument,
		Name:    "Global Notes",
		Payload: map[string]any{"markdown": "# Global"},
	})
	if err != nil {
		t.Fatalf("CreateThing doc: %v", err)
	}

	// Override-here on worktree changes model without mutating Global thing.
	_, err = mgr.OverrideThingHere(ctx, OwnerCaller(), def.ID, wt.ID, map[string]any{"model": "claude-opus-4"})
	if err != nil {
		t.Fatalf("OverrideThingHere: %v", err)
	}

	// Resolve in session as SessionAgent: sees overridden defaults, does NOT see non-inheriting global doc!
	agentCaller := SessionAgentCaller(sess.ID)
	resolved, err := mgr.Resolve(agentCaller, sess.ID, ResolveOptions{})
	if err != nil {
		t.Fatalf("Resolve(sessionAgent): %v", err)
	}
	if len(resolved) != 1 {
		t.Fatalf("expected 1 inherited thing (defaults only, not global document), got %d: %+v", len(resolved), resolved)
	}
	r := resolved[0]
	if !r.Inherited || !r.Overridden || r.OverridePlaceID != wt.ID {
		t.Fatalf("expected inherited+overridden from worktree, got %+v", r)
	}
	if r.EffectivePayload["model"] != "claude-opus-4" || r.EffectivePayload["agent"] != "codex" {
		t.Fatalf("merged effective payload mismatch: %+v", r.EffectivePayload)
	}
	if !r.Ticks[TickRead] || !r.Ticks[TickUse] || !r.Ticks[TickHide] || r.Ticks[TickWrite] {
		t.Fatalf("unexpected session agent ticks: %+v", r.Ticks)
	}

	// Session agent tries to mutate Global defaults -> denied!
	newName := "Hacked"
	if _, err := mgr.UpdateThing(ctx, agentCaller, def.ID, sess.ID, &newName, nil, nil); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected accessDenied for agent UpdateThing on global thing, got %v", err)
	}

	// Session agent CAN disable it locally in its own session!
	if _, err := mgr.SetThingDisabledInPlace(ctx, agentCaller, def.ID, sess.ID, true); err != nil {
		t.Fatalf("session agent disable-here failed: %v", err)
	}
	resolvedAfterDisable, err := mgr.Resolve(agentCaller, sess.ID, ResolveOptions{})
	if err != nil {
		t.Fatalf("Resolve after disable: %v", err)
	}
	if len(resolvedAfterDisable) != 0 {
		t.Fatalf("expected 0 active things in session after disable-here, got %d", len(resolvedAfterDisable))
	}

	// Reload from persisted snapshot and verify state survived intact.
	mgr2, err := NewManager(ctx, st)
	if err != nil {
		t.Fatalf("NewManager reload: %v", err)
	}
	resolvedReload, err := mgr2.Resolve(OwnerCaller(), wt.ID, ResolveOptions{})
	if err != nil {
		t.Fatalf("Resolve after reload: %v", err)
	}
	if len(resolvedReload) != 1 || resolvedReload[0].EffectivePayload["model"] != "claude-opus-4" {
		t.Fatalf("reloaded override missing: %+v", resolvedReload)
	}
}
