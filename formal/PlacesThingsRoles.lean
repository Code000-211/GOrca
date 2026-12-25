namespace Orca.PlacesThingsRoles

/-- Ordered access-control role lattice matching Pi Roam's Places/Things/Roles model. -/
inductive Role where
  | none
  | viewer
  | participant
  | editor
  | admin
  deriving DecidableEq, Repr

/-- Numeric rank of a role for total ordering and capping. -/
def Role.rank : Role → Nat
  | .none => 0
  | .viewer => 1
  | .participant => 2
  | .editor => 3
  | .admin => 4

/-- Maximum of two roles in the lattice. -/
def Role.max (a b : Role) : Role :=
  if a.rank ≥ b.rank then a else b

/-- Minimum of two roles (used for the Participant thing-rung cap). -/
def Role.min (a b : Role) : Role :=
  if a.rank ≤ b.rank then a else b

/-- Capability ticks granted by a kind's rung table. Code checks ticks, never raw roles. -/
inductive Tick where
  | read
  | use
  | write
  | hide
  | admin
  deriving DecidableEq, Repr

/-- Supported Thing kinds in GORCA (Skills/MCP/Instructions, SSH/Accounts/Secrets, Session Defaults, Docs/Plugins). -/
inductive ThingKind where
  | instructions
  | skill
  | mcpServer
  | sshHost
  | providerAccount
  | secret
  | sessionDefaults
  | document
  | pluginThing
  deriving DecidableEq, Repr

/-- Whether a ThingKind is configuration that inherits down the Place hierarchy. -/
def ThingKind.inheritsDown : ThingKind → Bool
  | .instructions => true
  | .skill => true
  | .mcpServer => true
  | .sshHost => true
  | .providerAccount => true
  | .secret => true
  | .sessionDefaults => true
  | .document => false
  | .pluginThing => true

/-- Place kind in GORCA's workspace hierarchy. -/
inductive PlaceKind where
  | global
  | project
  | worktree
  | session
  | custom
  deriving DecidableEq, Repr

/-- Caller identity evaluated by access rules. -/
inductive Principal where
  | owner
  | person (id : Nat)
  | sessionAgent (sessionPlaceId : Nat)
  deriving DecidableEq, Repr

/-- Place node in the workspace tree; id 0 is always the immutable Global root. -/
structure Place where
  id : Nat
  parentId : Option Nat
  kind : PlaceKind
  isPrivate : Bool
  deriving DecidableEq, Repr

/-- Typed Thing living in a Place with per-place disable switches and local overrides. -/
structure Thing where
  id : Nat
  placeId : Nat
  kind : ThingKind
  revision : Nat
  disabledInPlaces : List Nat
  deriving DecidableEq, Repr

/-- Role assignment on a Place for a person principal. -/
structure PlaceGrant where
  placeId : Nat
  personId : Nat
  role : Role
  deriving DecidableEq, Repr

/-- Direct role assignment on a Thing for a person principal. -/
structure ThingGrant where
  thingId : Nat
  personId : Nat
  role : Role
  deriving DecidableEq, Repr

/-- Typed error cases for Places/Things/Roles state transitions. -/
inductive Err where
  | accessDenied
  | placeNotFound
  | parentNotFound
  | thingNotFound
  | duplicatePlaceId
  | duplicateThingId
  | rootImmutable
  | cycleDetected
  | invalidPlaceId
  deriving DecidableEq, Repr

/-- Full state of the Places/Things/Roles subsystem. -/
structure State where
  places : List Place
  things : List Thing
  placeGrants : List PlaceGrant
  thingGrants : List ThingGrant
  deriving DecidableEq, Repr

/-- Global root place (id 0, no parent, non-private). -/
def globalPlace : Place :=
  { id := 0, parentId := none, kind := .global, isPrivate := false }

/-- Initial state containing only the Global root place. -/
def init : State :=
  { places := [globalPlace], things := [], placeGrants := [], thingGrants := [] }

/-- Look up a place by ID. -/
def findPlace (places : List Place) (id : Nat) : Option Place :=
  places.find? (fun p => p.id == id)

/-- Look up a thing by ID. -/
def findThing (things : List Thing) (id : Nat) : Option Thing :=
  things.find? (fun t => t.id == id)

/-- Bounded ancestor test: true iff `ancId` is `nodeId` or an ancestor of `nodeId` within `fuel` steps. -/
def isAncestorFuel : Nat → List Place → Nat → Nat → Bool
  | 0, _, _, _ => false
  | fuel + 1, places, ancId, nodeId =>
      if ancId == nodeId then true
      else
        match findPlace places nodeId with
        | none => false
        | some p =>
            match p.parentId with
            | none => false
            | some pid => isAncestorFuel fuel places ancId pid

/-- Ancestor predicate bounded by the number of places in the tree. -/
def isAncestor (places : List Place) (ancId nodeId : Nat) : Bool :=
  isAncestorFuel (places.length + 1) places ancId nodeId

/-- Strict ancestor predicate (`ancId ≠ nodeId` and `isAncestor`). -/
def isStrictAncestor (places : List Place) (ancId nodeId : Nat) : Bool :=
  (ancId != nodeId) && isAncestor places ancId nodeId

/-- Direct grant lookup for a person on a place (returns `.none` if absent). -/
def directPlaceRole (grants : List PlaceGrant) (personId placeId : Nat) : Role :=
  match grants.find? (fun g => g.placeId == placeId && g.personId == personId) with
  | none => .none
  | some g => g.role

/-- Direct grant lookup for a person on a thing (returns `.none` if absent). -/
def directThingRole (grants : List ThingGrant) (personId thingId : Nat) : Role :=
  match grants.find? (fun g => g.thingId == thingId && g.personId == personId) with
  | none => .none
  | some g => g.role

/-- Walk up the place tree from `placeId` accumulating person role grants, stopping at `isPrivate` boundaries. -/
def inheritedPersonRoleFuel : Nat → List Place → List PlaceGrant → Nat → Nat → Role
  | 0, _, _, _, _ => .none
  | fuel + 1, places, grants, personId, placeId =>
      let localRole := directPlaceRole grants personId placeId
      match findPlace places placeId with
      | none => .none
      | some p =>
          if p.isPrivate then
            localRole
          else
            match p.parentId with
            | none => localRole
            | some pid => Role.max localRole (inheritedPersonRoleFuel fuel places grants personId pid)

/-- Check if any place strictly below `ancId` on the path from `nodeId` up to `ancId` (including `nodeId`) is private. -/
def hasPrivateOnPathFuel : Nat → List Place → Nat → Nat → Bool
  | 0, _, _, _ => true
  | fuel + 1, places, ancId, nodeId =>
      if ancId == nodeId then false
      else
        match findPlace places nodeId with
        | none => true
        | some p =>
            if p.isPrivate then true
            else
              match p.parentId with
              | none => true
              | some pid => hasPrivateOnPathFuel fuel places ancId pid

/-- Effective role of a principal at `placeId`.
    - `owner`: always `.admin` on existing places
    - `person`: max grant walking upward, stopping at `isPrivate`
    - `sessionAgent s`: `.editor` on `s` itself, `.participant` on strict ancestors of `s` when no `isPrivate` barrier separates them, `.none` elsewhere. -/
def effectivePlaceRole (s : State) (principal : Principal) (placeId : Nat) : Role :=
  match findPlace s.places placeId with
  | none => .none
  | some _ =>
      match principal with
      | .owner => .admin
      | .person pid =>
          inheritedPersonRoleFuel (s.places.length + 1) s.places s.placeGrants pid placeId
      | .sessionAgent sessId =>
          if placeId == sessId then
            .editor
          else if isStrictAncestor s.places placeId sessId then
            if hasPrivateOnPathFuel (s.places.length + 1) s.places placeId sessId then
              .none
            else
              .participant
          else
            .none

/-- Base ticks granted by a role on a thing at its own place. -/
def roleHasOwnTick (r : Role) (tick : Tick) : Bool :=
  match tick with
  | .read => r.rank ≥ Role.viewer.rank
  | .use => r.rank ≥ Role.participant.rank
  | .write => r.rank ≥ Role.editor.rank
  | .hide => r.rank ≥ Role.editor.rank
  | .admin => r.rank ≥ Role.admin.rank

/-- Local `here` ticks granted by a caller's role at a descendant viewing place (only `.hide` / override-here). -/
def roleHasHereTick (r : Role) (tick : Tick) : Bool :=
  match tick with
  | .hide => r.rank ≥ Role.editor.rank
  | _ => false

/-- Effective thing role when viewing `t` from `viewPlaceId`.
    Matches Pi Roam's `thing-rung` rule:
    - At `t.placeId`: full effective role on `t.placeId` combined with direct thing grant.
    - At a strict descendant `viewPlaceId` (for inheritable kinds without private barrier):
      capped at `.participant` for non-owners (`Role.min base .participant`).
    - Elsewhere (unrelated branch or non-inheritable): `.none`. -/
def effectiveThingRole (s : State) (principal : Principal) (t : Thing) (viewPlaceId : Nat) : Role :=
  if t.placeId == viewPlaceId then
    let placeRole := effectivePlaceRole s principal t.placeId
    match principal with
    | .owner => .admin
    | .person pid => Role.max placeRole (directThingRole s.thingGrants pid t.id)
    | .sessionAgent _ => placeRole
  else if t.kind.inheritsDown && isStrictAncestor s.places t.placeId viewPlaceId then
    if hasPrivateOnPathFuel (s.places.length + 1) s.places t.placeId viewPlaceId then
      .none
    else
      let baseRole :=
        match principal with
        | .owner => .admin
        | .person pid =>
            let pr := effectivePlaceRole s principal viewPlaceId
            Role.max pr (directThingRole s.thingGrants pid t.id)
        | .sessionAgent _ =>
            effectivePlaceRole s principal t.placeId
      match principal with
      | .owner => .admin
      | .person _ => Role.min baseRole .participant
      | .sessionAgent _ => Role.min baseRole .participant
  else
    .none

/-- Whether `principal` holds `tick` on thing `t` when accessed from `viewPlaceId`. -/
def hasTick (s : State) (principal : Principal) (t : Thing) (viewPlaceId : Nat) (tick : Tick) : Bool :=
  let tr := effectiveThingRole s principal t viewPlaceId
  if t.placeId == viewPlaceId then
    roleHasOwnTick tr tick
  else if tr != .none then
    let localRole := effectivePlaceRole s principal viewPlaceId
    roleHasOwnTick tr tick || roleHasHereTick localRole tick
  else
    false

/-- Check whether thing `t` is disabled at `viewPlaceId` or any intermediate place down from `t.placeId`. -/
def isDisabledAtFuel : Nat → List Place → Thing → Nat → Bool
  | 0, _, _, _ => false
  | fuel + 1, places, t, curId =>
      if t.disabledInPlaces.contains curId then true
      else if curId == t.placeId then false
      else
        match findPlace places curId with
        | none => false
        | some p =>
            match p.parentId with
            | none => false
            | some pid => isDisabledAtFuel fuel places t pid

/-- Public helper: whether `t` is disabled (hidden) at `viewPlaceId`. -/
def isThingDisabledAt (s : State) (t : Thing) (viewPlaceId : Nat) : Bool :=
  isDisabledAtFuel (s.places.length + 1) s.places t viewPlaceId

/-- State-machine actions (all caller-checked before structural mutations). -/
inductive Action where
  | createPlace (caller : Principal) (id parentId : Nat) (kind : PlaceKind) (isPrivate : Bool)
  | movePlace (caller : Principal) (id newParentId : Nat)
  | setPlacePrivate (caller : Principal) (id : Nat) (isPrivate : Bool)
  | createThing (caller : Principal) (id placeId : Nat) (kind : ThingKind)
  | updateThing (caller : Principal) (thingId viewPlaceId : Nat)
  | moveThing (caller : Principal) (thingId targetPlaceId : Nat)
  | deleteThing (caller : Principal) (thingId : Nat)
  | setThingDisabledInPlace (caller : Principal) (thingId placeId : Nat) (disabled : Bool)
  | grantPlaceRole (caller : Principal) (placeId personId : Nat) (role : Role)
  | grantThingRole (caller : Principal) (thingId personId : Nat) (role : Role)
  deriving DecidableEq, Repr

/-- Update or insert a place grant. -/
def upsertPlaceGrant (grants : List PlaceGrant) (placeId personId : Nat) (role : Role) : List PlaceGrant :=
  let filtered := grants.filter (fun g => !(g.placeId == placeId && g.personId == personId))
  if role == .none then filtered else { placeId, personId, role } :: filtered

/-- Update or insert a thing grant. -/
def upsertThingGrant (grants : List ThingGrant) (thingId personId : Nat) (role : Role) : List ThingGrant :=
  let filtered := grants.filter (fun g => !(g.thingId == thingId && g.personId == personId))
  if role == .none then filtered else { thingId, personId, role } :: filtered

/-- Toggle `placeId` in `t.disabledInPlaces`. -/
def setDisabledList (xs : List Nat) (placeId : Nat) (disabled : Bool) : List Nat :=
  let filtered := xs.filter (fun x => x != placeId)
  if disabled then placeId :: filtered else filtered

/-- Core structural invariant:
    1. Global root (id 0) always exists, has `parentId = none`, and `isPrivate = false`.
    2. Place IDs are unique.
    3. Every non-root place has a valid `parentId` existing in `places` and is not its own ancestor via parent (acyclic: `isAncestor places p.id pid = false`).
    4. Thing IDs are unique and every thing's `placeId` exists in `places`. -/
def uniquePlaceIds (places : List Place) : Prop :=
  (places.map Place.id).Nodup

def uniqueThingIds (things : List Thing) : Prop :=
  (things.map Thing.id).Nodup

def invariant (s : State) : Prop :=
  findPlace s.places 0 = some globalPlace ∧
  uniquePlaceIds s.places ∧
  uniqueThingIds s.things ∧
  (∀ p ∈ s.places,
    (p.id = 0 → p.parentId = none ∧ p.isPrivate = false) ∧
    (p.id ≠ 0 → ∃ pid, p.parentId = some pid ∧ (findPlace s.places pid).isSome = true ∧
      isAncestor s.places p.id pid = false)) ∧
  (∀ t ∈ s.things, (findPlace s.places t.placeId).isSome = true)

/-- Caller authorization check (runs BEFORE target existence/structure checks where applicable for uniform refusal). -/
def canAdminPlace (s : State) (caller : Principal) (placeId : Nat) : Bool :=
  (effectivePlaceRole s caller placeId).rank ≥ Role.admin.rank

def canEditPlace (s : State) (caller : Principal) (placeId : Nat) : Bool :=
  (effectivePlaceRole s caller placeId).rank ≥ Role.editor.rank

/-- Deterministic state transition function for Places/Things/Roles. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .createPlace caller id parentId kind isPrivate =>
      if id == 0 then .error .invalidPlaceId
      else if !canAdminPlace s caller parentId then .error .accessDenied
      else if (findPlace s.places parentId).isNone then .error .parentNotFound
      else if (findPlace s.places id).isSome then .error .duplicatePlaceId
      else
        let newPlace : Place := { id := id, parentId := some parentId, kind := kind, isPrivate := isPrivate }
        .ok { s with places := s.places ++ [newPlace] }

  | .movePlace caller id newParentId =>
      if id == 0 then .error .rootImmutable
      else if !canAdminPlace s caller id || !canAdminPlace s caller newParentId then .error .accessDenied
      else if (findPlace s.places id).isNone then .error .placeNotFound
      else if (findPlace s.places newParentId).isNone then .error .parentNotFound
      else if isAncestor s.places id newParentId then .error .cycleDetected
      else
        let places' := s.places.map (fun p => if p.id == id then { p with parentId := some newParentId } else p)
        .ok { s with places := places' }

  | .setPlacePrivate caller id isPrivate =>
      if id == 0 then .error .rootImmutable
      else if !canAdminPlace s caller id then .error .accessDenied
      else if (findPlace s.places id).isNone then .error .placeNotFound
      else
        let places' := s.places.map (fun p => if p.id == id then { p with isPrivate := isPrivate } else p)
        .ok { s with places := places' }

  | .createThing caller id placeId kind =>
      if !canEditPlace s caller placeId then .error .accessDenied
      else if (findPlace s.places placeId).isNone then .error .placeNotFound
      else if (findThing s.things id).isSome then .error .duplicateThingId
      else
        let newThing : Thing := { id := id, placeId := placeId, kind := kind, revision := 1, disabledInPlaces := [] }
        .ok { s with things := s.things ++ [newThing] }

  | .updateThing caller thingId viewPlaceId =>
      match findThing s.things thingId with
      | none => .error .accessDenied
      | some t =>
          if !hasTick s caller t viewPlaceId .write then .error .accessDenied
          else
            let things' := s.things.map (fun x => if x.id == thingId then { x with revision := x.revision + 1 } else x)
            .ok { s with things := things' }

  | .moveThing caller thingId targetPlaceId =>
      match findThing s.things thingId with
      | none => .error .accessDenied
      | some t =>
          if !hasTick s caller t t.placeId .write || !canEditPlace s caller targetPlaceId then
            .error .accessDenied
          else if (findPlace s.places targetPlaceId).isNone then
            .error .placeNotFound
          else
            let things' := s.things.map (fun x => if x.id == thingId then { x with placeId := targetPlaceId, revision := x.revision + 1 } else x)
            .ok { s with things := things' }

  | .deleteThing caller thingId =>
      match findThing s.things thingId with
      | none => .error .accessDenied
      | some t =>
          if !hasTick s caller t t.placeId .write then .error .accessDenied
          else
            let things' := s.things.filter (fun x => x.id != thingId)
            let tg' := s.thingGrants.filter (fun g => g.thingId != thingId)
            .ok { s with things := things', thingGrants := tg' }

  | .setThingDisabledInPlace caller thingId placeId disabled =>
      match findThing s.things thingId with
      | none => .error .accessDenied
      | some t =>
          if !hasTick s caller t placeId .hide then .error .accessDenied
          else if (findPlace s.places placeId).isNone then .error .placeNotFound
          else
            let things' := s.things.map (fun x =>
              if x.id == thingId then
                { x with disabledInPlaces := setDisabledList x.disabledInPlaces placeId disabled }
              else x)
            .ok { s with things := things' }

  | .grantPlaceRole caller placeId personId role =>
      if !canAdminPlace s caller placeId then .error .accessDenied
      else if (findPlace s.places placeId).isNone then .error .placeNotFound
      else
        .ok { s with placeGrants := upsertPlaceGrant s.placeGrants placeId personId role }

  | .grantThingRole caller thingId personId role =>
      match findThing s.things thingId with
      | none => .error .accessDenied
      | some t =>
          if !hasTick s caller t t.placeId .admin then .error .accessDenied
          else
            .ok { s with thingGrants := upsertThingGrant s.thingGrants thingId personId role }

-- ============================================================================
-- Formal Safety & Security Theorems (machine-checked, zero holes)
-- ============================================================================

/-- Theorem 1: `init` satisfies the global structural invariant. -/
theorem init_invariant : invariant init := by
  refine ⟨rfl, ?_, ?_, ?_, ?_⟩
  · simp [init, uniquePlaceIds]
  · simp [init, uniqueThingIds]
  · intro p hp
    simp [init, globalPlace] at hp
    subst hp
    exact ⟨fun _ => ⟨rfl, rfl⟩, fun h => absurd rfl h⟩
  · intro t ht
    simp [init] at ht

/-- Helper: `Role.min r .participant` always has rank ≤ 2. -/
theorem role_min_participant_le (r : Role) : (Role.min r .participant).rank ≤ Role.participant.rank := by
  cases r <;> decide

/-- Helper: any role with rank ≤ 2 never holds the `.write` or `.admin` own tick. -/
theorem participant_cannot_write (r : Role) (h : r.rank ≤ Role.participant.rank) :
    roleHasOwnTick r .write = false := by
  cases r <;> simp [Role.rank, roleHasOwnTick] at h ⊢

theorem participant_cannot_admin (r : Role) (h : r.rank ≤ Role.participant.rank) :
    roleHasOwnTick r .admin = false := by
  cases r <;> simp [Role.rank, roleHasOwnTick] at h ⊢

/-- Theorem 2 (Thing-Rung Cap): Any non-owner accessing a Thing through a strict descendant place
    has its effective thing role capped at `participant` (rank ≤ 2). -/
theorem thing_rung_caps_non_owner_at_participant
    (s : State) (principal : Principal) (t : Thing) (viewPlaceId : Nat)
    (hNonOwner : principal ≠ .owner)
    (hDesc : t.placeId ≠ viewPlaceId) :
    (effectiveThingRole s principal t viewPlaceId).rank ≤ Role.participant.rank := by
  unfold effectiveThingRole
  have hNeq : (t.placeId == viewPlaceId) = false := beq_false_of_ne hDesc
  rw [hNeq]
  simp only [Bool.false_eq_true, ↓reduceIte]
  split
  · split
    · decide
    · cases principal with
      | owner => exact absurd rfl hNonOwner
      | person pid => exact role_min_participant_le _
      | sessionAgent sid => exact role_min_participant_le _
  · decide

/-- Theorem 3 (Inherited Write Exclusion): No non-owner can ever obtain `.write` or `.admin`
    on a Thing when accessing it through a strict descendant place (even if they are Editor/Admin
    at the descendant place!). -/
theorem non_owner_cannot_write_inherited_thing
    (s : State) (principal : Principal) (t : Thing) (viewPlaceId : Nat)
    (hNonOwner : principal ≠ .owner)
    (hDesc : t.placeId ≠ viewPlaceId) :
    hasTick s principal t viewPlaceId .write = false ∧
    hasTick s principal t viewPlaceId .admin = false := by
  have hCap := thing_rung_caps_non_owner_at_participant s principal t viewPlaceId hNonOwner hDesc
  have hNeq : (t.placeId == viewPlaceId) = false := beq_false_of_ne hDesc
  constructor
  · unfold hasTick
    rw [hNeq]
    simp only [Bool.false_eq_true, ↓reduceIte]
    split
    · rw [participant_cannot_write _ hCap]
      rfl
    · rfl
  · unfold hasTick
    rw [hNeq]
    simp only [Bool.false_eq_true, ↓reduceIte]
    split
    · rw [participant_cannot_admin _ hCap]
      rfl
    · rfl

/-- Theorem 4 (Session-Agent Ceiling): A `sessionAgent` of session `sessId` can NEVER obtain
    `.write` or `.admin` on any Thing living outside its own session (`t.placeId ≠ sessId`),
    whether accessed at `t.placeId` or from `sessId`. -/
theorem session_agent_cannot_write_parent_thing
    (s : State) (sessId : Nat) (t : Thing) (viewPlaceId : Nat)
    (hOutside : t.placeId ≠ sessId) :
    hasTick s (.sessionAgent sessId) t viewPlaceId .write = false ∧
    hasTick s (.sessionAgent sessId) t viewPlaceId .admin = false := by
  by_cases hSame : t.placeId = viewPlaceId
  · subst hSame
    have hRole : (effectiveThingRole s (.sessionAgent sessId) t t.placeId).rank ≤ Role.participant.rank := by
      unfold effectiveThingRole effectivePlaceRole
      simp only [beq_self_eq_true, ↓reduceIte]
      cases findPlace s.places t.placeId with
      | none => simp only; decide
      | some _ =>
          have hNe : (t.placeId == sessId) = false := beq_false_of_ne hOutside
          simp only [hNe, Bool.false_eq_true, ↓reduceIte]
          split
          · split <;> decide
          · decide
    constructor
    · unfold hasTick
      simp only [beq_self_eq_true, ↓reduceIte]
      exact participant_cannot_write _ hRole
    · unfold hasTick
      simp only [beq_self_eq_true, ↓reduceIte]
      exact participant_cannot_admin _ hRole
  · exact non_owner_cannot_write_inherited_thing s (.sessionAgent sessId) t viewPlaceId
      (by intro h; cases h) hSame

/-- Theorem 5 (Session-Agent Sibling Isolation): A `sessionAgent` of session `sessId`
    gets `.none` on any place `otherId` that is neither `sessId` nor a strict ancestor of `sessId`. -/
theorem session_agent_isolated_from_unrelated_place
    (s : State) (sessId otherId : Nat)
    (hNe : otherId ≠ sessId)
    (hNotAnc : isStrictAncestor s.places otherId sessId = false) :
    effectivePlaceRole s (.sessionAgent sessId) otherId = .none := by
  unfold effectivePlaceRole
  cases findPlace s.places otherId with
  | none => rfl
  | some _ =>
      have hB : (otherId == sessId) = false := beq_false_of_ne hNe
      simp only [hB, hNotAnc, Bool.false_eq_true, ↓reduceIte]

/-- Theorem 6 (Private Boundary Fence): A `person` with no direct grant at a `Private` place `p`
    receives `.none` at `p`, regardless of any ancestor grants. -/
theorem private_place_blocks_ancestor_inheritance
    (s : State) (personId placeId : Nat) (p : Place)
    (hFind : findPlace s.places placeId = some p)
    (hPriv : p.isPrivate = true)
    (hNoDirect : directPlaceRole s.placeGrants personId placeId = .none) :
    effectivePlaceRole s (.person personId) placeId = .none := by
  unfold effectivePlaceRole
  rw [hFind]
  simp only [inheritedPersonRoleFuel, hFind, hPriv, hNoDirect, ↓reduceIte]

/-- Theorem 7 (Root Immutability): Moving or toggling privacy on the Global root (id 0) always fails with `rootImmutable`. -/
theorem global_root_immutable (s : State) (caller : Principal) (target : Nat) (priv : Bool) :
    step s (.movePlace caller 0 target) = .error .rootImmutable ∧
    step s (.setPlacePrivate caller 0 priv) = .error .rootImmutable := by
  exact ⟨rfl, rfl⟩

/-- Theorem 8 (Cycle Prevention): `movePlace` refuses any move that would make `id` an ancestor of `newParentId`. -/
theorem move_place_prevents_cycles
    (s : State) (caller : Principal) (id newParentId : Nat)
    (hNotRoot : id ≠ 0)
    (hAdmin1 : canAdminPlace s caller id = true)
    (hAdmin2 : canAdminPlace s caller newParentId = true)
    (hFound1 : (findPlace s.places id).isSome = true)
    (hFound2 : (findPlace s.places newParentId).isSome = true)
    (hCycle : isAncestor s.places id newParentId = true) :
    step s (.movePlace caller id newParentId) = .error .cycleDetected := by
  unfold step
  have hZero : (id == 0) = false := beq_false_of_ne hNotRoot
  have hNone1 : (findPlace s.places id).isNone = false := by
    cases h : findPlace s.places id <;> simp [h] at hFound1 ⊢
  have hNone2 : (findPlace s.places newParentId).isNone = false := by
    cases h : findPlace s.places newParentId <;> simp [h] at hFound2 ⊢
  simp [hZero, hAdmin1, hAdmin2, hNone1, hNone2, hCycle]

/-- Theorem 9 (Uniform Refusal): Attempting `updateThing` or `deleteThing` on a missing thing
    returns `.accessDenied` (indistinguishable from a forbidden existing thing). -/
theorem uniform_refusal_missing_thing (s : State) (caller : Principal) (thingId viewPlaceId : Nat)
    (hMissing : findThing s.things thingId = none) :
    step s (.updateThing caller thingId viewPlaceId) = .error .accessDenied ∧
    step s (.deleteThing caller thingId) = .error .accessDenied := by
  exact ⟨by simp [step, hMissing], by simp [step, hMissing]⟩

/-- Theorem 10 (Non-Destructive Disable Here): `setThingDisabledInPlace` preserves every thing's
    `placeId`, `kind`, and `revision` (it only updates `disabledInPlaces`). -/
theorem disable_here_preserves_parent_thing_identity
    (s s' : State) (caller : Principal) (thingId placeId : Nat) (disabled : Bool)
    (hStep : step s (.setThingDisabledInPlace caller thingId placeId disabled) = .ok s') :
    s'.places = s.places ∧
    s'.things.map (fun t => (t.id, t.placeId, t.kind, t.revision)) =
      s.things.map (fun t => (t.id, t.placeId, t.kind, t.revision)) := by
  unfold step at hStep
  cases hFind : findThing s.things thingId with
  | none => simp [hFind] at hStep
  | some t =>
      simp only [hFind] at hStep
      split at hStep
      · contradiction
      · split at hStep
        · contradiction
        · injection hStep with hEq
          subst hEq
          refine ⟨rfl, ?_⟩
          simp only [List.map_map]
          congr 1
          funext x
          by_cases hx : x.id == thingId <;> simp [Function.comp, hx]

/-- Theorem 11 (Session Agent Cannot Mutate Parent Thing via `step`):
    `updateThing` and `deleteThing` by `sessionAgent sessId` on any Thing outside `sessId` always fail with `accessDenied`. -/
theorem session_agent_step_cannot_mutate_parent_thing
    (s : State) (sessId thingId viewPlaceId : Nat) (t : Thing)
    (hFind : findThing s.things thingId = some t)
    (hOutside : t.placeId ≠ sessId) :
    step s (.updateThing (.sessionAgent sessId) thingId viewPlaceId) = .error .accessDenied ∧
    step s (.deleteThing (.sessionAgent sessId) thingId) = .error .accessDenied := by
  have hNoWriteView := (session_agent_cannot_write_parent_thing s sessId t viewPlaceId hOutside).1
  have hNoWriteOwn := (session_agent_cannot_write_parent_thing s sessId t t.placeId hOutside).1
  exact ⟨by simp [step, hFind, hNoWriteView], by simp [step, hFind, hNoWriteOwn]⟩

-- ============================================================================
-- Non-Vacuity Witnesses (Reachable Multi-Level Scenarios)
-- ============================================================================

/-- Witness 1: Owner builds Global(0) -> Project(1) -> Worktree(2) -> Session(3),
    places a Skill(10) in Global(0), and Session(3)'s agent can Read+Use+Hide(disableHere)
    it locally while being strictly denied Write on Skill(10)! -/
theorem witness_session_agent_hierarchy :
    ∃ s1 s2 s3 s4 s5 : State,
      step init (.createPlace .owner 1 0 .project false) = .ok s1 ∧
      step s1 (.createPlace .owner 2 1 .worktree false) = .ok s2 ∧
      step s2 (.createPlace .owner 3 2 .session false) = .ok s3 ∧
      step s3 (.createThing .owner 10 0 .skill) = .ok s4 ∧
      (∀ t, findThing s4.things 10 = some t →
        hasTick s4 (.sessionAgent 3) t 3 .read = true ∧
        hasTick s4 (.sessionAgent 3) t 3 .use = true ∧
        hasTick s4 (.sessionAgent 3) t 3 .hide = true ∧
        hasTick s4 (.sessionAgent 3) t 3 .write = false) ∧
      step s4 (.setThingDisabledInPlace (.sessionAgent 3) 10 3 true) = .ok s5 ∧
      step s4 (.updateThing (.sessionAgent 3) 10 3) = .error .accessDenied := by
  refine ⟨_, _, _, _, _, rfl, rfl, rfl, rfl, ?_, rfl, rfl⟩
  intro t ht
  simp [init, step, findThing, findPlace, canAdminPlace, canEditPlace, effectivePlaceRole] at ht
  subst ht
  decide

/-- Witness 2: Private project blocks Global Admin person from inheriting Admin into Private project. -/
theorem witness_private_boundary :
    ∃ s1 s2 : State,
      step init (.grantPlaceRole .owner 0 42 .admin) = .ok s1 ∧
      step s1 (.createPlace .owner 1 0 .project true) = .ok s2 ∧
      effectivePlaceRole s2 (.person 42) 0 = .admin ∧
      effectivePlaceRole s2 (.person 42) 1 = .none := by
  refine ⟨_, _, rfl, rfl, by decide, by decide⟩

end Orca.PlacesThingsRoles
