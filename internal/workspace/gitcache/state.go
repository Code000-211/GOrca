// Package gitcache implements the tiered GitAdmissionScheduler, generation-guarded
// single-flight WorktreeCache, deferred subprocess-slot reaper, serialized mutation
// lock, and 2000ms racy-write / clock-skew validator specified in formal/GitCache.lean.
//
// Global lock order: gitcache.mu -> pool.mu (contracts.RankGitCache -> contracts.RankGitPool).
// This package never acquires worktree.mu, own.mu, or daemon.mu synchronously.
package gitcache

import (
	"errors"
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// RacyMarginMs is the FAT/exFAT 2-second timestamp bucket margin required
	// before a diff/status stamp can prove a worktree is unchanged (Orca.GitCache.racyMarginMs).
	RacyMarginMs = 2000

	// DefaultMaxWorkers is the default global worker-pool cap (Orca.GitCache.init.maxWorkers).
	DefaultMaxWorkers = 4

	// DefaultInteractiveHeadroom is the default number of slots reserved exclusively
	// for interactive operations (Orca.GitCache.init.interactiveHeadroom).
	DefaultInteractiveHeadroom = 1
)

// CacheFreshnessKind mirrors constructors of Orca.GitCache.CacheFreshness.
type CacheFreshnessKind string

const (
	// FreshnessStale indicates the cached Git snapshot must be rescanned.
	FreshnessStale CacheFreshnessKind = "stale"
	// FreshnessFresh indicates the cached Git snapshot matches Gen.
	FreshnessFresh CacheFreshnessKind = "fresh"
)

// CacheFreshness represents the freshness state of a worktree's cached Git
// status/diff snapshot (Orca.GitCache.CacheFreshness).
type CacheFreshness struct {
	Kind CacheFreshnessKind
	Gen  uint64
}

// StaleFreshness returns a stale CacheFreshness value.
func StaleFreshness() CacheFreshness {
	return CacheFreshness{Kind: FreshnessStale}
}

// FreshAt returns a fresh CacheFreshness stamped at gen.
func FreshAt(gen uint64) CacheFreshness {
	return CacheFreshness{Kind: FreshnessFresh, Gen: gen}
}

// AdmissionClass classifies tiered Git admission load (Orca.GitCache.AdmissionClass).
type AdmissionClass = contracts.AdmissionClass

const (
	ClassGeneral  AdmissionClass = contracts.AdmissionGeneral
	ClassNetwork  AdmissionClass = contracts.AdmissionNetwork
	ClassCheckout AdmissionClass = contracts.AdmissionCheckout
)

// Priority separates interactive operations from background scans (Orca.GitCache.Priority).
type Priority = contracts.Priority

const (
	PriorityInteractive Priority = contracts.PriorityInteractive
	PriorityBackground  Priority = contracts.PriorityBackground
)

// Typed sentinel errors matching every constructor of Orca.GitCache.Err.
// Shared errors reuse internal/contracts sentinels directly.
var (
	ErrScanAlreadyInFlight         = errors.New("scan_already_in_flight")
	ErrCacheAlreadyFresh           = errors.New("cache_already_fresh")
	ErrWorkerPoolFull              = contracts.ErrWorkerPoolFull
	ErrInteractiveHeadroomReserved = contracts.ErrInteractiveHeadroomReserved
	ErrNoScanInFlight              = errors.New("no_scan_in_flight")
	ErrNoDeferredSlot              = errors.New("no_deferred_slot")
	ErrMutationLocked              = contracts.ErrMutationLocked
	ErrNoMutationInFlight          = errors.New("no_mutation_in_flight")
	ErrNoOtherWorker               = errors.New("no_other_worker")
)

// LeanErrorCode maps a package error to the exact Orca.GitCache.Err constructor name.
// Returns "" for nil or non-model errors.
func LeanErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrScanAlreadyInFlight):
		return "scanAlreadyInFlight"
	case errors.Is(err, ErrCacheAlreadyFresh):
		return "cacheAlreadyFresh"
	case errors.Is(err, ErrWorkerPoolFull):
		return "workerPoolFull"
	case errors.Is(err, ErrInteractiveHeadroomReserved):
		return "interactiveHeadroomReserved"
	case errors.Is(err, ErrNoScanInFlight):
		return "noScanInFlight"
	case errors.Is(err, ErrNoDeferredSlot):
		return "noDeferredSlot"
	case errors.Is(err, ErrMutationLocked):
		return "mutationLocked"
	case errors.Is(err, ErrNoMutationInFlight):
		return "noMutationInFlight"
	case errors.Is(err, ErrNoOtherWorker):
		return "noOtherWorker"
	default:
		return ""
	}
}

// State is the single-worktree Git cache, catalog epoch, mutation-lock, and
// tiered bounded worker-pool state (Orca.GitCache.State).
type State struct {
	MaxWorkers          uint64
	InteractiveHeadroom uint64
	OtherWorkers        uint64
	DeferredSlots       uint64
	ActiveWorkers       uint64
	CurrentGen          uint64
	MutationRevision    uint64
	CatalogEpoch        uint64
	ScanInFlight        *uint64
	ScanClass           *AdmissionClass
	MutationInFlight    bool
	Cache               CacheFreshness
}

// Clone returns a deep copy of s so pointer fields are never aliased across transitions.
func (s State) Clone() State {
	out := s
	if s.ScanInFlight != nil {
		g := *s.ScanInFlight
		out.ScanInFlight = &g
	}
	if s.ScanClass != nil {
		c := *s.ScanClass
		out.ScanClass = &c
	}
	return out
}

// Equal reports deep structural equality between s and other.
func (s State) Equal(other State) bool {
	if s.MaxWorkers != other.MaxWorkers ||
		s.InteractiveHeadroom != other.InteractiveHeadroom ||
		s.OtherWorkers != other.OtherWorkers ||
		s.DeferredSlots != other.DeferredSlots ||
		s.ActiveWorkers != other.ActiveWorkers ||
		s.CurrentGen != other.CurrentGen ||
		s.MutationRevision != other.MutationRevision ||
		s.CatalogEpoch != other.CatalogEpoch ||
		s.MutationInFlight != other.MutationInFlight ||
		s.Cache != other.Cache {
		return false
	}
	if (s.ScanInFlight == nil) != (other.ScanInFlight == nil) {
		return false
	}
	if s.ScanInFlight != nil && *s.ScanInFlight != *other.ScanInFlight {
		return false
	}
	if (s.ScanClass == nil) != (other.ScanClass == nil) {
		return false
	}
	if s.ScanClass != nil && *s.ScanClass != *other.ScanClass {
		return false
	}
	return true
}

// ActionKind names every constructor of Orca.GitCache.Action.
type ActionKind string

const (
	ActionFSNotify           ActionKind = "fsNotify"
	ActionStartScan          ActionKind = "startScan"
	ActionFinishScan         ActionKind = "finishScan"
	ActionTimeoutScanCaller  ActionKind = "timeoutScanCaller"
	ActionReapDeferredSlot   ActionKind = "reapDeferredSlot"
	ActionStartMutation      ActionKind = "startMutation"
	ActionFinishMutation     ActionKind = "finishMutation"
	ActionOtherWorkerAcquire ActionKind = "otherWorkerAcquire"
	ActionOtherWorkerRelease ActionKind = "otherWorkerRelease"
	ActionRestartDaemon      ActionKind = "restartDaemon"
)

// Action represents a single non-atomic transition input (Orca.GitCache.Action).
type Action struct {
	Kind        ActionKind
	Class       AdmissionClass
	Priority    Priority
	ScanTimeMs  uint64
	FileMtimeMs uint64
}

func FSNotifyAction() Action          { return Action{Kind: ActionFSNotify} }
func TimeoutScanCallerAction() Action { return Action{Kind: ActionTimeoutScanCaller} }
func ReapDeferredSlotAction() Action  { return Action{Kind: ActionReapDeferredSlot} }
func FinishMutationAction() Action    { return Action{Kind: ActionFinishMutation} }
func OtherWorkerReleaseAction() Action {
	return Action{Kind: ActionOtherWorkerRelease}
}
func RestartDaemonAction() Action { return Action{Kind: ActionRestartDaemon} }

func StartScanAction(cls AdmissionClass, prio Priority) Action {
	return Action{Kind: ActionStartScan, Class: cls, Priority: prio}
}

func FinishScanAction(scanTimeMs, fileMtimeMs uint64) Action {
	return Action{Kind: ActionFinishScan, ScanTimeMs: scanTimeMs, FileMtimeMs: fileMtimeMs}
}

func StartMutationAction(prio Priority) Action {
	return Action{Kind: ActionStartMutation, Priority: prio}
}

func OtherWorkerAcquireAction(cls AdmissionClass, prio Priority) Action {
	return Action{Kind: ActionOtherWorkerAcquire, Class: cls, Priority: prio}
}

func validAdmissionClass(cls AdmissionClass) bool {
	return cls == ClassGeneral || cls == ClassNetwork || cls == ClassCheckout
}

func validPriority(prio Priority) bool {
	return prio == PriorityInteractive || prio == PriorityBackground
}

func scanCount(o *uint64) uint64 {
	if o != nil {
		return 1
	}
	return 0
}

func mutCount(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

// NewState returns the initial state matching Orca.GitCache.init.
func NewState() State {
	return State{
		MaxWorkers:          DefaultMaxWorkers,
		InteractiveHeadroom: DefaultInteractiveHeadroom,
		Cache:               StaleFreshness(),
	}
}

// NewStateWithConfig validates and returns an initial state with custom worker pool bounds.
func NewStateWithConfig(maxWorkers, interactiveHeadroom uint64) (State, error) {
	if maxWorkers == 0 {
		return State{}, fmt.Errorf("%w: maxWorkers must be > 0", contracts.ErrInvalidParams)
	}
	if interactiveHeadroom >= maxWorkers {
		return State{}, fmt.Errorf("%w: interactiveHeadroom (%d) must be < maxWorkers (%d)",
			contracts.ErrInvalidParams, interactiveHeadroom, maxWorkers)
	}
	return State{
		MaxWorkers:          maxWorkers,
		InteractiveHeadroom: interactiveHeadroom,
		Cache:               StaleFreshness(),
	}, nil
}

// Invariant checks Orca.GitCache.invariant for s.
func Invariant(s State) bool {
	if s.MaxWorkers == 0 || s.InteractiveHeadroom >= s.MaxWorkers {
		return false
	}
	if s.ActiveWorkers > s.MaxWorkers {
		return false
	}
	sc := scanCount(s.ScanInFlight)
	mc := mutCount(s.MutationInFlight)
	// Overflow-safe check of s.ActiveWorkers == s.OtherWorkers + sc + mc + s.DeferredSlots.
	if s.OtherWorkers > s.MaxWorkers || s.DeferredSlots > s.MaxWorkers {
		return false
	}
	sum := s.OtherWorkers + sc + mc + s.DeferredSlots
	if s.ActiveWorkers != sum {
		return false
	}
	if s.MutationRevision > s.CurrentGen {
		return false
	}
	if s.ScanInFlight != nil && *s.ScanInFlight > s.CurrentGen {
		return false
	}
	if s.Cache.Kind == FreshnessFresh {
		if s.Cache.Gen != s.CurrentGen || s.MutationInFlight {
			return false
		}
	} else if s.Cache.Kind != FreshnessStale {
		return false
	}
	return true
}

// CheckAdmission enforces the global worker cap and reserved interactive headroom
// (Orca.GitCache.checkAdmission).
func CheckAdmission(s State, prio Priority) error {
	if s.ActiveWorkers >= s.MaxWorkers {
		return ErrWorkerPoolFull
	}
	// Overflow-safe equivalent of: s.ActiveWorkers + s.InteractiveHeadroom >= s.MaxWorkers.
	if prio == PriorityBackground &&
		(s.InteractiveHeadroom >= s.MaxWorkers || s.ActiveWorkers >= s.MaxWorkers-s.InteractiveHeadroom) {
		return ErrInteractiveHeadroomReserved
	}
	return nil
}

// canMarkFreshByTimestampUint64 mirrors Orca.GitCache.canMarkFreshByTimestamp
// over Lean Nat (unsigned) values without addition overflow.
func canMarkFreshByTimestampUint64(scanTimeMs, fileMtimeMs uint64) bool {
	if fileMtimeMs > scanTimeMs {
		return false
	}
	return scanTimeMs-fileMtimeMs >= RacyMarginMs
}

// Step executes one pure transition matching Orca.GitCache.step exactly.
// On error, s is returned unchanged (cloned).
func Step(s State, a Action) (State, error) {
	switch a.Kind {
	case ActionFSNotify:
		next := s.Clone()
		next.CurrentGen++
		next.Cache = StaleFreshness()
		return next, nil

	case ActionStartScan:
		if !validAdmissionClass(a.Class) || !validPriority(a.Priority) {
			return s.Clone(), fmt.Errorf("%w: invalid startScan class=%q priority=%q",
				contracts.ErrInvalidParams, a.Class, a.Priority)
		}
		if s.ScanInFlight != nil {
			return s.Clone(), ErrScanAlreadyInFlight
		}
		if s.Cache.Kind != FreshnessStale {
			return s.Clone(), ErrCacheAlreadyFresh
		}
		if err := CheckAdmission(s, a.Priority); err != nil {
			return s.Clone(), err
		}
		next := s.Clone()
		gen := next.CurrentGen
		cls := a.Class
		next.ScanInFlight = &gen
		next.ScanClass = &cls
		next.ActiveWorkers++
		return next, nil

	case ActionFinishScan:
		if s.ScanInFlight == nil {
			return s.Clone(), ErrNoScanInFlight
		}
		scanGen := *s.ScanInFlight
		newCache := StaleFreshness()
		if scanGen == s.CurrentGen && !s.MutationInFlight &&
			canMarkFreshByTimestampUint64(a.ScanTimeMs, a.FileMtimeMs) {
			newCache = FreshAt(scanGen)
		}
		next := s.Clone()
		next.ScanInFlight = nil
		next.ScanClass = nil
		if next.ActiveWorkers == 0 {
			return s.Clone(), fmt.Errorf("%w: activeWorkers underflow on finishScan", contracts.ErrInvalidState)
		}
		next.ActiveWorkers--
		next.Cache = newCache
		return next, nil

	case ActionTimeoutScanCaller:
		if s.ScanInFlight == nil {
			return s.Clone(), ErrNoScanInFlight
		}
		next := s.Clone()
		next.ScanInFlight = nil
		next.ScanClass = nil
		next.DeferredSlots++
		next.Cache = StaleFreshness()
		return next, nil

	case ActionReapDeferredSlot:
		if s.DeferredSlots == 0 {
			return s.Clone(), ErrNoDeferredSlot
		}
		if s.ActiveWorkers == 0 {
			return s.Clone(), fmt.Errorf("%w: activeWorkers underflow on reapDeferredSlot", contracts.ErrInvalidState)
		}
		next := s.Clone()
		next.DeferredSlots--
		next.ActiveWorkers--
		return next, nil

	case ActionStartMutation:
		if !validPriority(a.Priority) {
			return s.Clone(), fmt.Errorf("%w: invalid startMutation priority=%q",
				contracts.ErrInvalidParams, a.Priority)
		}
		if s.MutationInFlight {
			return s.Clone(), ErrMutationLocked
		}
		if err := CheckAdmission(s, a.Priority); err != nil {
			return s.Clone(), err
		}
		next := s.Clone()
		next.MutationInFlight = true
		next.ActiveWorkers++
		next.CurrentGen++
		next.MutationRevision++
		next.Cache = StaleFreshness()
		return next, nil

	case ActionFinishMutation:
		if !s.MutationInFlight {
			return s.Clone(), ErrNoMutationInFlight
		}
		if s.ActiveWorkers == 0 {
			return s.Clone(), fmt.Errorf("%w: activeWorkers underflow on finishMutation", contracts.ErrInvalidState)
		}
		next := s.Clone()
		next.MutationInFlight = false
		next.ActiveWorkers--
		next.CurrentGen++
		next.MutationRevision++
		next.Cache = StaleFreshness()
		return next, nil

	case ActionOtherWorkerAcquire:
		if !validAdmissionClass(a.Class) || !validPriority(a.Priority) {
			return s.Clone(), fmt.Errorf("%w: invalid otherWorkerAcquire class=%q priority=%q",
				contracts.ErrInvalidParams, a.Class, a.Priority)
		}
		if err := CheckAdmission(s, a.Priority); err != nil {
			return s.Clone(), err
		}
		next := s.Clone()
		next.OtherWorkers++
		next.ActiveWorkers++
		return next, nil

	case ActionOtherWorkerRelease:
		if s.OtherWorkers == 0 {
			return s.Clone(), ErrNoOtherWorker
		}
		if s.ActiveWorkers == 0 {
			return s.Clone(), fmt.Errorf("%w: activeWorkers underflow on otherWorkerRelease", contracts.ErrInvalidState)
		}
		next := s.Clone()
		next.OtherWorkers--
		next.ActiveWorkers--
		return next, nil

	case ActionRestartDaemon:
		next := s.Clone()
		next.OtherWorkers = 0
		next.DeferredSlots = 0
		next.ActiveWorkers = 0
		next.CurrentGen++
		next.MutationRevision = 0
		next.CatalogEpoch++
		next.ScanInFlight = nil
		next.ScanClass = nil
		next.MutationInFlight = false
		next.Cache = StaleFreshness()
		return next, nil

	default:
		return s.Clone(), fmt.Errorf("%w: unknown action kind %q", contracts.ErrInvalidParams, a.Kind)
	}
}
