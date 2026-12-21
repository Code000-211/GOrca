package supervision

import "sync"

// Init returns Orca.PluginSupervision.init.
func Init() State {
	return State{
		Supervisor:         Inactive,
		MaxCrashesInWindow: DefaultMaxCrashesInWindow,
		CrashesInWindow:    0,
		MaxSlots:           DefaultMaxSlots,
		ActiveSlots:        0,
		Waiters:            0,
		Draining:           false,
		PendingJournal:     JournalNone,
		InstallLockHeld:    false,
	}
}

// Invariant checks Orca.PluginSupervision.invariant against s.
func Invariant(s State) bool {
	if !s.Supervisor.Valid() || !s.PendingJournal.Valid() {
		return false
	}
	if s.MaxCrashesInWindow <= 0 {
		return false
	}
	if s.CrashesInWindow < 0 || s.CrashesInWindow > s.MaxCrashesInWindow {
		return false
	}
	if s.Supervisor == Errored && s.CrashesInWindow != s.MaxCrashesInWindow {
		return false
	}
	if s.Supervisor == Restarting && s.CrashesInWindow >= s.MaxCrashesInWindow {
		return false
	}
	if s.Supervisor == Running && s.CrashesInWindow >= s.MaxCrashesInWindow {
		return false
	}
	if s.MaxSlots <= 0 {
		return false
	}
	if s.ActiveSlots < 0 || s.ActiveSlots > s.MaxSlots {
		return false
	}
	if s.Waiters < 0 {
		return false
	}
	if !s.Draining && s.Waiters > 0 && s.ActiveSlots != s.MaxSlots {
		return false
	}
	if s.InstallLockHeld && s.PendingJournal == JournalNone {
		return false
	}
	return true
}

// Step implements the pure state transition Orca.PluginSupervision.step.
// On error, it returns the unmodified input state s and a typed *LeanError.
func Step(s State, a Action) (State, error) {
	next := s
	switch a.Kind {
	case ActionStartPlugin:
		switch s.Supervisor {
		case Inactive:
			next.Supervisor = Running
			next.CrashesInWindow = 0
			return next, nil
		case Errored:
			return s, ErrSupervisorErrored
		case Running, Restarting:
			return s, ErrInvalidSupervisorTransition
		default:
			return s, ErrInvalidSupervisorTransition
		}

	case ActionCompleteRestart:
		switch s.Supervisor {
		case Restarting:
			next.Supervisor = Running
			return next, nil
		case Errored:
			return s, ErrSupervisorErrored
		case Inactive, Running:
			return s, ErrInvalidSupervisorTransition
		default:
			return s, ErrInvalidSupervisorTransition
		}

	case ActionCleanExit:
		switch s.Supervisor {
		case Running:
			next.Supervisor = Inactive
			next.CrashesInWindow = 0
			return next, nil
		case Errored:
			return s, ErrSupervisorErrored
		case Inactive, Restarting:
			return s, ErrInvalidSupervisorTransition
		default:
			return s, ErrInvalidSupervisorTransition
		}

	case ActionCrashPlugin:
		switch s.Supervisor {
		case Running:
			// Overflow-safe equivalent of: s.crashesInWindow + 1 < s.maxCrashesInWindow
			if s.CrashesInWindow < s.MaxCrashesInWindow && s.MaxCrashesInWindow-s.CrashesInWindow > 1 {
				next.Supervisor = Restarting
				next.CrashesInWindow = s.CrashesInWindow + 1
			} else {
				next.Supervisor = Errored
				next.CrashesInWindow = s.MaxCrashesInWindow
			}
			return next, nil
		case Errored:
			return s, ErrSupervisorErrored
		case Inactive, Restarting:
			return s, ErrInvalidSupervisorTransition
		default:
			return s, ErrInvalidSupervisorTransition
		}

	case ActionExpireCrashWindow:
		if s.Supervisor == Errored {
			return s, ErrSupervisorErrored
		}
		next.CrashesInWindow = 0
		return next, nil

	case ActionManualReset:
		next.Supervisor = Inactive
		next.CrashesInWindow = 0
		return next, nil

	case ActionAcquireSlot:
		if s.Draining {
			return s, ErrPoolDraining
		}
		if s.ActiveSlots < s.MaxSlots && s.Waiters == 0 {
			next.ActiveSlots = s.ActiveSlots + 1
		} else {
			next.Waiters = s.Waiters + 1
		}
		return next, nil

	case ActionReleaseSlot:
		if s.ActiveSlots == 0 {
			return s, ErrNoActiveSlot
		}
		if !s.Draining && s.Waiters > 0 {
			next.Waiters = s.Waiters - 1
		} else {
			next.ActiveSlots = s.ActiveSlots - 1
		}
		return next, nil

	case ActionAbortWaiter:
		if s.Waiters == 0 {
			return s, ErrNoWaiter
		}
		next.Waiters = s.Waiters - 1
		return next, nil

	case ActionStartDrain:
		next.Draining = true
		return next, nil

	case ActionBeginSkillJournal:
		if a.Op == JournalNone || !a.Op.Valid() {
			return s, ErrInvalidJournalOp
		}
		if s.InstallLockHeld {
			return s, ErrInstallLockHeld
		}
		if s.PendingJournal != JournalNone {
			return s, ErrJournalPending
		}
		next.PendingJournal = a.Op
		next.InstallLockHeld = true
		return next, nil

	case ActionCommitSkillJournal:
		if !s.InstallLockHeld {
			return s, ErrNoJournalToCommit
		}
		next.PendingJournal = JournalNone
		next.InstallLockHeld = false
		return next, nil

	case ActionCrashDuringJournal:
		if s.PendingJournal == JournalNone {
			return s, ErrNoJournalToReconcile
		}
		next.InstallLockHeld = false
		return next, nil

	case ActionReconcileJournal:
		if s.InstallLockHeld {
			return s, ErrInstallLockHeld
		}
		if s.PendingJournal == JournalNone {
			return s, ErrNoJournalToReconcile
		}
		next.PendingJournal = JournalNone
		return next, nil

	default:
		return s, ErrInvalidSupervisorTransition
	}
}

// Engine serializes transitions of a combined Orca.PluginSupervision.State
// under the leaf mutex plugins.mu. It never calls synchronously into higher-rank locks.
type Engine struct {
	mu    sync.Mutex // plugins.mu (leaf lock)
	state State
}

// NewEngine initializes an Engine at Init().
func NewEngine() *Engine {
	return &Engine{state: Init()}
}

// Apply executes a single transition atomically under plugins.mu.
func (e *Engine) Apply(a Action) (State, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	next, err := Step(e.state, a)
	if err != nil {
		return e.state, err
	}
	e.state = next
	return next, nil
}

// Snapshot returns a copy of the current State under plugins.mu.
func (e *Engine) Snapshot() State {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}
