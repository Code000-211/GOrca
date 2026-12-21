package supervision

import (
	"context"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// DefaultCrashWindow matches upstream PluginSupervisionConfig.crashWindowMs (5 minutes).
const DefaultCrashWindow = 5 * time.Minute

type supervisorEntry struct {
	state      State
	crashTimes []time.Time
}

// Supervisor enforces sliding crash-window backoff per plugin ID, backed 1:1 by
// Orca.PluginSupervision.Step under the leaf lock plugins.mu.
type Supervisor struct {
	mu          sync.Mutex // plugins.mu (leaf lock)
	maxCrashes  int
	crashWindow time.Duration
	entries     map[string]*supervisorEntry
}

var _ contracts.PluginSupervisor = (*Supervisor)(nil)

// NewSupervisor creates a Supervisor with the given crash threshold in the
// default 5-minute sliding window. Values <= 0 default to DefaultMaxCrashesInWindow.
func NewSupervisor(maxCrashes int) *Supervisor {
	return NewSupervisorWithWindow(maxCrashes, DefaultCrashWindow)
}

// NewSupervisorWithWindow creates a Supervisor with explicit crash threshold
// and sliding crash-window duration. Values <= 0 default to package defaults.
func NewSupervisorWithWindow(maxCrashes int, crashWindow time.Duration) *Supervisor {
	if maxCrashes <= 0 {
		maxCrashes = DefaultMaxCrashesInWindow
	}
	if crashWindow <= 0 {
		crashWindow = DefaultCrashWindow
	}
	return &Supervisor{
		maxCrashes:  maxCrashes,
		crashWindow: crashWindow,
		entries:     make(map[string]*supervisorEntry),
	}
}

func (s *Supervisor) entryLocked(pluginID string) *supervisorEntry {
	e, ok := s.entries[pluginID]
	if !ok {
		st := Init()
		st.MaxCrashesInWindow = s.maxCrashes
		e = &supervisorEntry{state: st}
		s.entries[pluginID] = e
	}
	return e
}

// Start transitions an inactive plugin to running. Fails closed with ErrSupervisorErrored
// if the plugin is in the terminal errored state, or ErrInvalidSupervisorTransition otherwise.
func (s *Supervisor) Start(ctx context.Context, pluginID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.entries[pluginID]; ok && existing.state.Supervisor == Errored {
		return ErrSupervisorErrored
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	e := s.entryLocked(pluginID)
	next, err := Step(e.state, StartPlugin())
	if err != nil {
		return err
	}
	e.state = next
	e.crashTimes = e.crashTimes[:0]
	return nil
}

// CompleteRestart transitions a restarting plugin back to running while preserving crash history.
func (s *Supervisor) CompleteRestart(pluginID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entryLocked(pluginID)
	next, err := Step(e.state, CompleteRestart())
	if err != nil {
		return err
	}
	e.state = next
	return nil
}

// CleanExit transitions a running plugin to inactive and clears crash history.
func (s *Supervisor) CleanExit(pluginID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entryLocked(pluginID)
	next, err := Step(e.state, CleanExit())
	if err != nil {
		return err
	}
	e.state = next
	e.crashTimes = e.crashTimes[:0]
	return nil
}

// RecordCrash records a crash event at timestamp at. When at is non-zero and all
// tracked crash timestamps align with crashesInWindow, crashes strictly outside
// the sliding window (at.Sub(ts) >= crashWindow) are pruned before stepping.
// A plugin already in errored state never expires its window and returns ErrSupervisorErrored.
func (s *Supervisor) RecordCrash(pluginID string, at time.Time) (contracts.SupervisorStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entryLocked(pluginID)

	if e.state.Supervisor == Errored {
		return e.state.Supervisor.ContractStatus(), ErrSupervisorErrored
	}

	if !at.IsZero() && e.state.Supervisor == Running && len(e.crashTimes) == e.state.CrashesInWindow && len(e.crashTimes) > 0 {
		kept := e.crashTimes[:0]
		for _, ts := range e.crashTimes {
			if at.Sub(ts) < s.crashWindow {
				kept = append(kept, ts)
			}
		}
		if len(kept) == 0 {
			expired, err := Step(e.state, ExpireCrashWindow())
			if err != nil {
				return e.state.Supervisor.ContractStatus(), err
			}
			e.state = expired
			e.crashTimes = e.crashTimes[:0]
		} else if len(kept) < len(e.crashTimes) {
			e.crashTimes = kept
			e.state.CrashesInWindow = len(kept)
		}
	}

	next, err := Step(e.state, CrashPlugin())
	if err != nil {
		return e.state.Supervisor.ContractStatus(), err
	}
	e.state = next
	if !at.IsZero() {
		e.crashTimes = append(e.crashTimes, at)
	}
	return next.Supervisor.ContractStatus(), nil
}

// ExpireCrashWindow resets crashesInWindow to 0 unless the plugin is in the terminal errored state.
func (s *Supervisor) ExpireCrashWindow(pluginID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entryLocked(pluginID)
	next, err := Step(e.state, ExpireCrashWindow())
	if err != nil {
		return err
	}
	e.state = next
	e.crashTimes = e.crashTimes[:0]
	return nil
}

// ManualReset explicitly recovers any plugin state (including errored) back to inactive with 0 crashes.
func (s *Supervisor) ManualReset(pluginID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entryLocked(pluginID)
	next, err := Step(e.state, ManualReset())
	if err != nil {
		return err
	}
	e.state = next
	e.crashTimes = e.crashTimes[:0]
	return nil
}

// Status returns the contracts.SupervisorStatus for pluginID.
func (s *Supervisor) Status(pluginID string) contracts.SupervisorStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[pluginID]; ok {
		return e.state.Supervisor.ContractStatus()
	}
	return Inactive.ContractStatus()
}

// LeanStatus returns the exact Orca.PluginSupervision.SupervisorStatus for pluginID.
func (s *Supervisor) LeanStatus(pluginID string) SupervisorStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[pluginID]; ok {
		return e.state.Supervisor
	}
	return Inactive
}

// Snapshot returns a copy of the plugin's supervision State under plugins.mu.
func (s *Supervisor) Snapshot(pluginID string) State {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[pluginID]; ok {
		return e.state
	}
	st := Init()
	st.MaxCrashesInWindow = s.maxCrashes
	return st
}
