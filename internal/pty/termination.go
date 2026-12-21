package pty

// TerminationController enforces multi-phase PTY termination arbitration
// (alive | terminating | gaveUp | exited) by delegating transitions directly to
// State.Step so there is a single source of truth with formal/PtyMultiplexer.lean.
//
// TerminationController is not internally synchronized; Session guards it with sess.mu.
type TerminationController struct {
	state State
}

// NewTerminationController creates a standalone TerminationController starting at
// TermAlive with the given incarnationID.
func NewTerminationController(incarnationID uint64) TerminationController {
	s := DefaultState()
	s.IncarnationID = incarnationID
	return TerminationController{state: s}
}

// sync mirrors the owning Session's authoritative state snapshot.
func (tc *TerminationController) sync(s State) {
	tc.state = s
}

// State returns a value snapshot of the controller's state.
func (tc *TerminationController) State() State {
	return tc.state
}

// TermState returns the current termination phase.
func (tc *TerminationController) TermState() TermState {
	return tc.state.TermState
}

// ExitCode returns the observed process exit code (meaningful when TermState == TermExited).
func (tc *TerminationController) ExitCode() int {
	return tc.state.ExitCode
}

// IsTerminating reports whether termination has been claimed and is not yet cancelled or exited.
func (tc *TerminationController) IsTerminating() bool {
	return tc.state.TermState == TermTerminating
}

// CanPauseStream reports whether the termination lifecycle currently permits new stream pauses.
// It returns false while terminating or exited, and true while alive or gaveUp.
func (tc *TerminationController) CanPauseStream() bool {
	return tc.state.TermState == TermAlive || tc.state.TermState == TermGaveUp
}

// BeginTermination transitions alive -> terminating and clears StreamPaused so a
// blocked child can process termination signals.
func (tc *TerminationController) BeginTermination(inc uint64) error {
	next, _, err := tc.state.Step(Action{Kind: ActionBeginTermination, ExpectedIncarnation: inc})
	if err != nil {
		return err
	}
	tc.state = next
	return nil
}

// CancelTermination transitions terminating|gaveUp -> alive in response to an IdlePtyTeardownRefusal.
func (tc *TerminationController) CancelTermination(inc uint64, reason IdlePtyTeardownRefusal) error {
	next, _, err := tc.state.Step(Action{
		Kind:                ActionCancelTermination,
		ExpectedIncarnation: inc,
		Reason:              reason,
	})
	if err != nil {
		return err
	}
	tc.state = next
	return nil
}

// GiveUpTermination transitions terminating -> gaveUp, keeping the session ID reserved
// while permitting the stream owner to pause output again.
func (tc *TerminationController) GiveUpTermination(inc uint64) error {
	next, _, err := tc.state.Step(Action{Kind: ActionGiveUpTermination, ExpectedIncarnation: inc})
	if err != nil {
		return err
	}
	tc.state = next
	return nil
}

// MarkExited transitions any non-exited phase to exited(code), clearing both
// StreamPaused and HandoverPaused.
func (tc *TerminationController) MarkExited(inc uint64, code int) error {
	next, _, err := tc.state.Step(Action{
		Kind:                ActionPhysicalExit,
		ExpectedIncarnation: inc,
		ExitCode:            code,
	})
	if err != nil {
		return err
	}
	tc.state = next
	return nil
}
