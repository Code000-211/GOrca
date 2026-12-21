package pty

// HandoverGate manages pre-attach output suppression (streamOpened),
// consumer backpressure pausing (streamPaused), and untimed daemon handover
// pausing (handoverPaused) by delegating directly to State.Step.
//
// HandoverGate is not internally synchronized; Session guards it with sess.mu.
type HandoverGate struct {
	state State
}

// NewHandoverGate creates a standalone HandoverGate starting detached and unpaused
// at the given incarnationID.
func NewHandoverGate(incarnationID uint64) HandoverGate {
	s := DefaultState()
	s.IncarnationID = incarnationID
	return HandoverGate{state: s}
}

// sync mirrors the owning Session's authoritative state snapshot.
func (hg *HandoverGate) sync(s State) {
	hg.state = s
}

// State returns a value snapshot of the gate's state.
func (hg *HandoverGate) State() State {
	return hg.state
}

// StreamOpened reports whether a client stream has attached for the current incarnation.
func (hg *HandoverGate) StreamOpened() bool {
	return hg.state.StreamOpened
}

// StreamPaused reports whether stream backpressure has paused the producer.
func (hg *HandoverGate) StreamPaused() bool {
	return hg.state.StreamPaused
}

// HandoverPaused reports whether an untimed daemon handover freeze is active.
func (hg *HandoverGate) HandoverPaused() bool {
	return hg.state.HandoverPaused
}

// AttachStream opens the client stream so queued output and exit events can be delivered.
func (hg *HandoverGate) AttachStream(inc uint64) error {
	next, _, err := hg.state.Step(Action{Kind: ActionAttachStream, ExpectedIncarnation: inc})
	if err != nil {
		return err
	}
	hg.state = next
	return nil
}

// RequestStreamPause marks StreamPaused = true when alive|gaveUp and StreamOpened.
func (hg *HandoverGate) RequestStreamPause(inc uint64) error {
	next, _, err := hg.state.Step(Action{Kind: ActionRequestStreamPause, ExpectedIncarnation: inc})
	if err != nil {
		return err
	}
	hg.state = next
	return nil
}

// ResumeStream clears StreamPaused.
func (hg *HandoverGate) ResumeStream(inc uint64) error {
	next, _, err := hg.state.Step(Action{Kind: ActionResumeStream, ExpectedIncarnation: inc})
	if err != nil {
		return err
	}
	hg.state = next
	return nil
}

// BeginHandover enables the untimed handover freeze (never auto-resumed by a timer).
func (hg *HandoverGate) BeginHandover(inc uint64) error {
	next, _, err := hg.state.Step(Action{Kind: ActionBeginHandover, ExpectedIncarnation: inc})
	if err != nil {
		return err
	}
	hg.state = next
	return nil
}

// ResumeHandover lifts the untimed handover freeze.
func (hg *HandoverGate) ResumeHandover(inc uint64) error {
	next, _, err := hg.state.Step(Action{Kind: ActionResumeHandover, ExpectedIncarnation: inc})
	if err != nil {
		return err
	}
	hg.state = next
	return nil
}
