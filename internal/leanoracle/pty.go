package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// TermStateKind mirrors constructors of Orca.PtyMultiplexer.TermState.
type TermStateKind string

const (
	TermAlive       TermStateKind = "alive"
	TermTerminating TermStateKind = "terminating"
	TermGaveUp      TermStateKind = "gaveUp"
	TermExited      TermStateKind = "exited"
)

// TermState mirrors Orca.PtyMultiplexer.TermState.
type TermState struct {
	Kind     TermStateKind `json:"kind"`
	ExitCode int64         `json:"exitCode,omitempty"`
}

// IdlePtyTeardownRefusal mirrors Orca.PtyMultiplexer.IdlePtyTeardownRefusal.
type IdlePtyTeardownRefusal string

const (
	RefusalRunningWork  IdlePtyTeardownRefusal = "runningWork"
	RefusalUnverifiable IdlePtyTeardownRefusal = "unverifiable"
)

// ClientRole mirrors Orca.PtyMultiplexer.ClientRole.
type ClientRole string

const (
	RoleInteractive ClientRole = "interactive"
	RoleObserver    ClientRole = "observer"
)

// PtyClientEventKind mirrors constructors of Orca.PtyMultiplexer.ClientEvent.
type PtyClientEventKind string

const (
	PtyEventNone   PtyClientEventKind = "none"
	PtyEventData   PtyClientEventKind = "data"
	PtyEventResync PtyClientEventKind = "resync"
	PtyEventExited PtyClientEventKind = "exited"
)

// PtyClientEvent mirrors Orca.PtyMultiplexer.ClientEvent.
type PtyClientEvent struct {
	Kind      PtyClientEventKind `json:"kind"`
	FromSeq   uint64             `json:"fromSeq,omitempty"`
	ToSeq     uint64             `json:"toSeq,omitempty"`
	OldestSeq uint64             `json:"oldestSeq,omitempty"`
	HeadSeq   uint64             `json:"headSeq,omitempty"`
	ExitCode  int64              `json:"exitCode,omitempty"`
}

// PtyState mirrors Orca.PtyMultiplexer.State.
type PtyState struct {
	IncarnationID  uint64    `json:"incarnationId"`
	Capacity       uint64    `json:"capacity"`
	HeadSeq        uint64    `json:"headSeq"`
	TermState      TermState `json:"termState"`
	Cols           uint64    `json:"cols"`
	Rows           uint64    `json:"rows"`
	SizeOwner      *uint64   `json:"sizeOwner"`
	ClientCursor   uint64    `json:"clientCursor"`
	ExitDelivered  bool      `json:"exitDelivered"`
	StreamOpened   bool      `json:"streamOpened"`
	StreamPaused   bool      `json:"streamPaused"`
	HandoverPaused bool      `json:"handoverPaused"`
}

// PtyActionKind names constructors of Orca.PtyMultiplexer.Action.
type PtyActionKind string

const (
	PtyOutput             PtyActionKind = "ptyOutput"
	PtyBeginTermination   PtyActionKind = "beginTermination"
	PtyCancelTermination  PtyActionKind = "cancelTermination"
	PtyGiveUpTermination  PtyActionKind = "giveUpTermination"
	PtyPhysicalExit       PtyActionKind = "physicalExit"
	PtyRequestStreamPause PtyActionKind = "requestStreamPause"
	PtyResumeStream       PtyActionKind = "resumeStream"
	PtyBeginHandover      PtyActionKind = "beginHandover"
	PtyResumeHandover     PtyActionKind = "resumeHandover"
	PtyAttachStream       PtyActionKind = "attachStream"
	PtyClientPull         PtyActionKind = "clientPull"
	PtyClaimFocus         PtyActionKind = "claimFocus"
	PtyClientResize       PtyActionKind = "clientResize"
	PtyRespawn            PtyActionKind = "respawn"
)

// PtyAction mirrors Orca.PtyMultiplexer.Action.
type PtyAction struct {
	Kind                PtyActionKind          `json:"kind"`
	ExpectedIncarnation uint64                 `json:"expectedIncarnation,omitempty"`
	Bytes               uint64                 `json:"bytes,omitempty"`
	Reason              IdlePtyTeardownRefusal `json:"reason,omitempty"`
	ExitCode            int64                  `json:"exitCode,omitempty"`
	Batch               uint64                 `json:"batch,omitempty"`
	ClientID            uint64                 `json:"clientId,omitempty"`
	Role                ClientRole             `json:"role,omitempty"`
	NewCols             uint64                 `json:"newCols,omitempty"`
	NewRows             uint64                 `json:"newRows,omitempty"`
}

func validClientRole(r ClientRole) bool {
	return r == RoleInteractive || r == RoleObserver
}

// EncodePtyState encodes s to the canonical Lean oracle wire format.
func EncodePtyState(s PtyState) (string, error) {
	var termWire string
	switch s.TermState.Kind {
	case TermAlive, TermTerminating, TermGaveUp:
		termWire = string(s.TermState.Kind)
	case TermExited:
		termWire = "exited:" + strconv.FormatInt(s.TermState.ExitCode, 10)
	default:
		return "", fmt.Errorf("leanoracle: invalid term state %q", s.TermState.Kind)
	}
	return strings.Join([]string{
		strconv.FormatUint(s.IncarnationID, 10),
		strconv.FormatUint(s.Capacity, 10),
		strconv.FormatUint(s.HeadSeq, 10),
		termWire,
		strconv.FormatUint(s.Cols, 10),
		strconv.FormatUint(s.Rows, 10),
		encOptUint(s.SizeOwner),
		strconv.FormatUint(s.ClientCursor, 10),
		encBool(s.ExitDelivered),
		encBool(s.StreamOpened),
		encBool(s.StreamPaused),
		encBool(s.HandoverPaused),
	}, "|"), nil
}

// DecodePtyState parses the canonical Lean oracle wire format.
func DecodePtyState(wire string) (PtyState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 12 {
		return PtyState{}, fmt.Errorf("leanoracle: invalid pty state %q", wire)
	}
	var s PtyState
	var err error
	if s.IncarnationID, err = decUint(parts[0]); err != nil {
		return PtyState{}, err
	}
	if s.Capacity, err = decUint(parts[1]); err != nil {
		return PtyState{}, err
	}
	if s.HeadSeq, err = decUint(parts[2]); err != nil {
		return PtyState{}, err
	}
	tp := strings.Split(parts[3], ":")
	switch tp[0] {
	case "alive", "terminating", "gaveUp":
		if len(tp) != 1 {
			return PtyState{}, fmt.Errorf("leanoracle: invalid term state %q", parts[3])
		}
		s.TermState = TermState{Kind: TermStateKind(tp[0])}
	case "exited":
		if len(tp) != 2 {
			return PtyState{}, fmt.Errorf("leanoracle: invalid exited term state %q", parts[3])
		}
		code, err := decInt(tp[1])
		if err != nil {
			return PtyState{}, err
		}
		s.TermState = TermState{Kind: TermExited, ExitCode: code}
	default:
		return PtyState{}, fmt.Errorf("leanoracle: invalid term state %q", parts[3])
	}
	if s.Cols, err = decUint(parts[4]); err != nil {
		return PtyState{}, err
	}
	if s.Rows, err = decUint(parts[5]); err != nil {
		return PtyState{}, err
	}
	if s.SizeOwner, err = decOptUint(parts[6]); err != nil {
		return PtyState{}, err
	}
	if s.ClientCursor, err = decUint(parts[7]); err != nil {
		return PtyState{}, err
	}
	if s.ExitDelivered, err = decBool(parts[8]); err != nil {
		return PtyState{}, err
	}
	if s.StreamOpened, err = decBool(parts[9]); err != nil {
		return PtyState{}, err
	}
	if s.StreamPaused, err = decBool(parts[10]); err != nil {
		return PtyState{}, err
	}
	if s.HandoverPaused, err = decBool(parts[11]); err != nil {
		return PtyState{}, err
	}
	return s, nil
}

// DecodePtyEvent parses a canonical PtyMultiplexer.ClientEvent token.
func DecodePtyEvent(wire string) (PtyClientEvent, error) {
	parts := strings.Split(wire, ":")
	switch parts[0] {
	case "none":
		if len(parts) != 1 {
			return PtyClientEvent{}, fmt.Errorf("leanoracle: invalid pty event %q", wire)
		}
		return PtyClientEvent{Kind: PtyEventNone}, nil
	case "data":
		if len(parts) != 3 {
			return PtyClientEvent{}, fmt.Errorf("leanoracle: invalid pty data event %q", wire)
		}
		from, err := decUint(parts[1])
		if err != nil {
			return PtyClientEvent{}, err
		}
		to, err := decUint(parts[2])
		if err != nil {
			return PtyClientEvent{}, err
		}
		return PtyClientEvent{Kind: PtyEventData, FromSeq: from, ToSeq: to}, nil
	case "resync":
		if len(parts) != 3 {
			return PtyClientEvent{}, fmt.Errorf("leanoracle: invalid pty resync event %q", wire)
		}
		oldest, err := decUint(parts[1])
		if err != nil {
			return PtyClientEvent{}, err
		}
		head, err := decUint(parts[2])
		if err != nil {
			return PtyClientEvent{}, err
		}
		return PtyClientEvent{Kind: PtyEventResync, OldestSeq: oldest, HeadSeq: head}, nil
	case "exited":
		if len(parts) != 2 {
			return PtyClientEvent{}, fmt.Errorf("leanoracle: invalid pty exited event %q", wire)
		}
		code, err := decInt(parts[1])
		if err != nil {
			return PtyClientEvent{}, err
		}
		return PtyClientEvent{Kind: PtyEventExited, ExitCode: code}, nil
	default:
		return PtyClientEvent{}, fmt.Errorf("leanoracle: invalid pty event %q", wire)
	}
}

// EncodePtyAction encodes a to the canonical Lean oracle wire format.
func EncodePtyAction(a PtyAction) (string, error) {
	inc := strconv.FormatUint(a.ExpectedIncarnation, 10)
	switch a.Kind {
	case PtyOutput:
		return string(a.Kind) + "|" + inc + "|" + strconv.FormatUint(a.Bytes, 10), nil
	case PtyBeginTermination, PtyGiveUpTermination, PtyRequestStreamPause, PtyResumeStream, PtyBeginHandover, PtyResumeHandover, PtyAttachStream:
		return string(a.Kind) + "|" + inc, nil
	case PtyCancelTermination:
		if a.Reason != RefusalRunningWork && a.Reason != RefusalUnverifiable {
			return "", fmt.Errorf("leanoracle: invalid teardown refusal %q", a.Reason)
		}
		return string(a.Kind) + "|" + inc + "|" + string(a.Reason), nil
	case PtyPhysicalExit:
		return string(a.Kind) + "|" + inc + "|" + strconv.FormatInt(a.ExitCode, 10), nil
	case PtyClientPull:
		return string(a.Kind) + "|" + inc + "|" + strconv.FormatUint(a.Batch, 10), nil
	case PtyClaimFocus:
		if !validClientRole(a.Role) {
			return "", fmt.Errorf("leanoracle: invalid client role %q", a.Role)
		}
		return string(a.Kind) + "|" + inc + "|" + strconv.FormatUint(a.ClientID, 10) + "|" + string(a.Role), nil
	case PtyClientResize:
		if !validClientRole(a.Role) {
			return "", fmt.Errorf("leanoracle: invalid client role %q", a.Role)
		}
		return string(a.Kind) + "|" + inc + "|" + strconv.FormatUint(a.ClientID, 10) + "|" +
			string(a.Role) + "|" + strconv.FormatUint(a.NewCols, 10) + "|" + strconv.FormatUint(a.NewRows, 10), nil
	case PtyRespawn:
		return string(a.Kind), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid pty action kind %q", a.Kind)
	}
}

// InitPty returns Orca.PtyMultiplexer.init from the Lean oracle.
func InitPty() (PtyState, error) {
	wire, err := callInit(modPty)
	if err != nil {
		return PtyState{}, err
	}
	return DecodePtyState(wire)
}

// StepPty executes Orca.PtyMultiplexer.step in the Lean oracle.
func StepPty(s PtyState, a PtyAction) (next PtyState, event PtyClientEvent, errCode string, err error) {
	swIn, err := EncodePtyState(s)
	if err != nil {
		return PtyState{}, PtyClientEvent{}, "", err
	}
	aw, err := EncodePtyAction(a)
	if err != nil {
		return PtyState{}, PtyClientEvent{}, "", err
	}
	resp, err := callStep(modPty, swIn, aw)
	if err != nil {
		return PtyState{}, PtyClientEvent{}, "", err
	}
	sw, ew, code, err := parseStepEventWire(resp)
	if err != nil || code != "" {
		return PtyState{}, PtyClientEvent{}, code, err
	}
	next, err = DecodePtyState(sw)
	if err != nil {
		return PtyState{}, PtyClientEvent{}, "", err
	}
	event, err = DecodePtyEvent(ew)
	return next, event, "", err
}

// OraclePty wraps the PtyMultiplexer oracle as a method receiver.
type OraclePty struct{}

func (OraclePty) Init() (PtyState, error) { return InitPty() }
func (OraclePty) Step(s PtyState, a PtyAction) (PtyState, PtyClientEvent, string, error) {
	return StepPty(s, a)
}
