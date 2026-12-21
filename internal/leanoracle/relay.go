package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// Constants mirrored from formal/RelayAckCursor.lean.
const (
	RelayMaxTrackedInstances uint64 = 64
	RelayMaxTrackedEpochs    uint64 = 2048
)

// RelayState mirrors Orca.RelayAckCursor.State.
type RelayState struct {
	PushedSeq       uint64  `json:"pushedSeq"`
	SavedSeq        uint64  `json:"savedSeq"`
	AckedSeq        uint64  `json:"ackedSeq"`
	ReleasedThrough uint64  `json:"releasedThrough"`
	KeptFrom        uint64  `json:"keptFrom"`
	PendingCut      *uint64 `json:"pendingCut"`
}

// RelayActionKind names constructors of Orca.RelayAckCursor.Action.
type RelayActionKind string

const (
	RelayPushItem         RelayActionKind = "pushItem"
	RelaySaveDurable      RelayActionKind = "saveDurable"
	RelaySendAck          RelayActionKind = "sendAck"
	RelayPruneReleased    RelayActionKind = "pruneReleased"
	RelayBeginCut         RelayActionKind = "beginCut"
	RelayReconnectRestart RelayActionKind = "reconnectRestart"
)

// RelayAction mirrors Orca.RelayAckCursor.Action.
type RelayAction struct {
	Kind RelayActionKind `json:"kind"`
	Seq  uint64          `json:"seq,omitempty"`
}

// EncodeRelayState encodes s to the canonical Lean oracle wire format.
func EncodeRelayState(s RelayState) string {
	return strings.Join([]string{
		strconv.FormatUint(s.PushedSeq, 10),
		strconv.FormatUint(s.SavedSeq, 10),
		strconv.FormatUint(s.AckedSeq, 10),
		strconv.FormatUint(s.ReleasedThrough, 10),
		strconv.FormatUint(s.KeptFrom, 10),
		encOptUint(s.PendingCut),
	}, "|")
}

// DecodeRelayState parses the canonical Lean oracle wire format.
func DecodeRelayState(wire string) (RelayState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 6 {
		return RelayState{}, fmt.Errorf("leanoracle: invalid relay state %q", wire)
	}
	var s RelayState
	var err error
	if s.PushedSeq, err = decUint(parts[0]); err != nil {
		return RelayState{}, err
	}
	if s.SavedSeq, err = decUint(parts[1]); err != nil {
		return RelayState{}, err
	}
	if s.AckedSeq, err = decUint(parts[2]); err != nil {
		return RelayState{}, err
	}
	if s.ReleasedThrough, err = decUint(parts[3]); err != nil {
		return RelayState{}, err
	}
	if s.KeptFrom, err = decUint(parts[4]); err != nil {
		return RelayState{}, err
	}
	if s.PendingCut, err = decOptUint(parts[5]); err != nil {
		return RelayState{}, err
	}
	return s, nil
}

// EncodeRelayAction encodes a to the canonical Lean oracle wire format.
func EncodeRelayAction(a RelayAction) (string, error) {
	switch a.Kind {
	case RelayPushItem:
		return string(a.Kind), nil
	case RelaySaveDurable, RelaySendAck, RelayPruneReleased, RelayBeginCut, RelayReconnectRestart:
		return string(a.Kind) + "|" + strconv.FormatUint(a.Seq, 10), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid relay action kind %q", a.Kind)
	}
}

// InitRelay returns Orca.RelayAckCursor.init from the Lean oracle.
func InitRelay() (RelayState, error) {
	wire, err := callInit(modRelay)
	if err != nil {
		return RelayState{}, err
	}
	return DecodeRelayState(wire)
}

// StepRelay executes Orca.RelayAckCursor.step in the Lean oracle.
func StepRelay(s RelayState, a RelayAction) (next RelayState, errCode string, err error) {
	aw, err := EncodeRelayAction(a)
	if err != nil {
		return RelayState{}, "", err
	}
	resp, err := callStep(modRelay, EncodeRelayState(s), aw)
	if err != nil {
		return RelayState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return RelayState{}, code, err
	}
	next, err = DecodeRelayState(sw)
	return next, "", err
}

// OracleRelay wraps the RelayAckCursor oracle as a method receiver.
type OracleRelay struct{}

func (OracleRelay) Init() (RelayState, error) { return InitRelay() }
func (OracleRelay) Step(s RelayState, a RelayAction) (RelayState, string, error) {
	return StepRelay(s, a)
}
