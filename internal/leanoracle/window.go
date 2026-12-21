package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// ClaimStatusKind mirrors constructors of Orca.WindowOwnership.ClaimStatus.
type ClaimStatusKind string

const (
	ClaimUnclaimed ClaimStatusKind = "unclaimed"
	ClaimOwned     ClaimStatusKind = "owned"
	ClaimMoving    ClaimStatusKind = "moving"
)

// ClaimStatus mirrors Orca.WindowOwnership.ClaimStatus.
type ClaimStatus struct {
	Kind          ClaimStatusKind `json:"kind"`
	WinID         uint64          `json:"winId,omitempty"`
	FromWin       uint64          `json:"fromWin,omitempty"`
	ToWin         uint64          `json:"toWin,omitempty"`
	MoveFence     uint64          `json:"moveFence,omitempty"`
	IncarnationID uint64          `json:"incarnationId,omitempty"`
}

// WindowState mirrors Orca.WindowOwnership.State.
type WindowState struct {
	Claim            ClaimStatus `json:"claim"`
	HeldInputPending bool        `json:"heldInputPending"`
	MoveFenceCounter uint64      `json:"moveFenceCounter"`
	NextIncarnation  uint64      `json:"nextIncarnation"`
}

// WindowActionKind names constructors of Orca.WindowOwnership.Action.
type WindowActionKind string

const (
	WindowClaim           WindowActionKind = "claim"
	WindowRelease         WindowActionKind = "release"
	WindowBufferHeldInput WindowActionKind = "bufferHeldInput"
	WindowBeginMove       WindowActionKind = "beginMove"
	WindowCommitMove      WindowActionKind = "commitMove"
	WindowAbortMove       WindowActionKind = "abortMove"
	WindowRehydrate       WindowActionKind = "rehydrateWindow"
)

// WindowAction mirrors Orca.WindowOwnership.Action.
type WindowAction struct {
	Kind          WindowActionKind `json:"kind"`
	WinID         uint64           `json:"winId,omitempty"`
	ExpectedInc   uint64           `json:"expectedInc,omitempty"`
	FromWin       uint64           `json:"fromWin,omitempty"`
	ToWin         uint64           `json:"toWin,omitempty"`
	ExpectedFence uint64           `json:"expectedFence,omitempty"`
}

// EncodeWindowState encodes s to the canonical Lean oracle wire format.
func EncodeWindowState(s WindowState) (string, error) {
	var claimWire string
	switch s.Claim.Kind {
	case ClaimUnclaimed:
		claimWire = "unclaimed"
	case ClaimOwned:
		claimWire = "owned:" + strconv.FormatUint(s.Claim.WinID, 10) + ":" + strconv.FormatUint(s.Claim.IncarnationID, 10)
	case ClaimMoving:
		claimWire = "moving:" + strconv.FormatUint(s.Claim.FromWin, 10) + ":" +
			strconv.FormatUint(s.Claim.ToWin, 10) + ":" +
			strconv.FormatUint(s.Claim.MoveFence, 10) + ":" +
			strconv.FormatUint(s.Claim.IncarnationID, 10)
	default:
		return "", fmt.Errorf("leanoracle: invalid claim status %q", s.Claim.Kind)
	}
	return strings.Join([]string{
		claimWire,
		encBool(s.HeldInputPending),
		strconv.FormatUint(s.MoveFenceCounter, 10),
		strconv.FormatUint(s.NextIncarnation, 10),
	}, "|"), nil
}

// DecodeWindowState parses the canonical Lean oracle wire format.
func DecodeWindowState(wire string) (WindowState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 4 {
		return WindowState{}, fmt.Errorf("leanoracle: invalid window state %q", wire)
	}
	var s WindowState
	var err error
	cp := strings.Split(parts[0], ":")
	switch cp[0] {
	case "unclaimed":
		if len(cp) != 1 {
			return WindowState{}, fmt.Errorf("leanoracle: invalid claim token %q", parts[0])
		}
		s.Claim = ClaimStatus{Kind: ClaimUnclaimed}
	case "owned":
		if len(cp) != 3 {
			return WindowState{}, fmt.Errorf("leanoracle: invalid owned claim %q", parts[0])
		}
		w, err := decUint(cp[1])
		if err != nil {
			return WindowState{}, err
		}
		inc, err := decUint(cp[2])
		if err != nil {
			return WindowState{}, err
		}
		s.Claim = ClaimStatus{Kind: ClaimOwned, WinID: w, IncarnationID: inc}
	case "moving":
		if len(cp) != 5 {
			return WindowState{}, fmt.Errorf("leanoracle: invalid moving claim %q", parts[0])
		}
		fw, err := decUint(cp[1])
		if err != nil {
			return WindowState{}, err
		}
		tw, err := decUint(cp[2])
		if err != nil {
			return WindowState{}, err
		}
		fn, err := decUint(cp[3])
		if err != nil {
			return WindowState{}, err
		}
		inc, err := decUint(cp[4])
		if err != nil {
			return WindowState{}, err
		}
		s.Claim = ClaimStatus{Kind: ClaimMoving, FromWin: fw, ToWin: tw, MoveFence: fn, IncarnationID: inc}
	default:
		return WindowState{}, fmt.Errorf("leanoracle: invalid claim status %q", parts[0])
	}
	if s.HeldInputPending, err = decBool(parts[1]); err != nil {
		return WindowState{}, err
	}
	if s.MoveFenceCounter, err = decUint(parts[2]); err != nil {
		return WindowState{}, err
	}
	if s.NextIncarnation, err = decUint(parts[3]); err != nil {
		return WindowState{}, err
	}
	return s, nil
}

// EncodeWindowAction encodes a to the canonical Lean oracle wire format.
func EncodeWindowAction(a WindowAction) (string, error) {
	switch a.Kind {
	case WindowClaim, WindowBufferHeldInput, WindowRehydrate:
		return string(a.Kind) + "|" + strconv.FormatUint(a.WinID, 10), nil
	case WindowRelease:
		return string(a.Kind) + "|" + strconv.FormatUint(a.WinID, 10) + "|" + strconv.FormatUint(a.ExpectedInc, 10), nil
	case WindowBeginMove:
		return string(a.Kind) + "|" + strconv.FormatUint(a.FromWin, 10) + "|" + strconv.FormatUint(a.ToWin, 10), nil
	case WindowCommitMove, WindowAbortMove:
		return string(a.Kind) + "|" + strconv.FormatUint(a.ExpectedFence, 10), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid window action kind %q", a.Kind)
	}
}

// InitWindow returns Orca.WindowOwnership.init from the Lean oracle.
func InitWindow() (WindowState, error) {
	wire, err := callInit(modWindow)
	if err != nil {
		return WindowState{}, err
	}
	return DecodeWindowState(wire)
}

// StepWindow executes Orca.WindowOwnership.step in the Lean oracle.
func StepWindow(s WindowState, a WindowAction) (next WindowState, errCode string, err error) {
	swIn, err := EncodeWindowState(s)
	if err != nil {
		return WindowState{}, "", err
	}
	aw, err := EncodeWindowAction(a)
	if err != nil {
		return WindowState{}, "", err
	}
	resp, err := callStep(modWindow, swIn, aw)
	if err != nil {
		return WindowState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return WindowState{}, code, err
	}
	next, err = DecodeWindowState(sw)
	return next, "", err
}

// OracleWindow wraps the WindowOwnership oracle as a method receiver.
type OracleWindow struct{}

func (OracleWindow) Init() (WindowState, error) { return InitWindow() }
func (OracleWindow) Step(s WindowState, a WindowAction) (WindowState, string, error) {
	return StepWindow(s, a)
}
