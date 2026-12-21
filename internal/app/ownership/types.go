package ownership

import (
	"errors"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// ClaimKind identifies the active constructor of Orca.WindowOwnership.ClaimStatus.
type ClaimKind uint8

const (
	// Unclaimed means no desktop window currently owns the PTY.
	Unclaimed ClaimKind = iota
	// Owned means WinID exclusively owns the PTY under IncarnationID.
	Owned
	// Moving means a pane move from FromWin to ToWin is in flight under MoveFence.
	// While Moving, FromWin remains the sole owner until CommitMove matches MoveFence.
	Moving
)

// String returns the Lean constructor name of ClaimKind.
func (k ClaimKind) String() string {
	switch k {
	case Unclaimed:
		return "unclaimed"
	case Owned:
		return "owned"
	case Moving:
		return "moving"
	default:
		return "invalid"
	}
}

// ClaimStatus mirrors Orca.WindowOwnership.ClaimStatus.
// Unused fields are kept zero by all constructors and transitions so State values
// remain directly comparable with `==`.
type ClaimStatus struct {
	Kind          ClaimKind
	WinID         uint64
	FromWin       uint64
	ToWin         uint64
	MoveFence     uint64
	IncarnationID uint64
}

// UnclaimedClaim constructs the unclaimed ClaimStatus.
func UnclaimedClaim() ClaimStatus {
	return ClaimStatus{Kind: Unclaimed}
}

// OwnedClaim constructs an owned ClaimStatus.
func OwnedClaim(winID, incarnationID uint64) ClaimStatus {
	return ClaimStatus{
		Kind:          Owned,
		WinID:         winID,
		IncarnationID: incarnationID,
	}
}

// MovingClaim constructs a moving ClaimStatus.
func MovingClaim(fromWin, toWin, moveFence, incarnationID uint64) ClaimStatus {
	return ClaimStatus{
		Kind:          Moving,
		FromWin:       fromWin,
		ToWin:         toWin,
		MoveFence:     moveFence,
		IncarnationID: incarnationID,
	}
}

// IsOwnedBy mirrors Orca.WindowOwnership.ClaimStatus.isOwnedBy.
// While moving, only FromWin owns the PTY.
func (c ClaimStatus) IsOwnedBy(winID uint64) bool {
	switch c.Kind {
	case Owned:
		return c.WinID == winID
	case Moving:
		return c.FromWin == winID
	default:
		return false
	}
}

// OwnerOf mirrors Orca.WindowOwnership.ClaimStatus.ownerOf.
func (c ClaimStatus) OwnerOf() (uint64, bool) {
	switch c.Kind {
	case Owned:
		return c.WinID, true
	case Moving:
		return c.FromWin, true
	default:
		return 0, false
	}
}

// State mirrors Orca.WindowOwnership.State for a single PTY.
type State struct {
	Claim            ClaimStatus
	HeldInputPending bool
	MoveFenceCounter uint64
	NextIncarnation  uint64
}

// Sentinel errors matching Orca.WindowOwnership.Err verbatim.
// ErrAlreadyOwned and ErrStaleMoveFence reuse the shared contracts sentinels.
var (
	ErrAlreadyOwned        = contracts.ErrAlreadyOwned
	ErrNotOwned            = errors.New("not_owned")
	ErrWrongOwner          = errors.New("wrong_owner")
	ErrMoveAlreadyInFlight = errors.New("move_already_in_flight")
	ErrStaleMoveFence      = contracts.ErrStaleMoveFence
	ErrSameWindowMove      = errors.New("same_window_move")
)

// LeanErrorCode returns the exact Orca.WindowOwnership.Err constructor name
// for err, or "" if err is nil or not one of the six model errors.
func LeanErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrAlreadyOwned):
		return "alreadyOwned"
	case errors.Is(err, ErrNotOwned):
		return "notOwned"
	case errors.Is(err, ErrWrongOwner):
		return "wrongOwner"
	case errors.Is(err, ErrMoveAlreadyInFlight):
		return "moveAlreadyInFlight"
	case errors.Is(err, ErrStaleMoveFence):
		return "staleMoveFence"
	case errors.Is(err, ErrSameWindowMove):
		return "sameWindowMove"
	default:
		return ""
	}
}

// ActionKind identifies the constructor of Orca.WindowOwnership.Action.
type ActionKind uint8

const (
	ActionClaim ActionKind = iota
	ActionRelease
	ActionBufferHeldInput
	ActionBeginMove
	ActionCommitMove
	ActionAbortMove
	ActionRehydrateWindow
)

// String returns the Lean constructor name of ActionKind.
func (k ActionKind) String() string {
	switch k {
	case ActionClaim:
		return "claim"
	case ActionRelease:
		return "release"
	case ActionBufferHeldInput:
		return "bufferHeldInput"
	case ActionBeginMove:
		return "beginMove"
	case ActionCommitMove:
		return "commitMove"
	case ActionAbortMove:
		return "abortMove"
	case ActionRehydrateWindow:
		return "rehydrateWindow"
	default:
		return "invalid"
	}
}

// Action mirrors Orca.WindowOwnership.Action.
type Action struct {
	Kind          ActionKind
	WinID         uint64
	ExpectedInc   uint64
	FromWin       uint64
	ToWin         uint64
	ExpectedFence uint64
}

// ClaimAction constructs Action.claim(winID).
func ClaimAction(winID uint64) Action {
	return Action{Kind: ActionClaim, WinID: winID}
}

// ReleaseAction constructs Action.release(winID, expectedInc).
func ReleaseAction(winID, expectedInc uint64) Action {
	return Action{Kind: ActionRelease, WinID: winID, ExpectedInc: expectedInc}
}

// BufferHeldInputAction constructs Action.bufferHeldInput(winID).
func BufferHeldInputAction(winID uint64) Action {
	return Action{Kind: ActionBufferHeldInput, WinID: winID}
}

// BeginMoveAction constructs Action.beginMove(fromWin, toWin).
func BeginMoveAction(fromWin, toWin uint64) Action {
	return Action{Kind: ActionBeginMove, FromWin: fromWin, ToWin: toWin}
}

// CommitMoveAction constructs Action.commitMove(expectedFence).
func CommitMoveAction(expectedFence uint64) Action {
	return Action{Kind: ActionCommitMove, ExpectedFence: expectedFence}
}

// AbortMoveAction constructs Action.abortMove(expectedFence).
func AbortMoveAction(expectedFence uint64) Action {
	return Action{Kind: ActionAbortMove, ExpectedFence: expectedFence}
}

// RehydrateWindowAction constructs Action.rehydrateWindow(winID).
func RehydrateWindowAction(winID uint64) Action {
	return Action{Kind: ActionRehydrateWindow, WinID: winID}
}
