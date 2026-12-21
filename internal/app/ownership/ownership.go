// Package ownership implements multi-window single-owner PTY claims,
// monotonic pane-move commit fencing, and renderer rehydration held-input
// settlement matching formal/WindowOwnership.lean (Orca.WindowOwnership).
package ownership

import (
	"fmt"
	"math"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Init returns the initial single-PTY ownership state matching
// Orca.WindowOwnership.init.
func Init() State {
	return State{
		Claim:            UnclaimedClaim(),
		HeldInputPending: false,
		MoveFenceCounter: 0,
		NextIncarnation:  1,
	}
}

// Invariant checks the safety invariant of Orca.WindowOwnership.invariant.
//
//  1. NextIncarnation >= 1.
//  2. Claim has a valid single-owner ClaimKind (structural single ownership).
//  3. Owned claims have IncarnationID < NextIncarnation.
//  4. Moving claims satisfy FromWin != ToWin, 1 <= MoveFence <= MoveFenceCounter,
//     and IncarnationID < NextIncarnation.
//  5. Unclaimed PTYs never retain HeldInputPending == true.
func Invariant(s State) bool {
	if s.NextIncarnation < 1 {
		return false
	}
	switch s.Claim.Kind {
	case Unclaimed:
		return !s.HeldInputPending
	case Owned:
		return s.Claim.IncarnationID < s.NextIncarnation
	case Moving:
		return s.Claim.FromWin != s.Claim.ToWin &&
			s.Claim.MoveFence >= 1 &&
			s.Claim.MoveFence <= s.MoveFenceCounter &&
			s.Claim.IncarnationID < s.NextIncarnation
	default:
		return false
	}
}

// Step executes one pure transition matching Orca.WindowOwnership.step.
// On error, Step returns the unmodified input state and a fail-closed error.
func Step(s State, a Action) (State, error) {
	switch a.Kind {
	case ActionClaim:
		switch s.Claim.Kind {
		case Unclaimed:
			if s.NextIncarnation == math.MaxUint64 {
				return s, fmt.Errorf("%w: nextIncarnation overflow", contracts.ErrInvalidState)
			}
			return State{
				Claim:            OwnedClaim(a.WinID, s.NextIncarnation),
				HeldInputPending: s.HeldInputPending,
				MoveFenceCounter: s.MoveFenceCounter,
				NextIncarnation:  s.NextIncarnation + 1,
			}, nil
		case Owned, Moving:
			return s, ErrAlreadyOwned
		default:
			return s, fmt.Errorf("%w: invalid claim kind %d", contracts.ErrInvalidState, s.Claim.Kind)
		}

	case ActionRelease:
		switch s.Claim.Kind {
		case Unclaimed:
			return s, ErrNotOwned
		case Owned:
			if s.Claim.WinID == a.WinID && s.Claim.IncarnationID == a.ExpectedInc {
				return State{
					Claim:            UnclaimedClaim(),
					HeldInputPending: false,
					MoveFenceCounter: s.MoveFenceCounter,
					NextIncarnation:  s.NextIncarnation,
				}, nil
			}
			return s, ErrWrongOwner
		case Moving:
			return s, ErrMoveAlreadyInFlight
		default:
			return s, fmt.Errorf("%w: invalid claim kind %d", contracts.ErrInvalidState, s.Claim.Kind)
		}

	case ActionBufferHeldInput:
		switch s.Claim.Kind {
		case Unclaimed:
			return s, ErrNotOwned
		case Owned:
			if s.Claim.WinID == a.WinID {
				next := s
				next.HeldInputPending = true
				return next, nil
			}
			return s, ErrWrongOwner
		case Moving:
			if s.Claim.FromWin == a.WinID {
				next := s
				next.HeldInputPending = true
				return next, nil
			}
			return s, ErrWrongOwner
		default:
			return s, fmt.Errorf("%w: invalid claim kind %d", contracts.ErrInvalidState, s.Claim.Kind)
		}

	case ActionBeginMove:
		switch s.Claim.Kind {
		case Unclaimed:
			return s, ErrNotOwned
		case Moving:
			return s, ErrMoveAlreadyInFlight
		case Owned:
			if s.Claim.WinID != a.FromWin {
				return s, ErrWrongOwner
			}
			if a.FromWin == a.ToWin {
				return s, ErrSameWindowMove
			}
			if s.MoveFenceCounter == math.MaxUint64 {
				return s, fmt.Errorf("%w: moveFenceCounter overflow", contracts.ErrInvalidState)
			}
			fence := s.MoveFenceCounter + 1
			return State{
				Claim:            MovingClaim(a.FromWin, a.ToWin, fence, s.Claim.IncarnationID),
				HeldInputPending: s.HeldInputPending,
				MoveFenceCounter: fence,
				NextIncarnation:  s.NextIncarnation,
			}, nil
		default:
			return s, fmt.Errorf("%w: invalid claim kind %d", contracts.ErrInvalidState, s.Claim.Kind)
		}

	case ActionCommitMove:
		switch s.Claim.Kind {
		case Moving:
			if a.ExpectedFence == s.Claim.MoveFence {
				return State{
					Claim:            OwnedClaim(s.Claim.ToWin, s.Claim.IncarnationID),
					HeldInputPending: s.HeldInputPending,
					MoveFenceCounter: s.MoveFenceCounter,
					NextIncarnation:  s.NextIncarnation,
				}, nil
			}
			return s, ErrStaleMoveFence
		case Owned, Unclaimed:
			return s, ErrStaleMoveFence
		default:
			return s, fmt.Errorf("%w: invalid claim kind %d", contracts.ErrInvalidState, s.Claim.Kind)
		}

	case ActionAbortMove:
		switch s.Claim.Kind {
		case Moving:
			if a.ExpectedFence == s.Claim.MoveFence {
				return State{
					Claim:            OwnedClaim(s.Claim.FromWin, s.Claim.IncarnationID),
					HeldInputPending: s.HeldInputPending,
					MoveFenceCounter: s.MoveFenceCounter,
					NextIncarnation:  s.NextIncarnation,
				}, nil
			}
			return s, ErrStaleMoveFence
		case Owned, Unclaimed:
			return s, ErrStaleMoveFence
		default:
			return s, fmt.Errorf("%w: invalid claim kind %d", contracts.ErrInvalidState, s.Claim.Kind)
		}

	case ActionRehydrateWindow:
		switch s.Claim.Kind {
		case Unclaimed:
			next := s
			next.HeldInputPending = false
			return next, nil
		case Owned:
			if s.Claim.WinID == a.WinID {
				if s.NextIncarnation == math.MaxUint64 {
					return s, fmt.Errorf("%w: nextIncarnation overflow", contracts.ErrInvalidState)
				}
				return State{
					Claim:            OwnedClaim(s.Claim.WinID, s.NextIncarnation),
					HeldInputPending: false,
					MoveFenceCounter: s.MoveFenceCounter,
					NextIncarnation:  s.NextIncarnation + 1,
				}, nil
			}
			return s, ErrWrongOwner
		case Moving:
			if s.Claim.FromWin == a.WinID || s.Claim.ToWin == a.WinID {
				if s.NextIncarnation == math.MaxUint64 {
					return s, fmt.Errorf("%w: nextIncarnation overflow", contracts.ErrInvalidState)
				}
				return State{
					Claim:            OwnedClaim(s.Claim.FromWin, s.NextIncarnation),
					HeldInputPending: false,
					MoveFenceCounter: s.MoveFenceCounter,
					NextIncarnation:  s.NextIncarnation + 1,
				}, nil
			}
			return s, ErrWrongOwner
		default:
			return s, fmt.Errorf("%w: invalid claim kind %d", contracts.ErrInvalidState, s.Claim.Kind)
		}

	default:
		return s, fmt.Errorf("%w: invalid action kind %d", contracts.ErrInvalidState, a.Kind)
	}
}

// OwnershipCore manages per-PTY cross-window ownership states under own.mu
// (lock rank contracts.RankOwnership in contracts.GlobalLockOrderSpec).
//
// Lock discipline: daemon.mu -> own.mu -> worktree.mu -> leaf locks.
// own.mu is never held across I/O or callbacks into worktree/PTY/daemon code.
type OwnershipCore struct {
	mu     sync.Mutex // own.mu (contracts.RankOwnership)
	states map[string]State

	// Window string-ID interning used exclusively by ContractCore under own.mu
	// so no second lock is introduced.
	strToWin  map[string]uint64
	winToStr  map[uint64]string
	nextWinID uint64
}

// NewOwnershipCore constructs an empty OwnershipCore.
func NewOwnershipCore() *OwnershipCore {
	return &OwnershipCore{
		states:    make(map[string]State),
		nextWinID: 1,
	}
}

// Claim claims an unclaimed PTY for winID and returns the assigned incarnation ID.
func (c *OwnershipCore) Claim(ptyID string, winID uint64) (uint64, error) {
	if ptyID == "" {
		return 0, fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := c.stepLocked(ptyID, ClaimAction(winID))
	if err != nil {
		return 0, err
	}
	return next.Claim.IncarnationID, nil
}

// Release relinquishes ownership of ptyID if winID and expectedInc match the active claim.
func (c *OwnershipCore) Release(ptyID string, winID, expectedInc uint64) error {
	if ptyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.stepLocked(ptyID, ReleaseAction(winID, expectedInc))
	return err
}

// BufferHeldInput marks pending held input for the current owning window of ptyID.
func (c *OwnershipCore) BufferHeldInput(ptyID string, winID uint64) error {
	if ptyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.stepLocked(ptyID, BufferHeldInputAction(winID))
	return err
}

// BeginMove starts a fenced cross-window pane move from fromWin to toWin and returns the moveFence.
// Ownership remains with fromWin until CommitMove succeeds.
func (c *OwnershipCore) BeginMove(ptyID string, fromWin, toWin uint64) (uint64, error) {
	if ptyID == "" {
		return 0, fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := c.stepLocked(ptyID, BeginMoveAction(fromWin, toWin))
	if err != nil {
		return 0, err
	}
	return next.Claim.MoveFence, nil
}

// CommitMove transfers ownership of ptyID to the move target when expectedFence matches.
func (c *OwnershipCore) CommitMove(ptyID string, expectedFence uint64) error {
	if ptyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.stepLocked(ptyID, CommitMoveAction(expectedFence))
	return err
}

// AbortMove restores ownership of ptyID to its source window when expectedFence matches.
func (c *OwnershipCore) AbortMove(ptyID string, expectedFence uint64) error {
	if ptyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.stepLocked(ptyID, AbortMoveAction(expectedFence))
	return err
}

// RehydrateWindow clears HeldInputPending for ptyID after a renderer crash/rehydration,
// bumps the incarnation ID, and aborts any in-flight move involving winID back to fromWin.
func (c *OwnershipCore) RehydrateWindow(ptyID string, winID uint64) (State, error) {
	if ptyID == "" {
		return State{}, fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stepLocked(ptyID, RehydrateWindowAction(winID))
}

// OwnerOf returns the unique owning window of ptyID, if any.
func (c *OwnershipCore) OwnerOf(ptyID string) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stateLocked(ptyID).Claim.OwnerOf()
}

// Snapshot returns a value copy of the current ownership State for ptyID.
// Unseen PTYs return Init().
func (c *OwnershipCore) Snapshot(ptyID string) State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stateLocked(ptyID)
}

func (c *OwnershipCore) stateLocked(ptyID string) State {
	if s, ok := c.states[ptyID]; ok {
		return s
	}
	return Init()
}

func (c *OwnershipCore) stepLocked(ptyID string, a Action) (State, error) {
	cur := c.stateLocked(ptyID)
	next, err := Step(cur, a)
	if err != nil {
		return cur, err
	}
	c.states[ptyID] = next
	return next, nil
}

func (c *OwnershipCore) commitChecked(ptyID string, fromWin, toWin, expectedFence uint64) error {
	if ptyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cur := c.stateLocked(ptyID)
	if cur.Claim.Kind == Moving && (cur.Claim.FromWin != fromWin || cur.Claim.ToWin != toWin) {
		return ErrStaleMoveFence
	}
	_, err := c.stepLocked(ptyID, CommitMoveAction(expectedFence))
	return err
}

func (c *OwnershipCore) abortChecked(ptyID string, fromWin, toWin, expectedFence uint64) error {
	if ptyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cur := c.stateLocked(ptyID)
	if cur.Claim.Kind == Moving && (cur.Claim.FromWin != fromWin || cur.Claim.ToWin != toWin) {
		return ErrStaleMoveFence
	}
	_, err := c.stepLocked(ptyID, AbortMoveAction(expectedFence))
	return err
}

func (c *OwnershipCore) rehydrateAndSettle(ptyID string, winID uint64) (State, bool, error) {
	if ptyID == "" {
		return State{}, false, fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cur := c.stateLocked(ptyID)
	hadPending := cur.HeldInputPending
	next, err := c.stepLocked(ptyID, RehydrateWindowAction(winID))
	if err != nil {
		return cur, false, err
	}
	return next, hadPending, nil
}
