package ownership

import (
	"fmt"
	"math"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Compile-time guarantee that ContractCore satisfies contracts.OwnershipCore.
var _ contracts.OwnershipCore = (*ContractCore)(nil)

// ContractCore adapts OwnershipCore to the string-windowID contracts.OwnershipCore
// interface. All window-ID interning and state transitions execute atomically under
// the underlying OwnershipCore's single lock (own.mu, contracts.RankOwnership).
type ContractCore struct {
	core *OwnershipCore
}

// NewContractCore returns a contracts.OwnershipCore adapter backed by core.
// If core is nil, a fresh OwnershipCore is created.
func NewContractCore(core *OwnershipCore) *ContractCore {
	if core == nil {
		core = NewOwnershipCore()
	}
	return &ContractCore{core: core}
}

// Core returns the underlying numeric-ID OwnershipCore.
func (a *ContractCore) Core() *OwnershipCore {
	return a.core
}

// Claim claims ptyID for windowID and returns the assigned incarnation ID.
func (a *ContractCore) Claim(ptyID, windowID string) (uint64, error) {
	if ptyID == "" || windowID == "" {
		return 0, fmt.Errorf("%w: empty ptyID or windowID", contracts.ErrInvalidParams)
	}
	c := a.core
	c.mu.Lock()
	defer c.mu.Unlock()

	cur := c.stateLocked(ptyID)
	if cur.Claim.Kind != Unclaimed {
		return 0, ErrAlreadyOwned
	}
	if cur.NextIncarnation == math.MaxUint64 {
		return 0, fmt.Errorf("%w: nextIncarnation overflow", contracts.ErrInvalidState)
	}
	winID, err := c.internWinLocked(windowID)
	if err != nil {
		return 0, err
	}
	next, err := c.stepLocked(ptyID, ClaimAction(winID))
	if err != nil {
		return 0, err
	}
	return next.Claim.IncarnationID, nil
}

// Release releases ptyID if currently owned by windowID.
func (a *ContractCore) Release(ptyID, windowID string) error {
	if ptyID == "" || windowID == "" {
		return fmt.Errorf("%w: empty ptyID or windowID", contracts.ErrInvalidParams)
	}
	c := a.core
	c.mu.Lock()
	defer c.mu.Unlock()

	cur := c.stateLocked(ptyID)
	winID, ok := c.lookupWinLocked(windowID)
	var expectedInc uint64
	if ok && cur.Claim.Kind == Owned && cur.Claim.WinID == winID {
		expectedInc = cur.Claim.IncarnationID
	}
	_, err := c.stepLocked(ptyID, ReleaseAction(winID, expectedInc))
	return err
}

// BeginMove starts a fenced cross-window move from fromWindow to toWindow.
func (a *ContractCore) BeginMove(ptyID, fromWindow, toWindow string) (contracts.MoveTicket, error) {
	if ptyID == "" || fromWindow == "" || toWindow == "" {
		return contracts.MoveTicket{}, fmt.Errorf("%w: empty ptyID or windowID", contracts.ErrInvalidParams)
	}
	c := a.core
	c.mu.Lock()
	defer c.mu.Unlock()

	cur := c.stateLocked(ptyID)
	fromWin, _ := c.lookupWinLocked(fromWindow)
	if cur.Claim.Kind != Owned || cur.Claim.WinID != fromWin {
		_, err := c.stepLocked(ptyID, BeginMoveAction(fromWin, 0))
		return contracts.MoveTicket{}, err
	}
	if fromWindow == toWindow {
		return contracts.MoveTicket{}, ErrSameWindowMove
	}
	if cur.MoveFenceCounter == math.MaxUint64 {
		return contracts.MoveTicket{}, fmt.Errorf("%w: moveFenceCounter overflow", contracts.ErrInvalidState)
	}
	toWin, err := c.internWinLocked(toWindow)
	if err != nil {
		return contracts.MoveTicket{}, err
	}
	next, err := c.stepLocked(ptyID, BeginMoveAction(fromWin, toWin))
	if err != nil {
		return contracts.MoveTicket{}, err
	}
	return contracts.MoveTicket{
		PtyID:      ptyID,
		FromWindow: fromWindow,
		ToWindow:   toWindow,
		MoveFence:  next.Claim.MoveFence,
	}, nil
}

// CommitMove commits an in-flight move if ticket matches the active move endpoints and fence.
func (a *ContractCore) CommitMove(ticket contracts.MoveTicket) error {
	if ticket.PtyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c := a.core
	c.mu.Lock()
	defer c.mu.Unlock()

	cur := c.stateLocked(ticket.PtyID)
	if cur.Claim.Kind == Moving {
		fromWin, okFrom := c.lookupWinLocked(ticket.FromWindow)
		toWin, okTo := c.lookupWinLocked(ticket.ToWindow)
		if !okFrom || !okTo || cur.Claim.FromWin != fromWin || cur.Claim.ToWin != toWin {
			return ErrStaleMoveFence
		}
	}
	_, err := c.stepLocked(ticket.PtyID, CommitMoveAction(ticket.MoveFence))
	return err
}

// AbortMove aborts an in-flight move and restores FromWindow if ticket matches.
func (a *ContractCore) AbortMove(ticket contracts.MoveTicket) error {
	if ticket.PtyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	c := a.core
	c.mu.Lock()
	defer c.mu.Unlock()

	cur := c.stateLocked(ticket.PtyID)
	if cur.Claim.Kind == Moving {
		fromWin, okFrom := c.lookupWinLocked(ticket.FromWindow)
		toWin, okTo := c.lookupWinLocked(ticket.ToWindow)
		if !okFrom || !okTo || cur.Claim.FromWin != fromWin || cur.Claim.ToWin != toWin {
			return ErrStaleMoveFence
		}
	}
	_, err := c.stepLocked(ticket.PtyID, AbortMoveAction(ticket.MoveFence))
	return err
}

// RehydrateWindow rehydrates windowID across every PTY it owns or is moving to/from,
// clearing HeldInputPending, bumping incarnations, and invalidating in-flight moves.
func (a *ContractCore) RehydrateWindow(windowID string) error {
	if windowID == "" {
		return fmt.Errorf("%w: empty windowID", contracts.ErrInvalidParams)
	}
	c := a.core
	c.mu.Lock()
	defer c.mu.Unlock()

	winID, ok := c.lookupWinLocked(windowID)
	if !ok {
		return nil
	}

	var matched []string
	for ptyID, st := range c.states {
		switch st.Claim.Kind {
		case Owned:
			if st.Claim.WinID == winID {
				matched = append(matched, ptyID)
			}
		case Moving:
			if st.Claim.FromWin == winID || st.Claim.ToWin == winID {
				matched = append(matched, ptyID)
			}
		}
	}

	// Pre-validate overflow across all matched PTYs so rehydration is all-or-nothing.
	for _, ptyID := range matched {
		if c.states[ptyID].NextIncarnation == math.MaxUint64 {
			return fmt.Errorf("%w: nextIncarnation overflow for %s", contracts.ErrInvalidState, ptyID)
		}
	}
	for _, ptyID := range matched {
		if _, err := c.stepLocked(ptyID, RehydrateWindowAction(winID)); err != nil {
			return err
		}
	}
	return nil
}

// OwnerOf returns the string window ID currently owning ptyID, if any.
func (a *ContractCore) OwnerOf(ptyID string) (string, bool) {
	c := a.core
	c.mu.Lock()
	defer c.mu.Unlock()
	winID, ok := c.stateLocked(ptyID).Claim.OwnerOf()
	if !ok {
		return "", false
	}
	name, exists := c.winToStr[winID]
	return name, exists
}

func (c *OwnershipCore) lookupWinLocked(windowID string) (uint64, bool) {
	id, ok := c.strToWin[windowID]
	return id, ok
}

func (c *OwnershipCore) internWinLocked(windowID string) (uint64, error) {
	if id, ok := c.strToWin[windowID]; ok {
		return id, nil
	}
	if c.nextWinID == math.MaxUint64 {
		return 0, fmt.Errorf("%w: window ID space exhausted", contracts.ErrInvalidState)
	}
	if c.strToWin == nil {
		c.strToWin = make(map[string]uint64)
		c.winToStr = make(map[uint64]string)
	}
	id := c.nextWinID
	c.nextWinID++
	c.strToWin[windowID] = id
	c.winToStr[id] = windowID
	return id, nil
}
