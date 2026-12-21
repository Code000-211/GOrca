package ownership

import (
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// MoveTicket carries the monotonic moveFence and endpoints authorizing a single
// cross-window pane move commit or abort.
type MoveTicket struct {
	PtyID     string
	FromWin   uint64
	ToWin     uint64
	MoveFence uint64
}

// MoveCoordinator coordinates fenced cross-window pane moves and held-input
// settlement on top of OwnershipCore.
type MoveCoordinator struct {
	core *OwnershipCore
}

// NewMoveCoordinator wraps core with typed MoveTicket helpers.
// If core is nil, a fresh OwnershipCore is created.
func NewMoveCoordinator(core *OwnershipCore) *MoveCoordinator {
	if core == nil {
		core = NewOwnershipCore()
	}
	return &MoveCoordinator{core: core}
}

// Core returns the underlying OwnershipCore.
func (m *MoveCoordinator) Core() *OwnershipCore {
	return m.core
}

// Begin initiates a cross-window pane move from fromWin to toWin and returns
// the fenced MoveTicket. Ownership remains with fromWin until Commit succeeds.
func (m *MoveCoordinator) Begin(ptyID string, fromWin, toWin uint64) (MoveTicket, error) {
	fence, err := m.core.BeginMove(ptyID, fromWin, toWin)
	if err != nil {
		return MoveTicket{}, err
	}
	return MoveTicket{
		PtyID:     ptyID,
		FromWin:   fromWin,
		ToWin:     toWin,
		MoveFence: fence,
	}, nil
}

// Commit finalizes a pane move only if the active move matches the ticket's
// endpoints and monotonic MoveFence atomically under own.mu.
func (m *MoveCoordinator) Commit(ticket MoveTicket) error {
	if ticket.PtyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	return m.core.commitChecked(ticket.PtyID, ticket.FromWin, ticket.ToWin, ticket.MoveFence)
}

// Abort cancels an in-flight pane move and restores ownership to FromWin only
// if the active move matches the ticket's endpoints and monotonic MoveFence
// atomically under own.mu.
func (m *MoveCoordinator) Abort(ticket MoveTicket) error {
	if ticket.PtyID == "" {
		return fmt.Errorf("%w: empty ptyID", contracts.ErrInvalidParams)
	}
	return m.core.abortChecked(ticket.PtyID, ticket.FromWin, ticket.ToWin, ticket.MoveFence)
}

// BufferHeldInput marks pending held input for the current owning window of ptyID.
func (m *MoveCoordinator) BufferHeldInput(ptyID string, winID uint64) error {
	return m.core.BufferHeldInput(ptyID, winID)
}

// RehydrateAndSettle rehydrates winID for ptyID under own.mu, returning the new
// State and whether pending held input was cleared by this rehydration.
func (m *MoveCoordinator) RehydrateAndSettle(ptyID string, winID uint64) (State, bool, error) {
	return m.core.rehydrateAndSettle(ptyID, winID)
}
