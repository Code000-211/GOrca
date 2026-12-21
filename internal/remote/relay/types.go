// Package relay implements the Lean-verified Provider-Relay Ack Cursor,
// in-memory replay queue, and bounded listing epoch tracker
// (formal/RelayAckCursor.lean, namespace Orca.RelayAckCursor).
//
// Global lock order:
//
//	daemon.mu -> own.mu -> worktree.mu -> { ... | relay.mu | ... }
//
// Every mutex in this package is a leaf lock (contracts.RankRelay) and must
// never call back synchronously into worktree.mu, own.mu, or daemon.mu.
package relay

import "errors"

// Protocol constants mirrored verbatim from formal/RelayAckCursor.lean
// and upstream/src/main/provider-relay/provider-relay-listing-epochs.ts.
const (
	MaxTrackedInstances   = 64
	MaxTrackedRelayEpochs = 2048
)

// State mirrors Orca.RelayAckCursor.State tracking provider emissions,
// durable saves, acknowledgments, buffer pruning, replay floor, and any
// pending cut boundary.
type State struct {
	PushedSeq       uint64  `json:"pushedSeq"`
	SavedSeq        uint64  `json:"savedSeq"`
	AckedSeq        uint64  `json:"ackedSeq"`
	ReleasedThrough uint64  `json:"releasedThrough"`
	KeptFrom        uint64  `json:"keptFrom"`
	PendingCut      *uint64 `json:"pendingCut,omitempty"`
}

func (s State) clone() State {
	out := s
	if s.PendingCut != nil {
		v := *s.PendingCut
		out.PendingCut = &v
	}
	return out
}

// Typed sentinel errors matching Orca.RelayAckCursor.Err verbatim
// (fail-closed guards; error strings match leanoracle wire codes).
var (
	ErrInvalidSaveSeq    = errors.New("invalidSaveSeq")
	ErrInvalidAckSeq     = errors.New("invalidAckSeq")
	ErrInvalidPruneSeq   = errors.New("invalidPruneSeq")
	ErrCutAlreadyPending = errors.New("cutAlreadyPending")
	ErrInvalidCutSeq     = errors.New("invalidCutSeq")
	ErrReplayOutOfRange  = errors.New("replayOutOfRange")
)

// ActionKind identifies a constructor of Orca.RelayAckCursor.Action.
type ActionKind string

const (
	ActionPushItem         ActionKind = "pushItem"
	ActionSaveDurable      ActionKind = "saveDurable"
	ActionSendAck          ActionKind = "sendAck"
	ActionPruneReleased    ActionKind = "pruneReleased"
	ActionBeginCut         ActionKind = "beginCut"
	ActionReconnectRestart ActionKind = "reconnectRestart"
)

// Action mirrors Orca.RelayAckCursor.Action.
type Action struct {
	Kind ActionKind
	Seq  uint64
}

// PushItem constructs Orca.RelayAckCursor.Action.pushItem.
func PushItem() Action { return Action{Kind: ActionPushItem} }

// SaveDurable constructs Orca.RelayAckCursor.Action.saveDurable.
func SaveDurable(seq uint64) Action { return Action{Kind: ActionSaveDurable, Seq: seq} }

// SendAck constructs Orca.RelayAckCursor.Action.sendAck.
func SendAck(seq uint64) Action { return Action{Kind: ActionSendAck, Seq: seq} }

// PruneReleased constructs Orca.RelayAckCursor.Action.pruneReleased.
func PruneReleased(seq uint64) Action { return Action{Kind: ActionPruneReleased, Seq: seq} }

// BeginCut constructs Orca.RelayAckCursor.Action.beginCut.
func BeginCut(cutSeq uint64) Action { return Action{Kind: ActionBeginCut, Seq: cutSeq} }

// ReconnectRestart constructs Orca.RelayAckCursor.Action.reconnectRestart.
func ReconnectRestart(fromSeq uint64) Action {
	return Action{Kind: ActionReconnectRestart, Seq: fromSeq}
}
