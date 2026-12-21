package acp

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
)

// PermissionPrompt is passed to the optional non-blocking PromptNotifier so UI
// or policy code can settle the registered hold via ApprovalBook.Answer.
type PermissionPrompt struct {
	HoldID        string
	IncarnationID uint64
	PersonOnly    bool
	Request       PermissionRequest
	Hold          *approvals.PermissionHold
}

// PermissionBridge routes every ACP session/request_permission call exclusively
// through internal/agent/approvals.ApprovalBook (formal/ApprovalHolds.lean).
//
// It maintains zero local approval state: hold registration, incarnation fencing,
// personOnly enforcement, budget timeout, and exactly-once settlement all live
// inside ApprovalBook / PermissionHold.
type PermissionBridge struct {
	book           *approvals.ApprovalBook
	dialect        *Dialect
	workerKey      string
	incarnation    atomic.Uint64
	seq            atomic.Uint64
	fullAccess     atomic.Bool
	budgetOverride time.Duration
	onPrompt       func(PermissionPrompt)
}

// PermissionBridgeOption configures a PermissionBridge.
type PermissionBridgeOption func(*PermissionBridge)

// WithPermissionPromptNotifier registers a non-blocking callback invoked when
// a permission hold is registered and awaiting a decision via ApprovalBook.
func WithPermissionPromptNotifier(fn func(PermissionPrompt)) PermissionBridgeOption {
	return func(b *PermissionBridge) {
		b.onPrompt = fn
	}
}

// WithPermissionFullAccess configures whether full-access mode may answer
// non-personOnly requests via ApprovalBook.Answer.
func WithPermissionFullAccess(full bool) PermissionBridgeOption {
	return func(b *PermissionBridge) {
		b.fullAccess.Store(full)
	}
}

// WithPermissionBudgetOverride sets a custom timer delay for testing while
// still settling through PermissionHold.BudgetTimeout(approvals.HoldBudgetMs).
func WithPermissionBudgetOverride(d time.Duration) PermissionBridgeOption {
	return func(b *PermissionBridge) {
		b.budgetOverride = d
	}
}

// NewPermissionBridge constructs a PermissionBridge backed by book.
// If book is nil, a fresh approvals.ApprovalBook is allocated.
func NewPermissionBridge(
	book *approvals.ApprovalBook,
	dialect *Dialect,
	workerKey string,
	initialIncarnation uint64,
	opts ...PermissionBridgeOption,
) *PermissionBridge {
	if book == nil {
		book = approvals.NewApprovalBook()
	}
	if initialIncarnation == 0 {
		initialIncarnation = 1
	}
	b := &PermissionBridge{
		book:      book,
		dialect:   dialect,
		workerKey: workerKey,
	}
	b.incarnation.Store(initialIncarnation)
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	return b
}

// Book returns the underlying Lean-verified ApprovalBook.
func (b *PermissionBridge) Book() *approvals.ApprovalBook {
	return b.book
}

// Incarnation returns the current process incarnation ID.
func (b *PermissionBridge) Incarnation() uint64 {
	return b.incarnation.Load()
}

// SetFullAccess updates whether full-access mode may auto-answer non-personOnly holds.
func (b *PermissionBridge) SetFullAccess(full bool) {
	b.fullAccess.Store(full)
}

// AdvanceIncarnation advances the process incarnation and calls MarkRestarted on
// the underlying ApprovalBook, fencing every open hold from prior runs.
func (b *PermissionBridge) AdvanceIncarnation() uint64 {
	next := b.incarnation.Add(1)
	if b.workerKey != "" {
		b.book.MarkRestarted(b.workerKey)
	}
	return next
}

// HandleRequest registers a PermissionHold in ApprovalBook, waits for settlement
// (or timeout/cancellation/hookGone), and returns an ACP PermissionResponse.
//
// Fail-closed guarantee: every error, timeout, stale incarnation, personOnly
// refusal, or context cancellation returns CancelledPermissionResponse().
// Exactly-once guarantee: settlement runs solely through ApprovalBook/PermissionHold.
func (b *PermissionBridge) HandleRequest(ctx context.Context, req PermissionRequest) PermissionResponse {
	if ctx != nil && ctx.Err() != nil {
		return CancelledPermissionResponse()
	}
	if len(req.Options) == 0 {
		return CancelledPermissionResponse()
	}

	inc := b.incarnation.Load()
	holdID := fmt.Sprintf("acp-perm-%s-%s-%d-%d",
		req.SessionID,
		req.ToolCall.ToolCallID,
		inc,
		b.seq.Add(1),
	)

	hold, err := b.book.RegisterForWorker(b.workerKey, holdID, inc)
	if err != nil {
		return CancelledPermissionResponse()
	}

	personOnly := b.isPersonOnly(req)
	if personOnly {
		if err := hold.MarkPersonOnly(); err != nil {
			_ = b.book.HookGone(holdID)
			return CancelledPermissionResponse()
		}
	}

	delay := time.Duration(approvals.HoldBudgetMs) * time.Millisecond
	if b.budgetOverride > 0 {
		delay = b.budgetOverride
	}
	stopTimer := hold.StartBudgetTimerAfter(delay)
	defer stopTimer()

	// Full-access answers settle through ApprovalBook too, never bypassing it.
	// PersonOnly holds are never auto-approved; ApprovalBook also refuses them.
	if !personOnly && b.fullAccess.Load() && b.dialect != nil && b.dialect.PermissionMode.FullAccessAnswersRequests {
		_ = b.book.Answer(holdID, inc, approvals.VerdictAllow)
	} else if b.onPrompt != nil {
		b.onPrompt(PermissionPrompt{
			HoldID:        holdID,
			IncarnationID: inc,
			PersonOnly:    personOnly,
			Request:       req,
			Hold:          hold,
		})
	}

	verdict := hold.Wait(ctx)
	if ctx != nil && ctx.Err() != nil {
		// Ensure an abandoned hold is settled fail-closed so it cannot linger open.
		_ = b.book.HookGone(holdID)
		return CancelledPermissionResponse()
	}

	if verdict != approvals.VerdictAllow {
		return CancelledPermissionResponse()
	}
	// Extra defense-in-depth: never translate allow for a personOnly hold if invariant violated.
	if personOnly {
		return CancelledPermissionResponse()
	}

	optID, ok := selectAllowOption(req.Options)
	if !ok {
		return CancelledPermissionResponse()
	}
	return PermissionResponse{
		Outcome: PermissionOutcome{
			Outcome:  "selected",
			OptionID: optID,
		},
	}
}

func (b *PermissionBridge) isPersonOnly(req PermissionRequest) bool {
	if b.dialect == nil {
		return false
	}
	if b.dialect.IsPersonOnlyPerm != nil && b.dialect.IsPersonOnlyPerm(req) {
		return true
	}
	if b.dialect.ParseQuestion != nil {
		raw, err := marshalPermissionParams(req)
		if err == nil {
			if _, claimed := b.dialect.ParseQuestion("session/request_permission", raw); claimed {
				return true
			}
		}
	}
	return false
}

func selectAllowOption(options []PermissionOption) (string, bool) {
	for _, opt := range options {
		if opt.Kind == "allow_once" && opt.OptionID != "" {
			return opt.OptionID, true
		}
	}
	for _, opt := range options {
		if opt.Kind == "allow_always" && opt.OptionID != "" {
			return opt.OptionID, true
		}
	}
	return "", false
}
