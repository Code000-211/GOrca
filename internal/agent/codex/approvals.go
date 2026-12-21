package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// Known server-initiated approval request methods emitted by codex app-server.
const (
	MethodExecCommandApproval   = "execCommand"
	MethodApplyPatchApproval    = "applyPatch"
	MethodCommandReqApproval    = "item/commandExecution/requestApproval"
	MethodFileChangeReqApproval = "item/fileChange/requestApproval"
	MethodFilePermission        = "filePermission"
	MethodNetworkPermission     = "networkPermission"
	MethodPermissionRequest     = "permissionRequest"
)

// ApprovalDecisionPrompt describes one server-initiated Codex approval request.
type ApprovalDecisionPrompt struct {
	HoldID      string
	RequestID   any
	Method      string
	WorkerKey   string
	Incarnation uint64
	PersonOnly  bool
	Params      json.RawMessage
}

// ApprovalOutcome carries the settled decision and wire payload returned to Codex.
type ApprovalOutcome struct {
	HoldID   string
	Verdict  approvals.Verdict
	Decision string // "accept" or "decline"
	Approved bool
	Err      error
}

// ApprovalPrompter is invoked asynchronously when a hold is registered so UI or
// policy handlers can resolve it via the ApprovalBook. Returning a non-nil error
// causes immediate fail-closed settlement to deny.
type ApprovalPrompter func(ctx context.Context, prompt ApprovalDecisionPrompt) error

// ApprovalRouter delegates every Codex approval server-request exclusively to
// the Lean-verified internal/agent/approvals ApprovalBook and PermissionHold.
//
// Lock order: ApprovalRouter holds no locks across ApprovalBook calls or I/O.
// Every error, disconnect, timeout, stale incarnation, or quit fails closed to deny.
type ApprovalRouter struct {
	book     *approvals.ApprovalBook
	budget   time.Duration
	prompter ApprovalPrompter

	mu          sync.Mutex
	workerKey   string
	incarnation uint64
	seq         uint64
	activeHolds map[string]struct{}
}

// NewApprovalRouter constructs an ApprovalRouter backed by book.
// If book is nil, a fresh approvals.ApprovalBook is allocated.
// If budget <= 0, the formal HoldBudgetMs (122s) is used.
func NewApprovalRouter(book *approvals.ApprovalBook, workerKey string, incarnation uint64, budget time.Duration, prompter ApprovalPrompter) *ApprovalRouter {
	if book == nil {
		book = approvals.NewApprovalBook()
	}
	if budget <= 0 {
		budget = time.Duration(approvals.HoldBudgetMs) * time.Millisecond
	}
	return &ApprovalRouter{
		book:        book,
		budget:      budget,
		prompter:    prompter,
		workerKey:   workerKey,
		incarnation: incarnation,
		activeHolds: make(map[string]struct{}),
	}
}

// IsApprovalMethod reports whether method is a Codex approval server-request.
func IsApprovalMethod(method string) bool {
	switch method {
	case MethodExecCommandApproval,
		MethodApplyPatchApproval,
		MethodCommandReqApproval,
		MethodFileChangeReqApproval,
		MethodFilePermission,
		MethodNetworkPermission,
		MethodPermissionRequest:
		return true
	default:
		return false
	}
}

// Book returns the underlying ApprovalBook.
func (r *ApprovalRouter) Book() *approvals.ApprovalBook {
	return r.book
}

// Incarnation returns the currently bound process incarnation.
func (r *ApprovalRouter) Incarnation() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.incarnation
}

// AdvanceIncarnation advances the process incarnation and fences all prior holds
// for this router's workerKey in ApprovalBook.
func (r *ApprovalRouter) AdvanceIncarnation() uint64 {
	r.mu.Lock()
	r.incarnation++
	next := r.incarnation
	wk := r.workerKey
	r.mu.Unlock()
	if wk != "" {
		r.book.MarkRestarted(wk)
	}
	return next
}

// SettleAnswer answers holdID with verdict while checking process incarnation.
// Returns the effective verdict, failing closed to VerdictDeny on any error.
func (r *ApprovalRouter) SettleAnswer(holdID string, incarnation uint64, verdict approvals.Verdict) (approvals.Verdict, error) {
	if !r.book.StillBound(holdID, incarnation) {
		return approvals.VerdictDeny, approvals.ErrBindingStale
	}
	if err := r.book.Answer(holdID, incarnation, verdict); err != nil {
		return approvals.VerdictDeny, err
	}
	return verdict, nil
}

// HandleServerRequest registers a PermissionHold, notifies the prompter (if set),
// waits for settlement or context cancellation / budget timeout, and always returns
// a fail-closed ApprovalOutcome.
func (r *ApprovalRouter) HandleServerRequest(ctx context.Context, req ServerRequest) ApprovalOutcome {
	if !IsApprovalMethod(req.Method) {
		return deniedOutcome("", fmt.Errorf("%w: unrecognized approval method %q", contracts.ErrInvalidParams, req.Method))
	}

	personOnly := detectPersonOnly(req.Params)
	r.mu.Lock()
	r.seq++
	holdID := fmt.Sprintf("codex:%v:%d", req.ID, r.seq)
	wk := r.workerKey
	inc := r.incarnation
	r.activeHolds[holdID] = struct{}{}
	r.mu.Unlock()

	defer func() {
		r.mu.Lock()
		delete(r.activeHolds, holdID)
		r.mu.Unlock()
	}()

	hold, err := r.book.RegisterForWorker(wk, holdID, inc)
	if err != nil {
		return deniedOutcome(holdID, err)
	}
	if personOnly {
		if err := hold.MarkPersonOnly(); err != nil {
			_ = r.book.HookGone(holdID)
			return deniedOutcome(holdID, err)
		}
	}

	cancelTimer := hold.StartBudgetTimerAfter(r.budget)
	defer cancelTimer()

	prompt := ApprovalDecisionPrompt{
		HoldID:      holdID,
		RequestID:   req.ID,
		Method:      req.Method,
		WorkerKey:   wk,
		Incarnation: inc,
		PersonOnly:  personOnly,
		Params:      req.Params,
	}

	if r.prompter == nil {
		// Fail closed immediately when no approval handler is wired.
		_ = r.book.HookGone(holdID)
		return deniedOutcome(holdID, fmt.Errorf("%w: no approval prompter configured", ErrApprovalDenied))
	}

	if err := r.prompter(ctx, prompt); err != nil {
		_ = r.book.HookGone(holdID)
		return deniedOutcome(holdID, err)
	}

	// Wait for the hold to settle or ctx to cancel (disconnect/timeout).
	verdict := hold.Wait(ctx)
	if !hold.State().Replied {
		// Context ended before settlement: settle fail-closed as HookGone.
		_ = r.book.HookGone(holdID)
		return deniedOutcome(holdID, ctx.Err())
	}
	if !r.book.StillBound(holdID, inc) {
		return deniedOutcome(holdID, approvals.ErrBindingStale)
	}
	effective := hold.EffectiveDecision()
	if verdict != approvals.VerdictAllow || effective != approvals.VerdictAllow {
		return ApprovalOutcome{
			HoldID:   holdID,
			Verdict:  approvals.VerdictDeny,
			Decision: "decline",
			Approved: false,
		}
	}
	return ApprovalOutcome{
		HoldID:   holdID,
		Verdict:  approvals.VerdictAllow,
		Decision: "accept",
		Approved: true,
	}
}

// DisconnectAll settles every currently active hold tracked by this router
// fail-closed via ApprovalBook.HookGone.
func (r *ApprovalRouter) DisconnectAll() int {
	r.mu.Lock()
	ids := make([]string, 0, len(r.activeHolds))
	for id := range r.activeHolds {
		ids = append(ids, id)
	}
	r.mu.Unlock()
	cancelled := 0
	for _, id := range ids {
		if err := r.book.HookGone(id); err == nil {
			cancelled++
		}
	}
	return cancelled
}

// ResponsePayload converts an ApprovalOutcome into the wire JSON-RPC result
// expected by codex app-server for the given method.
func (o ApprovalOutcome) ResponsePayload(method string) map[string]any {
	decision := "decline"
	approved := false
	if o.Verdict == approvals.VerdictAllow && o.Approved && o.Err == nil {
		decision = "accept"
		approved = true
	}
	switch method {
	case MethodExecCommandApproval, MethodApplyPatchApproval:
		return map[string]any{
			"decision": map[bool]string{true: "approved", false: "denied"}[approved],
			"approved": approved,
		}
	default:
		return map[string]any{
			"decision": decision,
		}
	}
}

func deniedOutcome(holdID string, err error) ApprovalOutcome {
	if err == nil {
		err = ErrApprovalDenied
	}
	return ApprovalOutcome{
		HoldID:   holdID,
		Verdict:  approvals.VerdictDeny,
		Decision: "decline",
		Approved: false,
		Err:      err,
	}
}

func detectPersonOnly(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var m struct {
		PersonOnly bool `json:"personOnly"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return false
	}
	return m.PersonOnly
}

// IsStaleApprovalError reports whether err is a stale binding error.
func IsStaleApprovalError(err error) bool {
	return errors.Is(err, approvals.ErrBindingStale)
}
