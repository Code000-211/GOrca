//go:build leanoracle

package pool

import (
	"errors"
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toOracleRevokeReason(r RevokeReason) leanoracle.RevokeReason {
	switch r {
	case RevokeTTLExpired:
		return leanoracle.RevokeTTLExpired
	case RevokeWorktreeDraining:
		return leanoracle.RevokeWorktreeDraining
	case RevokeHumanTakeover:
		return leanoracle.RevokeHumanTakeover
	default:
		panic("unexpected revoke reason")
	}
}

func toOraclePageStatus(p Page) leanoracle.PageStatus {
	switch p.Status {
	case PageIdle:
		return leanoracle.PageStatus{Kind: leanoracle.PageIdle}
	case PageLeased:
		return leanoracle.PageStatus{Kind: leanoracle.PageLeased, AgentID: p.AgentID, Token: p.Token}
	case PageClosing:
		return leanoracle.PageStatus{Kind: leanoracle.PageClosing}
	case PageClosed:
		return leanoracle.PageStatus{Kind: leanoracle.PageClosed}
	default:
		panic("unexpected page status")
	}
}

func toOracleState(s State) leanoracle.BrowserState {
	var pages []leanoracle.BrowserPage
	if len(s.Pages) > 0 {
		pages = make([]leanoracle.BrowserPage, len(s.Pages))
		for i, p := range s.Pages {
			pages[i] = leanoracle.BrowserPage{
				ID:         p.ID,
				WorktreeID: p.WorktreeID,
				Status:     toOraclePageStatus(p),
			}
		}
	}
	return leanoracle.BrowserState{
		MaxPages:          s.MaxPages,
		NextToken:         s.NextToken,
		Pages:             pages,
		DialogOpen:        s.DialogOpen,
		QueuedCmds:        s.QueuedCmds,
		InFlightCmd:       s.InFlightCmd,
		AuthorityEpoch:    s.AuthorityEpoch,
		HostGeneration:    s.HostGeneration,
		CookieApprovalGen: s.CookieApprovalGen,
		PartitionRetiring: s.PartitionRetiring,
	}
}

func toOracleAction(a Action) leanoracle.BrowserAction {
	switch a.Kind {
	case ActionOpenPage:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserOpenPage, PageID: a.PageID, WorktreeID: a.WorktreeID}
	case ActionAcquireLease:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserAcquireLease, PageID: a.PageID, AgentID: a.AgentID}
	case ActionComputerUseAct:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserComputerUseAct, PageID: a.PageID, Token: a.Token}
	case ActionReleaseLease:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserReleaseLease, PageID: a.PageID, Token: a.Token}
	case ActionRevokeLease:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserRevokeLease, PageID: a.PageID, Reason: toOracleRevokeReason(a.Reason)}
	case ActionClosePage:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserClosePage, PageID: a.PageID}
	case ActionEnqueueCmd:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserEnqueueCmd, PageID: a.PageID, Token: a.Token}
	case ActionStartNextCmd:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserStartNextCmd}
	case ActionSettleInFlightCmd:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserSettleInFlightCmd}
	case ActionBrowserDialogOpened:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserDialogOpened}
	case ActionDialogResolved:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserDialogResolved}
	case ActionRotateAuthorityEpoch:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserRotateAuthorityEpoch}
	case ActionBumpHostGeneration:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserBumpHostGeneration}
	case ActionRemoteCommand:
		return leanoracle.BrowserAction{
			Kind:       leanoracle.BrowserRemoteCommand,
			PageID:     a.PageID,
			Token:      a.Token,
			Epoch:      a.Epoch,
			Generation: a.Generation,
		}
	case ActionInvalidateCookieApprovals:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserInvalidateCookieApprovals}
	case ActionApplyCookieApproval:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserApplyCookieApproval, ApprovalGen: a.ApprovalGen}
	case ActionBeginPartitionRetirement:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserBeginPartitionRetirement}
	case ActionFinishPartitionRetirement:
		return leanoracle.BrowserAction{Kind: leanoracle.BrowserFinishPartitionRetirement}
	default:
		panic("unexpected action kind")
	}
}

func goErrToOracleCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrPoolExhausted):
		return "poolExhausted"
	case errors.Is(err, ErrPageNotFound):
		return "pageNotFound"
	case errors.Is(err, ErrPageNotIdle):
		return "pageNotIdle"
	case errors.Is(err, ErrNotLeased):
		return "notLeased"
	case errors.Is(err, ErrLeaseRevoked):
		return "leaseRevoked"
	case errors.Is(err, ErrDuplicatePageID):
		return "duplicatePageId"
	case errors.Is(err, ErrDialogOpen):
		return "dialogOpen"
	case errors.Is(err, ErrCmdInFlight):
		return "cmdInFlight"
	case errors.Is(err, ErrQueueEmpty):
		return "queueEmpty"
	case errors.Is(err, ErrNoInFlightCmd):
		return "noInFlightCmd"
	case errors.Is(err, ErrStaleAuthority):
		return "staleAuthority"
	case errors.Is(err, ErrStaleCookieApproval):
		return "staleCookieApproval"
	case errors.Is(err, ErrPartitionRetiring):
		return "partitionRetiring"
	case errors.Is(err, ErrPartitionInUse):
		return "partitionInUse"
	case errors.Is(err, ErrPartitionNotRetiring):
		return "partitionNotRetiring"
	default:
		return "unexpected:" + err.Error()
	}
}

func browserStatesEqual(a, b leanoracle.BrowserState) bool {
	if a.MaxPages != b.MaxPages ||
		a.NextToken != b.NextToken ||
		len(a.Pages) != len(b.Pages) ||
		a.DialogOpen != b.DialogOpen ||
		a.QueuedCmds != b.QueuedCmds ||
		a.InFlightCmd != b.InFlightCmd ||
		a.AuthorityEpoch != b.AuthorityEpoch ||
		a.HostGeneration != b.HostGeneration ||
		a.CookieApprovalGen != b.CookieApprovalGen ||
		a.PartitionRetiring != b.PartitionRetiring {
		return false
	}
	for i := range a.Pages {
		if a.Pages[i] != b.Pages[i] {
			return false
		}
	}
	return true
}

func decodeFuzzAction(data []byte) (Action, int, bool) {
	if len(data) < 1 {
		return Action{}, 0, false
	}
	kind := ActionKind(data[0] % 18)
	b := func(idx int) uint64 {
		if idx < len(data) {
			return uint64(data[idx])
		}
		return 0
	}
	switch kind {
	case ActionOpenPage:
		return Action{Kind: kind, PageID: b(1)%6 + 1, WorktreeID: b(2)%3 + 1}, 3, true
	case ActionAcquireLease:
		return Action{Kind: kind, PageID: b(1)%6 + 1, AgentID: b(2)%4 + 1}, 3, true
	case ActionComputerUseAct, ActionReleaseLease, ActionEnqueueCmd:
		return Action{Kind: kind, PageID: b(1)%6 + 1, Token: b(2) % 8}, 3, true
	case ActionRevokeLease:
		return Action{Kind: kind, PageID: b(1)%6 + 1, Reason: RevokeReason(b(2) % 3)}, 3, true
	case ActionClosePage:
		return Action{Kind: kind, PageID: b(1)%6 + 1}, 2, true
	case ActionStartNextCmd,
		ActionSettleInFlightCmd,
		ActionBrowserDialogOpened,
		ActionDialogResolved,
		ActionRotateAuthorityEpoch,
		ActionBumpHostGeneration,
		ActionInvalidateCookieApprovals,
		ActionBeginPartitionRetirement,
		ActionFinishPartitionRetirement:
		return Action{Kind: kind}, 1, true
	case ActionRemoteCommand:
		return Action{
			Kind:       kind,
			PageID:     b(1)%6 + 1,
			Token:      b(2) % 8,
			Epoch:      b(3)%4 + 1,
			Generation: b(4)%6 + 1,
		}, 5, true
	case ActionApplyCookieApproval:
		return Action{Kind: kind, ApprovalGen: b(1)%6 + 1}, 2, true
	default:
		return Action{}, 1, false
	}
}

func assertOracleStep(t *testing.T, goState State, leanState leanoracle.BrowserState, a Action) (State, leanoracle.BrowserState) {
	t.Helper()
	goNext, goErr := goState.Step(a)
	leanNext, leanCode, err := leanoracle.StepBrowser(leanState, toOracleAction(a))
	if err != nil {
		t.Fatalf("leanoracle.StepBrowser(%+v) transport error: %v", a, err)
	}
	goCode := goErrToOracleCode(goErr)
	if goCode != leanCode {
		t.Fatalf("error mismatch on action %+v:\n  go:   %q (%v)\n  lean: %q\n  state: %+v", a, goCode, goErr, leanCode, goState)
	}
	if goErr != nil {
		return goState, leanState
	}
	if err := goNext.CheckInvariant(); err != nil {
		t.Fatalf("Go invariant violated after %+v: %v (state=%+v)", a, err, goNext)
	}
	if !browserStatesEqual(toOracleState(goNext), leanNext) {
		t.Fatalf("state mismatch on action %+v:\n  go:   %+v\n  lean: %+v", a, toOracleState(goNext), leanNext)
	}
	return goNext, leanNext
}

func TestOracleBrowserPoolWitnesses(t *testing.T) {
	sequences := [][]Action{
		// Witness 1: pool cap, HumanTakeover, stale token, LRU eviction.
		{
			{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10},
			{Kind: ActionOpenPage, PageID: 2, WorktreeID: 10},
			{Kind: ActionAcquireLease, PageID: 1, AgentID: 100},
			{Kind: ActionAcquireLease, PageID: 2, AgentID: 200},
			{Kind: ActionOpenPage, PageID: 3, WorktreeID: 10},
			{Kind: ActionRevokeLease, PageID: 1, Reason: RevokeHumanTakeover},
			{Kind: ActionComputerUseAct, PageID: 1, Token: 1},
			{Kind: ActionOpenPage, PageID: 3, WorktreeID: 10},
		},
		// Witness 2: JS dialog clears queue, blocks enqueue, allows in-flight settle.
		{
			{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10},
			{Kind: ActionAcquireLease, PageID: 1, AgentID: 100},
			{Kind: ActionEnqueueCmd, PageID: 1, Token: 1},
			{Kind: ActionEnqueueCmd, PageID: 1, Token: 1},
			{Kind: ActionStartNextCmd},
			{Kind: ActionBrowserDialogOpened},
			{Kind: ActionEnqueueCmd, PageID: 1, Token: 1},
			{Kind: ActionSettleInFlightCmd},
			{Kind: ActionDialogResolved},
			{Kind: ActionEnqueueCmd, PageID: 1, Token: 1},
		},
		// Witness 3: authority epoch/generation and cookie approval generation fencing.
		{
			{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10},
			{Kind: ActionAcquireLease, PageID: 1, AgentID: 100},
			{Kind: ActionBumpHostGeneration},
			{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 1},
			{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 2},
			{Kind: ActionRotateAuthorityEpoch},
			{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 3},
			{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 2, Generation: 3},
			{Kind: ActionInvalidateCookieApprovals},
			{Kind: ActionApplyCookieApproval, ApprovalGen: 1},
			{Kind: ActionApplyCookieApproval, ApprovalGen: 2},
		},
		// Witness 4: partition retirement gate.
		{
			{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10},
			{Kind: ActionBeginPartitionRetirement},
			{Kind: ActionClosePage, PageID: 1},
			{Kind: ActionBeginPartitionRetirement},
			{Kind: ActionOpenPage, PageID: 2, WorktreeID: 10},
			{Kind: ActionFinishPartitionRetirement},
			{Kind: ActionOpenPage, PageID: 2, WorktreeID: 10},
		},
	}
	for i, seq := range sequences {
		leanState, err := leanoracle.InitBrowser()
		if err != nil {
			t.Fatalf("leanoracle.InitBrowser: %v", err)
		}
		goState := DefaultState()
		if !browserStatesEqual(toOracleState(goState), leanState) {
			t.Fatalf("witness %d init mismatch: go=%+v lean=%+v", i, toOracleState(goState), leanState)
		}
		for _, a := range seq {
			goState, leanState = assertOracleStep(t, goState, leanState, a)
		}
	}
}

func FuzzBrowserPoolOracle(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0, 1, 0, 1, 0, 0, 4, 0, 2, 2, 0, 1, 0, 2, 0})
	f.Add([]byte{0, 0, 0, 1, 0, 0, 6, 0, 1, 7, 9, 6, 0, 1, 8, 10, 6, 0, 1})
	f.Add([]byte{11, 12, 13, 0, 1, 1, 2, 14, 15, 0, 15, 1, 16, 17})

	f.Fuzz(func(t *testing.T, script []byte) {
		leanState, err := leanoracle.InitBrowser()
		if err != nil {
			t.Fatalf("leanoracle.InitBrowser: %v", err)
		}
		goState := DefaultState()
		if !browserStatesEqual(toOracleState(goState), leanState) {
			t.Fatalf("init mismatch: go=%+v lean=%+v", toOracleState(goState), leanState)
		}

		for pos, steps := 0, 0; pos < len(script) && steps < 64; steps++ {
			a, used, ok := decodeFuzzAction(script[pos:])
			if !ok {
				break
			}
			pos += used
			goState, leanState = assertOracleStep(t, goState, leanState, a)
		}
	})
}
