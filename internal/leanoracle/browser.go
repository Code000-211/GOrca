package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// RevokeReason mirrors Orca.BrowserPool.RevokeReason.
type RevokeReason string

const (
	RevokeTTLExpired       RevokeReason = "ttlExpired"
	RevokeWorktreeDraining RevokeReason = "worktreeDraining"
	RevokeHumanTakeover    RevokeReason = "humanTakeover"
)

// PageStatusKind mirrors constructors of Orca.BrowserPool.PageStatus.
type PageStatusKind string

const (
	PageIdle    PageStatusKind = "idle"
	PageLeased  PageStatusKind = "leased"
	PageClosing PageStatusKind = "closing"
	PageClosed  PageStatusKind = "closed"
)

// PageStatus mirrors Orca.BrowserPool.PageStatus.
type PageStatus struct {
	Kind    PageStatusKind `json:"kind"`
	AgentID uint64         `json:"agentId,omitempty"`
	Token   uint64         `json:"token,omitempty"`
}

// BrowserPage mirrors Orca.BrowserPool.Page.
type BrowserPage struct {
	ID         uint64     `json:"id"`
	WorktreeID uint64     `json:"worktreeId"`
	Status     PageStatus `json:"status"`
}

// BrowserState mirrors Orca.BrowserPool.State.
type BrowserState struct {
	MaxPages          uint64        `json:"maxPages"`
	NextToken         uint64        `json:"nextToken"`
	Pages             []BrowserPage `json:"pages"`
	DialogOpen        bool          `json:"dialogOpen"`
	QueuedCmds        uint64        `json:"queuedCmds"`
	InFlightCmd       bool          `json:"inFlightCmd"`
	AuthorityEpoch    uint64        `json:"authorityEpoch"`
	HostGeneration    uint64        `json:"hostGeneration"`
	CookieApprovalGen uint64        `json:"cookieApprovalGen"`
	PartitionRetiring bool          `json:"partitionRetiring"`
}

// BrowserActionKind names constructors of Orca.BrowserPool.Action.
type BrowserActionKind string

const (
	BrowserOpenPage                  BrowserActionKind = "openPage"
	BrowserAcquireLease              BrowserActionKind = "acquireLease"
	BrowserComputerUseAct            BrowserActionKind = "computerUseAct"
	BrowserReleaseLease              BrowserActionKind = "releaseLease"
	BrowserRevokeLease               BrowserActionKind = "revokeLease"
	BrowserClosePage                 BrowserActionKind = "closePage"
	BrowserEnqueueCmd                BrowserActionKind = "enqueueCmd"
	BrowserStartNextCmd              BrowserActionKind = "startNextCmd"
	BrowserSettleInFlightCmd         BrowserActionKind = "settleInFlightCmd"
	BrowserDialogOpened              BrowserActionKind = "browserDialogOpened"
	BrowserDialogResolved            BrowserActionKind = "dialogResolved"
	BrowserRotateAuthorityEpoch      BrowserActionKind = "rotateAuthorityEpoch"
	BrowserBumpHostGeneration        BrowserActionKind = "bumpHostGeneration"
	BrowserRemoteCommand             BrowserActionKind = "remoteCommand"
	BrowserInvalidateCookieApprovals BrowserActionKind = "invalidateCookieApprovals"
	BrowserApplyCookieApproval       BrowserActionKind = "applyCookieApproval"
	BrowserBeginPartitionRetirement  BrowserActionKind = "beginPartitionRetirement"
	BrowserFinishPartitionRetirement BrowserActionKind = "finishPartitionRetirement"
)

// BrowserAction mirrors Orca.BrowserPool.Action.
type BrowserAction struct {
	Kind        BrowserActionKind `json:"kind"`
	PageID      uint64            `json:"pageId,omitempty"`
	WorktreeID  uint64            `json:"worktreeId,omitempty"`
	AgentID     uint64            `json:"agentId,omitempty"`
	Token       uint64            `json:"token,omitempty"`
	Reason      RevokeReason      `json:"reason,omitempty"`
	Epoch       uint64            `json:"epoch,omitempty"`
	Generation  uint64            `json:"generation,omitempty"`
	ApprovalGen uint64            `json:"approvalGen,omitempty"`
}

// EncodeBrowserState encodes s to the canonical Lean oracle wire format.
func EncodeBrowserState(s BrowserState) (string, error) {
	pagesWire := "-"
	if len(s.Pages) > 0 {
		items := make([]string, 0, len(s.Pages))
		for _, p := range s.Pages {
			var st string
			switch p.Status.Kind {
			case PageIdle, PageClosing, PageClosed:
				st = string(p.Status.Kind)
			case PageLeased:
				st = "leased:" + strconv.FormatUint(p.Status.AgentID, 10) + ":" + strconv.FormatUint(p.Status.Token, 10)
			default:
				return "", fmt.Errorf("leanoracle: invalid page status %q", p.Status.Kind)
			}
			items = append(items, strconv.FormatUint(p.ID, 10)+","+strconv.FormatUint(p.WorktreeID, 10)+","+st)
		}
		pagesWire = strings.Join(items, ";")
	}
	return strings.Join([]string{
		strconv.FormatUint(s.MaxPages, 10),
		strconv.FormatUint(s.NextToken, 10),
		pagesWire,
		encBool(s.DialogOpen),
		strconv.FormatUint(s.QueuedCmds, 10),
		encBool(s.InFlightCmd),
		strconv.FormatUint(s.AuthorityEpoch, 10),
		strconv.FormatUint(s.HostGeneration, 10),
		strconv.FormatUint(s.CookieApprovalGen, 10),
		encBool(s.PartitionRetiring),
	}, "|"), nil
}

// DecodeBrowserState parses the canonical Lean oracle wire format.
func DecodeBrowserState(wire string) (BrowserState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 10 {
		return BrowserState{}, fmt.Errorf("leanoracle: invalid browser state %q", wire)
	}
	var s BrowserState
	var err error
	if s.MaxPages, err = decUint(parts[0]); err != nil {
		return BrowserState{}, err
	}
	if s.NextToken, err = decUint(parts[1]); err != nil {
		return BrowserState{}, err
	}
	if parts[2] != "-" {
		rawPages := strings.Split(parts[2], ";")
		s.Pages = make([]BrowserPage, 0, len(rawPages))
		for _, rp := range rawPages {
			fields := strings.Split(rp, ",")
			if len(fields) != 3 {
				return BrowserState{}, fmt.Errorf("leanoracle: invalid browser page %q", rp)
			}
			pid, err := decUint(fields[0])
			if err != nil {
				return BrowserState{}, err
			}
			wtID, err := decUint(fields[1])
			if err != nil {
				return BrowserState{}, err
			}
			sp := strings.Split(fields[2], ":")
			var st PageStatus
			switch sp[0] {
			case "idle", "closing", "closed":
				if len(sp) != 1 {
					return BrowserState{}, fmt.Errorf("leanoracle: invalid page status %q", fields[2])
				}
				st = PageStatus{Kind: PageStatusKind(sp[0])}
			case "leased":
				if len(sp) != 3 {
					return BrowserState{}, fmt.Errorf("leanoracle: invalid leased status %q", fields[2])
				}
				ag, err := decUint(sp[1])
				if err != nil {
					return BrowserState{}, err
				}
				tok, err := decUint(sp[2])
				if err != nil {
					return BrowserState{}, err
				}
				st = PageStatus{Kind: PageLeased, AgentID: ag, Token: tok}
			default:
				return BrowserState{}, fmt.Errorf("leanoracle: invalid page status %q", fields[2])
			}
			s.Pages = append(s.Pages, BrowserPage{ID: pid, WorktreeID: wtID, Status: st})
		}
	}
	if s.DialogOpen, err = decBool(parts[3]); err != nil {
		return BrowserState{}, err
	}
	if s.QueuedCmds, err = decUint(parts[4]); err != nil {
		return BrowserState{}, err
	}
	if s.InFlightCmd, err = decBool(parts[5]); err != nil {
		return BrowserState{}, err
	}
	if s.AuthorityEpoch, err = decUint(parts[6]); err != nil {
		return BrowserState{}, err
	}
	if s.HostGeneration, err = decUint(parts[7]); err != nil {
		return BrowserState{}, err
	}
	if s.CookieApprovalGen, err = decUint(parts[8]); err != nil {
		return BrowserState{}, err
	}
	if s.PartitionRetiring, err = decBool(parts[9]); err != nil {
		return BrowserState{}, err
	}
	return s, nil
}

// EncodeBrowserAction encodes a to the canonical Lean oracle wire format.
func EncodeBrowserAction(a BrowserAction) (string, error) {
	switch a.Kind {
	case BrowserOpenPage:
		return string(a.Kind) + "|" + strconv.FormatUint(a.PageID, 10) + "|" + strconv.FormatUint(a.WorktreeID, 10), nil
	case BrowserAcquireLease:
		return string(a.Kind) + "|" + strconv.FormatUint(a.PageID, 10) + "|" + strconv.FormatUint(a.AgentID, 10), nil
	case BrowserComputerUseAct, BrowserReleaseLease, BrowserEnqueueCmd:
		return string(a.Kind) + "|" + strconv.FormatUint(a.PageID, 10) + "|" + strconv.FormatUint(a.Token, 10), nil
	case BrowserRevokeLease:
		switch a.Reason {
		case RevokeTTLExpired, RevokeWorktreeDraining, RevokeHumanTakeover:
			return string(a.Kind) + "|" + strconv.FormatUint(a.PageID, 10) + "|" + string(a.Reason), nil
		default:
			return "", fmt.Errorf("leanoracle: invalid revoke reason %q", a.Reason)
		}
	case BrowserClosePage:
		return string(a.Kind) + "|" + strconv.FormatUint(a.PageID, 10), nil
	case BrowserStartNextCmd,
		BrowserSettleInFlightCmd,
		BrowserDialogOpened,
		BrowserDialogResolved,
		BrowserRotateAuthorityEpoch,
		BrowserBumpHostGeneration,
		BrowserInvalidateCookieApprovals,
		BrowserBeginPartitionRetirement,
		BrowserFinishPartitionRetirement:
		return string(a.Kind), nil
	case BrowserRemoteCommand:
		return string(a.Kind) + "|" + strconv.FormatUint(a.PageID, 10) + "|" +
			strconv.FormatUint(a.Token, 10) + "|" + strconv.FormatUint(a.Epoch, 10) + "|" +
			strconv.FormatUint(a.Generation, 10), nil
	case BrowserApplyCookieApproval:
		return string(a.Kind) + "|" + strconv.FormatUint(a.ApprovalGen, 10), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid browser action kind %q", a.Kind)
	}
}

// InitBrowser returns Orca.BrowserPool.init from the Lean oracle.
func InitBrowser() (BrowserState, error) {
	wire, err := callInit(modBrowser)
	if err != nil {
		return BrowserState{}, err
	}
	return DecodeBrowserState(wire)
}

// StepBrowser executes Orca.BrowserPool.step in the Lean oracle.
func StepBrowser(s BrowserState, a BrowserAction) (next BrowserState, errCode string, err error) {
	swIn, err := EncodeBrowserState(s)
	if err != nil {
		return BrowserState{}, "", err
	}
	aw, err := EncodeBrowserAction(a)
	if err != nil {
		return BrowserState{}, "", err
	}
	resp, err := callStep(modBrowser, swIn, aw)
	if err != nil {
		return BrowserState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return BrowserState{}, code, err
	}
	next, err = DecodeBrowserState(sw)
	return next, "", err
}

// OracleBrowser wraps the BrowserPool oracle as a method receiver.
type OracleBrowser struct{}

func (OracleBrowser) Init() (BrowserState, error) { return InitBrowser() }
func (OracleBrowser) Step(s BrowserState, a BrowserAction) (BrowserState, string, error) {
	return StepBrowser(s, a)
}
