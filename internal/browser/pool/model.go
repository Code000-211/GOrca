package pool

import (
	"errors"
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// DefaultMaxPages matches Orca.BrowserPool.init.maxPages.
const DefaultMaxPages = 2

// RevokeReason mirrors Orca.BrowserPool.RevokeReason.
type RevokeReason uint8

const (
	RevokeTTLExpired RevokeReason = iota
	RevokeWorktreeDraining
	RevokeHumanTakeover
)

// String returns the canonical Lean constructor name for r.
func (r RevokeReason) String() string {
	switch r {
	case RevokeTTLExpired:
		return "ttlExpired"
	case RevokeWorktreeDraining:
		return "worktreeDraining"
	case RevokeHumanTakeover:
		return "humanTakeover"
	default:
		return fmt.Sprintf("RevokeReason(%d)", r)
	}
}

// PageStatusKind mirrors the constructors of Orca.BrowserPool.PageStatus.
type PageStatusKind uint8

const (
	PageIdle PageStatusKind = iota
	PageLeased
	PageClosing
	PageClosed
)

// IsActive reports whether a page counts against MaxPages (true except PageClosed).
func (k PageStatusKind) IsActive() bool {
	return k != PageClosed
}

// IsIdle reports whether a page is eligible for lease acquisition or LRU eviction.
func (k PageStatusKind) IsIdle() bool {
	return k == PageIdle
}

// String returns the canonical Lean constructor name for k.
func (k PageStatusKind) String() string {
	switch k {
	case PageIdle:
		return "idle"
	case PageLeased:
		return "leased"
	case PageClosing:
		return "closing"
	case PageClosed:
		return "closed"
	default:
		return fmt.Sprintf("PageStatusKind(%d)", k)
	}
}

// Page mirrors Orca.BrowserPool.Page. AgentID and Token are populated iff Status == PageLeased.
type Page struct {
	ID         uint64
	WorktreeID uint64
	Status     PageStatusKind
	AgentID    uint64
	Token      uint64
}

// ActionKind enumerates all 18 constructors of Orca.BrowserPool.Action.
type ActionKind uint8

const (
	ActionOpenPage ActionKind = iota
	ActionAcquireLease
	ActionComputerUseAct
	ActionReleaseLease
	ActionRevokeLease
	ActionClosePage
	ActionEnqueueCmd
	ActionStartNextCmd
	ActionSettleInFlightCmd
	ActionBrowserDialogOpened
	ActionDialogResolved
	ActionRotateAuthorityEpoch
	ActionBumpHostGeneration
	ActionRemoteCommand
	ActionInvalidateCookieApprovals
	ActionApplyCookieApproval
	ActionBeginPartitionRetirement
	ActionFinishPartitionRetirement
)

// Action mirrors Orca.BrowserPool.Action.
type Action struct {
	Kind        ActionKind
	PageID      uint64
	WorktreeID  uint64
	AgentID     uint64
	Token       uint64
	Reason      RevokeReason
	Epoch       uint64
	Generation  uint64
	ApprovalGen uint64
}

// Sentinel errors matching Orca.BrowserPool.Err 1:1. Errors that map to a
// shared Protocol v3 contract error wrap or alias the contracts sentinel so
// errors.Is works across both package and contract boundaries.
var (
	ErrPoolExhausted        = contracts.ErrPoolExhausted
	ErrPageNotFound         = errors.New("page_not_found")
	ErrPageNotIdle          = errors.New("page_not_idle")
	ErrNotLeased            = errors.New("not_leased")
	ErrLeaseRevoked         = fmt.Errorf("%w: lease_revoked", contracts.ErrLeaseStale)
	ErrDuplicatePageID      = errors.New("duplicate_page_id")
	ErrDialogOpen           = contracts.ErrDialogOpen
	ErrCmdInFlight          = errors.New("cmd_in_flight")
	ErrQueueEmpty           = errors.New("queue_empty")
	ErrNoInFlightCmd        = errors.New("no_in_flight_cmd")
	ErrStaleAuthority       = fmt.Errorf("%w: stale_authority", contracts.ErrAuthorityStale)
	ErrStaleCookieApproval  = errors.New("stale_cookie_approval")
	ErrPartitionRetiring    = contracts.ErrPartitionRetiring
	ErrPartitionInUse       = errors.New("partition_in_use")
	ErrPartitionNotRetiring = errors.New("partition_not_retiring")
	ErrInvalidParams        = contracts.ErrInvalidParams
)

// State is the exact Go mirror of Orca.BrowserPool.State.
type State struct {
	MaxPages          uint64
	NextToken         uint64
	Pages             []Page
	DialogOpen        bool
	QueuedCmds        uint64
	InFlightCmd       bool
	AuthorityEpoch    uint64
	HostGeneration    uint64
	CookieApprovalGen uint64
	PartitionRetiring bool
}

// NewState initializes a State matching Orca.BrowserPool.init with the given maxPages.
// Passing maxPages <= 0 stores MaxPages = 0 so CheckInvariant fails closed.
func NewState(maxPages int) State {
	var mp uint64
	if maxPages > 0 {
		mp = uint64(maxPages)
	}
	return State{
		MaxPages:          mp,
		NextToken:         1,
		AuthorityEpoch:    1,
		HostGeneration:    1,
		CookieApprovalGen: 1,
	}
}

// DefaultState returns the exact Orca.BrowserPool.init state (maxPages = 2).
func DefaultState() State {
	return NewState(DefaultMaxPages)
}

// Clone returns a deep copy of s with an independent Pages slice.
func (s State) Clone() State {
	out := s
	if len(s.Pages) > 0 {
		out.Pages = make([]Page, len(s.Pages))
		copy(out.Pages, s.Pages)
	} else {
		out.Pages = nil
	}
	return out
}

func countActive(pages []Page) int {
	n := 0
	for i := range pages {
		if pages[i].Status.IsActive() {
			n++
		}
	}
	return n
}

func hasIdle(pages []Page) bool {
	for i := range pages {
		if pages[i].Status.IsIdle() {
			return true
		}
	}
	return false
}

func findPage(pages []Page, pid uint64) (int, bool) {
	for i := range pages {
		if pages[i].ID == pid {
			return i, true
		}
	}
	return -1, false
}

// evictFirstIdle returns a copy of pages with the oldest (first) PageIdle entry
// marked PageClosed. It never modifies PageLeased, PageClosing, or PageClosed pages.
func evictFirstIdle(pages []Page) []Page {
	out := make([]Page, len(pages))
	copy(out, pages)
	for i := range out {
		if out[i].Status.IsIdle() {
			out[i].Status = PageClosed
			out[i].AgentID = 0
			out[i].Token = 0
			break
		}
	}
	return out
}

// setPageStatus returns a copy of pages with the first page matching pid updated.
func setPageStatus(pages []Page, pid uint64, st PageStatusKind, agentID, token uint64) []Page {
	out := make([]Page, len(pages))
	copy(out, pages)
	for i := range out {
		if out[i].ID == pid {
			out[i].Status = st
			if st == PageLeased {
				out[i].AgentID = agentID
				out[i].Token = token
			} else {
				out[i].AgentID = 0
				out[i].Token = 0
			}
			break
		}
	}
	return out
}

func allTokensLt(bound uint64, pages []Page) bool {
	for i := range pages {
		if pages[i].Status == PageLeased && pages[i].Token >= bound {
			return false
		}
	}
	return true
}

// CheckInvariant checks all 8 conjuncts of Orca.BrowserPool.invariant.
func (s State) CheckInvariant() error {
	if s.MaxPages == 0 {
		return errors.New("browser pool invariant: maxPages must be > 0")
	}
	if active := uint64(countActive(s.Pages)); active > s.MaxPages {
		return fmt.Errorf("browser pool invariant: countActive(%d) > maxPages(%d)", active, s.MaxPages)
	}
	if !allTokensLt(s.NextToken, s.Pages) {
		return fmt.Errorf("browser pool invariant: active lease token >= nextToken(%d)", s.NextToken)
	}
	if s.DialogOpen && s.QueuedCmds != 0 {
		return fmt.Errorf("browser pool invariant: dialogOpen with queuedCmds=%d", s.QueuedCmds)
	}
	if s.AuthorityEpoch == 0 {
		return errors.New("browser pool invariant: authorityEpoch must be > 0")
	}
	if s.HostGeneration == 0 {
		return errors.New("browser pool invariant: hostGeneration must be > 0")
	}
	if s.CookieApprovalGen == 0 {
		return errors.New("browser pool invariant: cookieApprovalGen must be > 0")
	}
	if s.PartitionRetiring && countActive(s.Pages) != 0 {
		return fmt.Errorf("browser pool invariant: partitionRetiring with countActive=%d", countActive(s.Pages))
	}
	return nil
}

// Step executes one pure transition matching Orca.BrowserPool.step 1:1.
// On error, s is never mutated and the returned State equals s.Clone() (or zero value).
func (s State) Step(a Action) (State, error) {
	switch a.Kind {
	case ActionOpenPage:
		if s.PartitionRetiring {
			return s, ErrPartitionRetiring
		}
		if _, found := findPage(s.Pages, a.PageID); found {
			return s, ErrDuplicatePageID
		}
		next := s.Clone()
		newPage := Page{ID: a.PageID, WorktreeID: a.WorktreeID, Status: PageIdle}
		if uint64(countActive(s.Pages)) < s.MaxPages {
			next.Pages = append(next.Pages, newPage)
			return next, nil
		}
		if hasIdle(s.Pages) {
			next.Pages = append(evictFirstIdle(s.Pages), newPage)
			return next, nil
		}
		return s, ErrPoolExhausted

	case ActionAcquireLease:
		idx, found := findPage(s.Pages, a.PageID)
		if !found {
			return s, ErrPageNotFound
		}
		if s.Pages[idx].Status != PageIdle {
			return s, ErrPageNotIdle
		}
		next := s.Clone()
		next.Pages = setPageStatus(s.Pages, a.PageID, PageLeased, a.AgentID, s.NextToken)
		next.NextToken = s.NextToken + 1
		return next, nil

	case ActionComputerUseAct:
		idx, found := findPage(s.Pages, a.PageID)
		if !found {
			return s, ErrPageNotFound
		}
		p := s.Pages[idx]
		if p.Status == PageLeased && a.Token == p.Token {
			return s.Clone(), nil
		}
		return s, ErrLeaseRevoked

	case ActionReleaseLease:
		idx, found := findPage(s.Pages, a.PageID)
		if !found {
			return s, ErrPageNotFound
		}
		p := s.Pages[idx]
		if p.Status != PageLeased {
			return s, ErrNotLeased
		}
		if a.Token != p.Token {
			return s, ErrLeaseRevoked
		}
		next := s.Clone()
		next.Pages = setPageStatus(s.Pages, a.PageID, PageIdle, 0, 0)
		return next, nil

	case ActionRevokeLease:
		idx, found := findPage(s.Pages, a.PageID)
		if !found {
			return s, ErrPageNotFound
		}
		if s.Pages[idx].Status != PageLeased {
			return s, ErrNotLeased
		}
		var target PageStatusKind
		switch a.Reason {
		case RevokeWorktreeDraining:
			target = PageClosing
		case RevokeTTLExpired, RevokeHumanTakeover:
			target = PageIdle
		default:
			return s, ErrInvalidParams
		}
		next := s.Clone()
		next.Pages = setPageStatus(s.Pages, a.PageID, target, 0, 0)
		return next, nil

	case ActionClosePage:
		idx, found := findPage(s.Pages, a.PageID)
		if !found {
			return s, ErrPageNotFound
		}
		switch s.Pages[idx].Status {
		case PageIdle, PageClosing:
			next := s.Clone()
			next.Pages = setPageStatus(s.Pages, a.PageID, PageClosed, 0, 0)
			return next, nil
		case PageClosed:
			return s.Clone(), nil
		case PageLeased:
			return s, ErrPageNotIdle
		default:
			return s, ErrInvalidParams
		}

	case ActionEnqueueCmd:
		if s.DialogOpen {
			return s, ErrDialogOpen
		}
		idx, found := findPage(s.Pages, a.PageID)
		if !found {
			return s, ErrPageNotFound
		}
		p := s.Pages[idx]
		if p.Status == PageLeased && a.Token == p.Token {
			next := s.Clone()
			next.QueuedCmds = s.QueuedCmds + 1
			return next, nil
		}
		return s, ErrLeaseRevoked

	case ActionStartNextCmd:
		if s.DialogOpen {
			return s, ErrDialogOpen
		}
		if s.InFlightCmd {
			return s, ErrCmdInFlight
		}
		if s.QueuedCmds == 0 {
			return s, ErrQueueEmpty
		}
		next := s.Clone()
		next.QueuedCmds = s.QueuedCmds - 1
		next.InFlightCmd = true
		return next, nil

	case ActionSettleInFlightCmd:
		// Allowed even while dialogOpen == true so an already-running command settles cleanly.
		if !s.InFlightCmd {
			return s, ErrNoInFlightCmd
		}
		next := s.Clone()
		next.InFlightCmd = false
		return next, nil

	case ActionBrowserDialogOpened:
		// Atomically clears queuedCmds while preserving inFlightCmd.
		next := s.Clone()
		next.DialogOpen = true
		next.QueuedCmds = 0
		return next, nil

	case ActionDialogResolved:
		next := s.Clone()
		next.DialogOpen = false
		return next, nil

	case ActionRotateAuthorityEpoch:
		next := s.Clone()
		next.AuthorityEpoch = s.AuthorityEpoch + 1
		next.HostGeneration = s.HostGeneration + 1
		return next, nil

	case ActionBumpHostGeneration:
		next := s.Clone()
		next.HostGeneration = s.HostGeneration + 1
		return next, nil

	case ActionRemoteCommand:
		if a.Epoch != s.AuthorityEpoch || a.Generation != s.HostGeneration {
			return s, ErrStaleAuthority
		}
		if s.DialogOpen {
			return s, ErrDialogOpen
		}
		idx, found := findPage(s.Pages, a.PageID)
		if !found {
			return s, ErrPageNotFound
		}
		p := s.Pages[idx]
		if p.Status == PageLeased && a.Token == p.Token {
			return s.Clone(), nil
		}
		return s, ErrLeaseRevoked

	case ActionInvalidateCookieApprovals:
		next := s.Clone()
		next.CookieApprovalGen = s.CookieApprovalGen + 1
		return next, nil

	case ActionApplyCookieApproval:
		if a.ApprovalGen == s.CookieApprovalGen {
			return s.Clone(), nil
		}
		return s, ErrStaleCookieApproval

	case ActionBeginPartitionRetirement:
		if countActive(s.Pages) > 0 {
			return s, ErrPartitionInUse
		}
		next := s.Clone()
		next.PartitionRetiring = true
		return next, nil

	case ActionFinishPartitionRetirement:
		if !s.PartitionRetiring {
			return s, ErrPartitionNotRetiring
		}
		next := s.Clone()
		next.PartitionRetiring = false
		return next, nil

	default:
		return s, ErrInvalidParams
	}
}
