package fs

import (
	"context"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// CleanupReason records why a worktree was selected or skipped during cleanup evaluation.
type CleanupReason string

const (
	ReasonEligible               CleanupReason = "eligible"
	ReasonRulesDisabled          CleanupReason = "rules_disabled"
	ReasonStatusNotActive        CleanupReason = "status_not_active"
	ReasonProtectedPinned        CleanupReason = "protected_pinned"
	ReasonProtectedMainWorktree  CleanupReason = "protected_main_worktree"
	ReasonExplicitlyExcluded     CleanupReason = "explicitly_excluded"
	ReasonActiveHold             CleanupReason = "active_hold"
	ReasonLivePtys               CleanupReason = "live_ptys"
	ReasonLiveBrowsers           CleanupReason = "live_browsers"
	ReasonLiveStructuredSessions CleanupReason = "live_structured_sessions"
	ReasonDirtyWorktree          CleanupReason = "dirty_worktree"
	ReasonUnmergedBranch         CleanupReason = "unmerged_branch"
	ReasonBelowMinAge            CleanupReason = "below_min_age"
	ReasonMaxRemovalsReached     CleanupReason = "max_removals_reached"
)

// CleanupRules defines eligibility and safety exclusions for automated worktree cleanup.
type CleanupRules struct {
	Enabled            bool
	MinAge             time.Duration
	DeleteBranch       bool
	SkipDirty          bool
	SkipUnmerged       bool
	ExcludeWorktreeIDs map[string]struct{}
	MaxRemovalsPerRun  int
}

// CleanupCandidate combines a worktree lifecycle snapshot with evidence fields.
type CleanupCandidate struct {
	Record         contracts.WorktreeRecord
	LastActivityAt time.Time
	Dirty          bool
	Unmerged       bool
	ActiveHolds    []string
	SizeBytes      int64
}

// CleanupDecision is the deterministic rule evaluation outcome for one worktree.
type CleanupDecision struct {
	WorktreeID       string
	Path             string
	Branch           string
	Eligible         bool
	Reason           CleanupReason
	BlockingHolds    []string
	Age              time.Duration
	EstimatedBytes   int64
	SuggestedRequest contracts.WorktreeDeleteRequest
}

// CleanupPreview summarizes a dry-run evaluation without deleting anything.
type CleanupPreview struct {
	EvaluatedAt             time.Time
	Decisions               []CleanupDecision
	EligibleCount           int
	SkippedCount            int
	EstimatedReclaimedBytes int64
}

// CleanupOutcome captures the result of delegating one eligible deletion to WorktreeManager.
type CleanupOutcome struct {
	WorktreeID string
	Removed    bool
	Finalized  bool
	Error      error
}

// CleanupReport summarizes an executed cleanup run.
type CleanupReport struct {
	Preview  CleanupPreview
	Outcomes []CleanupOutcome
	Removed  int
	Failed   int
}

// EvaluateCleanup evaluates cleanup rules deterministically against candidates.
func EvaluateCleanup(rules CleanupRules, now time.Time, candidates []CleanupCandidate) CleanupPreview {
	preview := CleanupPreview{
		EvaluatedAt: now,
		Decisions:   make([]CleanupDecision, 0, len(candidates)),
	}
	selected := 0

	for _, c := range candidates {
		age := time.Duration(0)
		if !c.LastActivityAt.IsZero() && now.After(c.LastActivityAt) {
			age = now.Sub(c.LastActivityAt)
		}
		d := CleanupDecision{
			WorktreeID:     c.Record.ID,
			Path:           c.Record.Path,
			Branch:         c.Record.Branch,
			Age:            age,
			EstimatedBytes: c.SizeBytes,
			SuggestedRequest: contracts.WorktreeDeleteRequest{
				WorktreeID:   c.Record.ID,
				DeleteBranch: rules.DeleteBranch,
			},
		}

		switch {
		case !rules.Enabled:
			d.Reason = ReasonRulesDisabled
		case c.Record.Status != contracts.WorktreeActive:
			d.Reason = ReasonStatusNotActive
		case c.Record.IsPinned:
			d.Reason = ReasonProtectedPinned
		case c.Record.IsMainWorktree:
			d.Reason = ReasonProtectedMainWorktree
		case isExcludedID(rules.ExcludeWorktreeIDs, c.Record.ID):
			d.Reason = ReasonExplicitlyExcluded
		case len(c.ActiveHolds) > 0:
			d.Reason = ReasonActiveHold
			d.BlockingHolds = append([]string(nil), c.ActiveHolds...)
		case c.Record.LivePtys > 0:
			d.Reason = ReasonLivePtys
		case c.Record.LiveBrowsers > 0:
			d.Reason = ReasonLiveBrowsers
		case c.Record.StructuredSessionsLive > 0:
			d.Reason = ReasonLiveStructuredSessions
		case rules.SkipDirty && c.Dirty:
			d.Reason = ReasonDirtyWorktree
		case rules.SkipUnmerged && c.Unmerged:
			d.Reason = ReasonUnmergedBranch
		case rules.MinAge > 0 && age < rules.MinAge:
			d.Reason = ReasonBelowMinAge
		case rules.MaxRemovalsPerRun > 0 && selected >= rules.MaxRemovalsPerRun:
			d.Reason = ReasonMaxRemovalsReached
		default:
			d.Eligible = true
			d.Reason = ReasonEligible
			selected++
		}

		if d.Eligible {
			preview.EligibleCount++
			preview.EstimatedReclaimedBytes += d.EstimatedBytes
		} else {
			preview.SkippedCount++
		}
		preview.Decisions = append(preview.Decisions, d)
	}
	return preview
}

func isExcludedID(set map[string]struct{}, id string) bool {
	if len(set) == 0 {
		return false
	}
	_, ok := set[id]
	return ok
}

// CleanupRunner evaluates rules and delegates deletions strictly to contracts.WorktreeManager.
type CleanupRunner struct {
	manager       contracts.WorktreeManager
	identityCheck func(path string) bool
	now           func() time.Time
}

// NewCleanupRunner constructs a CleanupRunner backed by the T-04 WorktreeManager contract.
func NewCleanupRunner(manager contracts.WorktreeManager, identityCheck func(path string) bool) *CleanupRunner {
	return &CleanupRunner{
		manager:       manager,
		identityCheck: identityCheck,
		now:           time.Now,
	}
}

// Preview runs dry-run rule evaluation without mutating any worktree.
func (r *CleanupRunner) Preview(rules CleanupRules, candidates []CleanupCandidate) CleanupPreview {
	return EvaluateCleanup(rules, r.now(), candidates)
}

// Run evaluates rules and, when dryRun is false, delegates eligible deletions to WorktreeManager.
func (r *CleanupRunner) Run(ctx context.Context, rules CleanupRules, candidates []CleanupCandidate, dryRun bool) (CleanupReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	preview := EvaluateCleanup(rules, r.now(), candidates)
	report := CleanupReport{
		Preview: preview,
	}
	if dryRun || r.manager == nil {
		return report, nil
	}

	for _, d := range preview.Decisions {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if !d.Eligible {
			continue
		}
		outcome := CleanupOutcome{WorktreeID: d.WorktreeID}
		rec, err := r.manager.RequestDelete(ctx, d.SuggestedRequest)
		if err != nil {
			outcome.Error = err
			report.Failed++
			report.Outcomes = append(report.Outcomes, outcome)
			continue
		}
		outcome.Removed = true
		if rec.Status == contracts.WorktreeDraining &&
			rec.LivePtys == 0 && rec.LiveBrowsers == 0 && rec.StructuredSessionsLive == 0 {
			identityValid := false
			if r.identityCheck != nil {
				identityValid = r.identityCheck(d.Path)
			}
			if identityValid {
				if err := r.manager.FinalizeDelete(ctx, d.WorktreeID, true); err != nil {
					outcome.Error = err
					report.Failed++
				} else {
					outcome.Finalized = true
					report.Removed++
				}
			} else {
				report.Removed++
			}
		} else {
			report.Removed++
		}
		report.Outcomes = append(report.Outcomes, outcome)
	}
	return report, nil
}
