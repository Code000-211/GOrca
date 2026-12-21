// Package hostedreview provides a unified facade over all ForgeProviders with
// scope-generation-aware branch PR caching, creation eligibility checks, and
// stacked PR creation mirroring upstream source-control/hosted-review*.ts.
package hostedreview

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/integrations"
)

// MaxScopeEntries caps the scope generation map, matching MAX_BRANCH_MAP_ENTRIES.
const MaxScopeEntries = 512

// DefaultCacheTTL is how long a cached branch PR lookup stays fresh.
const DefaultCacheTTL = 30 * time.Second

// ScopeTracker implements upstream hosted-review-scope-generations.ts:
// monotonic generation numbers with an evictedGeneration floor so evicted
// scopes never read back as 0 and admit stale absence results.
type ScopeTracker struct {
	mu                sync.Mutex
	maxEntries        int
	generations       map[string]uint64
	order             []string // oldest first for FIFO/LRU eviction
	evictedGeneration uint64
}

// NewScopeTracker creates a ScopeTracker bounded by maxEntries.
func NewScopeTracker(maxEntries int) *ScopeTracker {
	if maxEntries <= 0 {
		maxEntries = MaxScopeEntries
	}
	return &ScopeTracker{
		maxEntries:  maxEntries,
		generations: make(map[string]uint64),
	}
}

// RepoScope builds the canonical host-scoped cache key matching hostedReviewRepoScope.
func RepoScope(repoPath, executionHostID string) string {
	return executionHostID + "\x00" + repoPath
}

// Generation returns the current generation for scope (never below evictedGeneration).
func (t *ScopeTracker) Generation(scope string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g, ok := t.generations[scope]; ok {
		return g
	}
	return t.evictedGeneration
}

// Bump advances the generation for scope and evicts oldest entries if over capacity.
func (t *ScopeTracker) Bump(scope string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	base := t.evictedGeneration
	if g, ok := t.generations[scope]; ok {
		base = g
		t.removeFromOrderLocked(scope)
	}
	next := base + 1
	t.generations[scope] = next
	t.order = append(t.order, scope)
	for len(t.generations) > t.maxEntries && len(t.order) > 0 {
		oldest := t.order[0]
		t.order = t.order[1:]
		if g, ok := t.generations[oldest]; ok {
			if g > t.evictedGeneration {
				t.evictedGeneration = g
			}
			delete(t.generations, oldest)
		}
	}
	return next
}

func (t *ScopeTracker) removeFromOrderLocked(scope string) {
	for i, s := range t.order {
		if s == scope {
			t.order = append(t.order[:i], t.order[i+1:]...)
			return
		}
	}
}

type cacheEntry struct {
	pr        *integrations.PullRequest
	gen       uint64
	fetchedAt time.Time
}

// CreationEligibility describes whether a branch is eligible for PR creation.
type CreationEligibility struct {
	Eligible    bool                      `json:"eligible"`
	Reason      string                    `json:"reason,omitempty"`
	ExistingPR  *integrations.PullRequest `json:"existingPR,omitempty"`
	DefaultBase string                    `json:"defaultBase,omitempty"`
}

// StackSpec defines one PR in a stacked review creation request (bottom to top).
type StackSpec struct {
	HeadBranch string `json:"headBranch"`
	Title      string `json:"title"`
	Body       string `json:"body,omitempty"`
	Draft      bool   `json:"draft,omitempty"`
}

// Service aggregates ForgeProviders behind scope-generation-fenced caching.
type Service struct {
	providers []integrations.ForgeProvider
	scopes    *ScopeTracker
	ttl       time.Duration
	now       func() time.Time

	mu    sync.RWMutex
	cache map[string]cacheEntry
}

// NewService constructs a Service over the given ForgeProviders.
func NewService(providers ...integrations.ForgeProvider) *Service {
	return &Service{
		providers: providers,
		scopes:    NewScopeTracker(MaxScopeEntries),
		ttl:       DefaultCacheTTL,
		now:       time.Now,
		cache:     make(map[string]cacheEntry),
	}
}

// SetCacheTTL overrides the default branch PR cache TTL.
func (s *Service) SetCacheTTL(ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ttl = ttl
}

// ProviderForHost returns the first ForgeProvider claiming host.
func (s *Service) ProviderForHost(host string) (integrations.ForgeProvider, error) {
	for _, p := range s.providers {
		if p.SupportsHost(host) {
			return p, nil
		}
	}
	return nil, fmt.Errorf("%w: no forge provider for host %q", integrations.ErrUnsupportedProvider, host)
}

// ParseRemoteURL extracts a RepoRef from an HTTPS or SCP-style SSH git remote URL.
func ParseRemoteURL(raw string) (integrations.RepoRef, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return integrations.RepoRef{}, fmt.Errorf("%w: empty remote URL", integrations.ErrUnsupportedProvider)
	}
	// Handle SCP-like syntax: git@github.com:owner/repo.git
	if !strings.Contains(raw, "://") && strings.Contains(raw, ":") {
		parts := strings.SplitN(raw, ":", 2)
		hostPart := parts[0]
		if idx := strings.IndexByte(hostPart, '@'); idx >= 0 {
			hostPart = hostPart[idx+1:]
		}
		return refFromPath(hostPart, parts[1])
	}
	u, err := url.Parse(raw)
	if err != nil {
		return integrations.RepoRef{}, err
	}
	return refFromPath(u.Hostname(), u.Path)
}

func refFromPath(host, path string) (integrations.RepoRef, error) {
	clean := strings.TrimSuffix(strings.Trim(path, "/"), ".git")
	segs := strings.Split(clean, "/")
	if len(segs) < 2 {
		return integrations.RepoRef{}, fmt.Errorf("%w: invalid remote path %q", integrations.ErrUnsupportedProvider, path)
	}
	// Azure DevOps format: org/project/_git/repo
	if len(segs) >= 4 && segs[2] == "_git" {
		return integrations.RepoRef{
			Host:    host,
			Owner:   segs[0],
			Project: segs[1],
			Repo:    segs[3],
		}, nil
	}
	return integrations.RepoRef{
		Host:  host,
		Owner: strings.Join(segs[:len(segs)-1], "/"),
		Repo:  segs[len(segs)-1],
	}, nil
}

func (s *Service) cacheKey(scope, branch string) string {
	return scope + "\x00" + branch
}

// InvalidateScope bumps the scope generation and purges cached branch entries for scope.
func (s *Service) InvalidateScope(scope string) uint64 {
	gen := s.scopes.Bump(scope)
	prefix := scope + "\x00"
	s.mu.Lock()
	for k := range s.cache {
		if strings.HasPrefix(k, prefix) {
			delete(s.cache, k)
		}
	}
	s.mu.Unlock()
	return gen
}

// LookupBranchPR looks up the open PR for branch using scope-generation fencing.
// If a concurrent InvalidateScope occurred while the HTTP lookup was in flight,
// the stale response is returned to the caller but NOT installed into the cache.
func (s *Service) LookupBranchPR(ctx context.Context, scope string, ref integrations.RepoRef, branch string, forceRefresh bool) (*integrations.PullRequest, error) {
	provider, err := s.ProviderForHost(ref.Host)
	if err != nil {
		return nil, err
	}
	key := s.cacheKey(scope, branch)
	if forceRefresh {
		s.InvalidateScope(scope)
	}
	startGen := s.scopes.Generation(scope)
	if !forceRefresh {
		s.mu.RLock()
		entry, ok := s.cache[key]
		ttl := s.ttl
		s.mu.RUnlock()
		if ok && entry.gen == startGen && s.now().Sub(entry.fetchedAt) < ttl {
			return entry.pr, nil
		}
	}

	pr, err := provider.FindPullRequestByBranch(ctx, ref, branch)
	if err != nil {
		return nil, err
	}

	// Only populate cache if the scope generation did not advance during the read.
	if s.scopes.Generation(scope) == startGen {
		s.mu.Lock()
		if s.scopes.Generation(scope) == startGen {
			s.cache[key] = cacheEntry{
				pr:        pr,
				gen:       startGen,
				fetchedAt: s.now(),
			}
		}
		s.mu.Unlock()
	}
	return pr, nil
}

// CheckCreationEligibility determines whether a new PR can be created for branch.
func (s *Service) CheckCreationEligibility(ctx context.Context, scope string, ref integrations.RepoRef, branch string, hasUnpushedCommits, isDirty bool) (CreationEligibility, error) {
	if branch == "" {
		return CreationEligibility{Eligible: false, Reason: "detached_head"}, nil
	}
	if isDirty {
		return CreationEligibility{Eligible: false, Reason: "dirty_worktree"}, nil
	}
	if hasUnpushedCommits {
		return CreationEligibility{Eligible: false, Reason: "unpushed_commits"}, nil
	}
	existing, err := s.LookupBranchPR(ctx, scope, ref, branch, false)
	if err != nil {
		return CreationEligibility{}, err
	}
	if existing != nil {
		return CreationEligibility{
			Eligible:   false,
			Reason:     "pr_already_exists",
			ExistingPR: existing,
		}, nil
	}
	provider, err := s.ProviderForHost(ref.Host)
	if err != nil {
		return CreationEligibility{}, err
	}
	repo, err := provider.GetRepo(ctx, ref)
	if err != nil {
		return CreationEligibility{}, err
	}
	if branch == repo.DefaultBranch {
		return CreationEligibility{
			Eligible:    false,
			Reason:      "on_default_branch",
			DefaultBase: repo.DefaultBranch,
		}, nil
	}
	return CreationEligibility{
		Eligible:    true,
		DefaultBase: repo.DefaultBranch,
	}, nil
}

// CreateStackedReviews creates a chain of PRs bottom-to-top where each PR targets
// the previous branch and carries the parent PR number in StackParent.
// The scope generation is bumped before and after creation so concurrent stale
// absence lookups cannot overwrite the newly created PRs.
func (s *Service) CreateStackedReviews(ctx context.Context, scope string, ref integrations.RepoRef, baseBranch string, stack []StackSpec) ([]*integrations.PullRequest, error) {
	if len(stack) == 0 {
		return nil, nil
	}
	provider, err := s.ProviderForHost(ref.Host)
	if err != nil {
		return nil, err
	}
	s.InvalidateScope(scope)

	created := make([]*integrations.PullRequest, 0, len(stack))
	currentBase := baseBranch
	parentNum := 0
	for _, spec := range stack {
		pr, err := provider.CreatePullRequest(ctx, ref, integrations.CreatePRInput{
			Title:       spec.Title,
			Body:        spec.Body,
			HeadBranch:  spec.HeadBranch,
			BaseBranch:  currentBase,
			Draft:       spec.Draft,
			StackParent: parentNum,
		})
		if err != nil {
			s.InvalidateScope(scope)
			return created, err
		}
		created = append(created, pr)
		currentBase = spec.HeadBranch
		parentNum = pr.Number
	}

	gen := s.InvalidateScope(scope)
	now := s.now()
	s.mu.Lock()
	for _, pr := range created {
		s.cache[s.cacheKey(scope, pr.HeadBranch)] = cacheEntry{
			pr:        pr,
			gen:       gen,
			fetchedAt: now,
		}
	}
	s.mu.Unlock()
	return created, nil
}
