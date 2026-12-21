package worktree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// StructuredSessionTeardownRefusalKind mirrors
// STRUCTURED_SESSION_TEARDOWN_REFUSAL_KIND in
// upstream/src/shared/worktree/removal/structured-session-teardown-refusal.ts.
const StructuredSessionTeardownRefusalKind = "worktree_structured_session_teardown_refused"

// StructuredSessionTeardownRefusal carries the proof-bearing refusal reason as
// structured data so message text can never impersonate a refusal proof.
type StructuredSessionTeardownRefusal struct {
	Kind        string              `json:"kind"`
	Observation TeardownObservation `json:"observation"`
}

// ReadStructuredSessionTeardownRefusal strictly decodes a refusal payload.
// Unknown kind or observation reads as no proof (returns false).
func ReadStructuredSessionTeardownRefusal(data map[string]any) (StructuredSessionTeardownRefusal, bool) {
	if data == nil {
		return StructuredSessionTeardownRefusal{}, false
	}
	kind, ok := data["kind"].(string)
	if !ok || kind != StructuredSessionTeardownRefusalKind {
		return StructuredSessionTeardownRefusal{}, false
	}
	obsRaw, ok := data["observation"].(string)
	if !ok {
		return StructuredSessionTeardownRefusal{}, false
	}
	obs := TeardownObservation(obsRaw)
	if obs != ObservationLive && obs != ObservationUnverifiable {
		return StructuredSessionTeardownRefusal{}, false
	}
	return StructuredSessionTeardownRefusal{
		Kind:        StructuredSessionTeardownRefusalKind,
		Observation: obs,
	}, true
}

// ArchiveHookResult captures the outcome of running the pre-archive /
// pre-delete hook while the checkout is still intact on disk.
type ArchiveHookResult struct {
	Success  bool
	Output   string
	ExitCode int
	TimedOut bool
}

// ArchiveHookRunner runs the worktree's archive hook before PTY/browser drain.
type ArchiveHookRunner func(ctx context.Context, wt contracts.WorktreeRecord) (ArchiveHookResult, error)

// ArchiveHookOverride records that a failing archive hook was explicitly
// overridden via allowHookFailure == true.
type ArchiveHookOverride struct {
	WorktreePath string
	Output       string
	ExitCode     int
	TimedOut     bool
	Overridden   bool
}

// RunArchiveHookGate executes the archive-hook gate before PTY/Browser
// draining, mirroring gateWorktreeRemovalOnArchiveHook.
//
// If runner is nil, the gate passes trivially (no hook configured).
// If runner returns a non-nil error or result.Success == false:
//   - when allowHookFailure == false, it fails closed with ErrArchiveHookFailed.
//   - when allowHookFailure == true, it returns an ArchiveHookOverride with nil error.
func RunArchiveHookGate(
	ctx context.Context,
	wt contracts.WorktreeRecord,
	runner ArchiveHookRunner,
	allowHookFailure bool,
) (*ArchiveHookOverride, error) {
	if runner == nil {
		return nil, nil
	}
	res, err := runner(ctx, wt)
	if err == nil && res.Success {
		return nil, nil
	}
	output := res.Output
	if err != nil && output == "" {
		output = err.Error()
	}
	if !allowHookFailure {
		cause := fmt.Errorf("%w: path=%q exit=%d timedOut=%t output=%q",
			ErrArchiveHookFailed, wt.Path, res.ExitCode, res.TimedOut, output)
		if err != nil {
			return nil, fmt.Errorf("%w (runner err: %v)", cause, err)
		}
		return nil, cause
	}
	return &ArchiveHookOverride{
		WorktreePath: wt.Path,
		Output:       output,
		ExitCode:     res.ExitCode,
		TimedOut:     res.TimedOut,
		Overridden:   true,
	}, nil
}

// Identity captures the physical checkout identity fenced prior to destructive
// git worktree removal.
type Identity struct {
	Path         string
	Device       uint64
	Inode        uint64
	GitCommonDir string
	InstanceID   string
}

// IdentityProbe reads the live checkout identity at path.
type IdentityProbe func(path string) (Identity, error)

// DefaultIdentityProbe inspects path on the local filesystem and returns its
// resolved realpath, device/inode pair, and optional gitdir target marker.
func DefaultIdentityProbe(path string) (Identity, error) {
	if path == "" {
		return Identity{}, fmt.Errorf("%w: empty checkout path", ErrCheckoutIdentityMismatch)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return Identity{}, err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return Identity{}, err
	}
	if !info.IsDir() {
		return Identity{}, fmt.Errorf("%w: path %q is not a directory", ErrCheckoutIdentityMismatch, resolved)
	}
	id := Identity{Path: resolved}
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
		id.Device = uint64(st.Dev)
		id.Inode = uint64(st.Ino)
	}
	return id, nil
}

// VerifyCheckoutIdentity checks that path matches expected using
// DefaultIdentityProbe. It fails closed on any mismatch or missing directory.
func VerifyCheckoutIdentity(path string, expected Identity) (bool, error) {
	return VerifyCheckoutIdentityWithProbe(path, expected, DefaultIdentityProbe)
}

// VerifyCheckoutIdentityWithProbe checks that path matches expected using the
// provided probe. Any mismatch fails closed with (false, ErrCheckoutIdentityMismatch).
func VerifyCheckoutIdentityWithProbe(path string, expected Identity, probe IdentityProbe) (bool, error) {
	if probe == nil {
		probe = DefaultIdentityProbe
	}
	actual, err := probe(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrCheckoutIdentityMismatch) {
			return false, fmt.Errorf("%w: %v", ErrCheckoutIdentityMismatch, err)
		}
		return false, err
	}
	if expected.Path != "" {
		expPath := expected.Path
		if resolved, rErr := filepath.EvalSymlinks(expPath); rErr == nil {
			expPath = resolved
		}
		if filepath.Clean(actual.Path) != filepath.Clean(expPath) {
			return false, fmt.Errorf("%w: path mismatch got=%q want=%q", ErrCheckoutIdentityMismatch, actual.Path, expPath)
		}
	}
	if expected.Device != 0 && actual.Device != expected.Device {
		return false, fmt.Errorf("%w: device mismatch got=%d want=%d", ErrCheckoutIdentityMismatch, actual.Device, expected.Device)
	}
	if expected.Inode != 0 && actual.Inode != expected.Inode {
		return false, fmt.Errorf("%w: inode mismatch got=%d want=%d", ErrCheckoutIdentityMismatch, actual.Inode, expected.Inode)
	}
	if expected.GitCommonDir != "" && actual.GitCommonDir != expected.GitCommonDir {
		return false, fmt.Errorf("%w: git common dir mismatch got=%q want=%q", ErrCheckoutIdentityMismatch, actual.GitCommonDir, expected.GitCommonDir)
	}
	if expected.InstanceID != "" && actual.InstanceID != expected.InstanceID {
		return false, fmt.Errorf("%w: instance id mismatch got=%q want=%q", ErrCheckoutIdentityMismatch, actual.InstanceID, expected.InstanceID)
	}
	return true, nil
}

// Settlement tracks a single in-flight two-phase worktree removal, mirroring
// upstream/src/main/workspaces/removal/worktree-removal-settlement.ts and
// Orca.WorktreeLifecycle.joinDelete.
//
// Pending removals are host-local: callers must never join a same-ID checkout
// on a different host.
type Settlement struct {
	WorktreeID   string
	WorktreePath string
	HostID       string

	mu                   sync.Mutex
	acceptedDeleteBranch bool
	acceptedCh           chan struct{}
	acceptedOnce         sync.Once
	acceptedErr          error
	doneCh               chan struct{}
	doneOnce             sync.Once
	resultErr            error
	managerJoin          func(deleteBranch bool) error
}

// NewSettlement creates a two-phase removal settlement for worktreeID.
func NewSettlement(worktreeID, worktreePath, hostID string, deleteBranch bool) *Settlement {
	return &Settlement{
		WorktreeID:           worktreeID,
		WorktreePath:         worktreePath,
		HostID:               hostID,
		acceptedDeleteBranch: deleteBranch,
		acceptedCh:           make(chan struct{}),
		doneCh:               make(chan struct{}),
	}
}

// AcceptedDeleteBranch returns the branch-deletion choice locked in when the
// removal was accepted.
func (s *Settlement) AcceptedDeleteBranch() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acceptedDeleteBranch
}

// Join checks deleteBranch atomically against the accepted removal's branch
// choice. When bound to a Manager, it validates under worktree.mu.
// A mismatch fails closed with ErrBranchChoiceConflict.
func (s *Settlement) Join(deleteBranch bool) error {
	if s.managerJoin != nil {
		return s.managerJoin(deleteBranch)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.acceptedDeleteBranch != deleteBranch {
		return fmt.Errorf("%w: worktree %q already accepted deleteBranch=%t, got %t",
			ErrBranchChoiceConflict, s.WorktreeID, s.acceptedDeleteBranch, deleteBranch)
	}
	return nil
}

// Accept marks phase-1 acceptance complete.
func (s *Settlement) Accept() {
	s.acceptedOnce.Do(func() {
		s.mu.Lock()
		s.acceptedErr = nil
		s.mu.Unlock()
		close(s.acceptedCh)
	})
}

// Refuse marks phase-1 acceptance refused with err.
func (s *Settlement) Refuse(err error) {
	s.acceptedOnce.Do(func() {
		s.mu.Lock()
		s.acceptedErr = err
		s.mu.Unlock()
		close(s.acceptedCh)
	})
}

// Resolve marks phase-2 removal completed (err == nil) or failed (err != nil).
func (s *Settlement) Resolve(err error) {
	s.doneOnce.Do(func() {
		s.mu.Lock()
		s.resultErr = err
		s.mu.Unlock()
		close(s.doneCh)
	})
}

// WaitAccepted blocks until phase-1 acceptance completes or ctx is canceled.
func (s *Settlement) WaitAccepted(ctx context.Context) error {
	select {
	case <-s.acceptedCh:
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.acceptedErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Wait blocks until phase-2 removal settles or ctx is canceled.
func (s *Settlement) Wait(ctx context.Context) error {
	select {
	case <-s.doneCh:
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.resultErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
