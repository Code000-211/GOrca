package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/chat"
	"github.com/Code000-211/GORCA/internal/store"
	"github.com/Code000-211/GORCA/internal/workspace/worktree"
)

const defaultRepoID = "default"

// worktreeStoreAdapter implements worktree.Store over internal/store.Store.
// Full worktree.Snapshot state (including ArchivedBranch, ExpectedIdentity,
// and AcceptedDeleteBranch) is persisted losslessly in WorktreeRow.MetaJSON.
// Real RepoIDs are preserved from LoadAll, explicit SetRepoID bindings, or
// longest normalized repo-path prefix matches, falling back to "default" only
// when no registered repository matches.
type worktreeStoreAdapter struct {
	st             *store.Store
	repoInitMu     sync.Mutex
	repoReady      bool
	repoByWorktree map[string]string
}

var _ worktree.Store = (*worktreeStoreAdapter)(nil)

func newWorktreeStoreAdapter(st *store.Store) *worktreeStoreAdapter {
	return &worktreeStoreAdapter{
		st:             st,
		repoByWorktree: make(map[string]string),
	}
}

// SetRepoID explicitly associates worktreeID with repoID for subsequent saves.
func (a *worktreeStoreAdapter) SetRepoID(worktreeID, repoID string) {
	if worktreeID == "" || repoID == "" {
		return
	}
	a.repoInitMu.Lock()
	if a.repoByWorktree == nil {
		a.repoByWorktree = make(map[string]string)
	}
	a.repoByWorktree[worktreeID] = repoID
	a.repoInitMu.Unlock()
}

func (a *worktreeStoreAdapter) getMappedRepoID(worktreeID string) string {
	a.repoInitMu.Lock()
	defer a.repoInitMu.Unlock()
	return a.repoByWorktree[worktreeID]
}

func (a *worktreeStoreAdapter) ensureDefaultRepo(ctx context.Context) error {
	a.repoInitMu.Lock()
	defer a.repoInitMu.Unlock()
	if a.repoReady {
		return nil
	}
	_, exists, err := a.st.GetRepo(ctx, defaultRepoID)
	if err != nil {
		return fmt.Errorf("check default repo: %w", err)
	}
	if !exists {
		if err := a.st.UpsertRepo(ctx, store.RepoRecord{
			ID:            defaultRepoID,
			Name:          "Default",
			Path:          ".",
			DefaultBranch: "main",
		}); err != nil {
			return fmt.Errorf("seed default repo: %w", err)
		}
	}
	a.repoReady = true
	return nil
}

func (a *worktreeStoreAdapter) resolveRepoID(ctx context.Context, worktreeID, wtPath string) (string, error) {
	repos, err := a.st.ListRepos(ctx)
	if err != nil {
		return "", fmt.Errorf("list repos for worktree %q: %w", worktreeID, err)
	}

	repoExists := make(map[string]bool, len(repos))
	for _, r := range repos {
		repoExists[r.ID] = true
	}

	if mapped := a.getMappedRepoID(worktreeID); mapped != "" && repoExists[mapped] {
		return mapped, nil
	}

	wtNorm := normalizeWorktreePath(wtPath)
	bestID := ""
	bestLen := -1
	if wtNorm != "" {
		sep := string(os.PathSeparator)
		for _, r := range repos {
			if r.ID == "" || r.ID == defaultRepoID || r.Path == "" || r.Path == "." {
				continue
			}
			repoNorm := normalizeWorktreePath(r.Path)
			if repoNorm == "" || repoNorm == "." {
				continue
			}
			matched := wtNorm == repoNorm
			if !matched {
				prefix := repoNorm
				if !strings.HasSuffix(prefix, sep) {
					prefix += sep
				}
				matched = strings.HasPrefix(wtNorm, prefix)
			}
			if matched && len(repoNorm) > bestLen {
				bestID = r.ID
				bestLen = len(repoNorm)
			}
		}
	}
	if bestID != "" {
		a.SetRepoID(worktreeID, bestID)
		return bestID, nil
	}

	if !repoExists[defaultRepoID] {
		a.repoInitMu.Lock()
		a.repoReady = false
		a.repoInitMu.Unlock()
	}
	if err := a.ensureDefaultRepo(ctx); err != nil {
		return "", err
	}
	return defaultRepoID, nil
}

func (a *worktreeStoreAdapter) LoadAll(ctx context.Context) ([]worktree.Snapshot, error) {
	rows, err := a.st.ListWorktrees(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("load worktrees: %w", err)
	}
	out := make([]worktree.Snapshot, 0, len(rows))
	for _, row := range rows {
		if row.ID != "" && row.RepoID != "" && row.RepoID != defaultRepoID {
			a.SetRepoID(row.ID, row.RepoID)
		}
		var snap worktree.Snapshot
		if row.MetaJSON != "" && row.MetaJSON != "{}" {
			if err := json.Unmarshal([]byte(row.MetaJSON), &snap); err != nil {
				return nil, fmt.Errorf("decode worktree snapshot %q: %w", row.ID, err)
			}
		}
		if snap.ID == "" {
			snap.ID = row.ID
		}
		if snap.Path == "" {
			snap.Path = row.Path
		}
		if snap.Branch == "" {
			snap.Branch = row.Branch
		}
		if snap.ArchivedBranchName == "" {
			snap.ArchivedBranchName = row.ArchivedBranch
		}
		if snap.State.Status == "" {
			snap.State = worktree.NewState()
			snap.State.Status = worktree.WorktreeStatus(row.Status)
		}
		snap.State.IsPinned = row.IsPinned
		snap.State.IsMainWorktree = row.IsMain
		out = append(out, snap)
	}
	return out, nil
}

func (a *worktreeStoreAdapter) Save(ctx context.Context, snap worktree.Snapshot) error {
	repoID, err := a.resolveRepoID(ctx, snap.ID, snap.Path)
	if err != nil {
		return err
	}
	metaBytes, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("encode worktree snapshot %q: %w", snap.ID, err)
	}
	row := store.WorktreeRow{
		ID:             snap.ID,
		RepoID:         repoID,
		Path:           snap.Path,
		Branch:         snap.Branch,
		ArchivedBranch: snap.ArchivedBranchName,
		Status:         string(snap.State.Status),
		IsPinned:       snap.State.IsPinned,
		IsMain:         snap.State.IsMainWorktree,
		MetaJSON:       string(metaBytes),
	}
	if err := a.st.UpsertWorktree(ctx, row); err != nil {
		return fmt.Errorf("save worktree %q: %w", snap.ID, err)
	}
	return nil
}

// credentialLookupAdapter implements chat.CredentialLookup over auth.AccountsService.
type credentialLookupAdapter struct {
	accounts *auth.AccountsService
}

var _ chat.CredentialLookup = (*credentialLookupAdapter)(nil)

func (c *credentialLookupAdapter) GetCredential(provider auth.AccountProvider, accountID string) (string, error) {
	return c.accounts.GetCredential(provider, accountID)
}

func (c *credentialLookupAdapter) SelectedAccountID(provider auth.AccountProvider) (string, error) {
	status, err := c.accounts.Status(provider)
	if err != nil {
		return "", err
	}
	if status.SelectedAccountID == "" {
		return "", auth.ErrAccountNotFound
	}
	return status.SelectedAccountID, nil
}
