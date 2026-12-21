package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	botsengine "github.com/Code000-211/GORCA/internal/bots/engine"
	botsscheduler "github.com/Code000-211/GORCA/internal/bots/scheduler"
	"github.com/Code000-211/GORCA/internal/chat"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/runtime/mcp"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
	"github.com/Code000-211/GORCA/internal/workspace/fs"
	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
)

// ErrNotImplemented is returned for catalog RPC methods whose backing external
// runtime, desktop host UI, or third-party cloud credential provider is not
// configured in headless orcad.
var ErrNotImplemented = errors.New("not_implemented")

func notImplementedHandler(method string) rpc.MethodHandler {
	return func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return nil, contracts.NewCodedError(
			"not_implemented",
			fmt.Sprintf("RPC method %q requires an external runtime, credentials, or desktop host", method),
			map[string]string{"method": method},
			ErrNotImplemented,
		)
	}
}

func decodeParams[T any](raw json.RawMessage, out *T) error {
	if len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
	}
	return nil
}

// registerFacades binds handlers for all 79 namespaces and all 1,367 methods in
// contracts.RPCMethods so zero catalog methods return method_not_found, while
// unknown methods outside the catalog continue to return method_not_found.
func (d *Daemon) registerFacades() {
	r := d.router

	// 1. Register explicit catalog fallback handlers for every one of the 1,367 methods
	//    (skipping status.get so Router's built-in capability-negotiating handler remains intact).
	for _, method := range contracts.RPCMethods {
		if method == "status.get" {
			continue
		}
		r.Register(method, notImplementedHandler(method))
	}

	// 2. Override active methods with live Wave-1 & Wave-2 service delegation.
	d.registerRuntimeAndHostFacades(r)
	d.registerStoreAndSettingsFacades(r)
	d.registerWorktreeAndGitFacades(r)
	d.registerTerminalAndOwnershipFacades(r)
	d.registerFilesAndWorkspaceFacades(r)
	d.registerBrowserFacades(r)
	d.registerOrchestrationAndApprovalFacades(r)
	d.registerAuthAccountsAndUsageFacades(r)
	d.registerAgentAndChatFacades(r)
	d.registerBotsAndAutomationFacades(r)
	d.registerExtensionsFacades(r)
}

func (d *Daemon) registerRuntimeAndHostFacades(r *rpc.Router) {
	r.Register("orcad.terminalCensus", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ptyIDsMu.Lock()
		ids := make([]string, 0, len(d.ptyIDs))
		for id := range d.ptyIDs {
			ids = append(ids, id)
		}
		d.ptyIDsMu.Unlock()
		sort.Strings(ids)
		return map[string]any{"count": len(ids), "sessionIds": ids}, nil
	})
	r.Register("orcad.migration.catalogState", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{
			"phase": d.store.Cutover().Phase(),
			"epoch": d.store.Cutover().Epoch(),
		}, nil
	})

	r.Register("runtime.automaticWork.status", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{
			"enabled": true,
			"state":   d.lifecycleState(),
		}, nil
	})
	r.Register("runtime.clientCapabilities.update", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Capabilities []string `json:"capabilities"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := call.SocketID
		if key == "" {
			key = call.DeviceID
		}
		if key == "" {
			key = "local"
		}
		cp := make([]string, len(p.Capabilities))
		copy(cp, p.Capabilities)
		d.clientCapsMu.Lock()
		d.clientCaps[key] = cp
		d.clientCapsMu.Unlock()
		return map[string]any{"ok": true, "capabilities": cp}, nil
	})

	r.Register("host.platform", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"os": runtime.GOOS, "arch": runtime.GOARCH, "hostId": d.cfg.HostID}, nil
	})
	r.Register("host.pwsh.isAvailable", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"available": runtime.GOOS == "windows"}, nil
	})
	r.Register("host.gitBash.isAvailable", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"available": runtime.GOOS == "windows"}, nil
	})
	r.Register("host.wsl.isAvailable", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"available": false}, nil
	})
	r.Register("host.wsl.listDistros", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"distros": []string{}}, nil
	})
	r.Register("host.peerDesktops", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"peers": []any{}}, nil
	})

	r.Register("managedServer.status", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return d.Health(), nil
	})
	r.Register("managedServer.stop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ReceiptID string `json:"receiptId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ReceiptID == "" {
			return nil, fmt.Errorf("%w: receiptId is required", contracts.ErrInvalidParams)
		}
		if err := d.ManagedStop(ctx, p.ReceiptID); err != nil {
			return nil, err
		}
		return map[string]any{"receiptId": p.ReceiptID, "outcome": d.StopOutcome(p.ReceiptID)}, nil
	})
	r.Register("managedServer.cancelStop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ReceiptID string `json:"receiptId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ReceiptID == "" {
			return nil, fmt.Errorf("%w: receiptId is required", contracts.ErrInvalidParams)
		}
		if err := d.CancelManagedStop(ctx, p.ReceiptID); err != nil {
			return nil, err
		}
		return map[string]any{"receiptId": p.ReceiptID, "outcome": d.StopOutcome(p.ReceiptID)}, nil
	})

	r.Register("stats.summary", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return d.Health(), nil
	})
}

func (d *Daemon) registerStoreAndSettingsFacades(r *rpc.Router) {
	r.Register("repo.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		repos, err := d.store.ListRepos(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"repos": repos}, nil
	})
	r.Register("repo.add", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p store.RepoRecord
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Name == "" {
			p.Name = p.ID
		}
		if err := d.store.UpsertRepo(ctx, p); err != nil {
			return nil, err
		}
		return p, nil
	})
	r.Register("repo.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p store.RepoRecord
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Name == "" {
			p.Name = p.ID
		}
		if err := d.store.UpsertRepo(ctx, p); err != nil {
			return nil, err
		}
		return p, nil
	})
	r.Register("repo.show", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, ok, err := d.store.GetRepo(ctx, p.ID)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: repo %q not found", contracts.ErrInvalidParams, p.ID)
		}
		return rec, nil
	})
	r.Register("repo.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p store.RepoRecord
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.store.UpsertRepo(ctx, p); err != nil {
			return nil, err
		}
		return p, nil
	})
	r.Register("repo.rm", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.store.DeleteRepo(ctx, p.ID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": p.ID}, nil
	})

	r.Register("project.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		profiles, err := d.store.ListProfiles(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"projects": profiles}, nil
	})
	r.Register("project.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p store.ProfileRecord
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.store.UpsertProfile(ctx, p); err != nil {
			return nil, err
		}
		return p, nil
	})

	r.Register("settings.get", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Key != "" {
			rec, ok, err := d.store.GetSetting(ctx, p.Key)
			if err != nil {
				return nil, err
			}
			if !ok {
				return map[string]any{"key": p.Key, "value": nil}, nil
			}
			return rec, nil
		}
		all, err := d.store.ListSettings(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"settings": all}, nil
	})
	r.Register("settings.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key       string          `json:"key"`
			Value     json.RawMessage `json:"value"`
			ValueJSON string          `json:"valueJson"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		val := p.ValueJSON
		if val == "" && len(p.Value) > 0 {
			val = string(p.Value)
		}
		if err := d.store.SetSetting(ctx, p.Key, val); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "key": p.Key}, nil
	})
}

func (d *Daemon) registerWorktreeAndGitFacades(r *rpc.Router) {
	r.Register("worktree.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RepoID string `json:"repoId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rows, err := d.store.ListWorktrees(ctx, p.RepoID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"worktrees": rows}, nil
	})
	r.Register("worktree.show", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec, err := d.worktrees.Get(p.ID)
		if err != nil {
			return nil, err
		}
		return rec, nil
	})
	r.Register("worktree.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			Path   string `json:"path"`
			Branch string `json:"branch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" || p.Path == "" {
			return nil, fmt.Errorf("%w: id and path are required", contracts.ErrInvalidParams)
		}
		return d.worktrees.Create(ctx, p.ID, p.Path, p.Branch)
	})
	r.Register("worktree.archive", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			BranchID uint64 `json:"branchId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.BranchID == 0 {
			p.BranchID = 1
		}
		return d.worktrees.ArchiveCheckout(ctx, p.ID, p.BranchID)
	})
	r.Register("worktree.restore", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Path string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.worktrees.RestoreArchived(ctx, p.ID, p.Path)
	})
	r.Register("worktree.rm", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID               string `json:"id"`
			DeleteBranch     bool   `json:"deleteBranch"`
			Force            bool   `json:"force"`
			AllowHookFailure bool   `json:"allowHookFailure"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.worktrees.RequestDelete(ctx, contracts.WorktreeDeleteRequest{
			WorktreeID:       p.ID,
			DeleteBranch:     p.DeleteBranch,
			Force:            p.Force,
			AllowHookFailure: p.AllowHookFailure,
		})
	})
	r.Register("worktree.activate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.worktrees.RecoverToActive(ctx, p.ID); err != nil {
			return nil, err
		}
		return d.worktrees.Get(p.ID)
	})

	r.Register("git.status", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath := p.WorktreePath
		if wtPath == "" {
			wtPath = p.Path
		}
		if wtPath == "" {
			return nil, fmt.Errorf("%w: worktreePath is required", contracts.ErrInvalidParams)
		}
		cache := d.gitCacheFor(wtPath)
		snap, err := cache.Scan(ctx, gitcache.PriorityInteractive, gitcache.NewExecGitRunner())
		if err != nil {
			return nil, err
		}
		var status, branch string
		var gen, epoch uint64
		if snap.Git != nil {
			status = snap.Git.Status
			branch = snap.Git.Branch
			gen = snap.Git.Gen
			epoch = snap.Git.CatalogEpoch
		}
		return map[string]any{
			"status":       status,
			"branch":       branch,
			"gen":          gen,
			"catalogEpoch": epoch,
			"scheduler":    d.gitScheduler.Stats(),
		}, nil
	})
	r.Register("git.diff", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath := p.WorktreePath
		if wtPath == "" {
			wtPath = p.Path
		}
		if wtPath == "" {
			return nil, fmt.Errorf("%w: worktreePath is required", contracts.ErrInvalidParams)
		}
		cache := d.gitCacheFor(wtPath)
		snap, err := cache.Scan(ctx, gitcache.PriorityInteractive, gitcache.NewExecGitRunner())
		if err != nil {
			return nil, err
		}
		var diff, branch string
		var gen, epoch uint64
		if snap.Git != nil {
			diff = snap.Git.Diff
			branch = snap.Git.Branch
			gen = snap.Git.Gen
			epoch = snap.Git.CatalogEpoch
		}
		return map[string]any{
			"diff":         diff,
			"branch":       branch,
			"gen":          gen,
			"catalogEpoch": epoch,
		}, nil
	})
	r.Register("git.mutationInFlight", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		stats := d.gitScheduler.Stats()
		inFlight := false
		if p.WorktreePath != "" {
			d.gitCachesMu.Lock()
			c, ok := d.gitCaches[p.WorktreePath]
			d.gitCachesMu.Unlock()
			if ok {
				inFlight = c.Snapshot().State.MutationInFlight
			}
		}
		return map[string]any{"inFlight": inFlight, "scheduler": stats}, nil
	})
	r.Register("git.localBranches", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath := p.WorktreePath
		if wtPath == "" {
			wtPath = p.Path
		}
		if wtPath == "" {
			return nil, fmt.Errorf("%w: worktreePath is required", contracts.ErrInvalidParams)
		}
		cache := d.gitCacheFor(wtPath)
		snap, err := cache.Scan(ctx, gitcache.PriorityInteractive, gitcache.NewExecGitRunner())
		if err != nil {
			return nil, err
		}
		var branch string
		branches := []string{}
		if snap.Git != nil && snap.Git.Branch != "" {
			branch = snap.Git.Branch
			branches = append(branches, branch)
		}
		return map[string]any{"current": branch, "branches": branches}, nil
	})
}

func (d *Daemon) registerTerminalAndOwnershipFacades(r *rpc.Router) {
	r.Register("terminal.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Cols      uint16 `json:"cols"`
			Rows      uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.SessionID == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		if p.Cols == 0 {
			p.Cols = 80
		}
		if p.Rows == 0 {
			p.Rows = 24
		}
		inc, err := d.ptyMux.Spawn(ctx, p.SessionID, p.Cols, p.Rows)
		if err != nil {
			return nil, err
		}
		d.ptyIDsMu.Lock()
		d.ptyIDs[p.SessionID] = inc
		d.ptyIDsMu.Unlock()
		return map[string]any{"sessionId": p.SessionID, "incarnationId": inc}, nil
	})
	r.Register("terminal.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ptyIDsMu.Lock()
		out := make([]map[string]any, 0, len(d.ptyIDs))
		for id, inc := range d.ptyIDs {
			out = append(out, map[string]any{"sessionId": id, "incarnationId": inc})
		}
		d.ptyIDsMu.Unlock()
		return map[string]any{"terminals": out}, nil
	})
	r.Register("terminal.send", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			Data          string `json:"data"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.ptyMux.Write(p.SessionID, p.IncarnationID, []byte(p.Data)); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	})
	r.Register("terminal.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			AfterSeq      uint64 `json:"afterSeq"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		frame, err := d.ptyMux.NextFrame(ctx, p.SessionID, p.IncarnationID, p.AfterSeq)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"sessionId":     frame.SessionID,
			"incarnationId": frame.IncarnationID,
			"seq":           frame.Seq,
			"data":          string(frame.Data),
			"resync":        frame.Resync,
			"exited":        frame.Exited,
			"exitCode":      frame.ExitCode,
		}, nil
	})
	r.Register("terminal.focus", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			ClientID      string `json:"clientId"`
			Role          string `json:"role"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		contractRole := contracts.PtyRoleInteractive
		if strings.EqualFold(p.Role, "observer") {
			contractRole = contracts.PtyRoleObserver
		}
		if err := d.ptyMux.ClaimFocus(p.SessionID, p.IncarnationID, p.ClientID, contractRole); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	})
	r.Register("terminal.resizeForClient", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			ClientID      string `json:"clientId"`
			Cols          uint16 `json:"cols"`
			Rows          uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.ptyMux.Resize(p.SessionID, p.IncarnationID, p.ClientID, p.Cols, p.Rows); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	})
	r.Register("terminal.stop", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.ptyMux.BeginTermination(p.SessionID, p.IncarnationID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	})
	r.Register("terminal.close", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.ptyMux.BeginTermination(p.SessionID, p.IncarnationID); err != nil {
			return nil, err
		}
		d.ptyIDsMu.Lock()
		delete(d.ptyIDs, p.SessionID)
		d.ptyIDsMu.Unlock()
		return map[string]any{"ok": true}, nil
	})
	r.Register("terminal.closeAll", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.quiescePTYs()
		d.ptyIDsMu.Lock()
		count := len(d.ptyIDs)
		clear(d.ptyIDs)
		d.ptyIDsMu.Unlock()
		return map[string]any{"closed": count}, nil
	})
	r.Register("terminal.agentStatus", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PaneKey string `json:"paneKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.PaneKey == "" {
			return map[string]any{"entries": d.agentStatus.ListAll()}, nil
		}
		entry, ok := d.agentStatus.Get(p.PaneKey)
		if !ok {
			return map[string]any{"found": false}, nil
		}
		return map[string]any{"found": true, "entry": entry}, nil
	})

	// Multi-window ownership (T-12).
	r.Register("window.claim", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID    string `json:"ptyId"`
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		inc, err := d.ownershipContract.Claim(p.PtyID, p.WindowID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ptyId": p.PtyID, "windowId": p.WindowID, "incarnation": inc}, nil
	})
	r.Register("window.release", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID    string `json:"ptyId"`
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.ownershipContract.Release(p.PtyID, p.WindowID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	})
	r.Register("window.moveTabs", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID      string `json:"ptyId"`
			FromWindow string `json:"fromWindow"`
			ToWindow   string `json:"toWindow"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ticket, err := d.ownershipContract.BeginMove(p.PtyID, p.FromWindow, p.ToWindow)
		if err != nil {
			return nil, err
		}
		if err := d.ownershipContract.CommitMove(ticket); err != nil {
			return nil, err
		}
		return ticket, nil
	})
	r.Register("window.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"windows": []any{}}, nil
	})
	r.Register("window.destinations", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"destinations": []any{}}, nil
	})
}

func (d *Daemon) registerFilesAndWorkspaceFacades(r *rpc.Router) {
	r.Register("files.read", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root    string `json:"root"`
			Path    string `json:"path"`
			RelPath string `json:"relPath"`
			Limit   int64  `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rel := p.RelPath
		if rel == "" {
			rel = p.Path
		}
		if p.Limit <= 0 {
			p.Limit = 256 * 1024
		}
		data, info, err := fs.ReadRegularFileBounded(p.Root, rel, p.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"content": string(data),
			"size":    info.Size(),
		}, nil
	})
	r.Register("files.stat", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root    string `json:"root"`
			Path    string `json:"path"`
			RelPath string `json:"relPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rel := p.RelPath
		if rel == "" {
			rel = p.Path
		}
		safe, err := fs.ResolveSafePath(p.Root, rel)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(safe)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"path":    safe,
			"size":    info.Size(),
			"isDir":   info.IsDir(),
			"modTime": info.ModTime().UTC().Format(time.RFC3339Nano),
		}, nil
	})
	r.Register("files.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root    string `json:"root"`
			Path    string `json:"path"`
			RelPath string `json:"relPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rel := p.RelPath
		if rel == "" {
			rel = p.Path
		}
		var safe string
		var err error
		if rel == "" || rel == "." {
			if strings.TrimSpace(p.Root) == "" || strings.ContainsRune(p.Root, 0) {
				return nil, fmt.Errorf("%w: invalid root", contracts.ErrInvalidParams)
			}
			safe, err = filepath.EvalSymlinks(filepath.Clean(p.Root))
		} else {
			safe, err = fs.ResolveSafePath(p.Root, rel)
		}
		if err != nil {
			return nil, err
		}
		entries, err := os.ReadDir(safe)
		if err != nil {
			return nil, err
		}
		out := make([]map[string]any, 0, len(entries))
		for _, e := range entries {
			out = append(out, map[string]any{"name": e.Name(), "isDir": e.IsDir()})
		}
		return map[string]any{"entries": out}, nil
	})
	r.Register("workspacePorts.scan", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Roots []string `json:"roots"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ports, err := fs.ScanListeningPorts(ctx, p.Roots)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ports": ports}, nil
	})
}

func (d *Daemon) registerBrowserFacades(r *rpc.Router) {
	r.Register("browser.tabList", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		snap := d.browserPool.Snapshot()
		return map[string]any{
			"activeCount": d.browserPool.CountActive(),
			"maxPages":    snap.MaxPages,
			"dialogOpen":  snap.DialogOpen,
		}, nil
	})
	r.Register("browser.tabCreate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PartitionID string `json:"partitionId"`
			PageID      string `json:"pageId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.PageID == "" {
			return nil, fmt.Errorf("%w: pageId is required", contracts.ErrInvalidParams)
		}
		if err := d.browserContract.OpenPage(ctx, p.PartitionID, p.PageID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "pageId": p.PageID}, nil
	})
	r.Register("browser.tabClose", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.browserContract.ClosePage(ctx, p.PageID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "pageId": p.PageID}, nil
	})
}

func (d *Daemon) registerOrchestrationAndApprovalFacades(r *rpc.Router) {
	r.Register("orchestration.approvalAnswer", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID                 string `json:"id"`
			CurrentIncarnation uint64 `json:"currentIncarnation"`
			Decision           string `json:"decision"`
			ByPerson           bool   `json:"byPerson"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		dec := contracts.ApprovalDeny
		if strings.EqualFold(p.Decision, "allow") {
			dec = contracts.ApprovalAllow
		}
		eff, err := d.approvalsContract.Answer(p.ID, p.CurrentIncarnation, dec, p.ByPerson)
		if err != nil {
			return nil, err
		}
		return map[string]any{"id": p.ID, "decision": eff}, nil
	})
	r.Register("orchestration.check", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{
			"convergence":         d.orchestrator.Convergence(),
			"lastDispatchedEpoch": d.orchestrator.LastDispatchedEpoch(),
		}, nil
	})
	r.Register("orchestration.reset", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.orchestrator.ResetCircuit()
		return map[string]any{"ok": true}, nil
	})
	r.Register("orchestration.dispatch", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TaskID string `json:"taskId"`
			Epoch  uint64 `json:"epoch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		tok, err := d.orchestrator.IssueToken(p.TaskID, p.Epoch)
		if err != nil {
			return nil, err
		}
		return tok, nil
	})
}

func (d *Daemon) registerAuthAccountsAndUsageFacades(r *rpc.Router) {
	r.Register("accounts.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Provider string `json:"provider"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Provider == "" {
			return d.accounts.ExportSummary(), nil
		}
		recs, err := d.accounts.List(auth.AccountProvider(p.Provider))
		if err != nil {
			return nil, err
		}
		return map[string]any{"provider": p.Provider, "accounts": recs}, nil
	})
	r.Register("pairing.revokeDevice", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			DeviceID string `json:"deviceId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.authManager.RevokePairing(p.DeviceID); err != nil {
			return nil, err
		}
		if d.wsServer != nil {
			d.wsServer.RevokeDevice(p.DeviceID)
		}
		return map[string]any{"ok": true, "deviceId": p.DeviceID}, nil
	})
	r.Register("usage.call", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Op       string `json:"op"`
			Provider string `json:"provider"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		switch p.Op {
		case "rateLimits":
			return map[string]any{"snapshots": d.rateLimits.ListSnapshots()}, nil
		case "summary", "":
			return d.usage.GetSummary(ctx, chat.UsageFilter{})
		case "snapshot":
			return d.usage.GetSnapshot(ctx, chat.UsageProvider(p.Provider))
		default:
			return nil, fmt.Errorf("%w: unknown usage op %q", contracts.ErrInvalidParams, p.Op)
		}
	})
}

func (d *Daemon) registerAgentAndChatFacades(r *rpc.Router) {
	r.Register("agent.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"providers": d.agentRegistry.List(), "count": d.agentRegistry.Count()}, nil
	})
	r.Register("agent.show", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		spec, ok := d.agentRegistry.Get(p.ID)
		if !ok {
			return nil, fmt.Errorf("%w: unknown provider %q", contracts.ErrInvalidParams, p.ID)
		}
		return spec, nil
	})
	r.Register("agentActivity.marks", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"entries": d.agentStatus.ListAll()}, nil
	})
	r.Register("preflight.detectAgents", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"agents": d.agentRegistry.DetectAllCLI()}, nil
	})
	r.Register("preflight.installedAgents", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		all := d.agentRegistry.DetectAllCLI()
		found := make([]any, 0)
		for _, a := range all {
			if a.Found {
				found = append(found, a)
			}
		}
		return map[string]any{"agents": found}, nil
	})
	r.Register("preflight.check", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{
			"health": d.Health(),
			"agents": d.agentRegistry.DetectAllCLI(),
		}, nil
	})

	r.Register("aiVault.searchSessions", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req chat.VaultSearchRequest
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		return d.vault.Search(ctx, req)
	})
	r.Register("aiVault.searchStatus", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"enabled": true, "ready": true}, nil
	})
	r.Register("artifacts.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"artifacts": d.artifacts.ListShareRecords()}, nil
	})
	r.Register("nativeChat.readSession", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sess, err := d.journal.GetSession(p.SessionID)
		if err != nil {
			return nil, err
		}
		events, err := d.journal.Events(p.SessionID, chat.EventQuery{})
		if err != nil {
			return nil, err
		}
		return map[string]any{"session": sess, "events": events}, nil
	})
}

func (d *Daemon) registerBotsAndAutomationFacades(r *rpc.Router) {
	r.Register("bots.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"bots": d.botEngine.List()}, nil
	})
	r.Register("bots.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var b botsengine.Bot
		if err := decodeParams(params, &b); err != nil {
			return nil, err
		}
		return d.botEngine.Create(ctx, b)
	})
	r.Register("bots.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.botEngine.Delete(ctx, p.ID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": p.ID}, nil
	})

	r.Register("automation.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"automations": d.botScheduler.List()}, nil
	})
	r.Register("automation.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var a botsscheduler.Automation
		if err := decodeParams(params, &a); err != nil {
			return nil, err
		}
		return d.botScheduler.Create(ctx, a)
	})
	r.Register("automation.show", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.botScheduler.Get(p.ID)
	})
	r.Register("automation.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var a botsscheduler.Automation
		if err := decodeParams(params, &a); err != nil {
			return nil, err
		}
		return d.botScheduler.Update(ctx, a)
	})
	r.Register("automation.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.botScheduler.Delete(ctx, p.ID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": p.ID}, nil
	})
	r.Register("automation.runs", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"runs": d.botScheduler.History(p.ID)}, nil
	})
}

func (d *Daemon) registerExtensionsFacades(r *rpc.Router) {
	r.Register("plugins.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"plugins": []any{}}, nil
	})
	r.Register("plugins.restart", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.pluginBridge.Restart(ctx, p.PluginID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "status": d.pluginBridge.Status(p.PluginID)}, nil
	})
	r.Register("plugins.invokeCommand", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID  string `json:"pluginId"`
			CommandID string `json:"commandId"`
			Args      any    `json:"args"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var result any
		if err := d.pluginBridge.DispatchCommand(ctx, p.PluginID, p.CommandID, p.Args, &result); err != nil {
			return nil, err
		}
		return map[string]any{"result": result}, nil
	})

	r.Register("skills.listManagedInstalls", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{
			"needsRecovery": d.skillJournal.NeedsRecovery(),
			"skills":        []any{},
		}, nil
	})
	r.Register("skills.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.skillManager.Delete(ctx, p.Name); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name}, nil
	})
	r.Register("skills.removeInstall", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.skillManager.Remove(ctx, p.Name); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name}, nil
	})

	r.Register("mcpServers.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{
			"servers": d.mcpHost.Servers(),
			"epoch":   d.mcpHost.Epoch(),
		}, nil
	})
	r.Register("mcpServers.add", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var cfg mcp.ServerConfig
		if err := decodeParams(params, &cfg); err != nil {
			return nil, err
		}
		info, err := d.mcpHost.RegisterAndStart(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return info, nil
	})
	r.Register("mcpServers.remove", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.mcpHost.Remove(ctx, p.Name); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name}, nil
	})
}
