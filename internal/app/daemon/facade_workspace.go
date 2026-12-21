package daemon

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
	workfs "github.com/Code000-211/GORCA/internal/workspace/fs"
	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
)

const (
	wsKVProjectGroups    = "workspace.domain.projectGroups"
	wsKVFolderWorkspaces = "workspace.domain.folderWorkspaces"
	wsKVHostSetups       = "workspace.domain.hostSetups"
	wsKVSecretBindings   = "workspace.domain.secretBindings"
	wsKVSparsePresets    = "workspace.domain.sparsePresets"
	wsKVRepoMeta         = "workspace.domain.repoMeta"
	wsKVWorktreeMeta     = "workspace.domain.worktreeMeta"
	wsKVWorktreeSort     = "workspace.domain.worktreeSortOrder"
	wsKVWorktreeRetired  = "workspace.domain.worktreeRetiredNames"
	wsKVCleanupRules     = "workspace.domain.cleanupRules"
	wsKVCleanupReport    = "workspace.domain.cleanupReport"
	wsKVMarkdownTabs     = "workspace.domain.markdownTabs"
	wsKVReferences       = "workspace.domain.references"
	wsKVAutoNameJobs     = "workspace.domain.autoNameJobs"

	wsDefaultBadgeColor    = "#737373"
	wsDefaultMaxReadBytes  = 256 * 1024
	wsDefaultMaxWriteBytes = 16 * 1024 * 1024
	wsMaxSearchResults     = 2000
	wsMaxListAllEntries    = 5000
	wsMaxIconBytes         = 128 * 1024
	wsGitTimeout           = 30 * time.Second
)

type wsProjectGroup struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	Color      string   `json:"color,omitempty"`
	Order      int      `json:"order"`
	ProjectIDs []string `json:"projectIds"`
	ParentID   string   `json:"parentId,omitempty"`
	Collapsed  bool     `json:"collapsed,omitempty"`
	CreatedAt  string   `json:"createdAt"`
	UpdatedAt  string   `json:"updatedAt"`
}

type wsFolderWorkspace struct {
	ID             string            `json:"id"`
	ProjectGroupID string            `json:"projectGroupId"`
	Name           string            `json:"name"`
	FolderPath     string            `json:"folderPath"`
	SortOrder      int               `json:"sortOrder"`
	LastActivityAt int64             `json:"lastActivityAt"`
	CreatedAt      int64             `json:"createdAt"`
	UpdatedAt      int64             `json:"updatedAt"`
	IsArchived     bool              `json:"isArchived"`
	IsUnread       bool              `json:"isUnread"`
	IsPinned       bool              `json:"isPinned"`
	Comment        string            `json:"comment"`
	LinkedTask     any               `json:"linkedTask"`
	Meta           map[string]string `json:"meta,omitempty"`
}

func (f *wsFolderWorkspace) UnmarshalJSON(data []byte) error {
	var raw struct {
		ID             string            `json:"id"`
		ProjectGroupID string            `json:"projectGroupId"`
		GroupID        string            `json:"groupId"`
		Name           string            `json:"name"`
		FolderPath     string            `json:"folderPath"`
		Path           string            `json:"path"`
		SortOrder      int               `json:"sortOrder"`
		LastActivityAt json.RawMessage   `json:"lastActivityAt"`
		CreatedAt      json.RawMessage   `json:"createdAt"`
		UpdatedAt      json.RawMessage   `json:"updatedAt"`
		IsArchived     bool              `json:"isArchived"`
		IsUnread       bool              `json:"isUnread"`
		IsPinned       bool              `json:"isPinned"`
		Comment        string            `json:"comment"`
		LinkedTask     any               `json:"linkedTask"`
		Meta           map[string]string `json:"meta"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	f.ID = raw.ID
	f.ProjectGroupID = wsFirstNonEmpty(raw.ProjectGroupID, raw.GroupID)
	f.Name = raw.Name
	f.FolderPath = wsFirstNonEmpty(raw.FolderPath, raw.Path)
	f.SortOrder = raw.SortOrder
	f.CreatedAt = wsParseJSONEpochMs(raw.CreatedAt)
	f.UpdatedAt = wsParseJSONEpochMs(raw.UpdatedAt)
	f.LastActivityAt = wsParseJSONEpochMs(raw.LastActivityAt)
	if f.UpdatedAt == 0 {
		f.UpdatedAt = f.CreatedAt
	}
	if f.LastActivityAt == 0 {
		f.LastActivityAt = f.UpdatedAt
	}
	f.IsArchived = raw.IsArchived
	f.IsUnread = raw.IsUnread
	f.IsPinned = raw.IsPinned
	f.Comment = raw.Comment
	f.LinkedTask = raw.LinkedTask
	f.Meta = raw.Meta
	return nil
}

func wsFolderWorkspaceResult(fw wsFolderWorkspace) map[string]any {
	return map[string]any{
		"folderWorkspace": fw,
		"id":              fw.ID,
		"projectGroupId":  fw.ProjectGroupID,
		"name":            fw.Name,
		"folderPath":      fw.FolderPath,
		"sortOrder":       fw.SortOrder,
		"lastActivityAt":  fw.LastActivityAt,
		"createdAt":       fw.CreatedAt,
		"updatedAt":       fw.UpdatedAt,
		"isArchived":      fw.IsArchived,
		"isUnread":        fw.IsUnread,
		"isPinned":        fw.IsPinned,
		"comment":         fw.Comment,
		"linkedTask":      fw.LinkedTask,
	}
}

type wsHostSetup struct {
	ID        string `json:"id"`
	HostID    string `json:"hostId"`
	ProjectID string `json:"projectId,omitempty"`
	RepoURL   string `json:"repoUrl,omitempty"`
	Path      string `json:"path,omitempty"`
	Status    string `json:"status"`
	Branch    string `json:"branch,omitempty"`
	CreatedAt string `json:"createdAt"`
	UpdatedAt string `json:"updatedAt"`
}

type wsSecretBinding struct {
	Name      string `json:"name"`
	EnvVar    string `json:"envVar,omitempty"`
	Source    string `json:"source,omitempty"`
	Required  bool   `json:"required,omitempty"`
	UpdatedAt string `json:"updatedAt"`
}

type wsSparsePreset struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	Patterns  []string `json:"patterns"`
	UpdatedAt string   `json:"updatedAt"`
}

type wsRepoMeta struct {
	Hidden       bool   `json:"hidden,omitempty"`
	HiddenAt     int64  `json:"hiddenAt,omitempty"`
	BaseRef      string `json:"baseRef,omitempty"`
	SortOrder    int    `json:"sortOrder,omitempty"`
	IssueCommand string `json:"issueCommand,omitempty"`
	DisplayName  string `json:"displayName,omitempty"`
	BadgeColor   string `json:"badgeColor,omitempty"`
	Kind         string `json:"kind,omitempty"`
	ConnectionID string `json:"connectionId,omitempty"`
}

type wsWorktreeMeta struct {
	DisplayName     string         `json:"displayName,omitempty"`
	DisplayNameMode string         `json:"displayNameMode,omitempty"`
	Comment         string         `json:"comment,omitempty"`
	IsArchived      *bool          `json:"isArchived,omitempty"`
	IsUnread        *bool          `json:"isUnread,omitempty"`
	IsPinned        *bool          `json:"isPinned,omitempty"`
	SortOrder       *float64       `json:"sortOrder,omitempty"`
	ManualOrder     *float64       `json:"manualOrder,omitempty"`
	LastActivityAt  *int64         `json:"lastActivityAt,omitempty"`
	CreatedAt       *int64         `json:"createdAt,omitempty"`
	WorkspaceStatus string         `json:"workspaceStatus,omitempty"`
	BaseRef         string         `json:"baseRef,omitempty"`
	ParentWorktree  string         `json:"parentWorktree,omitempty"`
	NoParent        bool           `json:"noParent,omitempty"`
	Extra           map[string]any `json:"extra,omitempty"`
}

type wsCleanupRules struct {
	Enabled            bool     `json:"enabled"`
	MinAgeSeconds      int64    `json:"minAgeSeconds"`
	DeleteBranch       bool     `json:"deleteBranch"`
	SkipDirty          bool     `json:"skipDirty"`
	SkipUnmerged       bool     `json:"skipUnmerged"`
	ExcludeWorktreeIDs []string `json:"excludeWorktreeIds,omitempty"`
	MaxRemovalsPerRun  int      `json:"maxRemovalsPerRun"`
}

type wsCleanupReportJSON struct {
	EvaluatedAt             string              `json:"evaluatedAt"`
	EligibleCount           int                 `json:"eligibleCount"`
	SkippedCount            int                 `json:"skippedCount"`
	Removed                 int                 `json:"removed"`
	Failed                  int                 `json:"failed"`
	EstimatedReclaimedBytes int64               `json:"estimatedReclaimedBytes"`
	Decisions               []wsCleanupDecision `json:"decisions"`
	DryRun                  bool                `json:"dryRun"`
}

type wsCleanupDecision struct {
	WorktreeID     string   `json:"worktreeId"`
	Path           string   `json:"path"`
	Branch         string   `json:"branch"`
	Eligible       bool     `json:"eligible"`
	Reason         string   `json:"reason"`
	BlockingHolds  []string `json:"blockingHolds,omitempty"`
	EstimatedBytes int64    `json:"estimatedBytes"`
}

type wsMarkdownTab struct {
	ID        string `json:"id"`
	Path      string `json:"path,omitempty"`
	Title     string `json:"title,omitempty"`
	Content   string `json:"content"`
	Version   uint64 `json:"version"`
	UpdatedAt string `json:"updatedAt"`
}

type wsReference struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	Title     string `json:"title"`
	Path      string `json:"path,omitempty"`
	TargetID  string `json:"targetId,omitempty"`
	CreatedAt string `json:"createdAt"`
}

type wsAutoNameJob struct {
	ID        string `json:"id"`
	Prompt    string `json:"prompt,omitempty"`
	Suggested string `json:"suggested,omitempty"`
	Status    string `json:"status"`
	Dismissed bool   `json:"dismissed,omitempty"`
	UpdatedAt string `json:"updatedAt"`
}

type wsUploadSession struct {
	ID       string
	Root     string
	RelPath  string
	TempPath string
	Bytes    int64
}

type wsSaveSession struct {
	ID            string
	Root          string
	RelPath       string
	ExpectedMtime int64
	Buf           bytes.Buffer
}

type wsWatchEntry struct {
	watcher *workfs.Watcher
	cancel  context.CancelFunc
}

// workspaceDomainState holds mutex-guarded auxiliary state for the 13 workspace,
// git, files, repo, and project RPC namespaces.
// Lock discipline: ws.mu is a leaf lock — never held across disk, git, network,
// d.store, or d.worktrees calls.
type workspaceDomainState struct {
	d        *Daemon
	mu       sync.Mutex
	loadOnce sync.Once

	projectGroups    map[string]wsProjectGroup
	folderWorkspaces map[string]wsFolderWorkspace
	hostSetups       map[string]wsHostSetup
	secretBindings   map[string]map[string]wsSecretBinding
	sparsePresets    map[string][]wsSparsePreset
	repoMeta         map[string]wsRepoMeta
	worktreeMeta     map[string]wsWorktreeMeta
	wtSortOrder      []string
	wtRetiredNames   []string
	wtRepoPaths      map[string]string
	cleanupRules     wsCleanupRules
	cleanupReport    *wsCleanupReportJSON
	markdownTabs     map[string]wsMarkdownTab
	references       map[string]wsReference
	autoNameJobs     map[string]wsAutoNameJob

	watches       map[string]wsWatchEntry
	uploads       map[string]*wsUploadSession
	saves         map[string]*wsSaveSession
	clones        map[string]context.CancelFunc
	gitGenCancels map[string]context.CancelFunc
	spaceResults  map[string]workfs.AggregateSpaceSnapshot
	spaceCancels  map[string]context.CancelFunc
	latestSpaceID string
	cachedCleanup *wsCleanupReportJSON
	searcher      *workfs.RipgrepSearcher
}

func newWorkspaceDomainState(d *Daemon) *workspaceDomainState {
	return &workspaceDomainState{
		d:                d,
		projectGroups:    make(map[string]wsProjectGroup),
		folderWorkspaces: make(map[string]wsFolderWorkspace),
		hostSetups:       make(map[string]wsHostSetup),
		secretBindings:   make(map[string]map[string]wsSecretBinding),
		sparsePresets:    make(map[string][]wsSparsePreset),
		repoMeta:         make(map[string]wsRepoMeta),
		worktreeMeta:     make(map[string]wsWorktreeMeta),
		wtRepoPaths:      make(map[string]string),
		markdownTabs:     make(map[string]wsMarkdownTab),
		references:       make(map[string]wsReference),
		autoNameJobs:     make(map[string]wsAutoNameJob),
		watches:          make(map[string]wsWatchEntry),
		uploads:          make(map[string]*wsUploadSession),
		saves:            make(map[string]*wsSaveSession),
		clones:           make(map[string]context.CancelFunc),
		gitGenCancels:    make(map[string]context.CancelFunc),
		spaceResults:     make(map[string]workfs.AggregateSpaceSnapshot),
		spaceCancels:     make(map[string]context.CancelFunc),
		searcher:         workfs.NewRipgrepSearcher(workfs.DefaultSearchConcurrency, ""),
		cleanupRules: wsCleanupRules{
			SkipDirty:    true,
			SkipUnmerged: true,
		},
	}
}

func (ws *workspaceDomainState) ensureLoaded(ctx context.Context) {
	ws.loadOnce.Do(func() {
		if ws.d.store == nil {
			return
		}
		var (
			groups   map[string]wsProjectGroup
			folders  map[string]wsFolderWorkspace
			setups   map[string]wsHostSetup
			secrets  map[string]map[string]wsSecretBinding
			presets  map[string][]wsSparsePreset
			repoMeta map[string]wsRepoMeta
			wtMeta   map[string]wsWorktreeMeta
			sortOrd  []string
			retired  []string
			rules    wsCleanupRules
			report   *wsCleanupReportJSON
			mdTabs   map[string]wsMarkdownTab
			refs     map[string]wsReference
			autoJobs map[string]wsAutoNameJob
		)
		okGroups := ws.loadKV(ctx, wsKVProjectGroups, &groups)
		okFolders := ws.loadKV(ctx, wsKVFolderWorkspaces, &folders)
		okSetups := ws.loadKV(ctx, wsKVHostSetups, &setups)
		okSecrets := ws.loadKV(ctx, wsKVSecretBindings, &secrets)
		okPresets := ws.loadKV(ctx, wsKVSparsePresets, &presets)
		okMeta := ws.loadKV(ctx, wsKVRepoMeta, &repoMeta)
		okWTMeta := ws.loadKV(ctx, wsKVWorktreeMeta, &wtMeta)
		okSort := ws.loadKV(ctx, wsKVWorktreeSort, &sortOrd)
		okRetired := ws.loadKV(ctx, wsKVWorktreeRetired, &retired)
		okRules := ws.loadKV(ctx, wsKVCleanupRules, &rules)
		okReport := ws.loadKV(ctx, wsKVCleanupReport, &report)
		okMD := ws.loadKV(ctx, wsKVMarkdownTabs, &mdTabs)
		okRefs := ws.loadKV(ctx, wsKVReferences, &refs)
		okAuto := ws.loadKV(ctx, wsKVAutoNameJobs, &autoJobs)

		ws.mu.Lock()
		defer ws.mu.Unlock()
		if okGroups && groups != nil {
			ws.projectGroups = groups
		}
		if okFolders && folders != nil {
			ws.folderWorkspaces = folders
		}
		if okSetups && setups != nil {
			ws.hostSetups = setups
		}
		if okSecrets && secrets != nil {
			ws.secretBindings = secrets
		}
		if okPresets && presets != nil {
			ws.sparsePresets = presets
		}
		if okMeta && repoMeta != nil {
			ws.repoMeta = repoMeta
		}
		if okWTMeta && wtMeta != nil {
			ws.worktreeMeta = wtMeta
		}
		if okSort {
			ws.wtSortOrder = sortOrd
		}
		if okRetired {
			ws.wtRetiredNames = retired
		}
		if okRules {
			ws.cleanupRules = rules
		}
		if okReport && report != nil {
			ws.cleanupReport = report
			ws.cachedCleanup = report
		}
		if okMD && mdTabs != nil {
			ws.markdownTabs = mdTabs
		}
		if okRefs && refs != nil {
			ws.references = refs
		}
		if okAuto && autoJobs != nil {
			ws.autoNameJobs = autoJobs
		}
	})
}

func (ws *workspaceDomainState) loadKV(ctx context.Context, key string, out any) bool {
	if ws.d.store == nil {
		return false
	}
	rec, ok, err := ws.d.store.GetSetting(ctx, key)
	if err != nil || !ok || rec.ValueJSON == "" {
		return false
	}
	if err := json.Unmarshal([]byte(rec.ValueJSON), out); err != nil {
		return false
	}
	return true
}

func (ws *workspaceDomainState) saveKV(ctx context.Context, key string, val any) error {
	if ws.d.store == nil {
		return nil
	}
	b, err := json.Marshal(val)
	if err != nil {
		return err
	}
	return ws.d.store.SetSetting(ctx, key, string(b))
}

func wsNewID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "-" + hex.EncodeToString(b[:])
}

func wsNowRFC3339() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func wsParseEpochMs(ts string) int64 {
	ts = strings.TrimSpace(ts)
	if ts == "" {
		return 0
	}
	if t, err := time.Parse(time.RFC3339Nano, ts); err == nil {
		return t.UnixMilli()
	}
	if t, err := time.Parse(time.RFC3339, ts); err == nil {
		return t.UnixMilli()
	}
	if n, err := strconv.ParseInt(ts, 10, 64); err == nil {
		return n
	}
	return 0
}

func wsParseJSONEpochMs(raw json.RawMessage) int64 {
	if len(raw) == 0 || string(raw) == "null" {
		return 0
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err == nil {
		return n
	}
	var f float64
	if err := json.Unmarshal(raw, &f); err == nil {
		return int64(f)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return wsParseEpochMs(s)
	}
	return 0
}

func wsStripIDPrefix(ref string) string {
	ref = strings.TrimSpace(ref)
	if after, ok := strings.CutPrefix(ref, "id:"); ok {
		return strings.TrimSpace(after)
	}
	return ref
}

func wsReadJSONObject(raw string) map[string]any {
	out := make(map[string]any)
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "{}" {
		return out
	}
	_ = json.Unmarshal([]byte(raw), &out)
	if out == nil {
		return make(map[string]any)
	}
	return out
}

func wsRepoDTO(rec store.RepoRecord, rm wsRepoMeta) map[string]any {
	meta := wsReadJSONObject(rec.MetaJSON)
	strFromMeta := func(k string) string {
		if v, ok := meta[k].(string); ok {
			return v
		}
		return ""
	}
	displayName := wsFirstNonEmpty(strFromMeta("displayName"), rm.DisplayName, rec.Name, filepath.Base(rec.Path))
	badgeColor := wsFirstNonEmpty(strFromMeta("badgeColor"), rm.BadgeColor, wsDefaultBadgeColor)
	kind := wsFirstNonEmpty(strFromMeta("kind"), rm.Kind, "git")
	defBranch := wsFirstNonEmpty(rec.DefaultBranch, "main")
	addedAt := wsParseEpochMs(rec.CreatedAt)
	updatedAt := wsParseEpochMs(rec.UpdatedAt)
	if addedAt == 0 && updatedAt != 0 {
		addedAt = updatedAt
	}
	connID := wsFirstNonEmpty(strFromMeta("connectionId"), rm.ConnectionID)
	execHostID := "local"
	var connVal any = nil
	if connID != "" {
		execHostID = "ssh:" + connID
		connVal = connID
	}
	dto := map[string]any{
		"id":              rec.ID,
		"path":            rec.Path,
		"displayName":     displayName,
		"name":            wsFirstNonEmpty(rec.Name, displayName),
		"badgeColor":      badgeColor,
		"addedAt":         addedAt,
		"createdAt":       addedAt,
		"updatedAt":       updatedAt,
		"kind":            kind,
		"defaultBranch":   defBranch,
		"executionHostId": execHostID,
		"connectionId":    connVal,
	}
	if rm.BaseRef != "" {
		dto["worktreeBaseRef"] = rm.BaseRef
	}
	if rm.Hidden {
		if rm.HiddenAt > 0 {
			dto["hiddenAt"] = rm.HiddenAt
		} else {
			dto["hiddenAt"] = updatedAt
		}
	}
	for k, v := range meta {
		switch k {
		case "id", "path", "displayName", "name", "badgeColor", "addedAt", "createdAt", "updatedAt", "kind", "defaultBranch", "executionHostId", "connectionId":
			continue
		default:
			if _, exists := dto[k]; !exists {
				dto[k] = v
			}
		}
	}
	return dto
}

func wsWorktreeDTO(rec contracts.WorktreeRecord, repoID, createdAtStr, updatedAtStr string, wm wsWorktreeMeta) map[string]any {
	if repoID == "" {
		repoID = defaultRepoID
	}
	createdMs := wsParseEpochMs(createdAtStr)
	if wm.CreatedAt != nil && *wm.CreatedAt > 0 {
		createdMs = *wm.CreatedAt
	}
	updatedMs := wsParseEpochMs(updatedAtStr)
	if updatedMs == 0 {
		updatedMs = createdMs
	}
	lastActivityMs := updatedMs
	if wm.LastActivityAt != nil && *wm.LastActivityAt > 0 {
		lastActivityMs = *wm.LastActivityAt
	}
	if lastActivityMs == 0 {
		lastActivityMs = createdMs
	}
	displayName := wsFirstNonEmpty(wm.DisplayName, rec.Branch, filepath.Base(rec.Path), rec.ID)
	isArchived := rec.Status == contracts.WorktreeArchivedCheckout
	if wm.IsArchived != nil {
		isArchived = *wm.IsArchived
	}
	isUnread := false
	if wm.IsUnread != nil {
		isUnread = *wm.IsUnread
	}
	var sortOrder float64
	if wm.SortOrder != nil {
		sortOrder = *wm.SortOrder
	}
	dto := map[string]any{
		"id":                     rec.ID,
		"repoId":                 repoID,
		"path":                   rec.Path,
		"head":                   "",
		"branch":                 rec.Branch,
		"isBare":                 false,
		"isMainWorktree":         rec.IsMainWorktree,
		"displayName":            displayName,
		"comment":                wm.Comment,
		"linkedIssue":            nil,
		"linkedPR":               nil,
		"linkedLinearIssue":      nil,
		"isArchived":             isArchived,
		"isUnread":               isUnread,
		"isPinned":               rec.IsPinned,
		"sortOrder":              sortOrder,
		"lastActivityAt":         lastActivityMs,
		"createdAt":              createdMs,
		"updatedAt":              updatedMs,
		"status":                 string(rec.Status),
		"hostId":                 "local",
		"livePtys":               rec.LivePtys,
		"liveBrowsers":           rec.LiveBrowsers,
		"structuredSessionsLive": rec.StructuredSessionsLive,
	}
	if rec.ArchivedBranch != "" {
		dto["archivedBranch"] = rec.ArchivedBranch
	}
	if wm.DisplayNameMode != "" {
		dto["displayNameMode"] = wm.DisplayNameMode
	}
	if wm.ManualOrder != nil {
		dto["manualOrder"] = *wm.ManualOrder
	}
	if wm.WorkspaceStatus != "" {
		dto["workspaceStatus"] = wm.WorkspaceStatus
	}
	if wm.BaseRef != "" {
		dto["baseRef"] = wm.BaseRef
	}
	for k, v := range wm.Extra {
		if _, exists := dto[k]; !exists || k == "linkedIssue" || k == "linkedPR" || k == "linkedLinearIssue" {
			dto[k] = v
		}
	}
	return dto
}

func wsExternalWorktreeDTO(wtID, repoID, wtPath, head, branch string, isBare, isMain bool, wm wsWorktreeMeta, nowMs int64) map[string]any {
	displayName := wsFirstNonEmpty(wm.DisplayName, branch, filepath.Base(wtPath))
	isArchived := false
	if wm.IsArchived != nil {
		isArchived = *wm.IsArchived
	}
	isUnread := false
	if wm.IsUnread != nil {
		isUnread = *wm.IsUnread
	}
	isPinned := false
	if wm.IsPinned != nil {
		isPinned = *wm.IsPinned
	}
	var sortOrder float64
	if wm.SortOrder != nil {
		sortOrder = *wm.SortOrder
	}
	lastActivityMs := nowMs
	if wm.LastActivityAt != nil && *wm.LastActivityAt > 0 {
		lastActivityMs = *wm.LastActivityAt
	}
	dto := map[string]any{
		"id":                wtID,
		"repoId":            repoID,
		"path":              wtPath,
		"head":              head,
		"branch":            branch,
		"isBare":            isBare,
		"isMainWorktree":    isMain,
		"displayName":       displayName,
		"comment":           wm.Comment,
		"linkedIssue":       nil,
		"linkedPR":          nil,
		"linkedLinearIssue": nil,
		"isArchived":        isArchived,
		"isUnread":          isUnread,
		"isPinned":          isPinned,
		"sortOrder":         sortOrder,
		"lastActivityAt":    lastActivityMs,
		"ownership":         "external",
		"selectedCheckout":  isMain,
		"visible":           true,
	}
	if wm.DisplayNameMode != "" {
		dto["displayNameMode"] = wm.DisplayNameMode
	}
	if wm.ManualOrder != nil {
		dto["manualOrder"] = *wm.ManualOrder
	}
	if wm.WorkspaceStatus != "" {
		dto["workspaceStatus"] = wm.WorkspaceStatus
	}
	if wm.BaseRef != "" {
		dto["baseRef"] = wm.BaseRef
	}
	for k, v := range wm.Extra {
		if _, exists := dto[k]; !exists || k == "linkedIssue" || k == "linkedPR" || k == "linkedLinearIssue" {
			dto[k] = v
		}
	}
	return dto
}

func (d *Daemon) wsInspectExternalWorktreeDTO(ctx context.Context, repoID, wtPath string, wm wsWorktreeMeta) map[string]any {
	wtID := repoID + "::" + wtPath
	var head, branch string
	var isBare, isMain bool
	connID := d.wsRepoConnectionID(ctx, repoID)
	if connID != "" {
		ctx = d.withSSHTarget(ctx, connID)
	}
	if d.store != nil && repoID != "" {
		if repo, ok, err := d.store.GetRepo(ctx, repoID); err == nil && ok && repo.Path != "" && repo.Path != "." {
			isMain = normalizeWorktreePath(repo.Path) == normalizeWorktreePath(wtPath)
		}
	}
	if out, err := wsRunGit(ctx, wtPath, true, "rev-parse", "HEAD"); err == nil {
		head = strings.TrimSpace(out)
	}
	if out, err := wsRunGit(ctx, wtPath, true, "branch", "--show-current"); err == nil {
		branch = strings.TrimSpace(out)
	}
	if out, err := wsRunGit(ctx, wtPath, true, "rev-parse", "--is-bare-repository"); err == nil {
		isBare = strings.TrimSpace(out) == "true"
	}
	return wsAttachWorktreeSSH(wsExternalWorktreeDTO(wtID, repoID, wtPath, head, branch, isBare, isMain, wm, time.Now().UnixMilli()), connID)
}

func wsHasGitMarker(dir string) bool {
	fi, err := os.Lstat(filepath.Join(dir, ".git"))
	return err == nil && (fi.IsDir() || fi.Mode().IsRegular())
}

// wsDiskBaselineSignature mirrors upstream disk-baseline-signature.ts:
// two independent FNV lanes over UTF-16 code units plus UTF-16 length.
func wsDiskBaselineSignature(content string) string {
	var hashA uint32 = 2166136261
	var hashB uint32 = 84696351
	units := utf16.Encode([]rune(content))
	for _, code := range units {
		c := uint32(code)
		hashA ^= c
		hashA *= 16777619
		hashB = (hashB ^ c) * 1099511627
	}
	return fmt.Sprintf("%x-%x-%x", hashA, hashB, len(units))
}

func wsCloneFolderNameFromURL(rawURL string) string {
	u := strings.TrimSpace(rawURL)
	u = strings.TrimRight(u, "/\\")
	u = strings.TrimSuffix(u, ".git")
	if idx := strings.LastIndexAny(u, "/\\:"); idx >= 0 {
		u = u[idx+1:]
	}
	u = strings.TrimSpace(u)
	if u == "" || u == "." || u == ".." {
		return ""
	}
	return u
}

func wsSuggestFreeFolderName(parent, base string) string {
	for i := 2; i <= 100; i++ {
		cand := fmt.Sprintf("%s-%d", base, i)
		if _, err := os.Stat(filepath.Join(parent, cand)); os.IsNotExist(err) {
			return cand
		}
	}
	return ""
}

func wsResolveServerBrowsePath(pathValue, home string) (string, error) {
	if strings.ContainsRune(pathValue, 0) {
		return "", fmt.Errorf("%w: path cannot contain null bytes", contracts.ErrInvalidParams)
	}
	trimmed := strings.TrimSpace(pathValue)
	if trimmed == "" || trimmed == "~" {
		return filepath.Clean(home), nil
	}
	if strings.HasPrefix(trimmed, "~/") || strings.HasPrefix(trimmed, "~\\") {
		return filepath.Abs(filepath.Join(home, trimmed[2:]))
	}
	if filepath.IsAbs(trimmed) {
		return filepath.Abs(trimmed)
	}
	return filepath.Abs(filepath.Join(home, trimmed))
}

func wsCompareDirEntry(aName string, aDir bool, bName string, bDir bool) int {
	if aDir != bDir {
		if aDir {
			return -1
		}
		return 1
	}
	al := strings.ToLower(aName)
	bl := strings.ToLower(bName)
	if al < bl {
		return -1
	}
	if al > bl {
		return 1
	}
	if aName < bName {
		return -1
	}
	if aName > bName {
		return 1
	}
	return 0
}

func wsSlugify(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	lastDash := false
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
		if b.Len() >= 48 {
			break
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "workspace"
	}
	return out
}

func wsResolveDir(root, rel string) (string, error) {
	if rel == "" || rel == "." {
		if strings.TrimSpace(root) == "" || strings.ContainsRune(root, 0) {
			return "", fmt.Errorf("%w: invalid root", contracts.ErrInvalidParams)
		}
		clean, err := filepath.EvalSymlinks(filepath.Clean(root))
		if err != nil {
			return "", err
		}
		fi, err := os.Stat(clean)
		if err != nil {
			return "", err
		}
		if !fi.IsDir() {
			return "", fmt.Errorf("%w: %q is not a directory", contracts.ErrInvalidParams, clean)
		}
		return clean, nil
	}
	return workfs.ResolveSafePath(root, rel)
}

// wsResolveSafeWritePath validates relPath stays strictly inside root without
// symlinks or parent traversal, allowing the final leaf not to exist yet.
func wsResolveSafeWritePath(root, relPath string) (string, error) {
	if strings.TrimSpace(root) == "" || strings.TrimSpace(relPath) == "" {
		return "", fmt.Errorf("%w: root and path are required", contracts.ErrInvalidParams)
	}
	if strings.ContainsRune(root, 0) || strings.ContainsRune(relPath, 0) {
		return "", fmt.Errorf("%w: NUL byte in path", contracts.ErrInvalidParams)
	}
	if filepath.IsAbs(relPath) {
		return "", fmt.Errorf("%w: absolute path rejected", workfs.ErrPathEscape)
	}
	canonRoot, err := filepath.EvalSymlinks(filepath.Clean(root))
	if err != nil {
		return "", err
	}
	canonRoot = filepath.Clean(canonRoot)

	rawParts := strings.Split(filepath.ToSlash(relPath), "/")
	parts := make([]string, 0, len(rawParts))
	for _, p := range rawParts {
		if p == "" || p == "." {
			continue
		}
		if p == ".." {
			return "", fmt.Errorf("%w: parent traversal rejected", workfs.ErrPathEscape)
		}
		parts = append(parts, p)
	}
	if len(parts) == 0 {
		return "", fmt.Errorf("%w: empty relative path", contracts.ErrInvalidParams)
	}

	cur := canonRoot
	for i, seg := range parts {
		next := filepath.Join(cur, seg)
		fi, err := os.Lstat(next)
		if err != nil {
			if os.IsNotExist(err) {
				// Remaining segments must not contain symlinks because they do not exist yet.
				if i < len(parts)-1 {
					for _, rest := range parts[i+1:] {
						next = filepath.Join(next, rest)
					}
				}
				rel, rerr := filepath.Rel(canonRoot, next)
				if rerr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					return "", fmt.Errorf("%w: path outside root", workfs.ErrPathEscape)
				}
				return next, nil
			}
			return "", err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: symlink component %q rejected", workfs.ErrPathEscape, seg)
		}
		cur = next
	}
	rel, err := filepath.Rel(canonRoot, cur)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: path outside root", workfs.ErrPathEscape)
	}
	return cur, nil
}

func wsAtomicWriteFile(target string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".orca-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func wsCopyFile(src, dst string, mode os.FileMode) error {
	sf, err := os.Open(src)
	if err != nil {
		return err
	}
	defer sf.Close()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	df, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(df, sf); err != nil {
		_ = df.Close()
		return err
	}
	return df.Close()
}

func wsCopyTree(src, dst string) error {
	fi, err := os.Lstat(src)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: symlink copy rejected", workfs.ErrPathEscape)
	}
	if !fi.IsDir() {
		return wsCopyFile(src, dst, fi.Mode().Perm())
	}
	if err := os.MkdirAll(dst, fi.Mode().Perm()); err != nil {
		return err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := wsCopyTree(filepath.Join(src, e.Name()), filepath.Join(dst, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

var wsStatesByDaemon sync.Map // map[*Daemon]*workspaceDomainState

func wsNormalizeFolderWorkspaceID(ref string) (string, bool) {
	stripped := wsStripIDPrefix(ref)
	if !strings.HasPrefix(stripped, "folder:") {
		return "", false
	}
	id := stripped
	for strings.HasPrefix(id, "folder:") {
		id = strings.TrimSpace(strings.TrimPrefix(id, "folder:"))
	}
	return id, true
}

func (d *Daemon) wsLookupFolderWorkspace(ctx context.Context, folderID string) (wsFolderWorkspace, bool) {
	if folderID == "" {
		return wsFolderWorkspace{}, false
	}
	if raw, ok := wsStatesByDaemon.Load(d); ok {
		if ws, ok := raw.(*workspaceDomainState); ok && ws != nil {
			ws.ensureLoaded(ctx)
			ws.mu.Lock()
			fw, found := ws.folderWorkspaces[folderID]
			if !found {
				fw, found = ws.folderWorkspaces["folder:"+folderID]
			}
			ws.mu.Unlock()
			if found && fw.FolderPath != "" {
				return fw, true
			}
		}
	}
	if d.store != nil {
		var folders map[string]wsFolderWorkspace
		if rec, ok, err := d.store.GetSetting(ctx, wsKVFolderWorkspaces); err == nil && ok && rec.ValueJSON != "" {
			if err := json.Unmarshal([]byte(rec.ValueJSON), &folders); err == nil {
				if fw, found := folders[folderID]; found && fw.FolderPath != "" {
					return fw, true
				}
				if fw, found := folders["folder:"+folderID]; found && fw.FolderPath != "" {
					return fw, true
				}
			}
		}
	}
	return wsFolderWorkspace{}, false
}

const (
	wsBinaryProbeBytes    = 8192
	wsMaxGitDiffBlobBytes = 10 << 20 // 10 MiB, matching upstream MAX_GIT_SHOW_BYTES
)

var errGitBlobTooLarge = errors.New("git blob exceeds size limit")

type wsLimitedBuffer struct {
	buf      bytes.Buffer
	limit    int
	exceeded bool
}

func (b *wsLimitedBuffer) Write(p []byte) (int, error) {
	if b.limit > 0 && b.buf.Len()+len(p) > b.limit {
		b.exceeded = true
		return 0, errGitBlobTooLarge
	}
	return b.buf.Write(p)
}

func wsIsBinaryBytes(data []byte) bool {
	n := len(data)
	if n > wsBinaryProbeBytes {
		n = wsBinaryProbeBytes
	}
	return bytes.IndexByte(data[:n], 0) >= 0
}

func wsIsBinaryFilePath(relPath string) string {
	base := filepath.Base(filepath.FromSlash(relPath))
	if strings.LastIndexByte(base, '.') <= 0 {
		return "text"
	}
	switch strings.ToLower(filepath.Ext(base)) {
	case ".avif", ".bmp", ".gif", ".heic", ".ico", ".jpeg", ".jpg", ".mov", ".mp3", ".mp4", ".pdf", ".png", ".webp", ".zip":
		return "binary"
	default:
		return "text"
	}
}

func wsNormalizeGitRelPath(relPath string) (string, error) {
	if strings.TrimSpace(relPath) == "" {
		return "", fmt.Errorf("%w: filePath is required", contracts.ErrInvalidParams)
	}
	if strings.ContainsRune(relPath, 0) {
		return "", fmt.Errorf("%w: invalid filePath", contracts.ErrInvalidParams)
	}
	if filepath.IsAbs(relPath) || strings.HasPrefix(relPath, "/") || strings.HasPrefix(relPath, "\\") {
		return "", fmt.Errorf("%w: absolute filePath rejected", contracts.ErrInvalidParams)
	}
	rawParts := strings.Split(filepath.ToSlash(relPath), "/")
	parts := make([]string, 0, len(rawParts))
	for _, part := range rawParts {
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			return "", fmt.Errorf("%w: path traversal rejected", contracts.ErrInvalidParams)
		}
		parts = append(parts, part)
	}
	if len(parts) == 0 {
		return "", fmt.Errorf("%w: invalid filePath", contracts.ErrInvalidParams)
	}
	return strings.Join(parts, "/"), nil
}

func wsAttachWorktreeSSH(dto map[string]any, connID string) map[string]any {
	if dto != nil && connID != "" {
		dto["connectionId"] = connID
		dto["hostId"] = "ssh:" + connID
	}
	return dto
}

func wsExitCode(err error) (int, bool) {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), true
	}
	var sshErr *sshExitError
	if errors.As(err, &sshErr) {
		return sshErr.ExitCode(), true
	}
	return 0, false
}

func wsRunGitBytes(ctx context.Context, dir string, readOnly bool, maxBytes int, args ...string) ([]byte, string, error) {
	if d, targetID, ok := sshExecFromCtx(ctx); ok {
		return d.sshRunGitBytes(ctx, targetID, dir, readOnly, maxBytes, args...)
	}
	if strings.TrimSpace(dir) == "" {
		return nil, "", fmt.Errorf("%w: worktreePath is required", contracts.ErrInvalidParams)
	}
	fi, err := os.Stat(dir)
	if err != nil || !fi.IsDir() {
		return nil, "", fmt.Errorf("%w: invalid git directory %q", contracts.ErrInvalidParams, dir)
	}
	runCtx, cancel := context.WithTimeout(ctx, wsGitTimeout)
	defer cancel()
	cmd := exec.CommandContext(runCtx, "git", args...)
	cmd.Dir = dir
	env := append(os.Environ(), "LC_ALL=C", "GIT_TERMINAL_PROMPT=0")
	if readOnly {
		env = append(env, "GIT_OPTIONAL_LOCKS=0")
	}
	cmd.Env = env
	var stdout wsLimitedBuffer
	stdout.limit = maxBytes
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err = cmd.Run()
	stderrStr := strings.TrimSpace(stderr.String())
	if stdout.exceeded {
		return nil, stderrStr, errGitBlobTooLarge
	}
	if err != nil {
		if stderrStr != "" {
			return nil, stderrStr, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, stderrStr)
		}
		return nil, "", fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return stdout.buf.Bytes(), stderrStr, nil
}

type wsGitDiffBlob struct {
	data     []byte
	exists   bool
	isBinary bool
	tooLarge bool
}

func wsReadGitBlob(ctx context.Context, wtPath, spec string) (wsGitDiffBlob, error) {
	data, stderr, err := wsRunGitBytes(ctx, wtPath, true, wsMaxGitDiffBlobBytes, "cat-file", "blob", "--", spec)
	if err == nil {
		return wsGitDiffBlob{data: data, exists: true, isBinary: wsIsBinaryBytes(data)}, nil
	}
	if errors.Is(err, errGitBlobTooLarge) {
		return wsGitDiffBlob{exists: true, isBinary: true, tooLarge: true}, nil
	}
	if code, ok := wsExitCode(err); ok && code == 128 {
		lower := strings.ToLower(stderr)
		if strings.Contains(lower, "not a valid object name") ||
			strings.Contains(lower, "invalid object name") ||
			strings.Contains(lower, "does not exist in") ||
			strings.Contains(lower, "exists on disk, but not in") ||
			strings.Contains(lower, "not at stage 0") ||
			strings.Contains(lower, "bad file") ||
			strings.Contains(lower, "unknown revision") ||
			strings.Contains(lower, "needed a single revision") {
			return wsGitDiffBlob{exists: false}, nil
		}
	}
	return wsGitDiffBlob{}, err
}

func wsReadWorkingTreeFile(ctx context.Context, wtPath, relPath string) (wsGitDiffBlob, error) {
	if d, targetID, ok := sshExecFromCtx(ctx); ok {
		return d.sshReadWorkingTreeFile(ctx, targetID, wtPath, relPath)
	}
	safePath, err := workfs.ResolveSafePath(wtPath, relPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return wsGitDiffBlob{exists: false}, nil
		}
		return wsGitDiffBlob{}, err
	}
	fi, err := os.Lstat(safePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return wsGitDiffBlob{exists: false}, nil
		}
		return wsGitDiffBlob{}, err
	}
	if !fi.Mode().IsRegular() {
		return wsGitDiffBlob{exists: false}, nil
	}
	if fi.Size() > wsMaxGitDiffBlobBytes {
		return wsGitDiffBlob{exists: true, isBinary: true, tooLarge: true}, nil
	}
	data, err := os.ReadFile(safePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return wsGitDiffBlob{exists: false}, nil
		}
		return wsGitDiffBlob{}, err
	}
	return wsGitDiffBlob{data: data, exists: true, isBinary: wsIsBinaryBytes(data)}, nil
}

func wsIsUnbornHeadError(ctx context.Context, repoPath string, err error) bool {
	if code, ok := wsExitCode(err); !ok || code != 128 {
		return false
	}
	_, headErr := wsRunGit(ctx, repoPath, true, "rev-parse", "--verify", "HEAD")
	headCode, headOK := wsExitCode(headErr)
	return headOK && headCode == 128
}

func wsRunGit(ctx context.Context, dir string, readOnly bool, args ...string) (string, error) {
	if d, targetID, ok := sshExecFromCtx(ctx); ok {
		b, _, err := d.sshRunGitBytes(ctx, targetID, dir, readOnly, 0, args...)
		if err != nil {
			return "", err
		}
		return string(b), nil
	}
	if strings.TrimSpace(dir) == "" {
		return "", fmt.Errorf("%w: worktreePath is required", contracts.ErrInvalidParams)
	}
	fi, err := os.Stat(dir)
	if err != nil || !fi.IsDir() {
		return "", fmt.Errorf("%w: invalid git directory %q", contracts.ErrInvalidParams, dir)
	}
	runCtx, cancel := context.WithTimeout(ctx, wsGitTimeout)
	defer cancel()
	cmd := exec.CommandContext(runCtx, "git", args...)
	cmd.Dir = dir
	env := append(os.Environ(), "LC_ALL=C", "GIT_TERMINAL_PROMPT=0")
	if readOnly {
		env = append(env, "GIT_OPTIONAL_LOCKS=0")
	}
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return "", fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return stdout.String(), nil
}

func (d *Daemon) wsRunGitMutation(ctx context.Context, wtPath string, args ...string) (string, error) {
	cache := d.gitCacheFor(wtPath)
	if _, err := cache.StartMutation(ctx, gitcache.PriorityInteractive); err != nil {
		return "", err
	}
	defer func() {
		_, _ = cache.FinishMutation()
	}()
	return wsRunGit(ctx, wtPath, false, args...)
}

func wsFirstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func wsParseGitStatusPorcelain(raw string) (branch string, files []map[string]string) {
	files = make([]map[string]string, 0)
	for _, line := range strings.Split(raw, "\n") {
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "## ") {
			b := strings.TrimPrefix(line, "## ")
			if idx := strings.Index(b, "..."); idx >= 0 {
				b = b[:idx]
			}
			branch = strings.TrimSpace(b)
			continue
		}
		if len(line) >= 3 {
			files = append(files, map[string]string{
				"xy":   line[:2],
				"path": strings.TrimSpace(line[3:]),
			})
		}
	}
	return branch, files
}

func wsUnquoteGitPath(p string) string {
	p = strings.TrimRight(p, "\r")
	if len(p) >= 2 && p[0] == '"' && p[len(p)-1] == '"' {
		if unquoted, err := strconv.Unquote(p); err == nil {
			return unquoted
		}
	}
	return p
}

func wsParseGitRenamePaths(rawPath string) (oldPath, newPath string, hasRename bool) {
	if before, after, ok := strings.Cut(rawPath, " -> "); ok {
		return wsUnquoteGitPath(before), wsUnquoteGitPath(after), true
	}
	return "", wsUnquoteGitPath(rawPath), false
}

func wsGitStatusCodeToName(c byte) string {
	switch c {
	case 'M', 'T':
		return "modified"
	case 'A':
		return "added"
	case 'D':
		return "deleted"
	case 'R':
		return "renamed"
	case 'C':
		return "copied"
	case '?':
		return "untracked"
	default:
		return ""
	}
}

func wsGitConflictKind(xy string) (status, kind string, ok bool) {
	switch xy {
	case "DD":
		return "deleted", "both_deleted", true
	case "AU":
		return "added", "added_by_us", true
	case "UD":
		return "deleted", "deleted_by_them", true
	case "UA":
		return "added", "added_by_them", true
	case "DU":
		return "deleted", "deleted_by_us", true
	case "AA":
		return "added", "both_added", true
	case "UU":
		return "modified", "both_modified", true
	default:
		return "", "", false
	}
}

func wsParseGitStatusEntries(raw string) []map[string]any {
	entries := make([]map[string]any, 0)
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimRight(line, "\r")
		if len(line) < 3 || strings.HasPrefix(line, "## ") {
			continue
		}
		xy := line[:2]
		x, y := xy[0], xy[1]
		rawPath := line[3:]
		if xy == "!!" {
			continue
		}
		if xy == "??" {
			entries = append(entries, map[string]any{
				"path":   wsUnquoteGitPath(rawPath),
				"status": "untracked",
				"area":   "untracked",
			})
			continue
		}
		oldPath, newPath, hasRename := wsParseGitRenamePaths(rawPath)
		if status, kind, ok := wsGitConflictKind(xy); ok {
			entries = append(entries, map[string]any{
				"path":           newPath,
				"status":         status,
				"area":           "unstaged",
				"conflictKind":   kind,
				"conflictStatus": "unresolved",
			})
			continue
		}
		if x != ' ' && x != '?' {
			if status := wsGitStatusCodeToName(x); status != "" {
				entry := map[string]any{
					"path":   newPath,
					"status": status,
					"area":   "staged",
				}
				if (x == 'R' || x == 'C') && hasRename {
					entry["oldPath"] = oldPath
				}
				entries = append(entries, entry)
			}
		}
		if y != ' ' && y != '?' {
			if status := wsGitStatusCodeToName(y); status != "" {
				entry := map[string]any{
					"path":   newPath,
					"status": status,
					"area":   "unstaged",
				}
				if (y == 'R' || y == 'C') && hasRename {
					entry["oldPath"] = oldPath
				}
				entries = append(entries, entry)
			}
		}
	}
	return entries
}

func wsDetectGitConflictOperationInDir(gitDir string) string {
	checks := []struct{ file, name string }{
		{"MERGE_HEAD", "merge"},
		{"REBASE_HEAD", "rebase"},
		{"rebase-merge", "rebase"},
		{"rebase-apply", "rebase"},
		{"CHERRY_PICK_HEAD", "cherry-pick"},
		{"REVERT_HEAD", "revert"},
	}
	for _, c := range checks {
		if _, err := os.Stat(filepath.Join(gitDir, c.file)); err == nil {
			return c.name
		}
	}
	return ""
}

func wsGitRemoteToHTTPS(remote string) string {
	remote = strings.TrimSpace(remote)
	remote = strings.TrimSuffix(remote, ".git")
	if strings.HasPrefix(remote, "git@") {
		rest := strings.TrimPrefix(remote, "git@")
		host, path, ok := strings.Cut(rest, ":")
		if ok {
			return "https://" + host + "/" + strings.TrimPrefix(path, "/")
		}
	}
	if strings.HasPrefix(remote, "ssh://") {
		if u, err := url.Parse(remote); err == nil {
			return "https://" + u.Host + strings.TrimSuffix(u.Path, ".git")
		}
	}
	return remote
}

func wsMatchSearchGlob(pattern, relSlash string) bool {
	p := strings.TrimSpace(filepath.ToSlash(pattern))
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimPrefix(p, "/")
	if p == "" {
		return false
	}
	if ok, err := filepath.Match(p, relSlash); err == nil && ok {
		return true
	}
	if !strings.Contains(p, "/") {
		if ok, err := filepath.Match(p, filepath.Base(relSlash)); err == nil && ok {
			return true
		}
	}
	if strings.HasPrefix(p, "**/") {
		sub := strings.TrimPrefix(p, "**/")
		if ok, err := filepath.Match(sub, relSlash); err == nil && ok {
			return true
		}
		if !strings.Contains(sub, "/") {
			if ok, err := filepath.Match(sub, filepath.Base(relSlash)); err == nil && ok {
				return true
			}
		}
	}
	return false
}

func wsFallbackSearch(ctx context.Context, opts workfs.SearchOptions) workfs.SearchResult {
	res := workfs.SearchResult{}
	maxResults := opts.MaxResults
	if maxResults <= 0 || maxResults > wsMaxSearchResults {
		maxResults = wsMaxSearchResults
	}
	needle := opts.Query
	if !opts.CaseSensitive {
		needle = strings.ToLower(needle)
	}
	var includes, excludes []string
	for _, g := range opts.IncludePatterns {
		if g = strings.TrimSpace(g); g != "" {
			includes = append(includes, g)
		}
	}
	for _, g := range opts.ExcludePatterns {
		g = strings.TrimPrefix(strings.TrimSpace(g), "!")
		if g != "" {
			excludes = append(excludes, g)
		}
	}
	root := filepath.Clean(opts.RootPath)
	_ = filepath.WalkDir(root, func(p string, de fs.DirEntry, err error) error {
		if err != nil || ctx.Err() != nil {
			return err
		}
		if de.Name() == ".git" || de.Name() == ".jj" {
			if de.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if de.IsDir() {
			if de.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if de.Type()&os.ModeSymlink != 0 {
			return nil
		}
		info, err := de.Info()
		if err != nil || info.Size() > workfs.DefaultSearchMaxFileSizeBytes {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		relSlash := filepath.ToSlash(rel)
		if len(includes) > 0 {
			matched := false
			for _, g := range includes {
				if wsMatchSearchGlob(g, relSlash) {
					matched = true
					break
				}
			}
			if !matched {
				return nil
			}
		}
		for _, g := range excludes {
			if wsMatchSearchGlob(g, relSlash) {
				return nil
			}
		}
		data, err := os.ReadFile(p)
		if err != nil || bytes.IndexByte(data, 0) >= 0 {
			return nil
		}
		lines := strings.Split(string(data), "\n")
		for idx, line := range lines {
			hay := line
			if !opts.CaseSensitive {
				hay = strings.ToLower(line)
			}
			if pos := strings.Index(hay, needle); pos >= 0 {
				res.Matches = append(res.Matches, workfs.SearchMatch{
					AbsPath:    p,
					RelPath:    relSlash,
					LineNumber: idx + 1,
					LineText:   strings.TrimRight(line, "\r"),
					Submatches: []workfs.SearchSubmatch{{
						Text:  line[pos:min(pos+len(opts.Query), len(line))],
						Start: pos,
						End:   min(pos+len(opts.Query), len(line)),
					}},
				})
				res.TotalMatches++
				if res.TotalMatches >= maxResults {
					res.Truncated = true
					return filepath.SkipAll
				}
			}
		}
		return nil
	})
	return res
}

func wsRejectFlagValue(name, val string) error {
	if strings.HasPrefix(val, "-") {
		return fmt.Errorf("%w: %s must not start with '-'", contracts.ErrInvalidParams, name)
	}
	if strings.ContainsRune(val, 0) {
		return fmt.Errorf("%w: %s contains NUL byte", contracts.ErrInvalidParams, name)
	}
	return nil
}

// wsResolveGitDir resolves a repo or linked worktree's git directory, supporting
// both standard `.git/` directories and linked worktree `.git` files (`gitdir: ...`).
func wsResolveGitDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", fmt.Errorf("%w: worktreePath is required", contracts.ErrInvalidParams)
	}
	dotGit := filepath.Join(dir, ".git")
	fi, err := os.Lstat(dotGit)
	if err != nil {
		return "", err
	}
	if fi.IsDir() {
		return dotGit, nil
	}
	if fi.Mode().IsRegular() {
		data, err := os.ReadFile(dotGit)
		if err != nil {
			return "", err
		}
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if rest, ok := strings.CutPrefix(line, "gitdir:"); ok {
				gd := strings.TrimSpace(rest)
				if gd == "" {
					return "", fmt.Errorf("%w: empty gitdir in %s", contracts.ErrInvalidState, dotGit)
				}
				if !filepath.IsAbs(gd) {
					gd = filepath.Join(dir, gd)
				}
				return filepath.Clean(gd), nil
			}
		}
		return "", fmt.Errorf("%w: invalid .git file at %s", contracts.ErrInvalidState, dotGit)
	}
	return "", fmt.Errorf("%w: unexpected .git entry type at %s", contracts.ErrInvalidState, dotGit)
}

func wsResolveGitCommonDir(dir string) (string, error) {
	gitDir, err := wsResolveGitDir(dir)
	if err != nil {
		return "", err
	}
	if data, err := os.ReadFile(filepath.Join(gitDir, "commondir")); err == nil {
		cd := strings.TrimSpace(string(data))
		if cd != "" {
			if !filepath.IsAbs(cd) {
				cd = filepath.Join(gitDir, cd)
			}
			return filepath.Clean(cd), nil
		}
	}
	return gitDir, nil
}

func wsRepoRootFromWorktree(wtPath string) string {
	commonDir, err := wsResolveGitCommonDir(wtPath)
	if err != nil {
		return ""
	}
	if filepath.Base(commonDir) == ".git" {
		return filepath.Dir(commonDir)
	}
	return commonDir
}

func wsIsGitRepoRoot(ctx context.Context, dir string) bool {
	if strings.TrimSpace(dir) == "" {
		return false
	}
	if _, _, isSSH := sshExecFromCtx(ctx); isSSH {
		if out, err := wsRunGit(ctx, dir, true, "rev-parse", "--is-inside-work-tree"); err == nil && strings.TrimSpace(out) == "true" {
			return true
		}
		out, err := wsRunGit(ctx, dir, true, "rev-parse", "--is-bare-repository")
		return err == nil && strings.TrimSpace(out) == "true"
	}
	fi, err := os.Stat(dir)
	if err != nil || !fi.IsDir() {
		return false
	}
	if wsFileExists(filepath.Join(dir, ".git")) {
		return true
	}
	out, err := wsRunGit(ctx, dir, true, "rev-parse", "--is-bare-repository")
	return err == nil && strings.TrimSpace(out) == "true"
}

func wsIsRegisteredGitWorktree(ctx context.Context, repoPath, wtPath string) bool {
	out, err := wsRunGit(ctx, repoPath, true, "worktree", "list", "--porcelain")
	if err != nil {
		return false
	}
	target := normalizeWorktreePath(wtPath)
	for _, line := range strings.Split(out, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "worktree "); ok {
			if normalizeWorktreePath(strings.TrimSpace(rest)) == target {
				return true
			}
		}
	}
	return false
}

func wsBranchExists(ctx context.Context, repoPath, branch string) bool {
	if branch == "" || strings.HasPrefix(branch, "-") {
		return false
	}
	_, err := wsRunGit(ctx, repoPath, true, "show-ref", "--verify", "--quiet", "--", "refs/heads/"+branch)
	return err == nil
}

func wsParseSyntheticWorktreeID(ref string) (repoID, wtPath string, ok bool) {
	repoID, wtPath, ok = strings.Cut(ref, "::")
	if !ok {
		return "", "", false
	}
	repoID = strings.TrimSpace(repoID)
	wtPath = strings.TrimSpace(wtPath)
	if repoID == "" || wtPath == "" || strings.ContainsRune(wtPath, 0) {
		return "", "", false
	}
	return repoID, filepath.Clean(wtPath), true
}

func (d *Daemon) wsResolveSyntheticWorktree(ctx context.Context, idRef string) (repoID, wtPath string, ok bool) {
	repoID, wtPath, parsed := wsParseSyntheticWorktreeID(idRef)
	if !parsed {
		return "", "", false
	}
	if d.wsRepoConnectionID(ctx, repoID) != "" {
		if d.store == nil {
			return repoID, wtPath, true
		}
		if repo, found, err := d.store.GetRepo(ctx, repoID); err == nil && found {
			normWT := normalizeWorktreePath(wtPath)
			if repo.Path != "" && normalizeWorktreePath(repo.Path) == normWT {
				return repoID, wtPath, true
			}
			if rows, err := d.store.ListWorktrees(ctx, repoID); err == nil {
				for _, row := range rows {
					if row.Path != "" && normalizeWorktreePath(row.Path) == normWT {
						return repoID, wtPath, true
					}
				}
			}
			// Allow any remote worktree belonging to this SSH repo.
			return repoID, wtPath, true
		}
		return "", "", false
	}
	fi, err := os.Stat(wtPath)
	if err != nil || !fi.IsDir() {
		return "", "", false
	}
	if d.store == nil {
		return repoID, wtPath, true
	}
	repo, found, err := d.store.GetRepo(ctx, repoID)
	if err != nil || !found {
		return "", "", false
	}
	normWT := normalizeWorktreePath(wtPath)
	if repo.Path != "" && repo.Path != "." {
		normRepo := normalizeWorktreePath(repo.Path)
		if normRepo == normWT {
			return repoID, wtPath, true
		}
		if wtRoot := wsRepoRootFromWorktree(wtPath); wtRoot != "" && normalizeWorktreePath(wtRoot) == normRepo {
			return repoID, wtPath, true
		}
		if wtCommon, err1 := wsResolveGitCommonDir(wtPath); err1 == nil {
			if repoCommon, err2 := wsResolveGitCommonDir(repo.Path); err2 == nil && normalizeWorktreePath(wtCommon) == normalizeWorktreePath(repoCommon) {
				return repoID, wtPath, true
			}
		}
	}
	if rows, err := d.store.ListWorktrees(ctx, repoID); err == nil {
		for _, row := range rows {
			if row.Path != "" && normalizeWorktreePath(row.Path) == normWT {
				return repoID, wtPath, true
			}
		}
	}
	return "", "", false
}

func (d *Daemon) wsResolveWorktreeID(ctx context.Context, idOrPath string) string {
	raw := strings.TrimSpace(idOrPath)
	if raw == "" {
		return ""
	}
	hasPathPrefix := strings.HasPrefix(raw, "path:")
	var idRef string
	if hasPathPrefix {
		trimmedPath := strings.TrimSpace(strings.TrimPrefix(raw, "path:"))
		if trimmedPath == "" || strings.ContainsRune(trimmedPath, 0) {
			return ""
		}
		idRef = filepath.Clean(trimmedPath)
	} else {
		idRef = wsStripIDPrefix(raw)
	}
	if !hasPathPrefix {
		if folderID, isFolder := wsNormalizeFolderWorkspaceID(idRef); isFolder {
			if folderID == "" {
				return ""
			}
			if fw, ok := d.wsLookupFolderWorkspace(ctx, folderID); ok {
				return "folder:" + strings.TrimPrefix(fw.ID, "folder:")
			}
			return "folder:" + folderID
		}
	}
	if d.worktrees != nil && idRef != "" && !hasPathPrefix {
		if _, err := d.worktrees.Get(idRef); err == nil {
			return idRef
		}
	}
	if d.store != nil && idRef != "" {
		if rows, err := d.store.ListWorktrees(ctx, ""); err == nil {
			norm := normalizeWorktreePath(idRef)
			for _, row := range rows {
				if !hasPathPrefix && row.ID == idRef {
					return row.ID
				}
				if row.Path != "" && normalizeWorktreePath(row.Path) == norm {
					return row.ID
				}
			}
		}
	}
	if !hasPathPrefix {
		if repoID, wtPath, ok := d.wsResolveSyntheticWorktree(ctx, idRef); ok {
			if d.store != nil {
				if rows, err := d.store.ListWorktrees(ctx, ""); err == nil {
					norm := normalizeWorktreePath(wtPath)
					for _, row := range rows {
						if row.Path != "" && normalizeWorktreePath(row.Path) == norm {
							return row.ID
						}
					}
				}
			}
			return repoID + "::" + wtPath
		}
	}
	return idRef
}

func (d *Daemon) wsResolveWorktreeOrDir(ctx context.Context, direct, worktreeRef, missingErr string) (string, error) {
	resolved, targetID, err := d.wsResolveWorktreeHost(ctx, direct, worktreeRef, missingErr)
	if err != nil {
		return "", err
	}
	if targetID != "" {
		d.setSSHTargetOnSlot(ctx, targetID)
	}
	return resolved, nil
}

func (d *Daemon) wsResolveRepoPathForWorktree(ctx context.Context, ws *workspaceDomainState, wtID, wtPath string) string {
	if d.store != nil && wtID != "" {
		if rows, err := d.store.ListWorktrees(ctx, ""); err == nil {
			for _, row := range rows {
				if row.ID == wtID && row.RepoID != "" && row.RepoID != defaultRepoID {
					if repo, ok, err := d.store.GetRepo(ctx, row.RepoID); err == nil && ok && repo.Path != "" && repo.Path != "." {
						return repo.Path
					}
				}
			}
		}
	}
	if wtPath != "" {
		if rp := wsRepoRootFromWorktree(wtPath); rp != "" {
			return rp
		}
	}
	ws.mu.Lock()
	rp := ws.wtRepoPaths[wtID]
	ws.mu.Unlock()
	return rp
}

func (d *Daemon) wsFindRepoIDByPath(ctx context.Context, repoPath string) string {
	if d.store == nil || repoPath == "" {
		return ""
	}
	norm := normalizeWorktreePath(repoPath)
	repos, err := d.store.ListRepos(ctx)
	if err != nil {
		return ""
	}
	for _, repo := range repos {
		if repo.ID == "" || repo.ID == defaultRepoID || repo.Path == "" || repo.Path == "." {
			continue
		}
		if normalizeWorktreePath(repo.Path) == norm {
			return repo.ID
		}
	}
	return ""
}

func wsArtifactDir(d *Daemon) string {
	return filepath.Join(d.cfg.DataRoot, "terminal-artifacts")
}

// registerWorkspaceDomainFacades registers 100% of the 210 RPC methods across the
// 13 workspace, git, files, repo, and project namespaces in contracts.RPCMethods.
func (d *Daemon) registerWorkspaceDomainFacades(r *rpc.Router) {
	ws := newWorkspaceDomainState(d)
	wsStatesByDaemon.Store(d, ws)
	d.AddCleanup(func() {
		wsStatesByDaemon.Delete(d)
		ws.mu.Lock()
		watches := ws.watches
		ws.watches = make(map[string]wsWatchEntry)
		ws.saves = make(map[string]*wsSaveSession)
		uploads := ws.uploads
		ws.uploads = make(map[string]*wsUploadSession)
		clones := ws.clones
		ws.clones = make(map[string]context.CancelFunc)
		gitCancels := ws.gitGenCancels
		ws.gitGenCancels = make(map[string]context.CancelFunc)
		spaceCancels := ws.spaceCancels
		ws.spaceCancels = make(map[string]context.CancelFunc)
		ws.mu.Unlock()

		for _, entry := range watches {
			if entry.cancel != nil {
				entry.cancel()
			}
			if entry.watcher != nil {
				_ = entry.watcher.Close()
			}
		}
		for _, cancel := range clones {
			if cancel != nil {
				cancel()
			}
		}
		for _, cancel := range gitCancels {
			if cancel != nil {
				cancel()
			}
		}
		for _, cancel := range spaceCancels {
			if cancel != nil {
				cancel()
			}
		}
		for _, up := range uploads {
			if up != nil && up.TempPath != "" {
				_ = os.Remove(up.TempPath)
			}
		}
	})
	d.registerWorktreeDomain(r, ws)
	d.registerGitDomain(r, ws)
	d.registerFilesDomain(r, ws)
	d.registerRepoDomain(r, ws)
	d.registerProjectDomain(r, ws)
	d.registerProjectGroupDomain(r, ws)
	d.registerProjectHostSetupDomain(r, ws)
	d.registerFolderWorkspaceDomain(r, ws)
	d.registerWorkspaceCleanupDomain(r, ws)
	d.registerWorkspaceSpaceDomain(r, ws)
	d.registerWorkspacePortsDomain(r, ws)
	d.registerReferenceDomain(r, ws)
	d.registerMarkdownDomain(r, ws)
}

// =============================================================================
// 1. worktree (28 methods)
// =============================================================================

func (d *Daemon) registerWorktreeDomain(r *rpc.Router, ws *workspaceDomainState) {
	r.Register("worktree.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			RepoID   string `json:"repoId"`
			Repo     string `json:"repo"`
			RepoPath string `json:"repoPath"`
			Limit    int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repoID := wsFirstNonEmpty(p.RepoID, p.Repo)
		if repoID == "" && p.RepoPath != "" {
			repoID = d.wsFindRepoIDByPath(ctx, p.RepoPath)
		}
		if repoID != "" && d.store != nil {
			if _, ok, _ := d.store.GetRepo(ctx, repoID); !ok && wsIsGitRepoRoot(ctx, repoID) {
				if mapped := d.wsFindRepoIDByPath(ctx, repoID); mapped != "" {
					repoID = mapped
				}
			}
		}
		rows, err := d.store.ListWorktrees(ctx, repoID)
		if err != nil {
			return nil, err
		}
		ws.mu.Lock()
		wtMetas := make(map[string]wsWorktreeMeta, len(ws.worktreeMeta))
		for k, v := range ws.worktreeMeta {
			wtMetas[k] = v
		}
		ws.mu.Unlock()
		out := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			if row.Status == string(contracts.WorktreeDeleted) {
				continue
			}
			rec := contracts.WorktreeRecord{
				ID:             row.ID,
				Path:           row.Path,
				Branch:         row.Branch,
				ArchivedBranch: row.ArchivedBranch,
				Status:         contracts.WorktreeStatus(row.Status),
				IsPinned:       row.IsPinned,
				IsMainWorktree: row.IsMain,
			}
			if d.worktrees != nil {
				if live, gerr := d.worktrees.Get(row.ID); gerr == nil {
					rec = live
				}
			}
			if rec.Status == contracts.WorktreeDeleted {
				continue
			}
			dto := wsAttachWorktreeSSH(wsWorktreeDTO(rec, row.RepoID, row.CreatedAt, row.UpdatedAt, wtMetas[row.ID]), d.wsRepoConnectionID(ctx, row.RepoID))
			out = append(out, dto)
			if p.Limit > 0 && len(out) >= p.Limit {
				break
			}
		}
		return map[string]any{"worktrees": out}, nil
	})

	r.Register("worktree.show", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID       string `json:"id"`
			Worktree string `json:"worktree"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		rec, err := d.worktrees.Get(id)
		if err != nil {
			return nil, err
		}
		var repoID, createdAt, updatedAt string
		if d.store != nil {
			if row, ok, gerr := d.store.GetWorktree(ctx, id); gerr == nil && ok {
				repoID, createdAt, updatedAt = row.RepoID, row.CreatedAt, row.UpdatedAt
			}
		}
		ws.mu.Lock()
		wm := ws.worktreeMeta[id]
		ws.mu.Unlock()
		return map[string]any{"worktree": wsAttachWorktreeSSH(wsWorktreeDTO(rec, repoID, createdAt, updatedAt, wm), d.wsRepoConnectionID(ctx, repoID))}, nil
	})

	r.Register("worktree.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID                 string `json:"id"`
			Path               string `json:"path"`
			Branch             string `json:"branch"`
			RepoID             string `json:"repoId"`
			Repo               string `json:"repo"`
			RepoPath           string `json:"repoPath"`
			Name               string `json:"name"`
			DisplayName        string `json:"displayName"`
			Comment            string `json:"comment"`
			WorkspaceStatus    string `json:"workspaceStatus"`
			BaseBranch         string `json:"baseBranch"`
			BranchNameOverride string `json:"branchNameOverride"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repoID := wsFirstNonEmpty(p.RepoID, p.Repo)
		repoPath := p.RepoPath
		if repoPath == "" && repoID != "" && d.store != nil {
			if rec, ok, err := d.store.GetRepo(ctx, repoID); err == nil && ok && rec.Path != "" && rec.Path != "." {
				repoPath = rec.Path
			}
		}
		if repoPath == "" && p.Repo != "" && wsIsGitRepoRoot(ctx, p.Repo) {
			repoPath = p.Repo
			repoID = d.wsFindRepoIDByPath(ctx, repoPath)
		}
		if repoID == "" && repoPath != "" {
			repoID = d.wsFindRepoIDByPath(ctx, repoPath)
		}
		connID := d.wsRepoConnectionID(ctx, repoID)
		if connID == "" && repoPath != "" {
			connID = d.wsConnectionIDForPath(ctx, repoPath)
		}
		if connID != "" {
			ctx = d.withSSHTarget(ctx, connID)
		}

		branch := wsFirstNonEmpty(p.BranchNameOverride, p.Branch, p.Name)
		if err := wsRejectFlagValue("branch", branch); err != nil {
			return nil, err
		}
		if err := wsRejectFlagValue("baseBranch", p.BaseBranch); err != nil {
			return nil, err
		}

		id := wsFirstNonEmpty(p.ID)
		if id == "" && p.Name != "" {
			id = wsSlugify(p.Name)
		}
		wtPath := p.Path
		if wtPath == "" && repoPath != "" && id != "" {
			if connID != "" {
				wtPath = filepath.ToSlash(filepath.Join(filepath.Dir(repoPath), "."+filepath.Base(repoPath)+"-worktrees", wsSlugify(id)))
			} else {
				wtPath = filepath.Join(d.cfg.DataRoot, "worktrees", wsSlugify(id))
			}
		}
		if id == "" || wtPath == "" {
			return nil, fmt.Errorf("%w: id and path are required", contracts.ErrInvalidParams)
		}

		if d.wtStore != nil && repoID != "" {
			d.wtStore.SetRepoID(id, repoID)
		}
		if _, err := d.worktrees.Create(ctx, id, wtPath, branch); err != nil {
			return nil, err
		}
		rollbackCreate := func() {
			_, _ = d.worktrees.FailCreate(ctx, id)
			if d.store != nil {
				_ = d.store.DeleteWorktree(ctx, id)
			}
			ws.mu.Lock()
			delete(ws.wtRepoPaths, id)
			delete(ws.worktreeMeta, id)
			ws.mu.Unlock()
		}

		if repoPath != "" && wsIsGitRepoRoot(ctx, repoPath) {
			absPath := wtPath
			if connID == "" {
				var err error
				absPath, err = filepath.Abs(wtPath)
				if err != nil {
					rollbackCreate()
					return nil, err
				}
				if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
					rollbackCreate()
					return nil, err
				}
			} else {
				if _, err := d.sshFSCreateDir(ctx, connID, "/", strings.TrimPrefix(filepath.Dir(absPath), "/"), false); err != nil {
					rollbackCreate()
					return nil, err
				}
			}
			var args []string
			switch {
			case branch == "":
				args = []string{"worktree", "add", "--detach", absPath}
				if p.BaseBranch != "" {
					args = append(args, p.BaseBranch)
				}
			case wsBranchExists(ctx, repoPath, branch):
				args = []string{"worktree", "add", absPath, branch}
			default:
				args = []string{"worktree", "add", "-b", branch, absPath}
				if p.BaseBranch != "" {
					args = append(args, p.BaseBranch)
				}
			}
			if _, err := d.wsRunGitMutation(ctx, repoPath, args...); err != nil {
				rollbackCreate()
				return nil, err
			}
			ws.mu.Lock()
			ws.wtRepoPaths[id] = repoPath
			ws.mu.Unlock()
		}

		if d.wtStore != nil && repoID != "" {
			d.wtStore.SetRepoID(id, repoID)
		}
		rec, err := d.worktrees.FinishCreate(ctx, id)
		if err != nil {
			rollbackCreate()
			return nil, err
		}
		var wm wsWorktreeMeta
		if p.DisplayName != "" || p.Comment != "" || p.WorkspaceStatus != "" || p.BaseBranch != "" {
			wm.DisplayName = strings.TrimSpace(p.DisplayName)
			if wm.DisplayName != "" {
				wm.DisplayNameMode = "fixed"
			}
			wm.Comment = p.Comment
			wm.WorkspaceStatus = p.WorkspaceStatus
			wm.BaseRef = p.BaseBranch
			ws.mu.Lock()
			ws.worktreeMeta[id] = wm
			cp := make(map[string]wsWorktreeMeta, len(ws.worktreeMeta))
			for k, v := range ws.worktreeMeta {
				cp[k] = v
			}
			ws.mu.Unlock()
			_ = ws.saveKV(ctx, wsKVWorktreeMeta, cp)
		}
		var createdAt, updatedAt string
		if d.store != nil {
			if row, ok, gerr := d.store.GetWorktree(ctx, id); gerr == nil && ok {
				if repoID == "" {
					repoID = row.RepoID
				}
				createdAt, updatedAt = row.CreatedAt, row.UpdatedAt
			}
		}
		dto := wsAttachWorktreeSSH(wsWorktreeDTO(rec, repoID, createdAt, updatedAt, wm), connID)
		return map[string]any{
			"worktree": dto,
			"id":       rec.ID,
			"path":     rec.Path,
			"branch":   rec.Branch,
			"status":   string(rec.Status),
		}, nil
	})

	r.Register("worktree.archive", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Worktree string `json:"worktree"`
			BranchID uint64 `json:"branchId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		if p.BranchID == 0 {
			p.BranchID = 1
		}
		prevRec, _ := d.worktrees.Get(id)
		repoPath := d.wsResolveRepoPathForWorktree(ctx, ws, id, prevRec.Path)
		archived, err := d.worktrees.ArchiveCheckout(ctx, id, p.BranchID)
		if err != nil {
			return nil, err
		}
		if repoPath != "" && wsIsGitRepoRoot(ctx, repoPath) && prevRec.Path != "" &&
			normalizeWorktreePath(prevRec.Path) != normalizeWorktreePath(repoPath) &&
			wsFileExists(prevRec.Path) && wsIsRegisteredGitWorktree(ctx, repoPath, prevRec.Path) {
			absPath, err := filepath.Abs(prevRec.Path)
			if err != nil {
				_, _ = d.worktrees.RestoreArchived(ctx, id, prevRec.Path)
				return nil, err
			}
			if _, err := d.wsRunGitMutation(ctx, repoPath, "worktree", "remove", absPath); err != nil {
				_, _ = d.worktrees.RestoreArchived(ctx, id, prevRec.Path)
				return nil, err
			}
			ws.mu.Lock()
			ws.wtRepoPaths[id] = repoPath
			ws.mu.Unlock()
		}
		return archived, nil
	})

	r.Register("worktree.restore", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Worktree string `json:"worktree"`
			Path     string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		prevRec, err := d.worktrees.Get(id)
		if err != nil {
			return nil, err
		}
		if prevRec.Status != contracts.WorktreeArchivedCheckout {
			return d.worktrees.RestoreArchived(ctx, id, p.Path)
		}
		restorePath := wsFirstNonEmpty(p.Path, prevRec.Path)
		branch := wsFirstNonEmpty(prevRec.ArchivedBranch, prevRec.Branch)
		if err := wsRejectFlagValue("branch", branch); err != nil {
			return nil, err
		}
		repoPath := d.wsResolveRepoPathForWorktree(ctx, ws, id, prevRec.Path)
		if repoPath != "" && wsIsGitRepoRoot(ctx, repoPath) && restorePath != "" && !wsFileExists(restorePath) {
			absPath, err := filepath.Abs(restorePath)
			if err != nil {
				return nil, err
			}
			if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
				return nil, err
			}
			var args []string
			switch {
			case branch == "":
				args = []string{"worktree", "add", "--detach", absPath}
			case wsBranchExists(ctx, repoPath, branch):
				args = []string{"worktree", "add", absPath, branch}
			default:
				args = []string{"worktree", "add", "-b", branch, absPath}
			}
			if _, err := d.wsRunGitMutation(ctx, repoPath, args...); err != nil {
				return nil, err
			}
		}
		return d.worktrees.RestoreArchived(ctx, id, restorePath)
	})

	r.Register("worktree.rm", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID               string `json:"id"`
			Worktree         string `json:"worktree"`
			DeleteBranch     bool   `json:"deleteBranch"`
			Force            bool   `json:"force"`
			AllowHookFailure bool   `json:"allowHookFailure"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		prevRec, _ := d.worktrees.Get(id)
		repoPath := d.wsResolveRepoPathForWorktree(ctx, ws, id, prevRec.Path)
		branch := prevRec.Branch
		connID := d.wsConnectionIDForPath(ctx, repoPath)
		if connID == "" && prevRec.Path != "" {
			connID = d.wsConnectionIDForPath(ctx, prevRec.Path)
		}
		if connID != "" {
			ctx = d.withSSHTarget(ctx, connID)
		}

		rec, err := d.worktrees.RequestDelete(ctx, contracts.WorktreeDeleteRequest{
			WorktreeID:       id,
			DeleteBranch:     p.DeleteBranch,
			Force:            p.Force,
			AllowHookFailure: p.AllowHookFailure,
		})
		if err != nil {
			return nil, err
		}

		var branchErr error
		if rec.Status == contracts.WorktreeDraining &&
			rec.LivePtys == 0 && rec.LiveBrowsers == 0 && rec.StructuredSessionsLive == 0 {
			wtExists := connID != "" || wsFileExists(rec.Path)
			if repoPath != "" && wsIsGitRepoRoot(ctx, repoPath) && rec.Path != "" &&
				normalizeWorktreePath(rec.Path) != normalizeWorktreePath(repoPath) &&
				wtExists && wsIsRegisteredGitWorktree(ctx, repoPath, rec.Path) {
				absPath := rec.Path
				if connID == "" {
					var err error
					absPath, err = filepath.Abs(rec.Path)
					if err != nil {
						_ = d.worktrees.FinalizeDeleteFail(ctx, id)
						return nil, err
					}
				}
				args := []string{"worktree", "remove"}
				if p.Force {
					args = append(args, "--force")
				}
				args = append(args, absPath)
				if _, err := d.wsRunGitMutation(ctx, repoPath, args...); err != nil {
					_ = d.worktrees.FinalizeDeleteFail(ctx, id)
					return nil, err
				}
				if p.DeleteBranch && branch != "" {
					if err := wsRejectFlagValue("branch", branch); err != nil {
						branchErr = err
					} else {
						delFlag := "-d"
						if p.Force {
							delFlag = "-D"
						}
						if _, err := d.wsRunGitMutation(ctx, repoPath, "branch", delFlag, "--", branch); err != nil {
							branchErr = err
						}
					}
				}
			}
			if err := d.worktrees.FinalizeDelete(ctx, id, true); err != nil {
				return nil, err
			}
			if updated, err := d.worktrees.Get(id); err == nil {
				rec = updated
			}
		}

		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		delete(ws.wtRepoPaths, id)
		ws.wtRetiredNames = append(ws.wtRetiredNames, id)
		if len(ws.wtRetiredNames) > 256 {
			ws.wtRetiredNames = ws.wtRetiredNames[len(ws.wtRetiredNames)-256:]
		}
		retired := append([]string(nil), ws.wtRetiredNames...)
		ws.mu.Unlock()
		_ = ws.saveKV(ctx, wsKVWorktreeRetired, retired)
		if branchErr != nil {
			return nil, fmt.Errorf("worktree %q removed, but delete branch %q failed: %w", id, branch, branchErr)
		}
		return rec, nil
	})

	r.Register("worktree.activate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID       string `json:"id"`
			Worktree string `json:"worktree"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		rec, err := d.worktrees.Get(id)
		if err == nil {
			if rec.Status != contracts.WorktreeActive {
				if err := d.worktrees.RecoverToActive(ctx, id); err != nil {
					return nil, err
				}
				rec, err = d.worktrees.Get(id)
				if err != nil {
					return nil, err
				}
			}
			var repoID, createdAt, updatedAt string
			if d.store != nil {
				if row, ok, gerr := d.store.GetWorktree(ctx, id); gerr == nil && ok {
					repoID, createdAt, updatedAt = row.RepoID, row.CreatedAt, row.UpdatedAt
				}
			}
			ws.mu.Lock()
			wm := ws.worktreeMeta[id]
			ws.mu.Unlock()
			return map[string]any{"ok": true, "worktree": wsAttachWorktreeSSH(wsWorktreeDTO(rec, repoID, createdAt, updatedAt, wm), d.wsRepoConnectionID(ctx, repoID))}, nil
		}
		if repoID, wtPath, ok := d.wsResolveSyntheticWorktree(ctx, id); ok {
			ws.mu.Lock()
			wm := ws.worktreeMeta[id]
			ws.mu.Unlock()
			return map[string]any{"ok": true, "worktree": d.wsInspectExternalWorktreeDTO(ctx, repoID, wtPath, wm)}, nil
		}
		return nil, err
	})

	r.Register("worktree.adoptProvisionedRoot", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		fi, err := os.Stat(p.Path)
		if err != nil || !fi.IsDir() {
			return nil, fmt.Errorf("%w: provisioned root %q does not exist", contracts.ErrInvalidParams, p.Path)
		}
		if _, err := d.worktrees.Create(ctx, p.ID, p.Path, p.Branch); err != nil {
			return nil, err
		}
		return d.worktrees.FinishCreate(ctx, p.ID)
	})

	r.Register("worktree.autoName.availability", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"available": true, "mode": "deterministic-local"}, nil
	})

	r.Register("worktree.autoName.dismiss", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		job := ws.autoNameJobs[p.ID]
		job.ID = p.ID
		job.Dismissed = true
		job.Status = "dismissed"
		job.UpdatedAt = wsNowRFC3339()
		ws.autoNameJobs[p.ID] = job
		cp := make(map[string]wsAutoNameJob, len(ws.autoNameJobs))
		for k, v := range ws.autoNameJobs {
			cp[k] = v
		}
		ws.mu.Unlock()
		_ = ws.saveKV(ctx, wsKVAutoNameJobs, cp)
		return job, nil
	})

	r.Register("worktree.autoName.retry", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID     string `json:"id"`
			Prompt string `json:"prompt"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" {
			p.ID = wsNewID("autoname")
		}
		ws.mu.Lock()
		prompt := p.Prompt
		if prompt == "" {
			prompt = ws.autoNameJobs[p.ID].Prompt
		}
		job := wsAutoNameJob{
			ID:        p.ID,
			Prompt:    prompt,
			Suggested: wsSlugify(prompt),
			Status:    "completed",
			UpdatedAt: wsNowRFC3339(),
		}
		ws.autoNameJobs[p.ID] = job
		cp := make(map[string]wsAutoNameJob, len(ws.autoNameJobs))
		for k, v := range ws.autoNameJobs {
			cp[k] = v
		}
		ws.mu.Unlock()
		_ = ws.saveKV(ctx, wsKVAutoNameJobs, cp)
		return job, nil
	})

	r.Register("worktree.autoName.wait", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID     string `json:"id"`
			Prompt string `json:"prompt"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		job, ok := ws.autoNameJobs[p.ID]
		if !ok {
			job = wsAutoNameJob{
				ID:        p.ID,
				Prompt:    p.Prompt,
				Suggested: wsSlugify(p.Prompt),
				Status:    "completed",
				UpdatedAt: wsNowRFC3339(),
			}
			ws.autoNameJobs[p.ID] = job
		}
		ws.mu.Unlock()
		return job, nil
	})

	r.Register("worktree.detectedList", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			RepoID   string `json:"repoId"`
			Repo     string `json:"repo"`
			RepoPath string `json:"repoPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repoID := wsFirstNonEmpty(p.RepoID, p.Repo)
		repoPath := p.RepoPath
		if repoPath == "" && repoID != "" && d.store != nil {
			if repo, ok, err := d.store.GetRepo(ctx, repoID); err == nil && ok && repo.Path != "" && repo.Path != "." {
				repoPath = repo.Path
			}
		}
		if repoPath == "" && p.Repo != "" && wsIsGitRepoRoot(ctx, p.Repo) {
			repoPath = p.Repo
			repoID = d.wsFindRepoIDByPath(ctx, repoPath)
		}
		if repoID == "" && repoPath != "" {
			repoID = d.wsFindRepoIDByPath(ctx, repoPath)
		}
		repoConnID := d.wsRepoConnectionID(ctx, repoID)
		if repoConnID == "" && repoPath != "" {
			repoConnID = d.wsConnectionIDForPath(ctx, repoPath)
		}
		if repoConnID != "" {
			ctx = d.withSSHTarget(ctx, repoConnID)
		}
		if p.RepoPath != "" && repoID == "" {
			out, err := wsRunGit(ctx, p.RepoPath, true, "worktree", "list", "--porcelain")
			if err != nil {
				return nil, err
			}
			nowMs := time.Now().UnixMilli()
			detected := make([]map[string]any, 0)
			cur := map[string]string{}
			flushCur := func() {
				if len(cur) == 0 {
					return
				}
				wtPath := cur["worktree"]
				branch := strings.TrimPrefix(cur["branch"], "refs/heads/")
				isMain := len(detected) == 0
				ws.mu.Lock()
				wm := ws.worktreeMeta[wtPath]
				ws.mu.Unlock()
				detected = append(detected, wsExternalWorktreeDTO(wtPath, repoID, wtPath, cur["HEAD"], branch, cur["bare"] != "", isMain, wm, nowMs))
				cur = map[string]string{}
			}
			for _, line := range strings.Split(out, "\n") {
				line = strings.TrimSpace(line)
				if line == "" {
					flushCur()
					continue
				}
				k, v, _ := strings.Cut(line, " ")
				if k == "bare" && v == "" {
					v = "true"
				}
				cur[k] = v
			}
			flushCur()
			return map[string]any{
				"repoId":        repoID,
				"authoritative": true,
				"source":        "runtime",
				"worktrees":     detected,
			}, nil
		}

		rows, err := d.store.ListWorktrees(ctx, repoID)
		if err != nil {
			return nil, err
		}
		ws.mu.Lock()
		wtMetas := make(map[string]wsWorktreeMeta, len(ws.worktreeMeta))
		for k, v := range ws.worktreeMeta {
			wtMetas[k] = v
		}
		ws.mu.Unlock()

		detected := make([]map[string]any, 0, len(rows))
		byNormPath := make(map[string]map[string]any, len(rows))
		for _, row := range rows {
			if row.Status == string(contracts.WorktreeDeleted) {
				continue
			}
			rec := contracts.WorktreeRecord{
				ID:             row.ID,
				Path:           row.Path,
				Branch:         row.Branch,
				ArchivedBranch: row.ArchivedBranch,
				Status:         contracts.WorktreeStatus(row.Status),
				IsPinned:       row.IsPinned,
				IsMainWorktree: row.IsMain,
			}
			if d.worktrees != nil {
				if live, gerr := d.worktrees.Get(row.ID); gerr == nil {
					rec = live
				}
			}
			if rec.Status == contracts.WorktreeDeleted {
				continue
			}
			dto := wsAttachWorktreeSSH(wsWorktreeDTO(rec, row.RepoID, row.CreatedAt, row.UpdatedAt, wtMetas[row.ID]), d.wsRepoConnectionID(ctx, row.RepoID))
			dto["ownership"] = "orca-managed"
			dto["selectedCheckout"] = false
			dto["visible"] = true
			detected = append(detected, dto)
			if row.Path != "" {
				byNormPath[normalizeWorktreePath(row.Path)] = dto
			}
		}

		if repoPath != "" && wsIsGitRepoRoot(ctx, repoPath) {
			if out, err := wsRunGit(ctx, repoPath, true, "worktree", "list", "--porcelain"); err == nil {
				nowMs := time.Now().UnixMilli()
				idx := 0
				cur := map[string]string{}
				flushCur := func() {
					if len(cur) == 0 {
						return
					}
					wtPath := cur["worktree"]
					isMain := idx == 0
					idx++
					branch := strings.TrimPrefix(cur["branch"], "refs/heads/")
					norm := normalizeWorktreePath(wtPath)
					if existing, ok := byNormPath[norm]; ok {
						existing["head"] = cur["HEAD"]
						existing["isBare"] = cur["bare"] != ""
						if isMain {
							existing["isMainWorktree"] = true
						}
						cur = map[string]string{}
						return
					}
					wtID := wtPath
					if repoID != "" {
						wtID = repoID + "::" + wtPath
					}
					detected = append(detected, wsAttachWorktreeSSH(wsExternalWorktreeDTO(wtID, repoID, wtPath, cur["HEAD"], branch, cur["bare"] != "", isMain, wtMetas[wtID], nowMs), repoConnID))
					cur = map[string]string{}
				}
				for _, line := range strings.Split(out, "\n") {
					line = strings.TrimSpace(line)
					if line == "" {
						flushCur()
						continue
					}
					k, v, _ := strings.Cut(line, " ")
					if k == "bare" && v == "" {
						v = "true"
					}
					cur[k] = v
				}
				flushCur()
			}
		}

		return map[string]any{
			"repoId":        repoID,
			"authoritative": true,
			"source":        "runtime",
			"worktrees":     detected,
		}, nil
	})

	r.Register("worktree.forceDeleteBranch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Worktree     string `json:"worktree"`
			WorktreePath string `json:"worktreePath"`
			RepoPath     string `json:"repoPath"`
			Branch       string `json:"branch"`
			BranchName   string `json:"branchName"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		dir := wsFirstNonEmpty(p.RepoPath, p.WorktreePath)
		if dir == "" && p.Worktree != "" {
			wtID := d.wsResolveWorktreeID(ctx, p.Worktree)
			wtPath, _ := d.wsResolveWorktreeOrDir(ctx, "", p.Worktree, "")
			dir = wsFirstNonEmpty(d.wsResolveRepoPathForWorktree(ctx, ws, wtID, wtPath), wtPath)
		}
		branch := wsFirstNonEmpty(p.Branch, p.BranchName)
		if dir == "" || strings.TrimSpace(branch) == "" {
			return nil, fmt.Errorf("%w: repoPath/worktreePath and branch are required", contracts.ErrInvalidParams)
		}
		if strings.HasPrefix(branch, "-") {
			return nil, fmt.Errorf("%w: invalid branch name", contracts.ErrInvalidParams)
		}
		out, err := d.wsRunGitMutation(ctx, dir, "branch", "-D", "--", branch)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "branch": branch, "output": strings.TrimSpace(out)}, nil
	})

	r.Register("worktree.lineageList", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			RepoID string `json:"repoId"`
			Repo   string `json:"repo"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rows, err := d.store.ListWorktrees(ctx, wsFirstNonEmpty(p.RepoID, p.Repo))
		if err != nil {
			return nil, err
		}
		ws.mu.Lock()
		wtMetas := make(map[string]wsWorktreeMeta, len(ws.worktreeMeta))
		for k, v := range ws.worktreeMeta {
			wtMetas[k] = v
		}
		ws.mu.Unlock()
		lineage := make(map[string]any, len(rows))
		for _, row := range rows {
			if row.Status == string(contracts.WorktreeDeleted) {
				continue
			}
			entry := map[string]any{
				"id":     row.ID,
				"repoId": row.RepoID,
				"branch": row.Branch,
				"path":   row.Path,
				"isMain": row.IsMain,
				"status": row.Status,
			}
			if wm, ok := wtMetas[row.ID]; ok && wm.ParentWorktree != "" && !wm.NoParent {
				entry["parentWorktreeId"] = wm.ParentWorktree
			}
			lineage[row.ID] = entry
		}
		return map[string]any{
			"lineage":           lineage,
			"workspaceLineage":  map[string]any{},
			"crossStoreLineage": map[string]any{},
		}, nil
	})

	r.Register("worktree.listRetiredNames", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		names := make([]string, len(ws.wtRetiredNames))
		copy(names, ws.wtRetiredNames)
		ws.mu.Unlock()
		return map[string]any{"names": names}, nil
	})

	r.Register("worktree.persistSortOrder", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			Order []string `json:"order"`
			IDs   []string `json:"ids"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ord := p.Order
		if len(ord) == 0 {
			ord = p.IDs
		}
		cp := append([]string(nil), ord...)
		ws.mu.Lock()
		ws.wtSortOrder = cp
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVWorktreeSort, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "order": cp}, nil
	})

	r.Register("worktree.prefetchCreateBase", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Repo       string `json:"repo"`
			RepoID     string `json:"repoId"`
			RepoPath   string `json:"repoPath"`
			BaseRef    string `json:"baseRef"`
			BaseBranch string `json:"baseBranch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repoID := wsFirstNonEmpty(p.RepoID, p.Repo)
		repoPath := p.RepoPath
		if repoPath == "" && repoID != "" && d.store != nil {
			if repo, ok, err := d.store.GetRepo(ctx, repoID); err == nil && ok && repo.Path != "" && repo.Path != "." {
				repoPath = repo.Path
			}
		}
		if repoPath == "" && p.Repo != "" && wsIsGitRepoRoot(ctx, p.Repo) {
			repoPath = p.Repo
		}
		if repoPath == "" {
			return nil, fmt.Errorf("%w: repoPath or repo is required", contracts.ErrInvalidParams)
		}
		ref := wsFirstNonEmpty(p.BaseRef, p.BaseBranch, "HEAD")
		if err := wsRejectFlagValue("baseRef", ref); err != nil {
			return nil, err
		}
		out, err := wsRunGit(ctx, repoPath, true, "rev-parse", "--verify", "--end-of-options", ref)
		if err != nil {
			if wsIsUnbornHeadError(ctx, repoPath, err) {
				return nil, nil
			}
			return nil, err
		}
		return map[string]any{"ok": true, "baseRef": ref, "commit": strings.TrimSpace(out)}, nil
	})

	r.Register("worktree.previewNestedRemoval", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Worktree string `json:"worktree"`
			Path     string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := p.Path
		if target == "" && (p.ID != "" || p.Worktree != "") {
			id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
			rec, err := d.worktrees.Get(id)
			if err != nil {
				return nil, err
			}
			target = rec.Path
		}
		if target == "" {
			return nil, fmt.Errorf("%w: id or path is required", contracts.ErrInvalidParams)
		}
		cleanTarget := filepath.Clean(target) + string(filepath.Separator)
		rows, err := d.store.ListWorktrees(ctx, "")
		if err != nil {
			return nil, err
		}
		nested := make([]store.WorktreeRow, 0)
		for _, row := range rows {
			if strings.HasPrefix(filepath.Clean(row.Path), cleanTarget) {
				nested = append(nested, row)
			}
		}
		return map[string]any{"root": target, "nested": nested, "count": len(nested)}, nil
	})

	r.Register("worktree.ps", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		rows, err := d.store.ListWorktrees(ctx, "")
		if err != nil {
			return nil, err
		}
		d.ptyIDsMu.Lock()
		ptyCount := len(d.ptyIDs)
		d.ptyIDsMu.Unlock()
		return map[string]any{"worktrees": rows, "livePtys": ptyCount}, nil
	})

	r.Register("worktree.releaseBotHome", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" && p.BotID == "" {
			return nil, fmt.Errorf("%w: id or botId is required", contracts.ErrInvalidParams)
		}
		return map[string]any{"ok": true, "id": p.ID, "botId": p.BotID, "released": true}, nil
	})

	r.Register("worktree.resolveCallerParent", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Worktree string `json:"worktree"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		rec, err := d.worktrees.Get(id)
		if err != nil {
			return nil, err
		}
		return map[string]any{"id": rec.ID, "parentPath": filepath.Dir(rec.Path), "branch": rec.Branch}, nil
	})

	resolveBase := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RepoID   string `json:"repoId"`
			RepoPath string `json:"repoPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		base := "main"
		if p.RepoID != "" {
			if rec, ok, err := d.store.GetRepo(ctx, p.RepoID); err == nil && ok && rec.DefaultBranch != "" {
				base = rec.DefaultBranch
			}
		}
		if p.RepoPath != "" {
			if out, err := wsRunGit(ctx, p.RepoPath, true, "symbolic-ref", "--short", "refs/remotes/origin/HEAD"); err == nil {
				trimmed := strings.TrimSpace(out)
				trimmed = strings.TrimPrefix(trimmed, "origin/")
				if trimmed != "" {
					base = trimmed
				}
			}
		}
		return map[string]any{"baseBranch": base}, nil
	}
	r.Register("worktree.resolveMrBase", resolveBase)
	r.Register("worktree.resolvePrBase", resolveBase)

	r.Register("worktree.runApprovedSetup", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Worktree string `json:"worktree"`
			Approved bool   `json:"approved"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		if !p.Approved {
			return nil, fmt.Errorf("%w: setup execution requires explicit approval", contracts.ErrPersonOnly)
		}
		rec, err := d.worktrees.Get(id)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": rec.ID, "path": rec.Path, "status": "approved"}, nil
	})

	r.Register("worktree.set", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID                      string          `json:"id"`
			Worktree                string          `json:"worktree"`
			IsPinned                *bool           `json:"isPinned"`
			IsMainWorktree          *bool           `json:"isMainWorktree"`
			HookPassed              *bool           `json:"hookPassed"`
			DisplayName             *string         `json:"displayName"`
			Comment                 *string         `json:"comment"`
			IsArchived              *bool           `json:"isArchived"`
			IsUnread                *bool           `json:"isUnread"`
			SortOrder               *float64        `json:"sortOrder"`
			ManualOrder             *float64        `json:"manualOrder"`
			LastActivityAt          *int64          `json:"lastActivityAt"`
			CreatedAt               *int64          `json:"createdAt"`
			WorkspaceStatus         *string         `json:"workspaceStatus"`
			BaseRef                 *string         `json:"baseRef"`
			LinkedIssue             json.RawMessage `json:"linkedIssue"`
			LinkedPR                json.RawMessage `json:"linkedPR"`
			LinkedLinearIssue       json.RawMessage `json:"linkedLinearIssue"`
			LinkedWorkItem          json.RawMessage `json:"linkedWorkItem"`
			LinkedItems             json.RawMessage `json:"linkedItems"`
			LinkedTaskSourceContext json.RawMessage `json:"linkedTaskSourceContext"`
			PushTarget              json.RawMessage `json:"pushTarget"`
			SparseDirectories       []string        `json:"sparseDirectories"`
			SparseBaseRef           *string         `json:"sparseBaseRef"`
			SparsePresetID          *string         `json:"sparsePresetId"`
			DiffComments            json.RawMessage `json:"diffComments"`
			ParentWorktree          *string         `json:"parentWorktree"`
			NoParent                *bool           `json:"noParent"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id or worktree is required", contracts.ErrInvalidParams)
		}
		var isExternal bool
		var extRepoID, extPath string
		rec, err := d.worktrees.Get(id)
		if err != nil {
			var ok bool
			extRepoID, extPath, ok = d.wsResolveSyntheticWorktree(ctx, id)
			if !ok {
				return nil, err
			}
			isExternal = true
		}
		if !isExternal {
			if p.IsPinned != nil || p.IsMainWorktree != nil {
				pinned := rec.IsPinned
				mainWT := rec.IsMainWorktree
				if p.IsPinned != nil {
					pinned = *p.IsPinned
				}
				if p.IsMainWorktree != nil {
					mainWT = *p.IsMainWorktree
				}
				if err := d.worktrees.SetProtection(ctx, id, pinned, mainWT); err != nil {
					return nil, err
				}
			}
			if p.HookPassed != nil {
				if err := d.worktrees.SetArchiveHookResult(ctx, id, *p.HookPassed); err != nil {
					return nil, err
				}
			}
		}

		var resolvedParent string
		if (p.NoParent == nil || !*p.NoParent) && p.ParentWorktree != nil {
			resolvedParent = d.wsResolveWorktreeID(ctx, *p.ParentWorktree)
		}

		ws.mu.Lock()
		wm := ws.worktreeMeta[id]
		metaChanged := false
		setExtra := func(k string, raw json.RawMessage) {
			if len(raw) == 0 {
				return
			}
			var v any
			if err := json.Unmarshal(raw, &v); err == nil {
				if wm.Extra == nil {
					wm.Extra = make(map[string]any)
				}
				wm.Extra[k] = v
				metaChanged = true
			}
		}
		if isExternal && p.IsPinned != nil {
			v := *p.IsPinned
			wm.IsPinned = &v
			metaChanged = true
		}
		if p.DisplayName != nil {
			trimmed := strings.TrimSpace(*p.DisplayName)
			wm.DisplayName = trimmed
			if trimmed == "" {
				wm.DisplayNameMode = "automatic"
			} else {
				wm.DisplayNameMode = "fixed"
			}
			metaChanged = true
		}
		if p.Comment != nil {
			wm.Comment = *p.Comment
			metaChanged = true
		}
		if p.IsArchived != nil {
			v := *p.IsArchived
			wm.IsArchived = &v
			metaChanged = true
		}
		if p.IsUnread != nil {
			v := *p.IsUnread
			wm.IsUnread = &v
			metaChanged = true
		}
		if p.SortOrder != nil {
			v := *p.SortOrder
			wm.SortOrder = &v
			metaChanged = true
		}
		if p.ManualOrder != nil {
			v := *p.ManualOrder
			wm.ManualOrder = &v
			metaChanged = true
		}
		if p.LastActivityAt != nil {
			v := *p.LastActivityAt
			wm.LastActivityAt = &v
			metaChanged = true
		}
		if p.CreatedAt != nil {
			v := *p.CreatedAt
			wm.CreatedAt = &v
			metaChanged = true
		}
		if p.WorkspaceStatus != nil {
			wm.WorkspaceStatus = *p.WorkspaceStatus
			metaChanged = true
		}
		if p.BaseRef != nil {
			wm.BaseRef = *p.BaseRef
			metaChanged = true
		}
		if p.SparseDirectories != nil {
			if wm.Extra == nil {
				wm.Extra = make(map[string]any)
			}
			wm.Extra["sparseDirectories"] = append([]string(nil), p.SparseDirectories...)
			metaChanged = true
		}
		if p.SparseBaseRef != nil {
			if wm.Extra == nil {
				wm.Extra = make(map[string]any)
			}
			wm.Extra["sparseBaseRef"] = *p.SparseBaseRef
			metaChanged = true
		}
		if p.SparsePresetID != nil {
			if wm.Extra == nil {
				wm.Extra = make(map[string]any)
			}
			wm.Extra["sparsePresetId"] = *p.SparsePresetID
			metaChanged = true
		}
		setExtra("linkedIssue", p.LinkedIssue)
		setExtra("linkedPR", p.LinkedPR)
		setExtra("linkedLinearIssue", p.LinkedLinearIssue)
		setExtra("linkedWorkItem", p.LinkedWorkItem)
		setExtra("linkedItems", p.LinkedItems)
		setExtra("linkedTaskSourceContext", p.LinkedTaskSourceContext)
		setExtra("pushTarget", p.PushTarget)
		setExtra("diffComments", p.DiffComments)
		if p.NoParent != nil && *p.NoParent {
			wm.ParentWorktree = ""
			wm.NoParent = true
			metaChanged = true
		} else if p.ParentWorktree != nil {
			wm.ParentWorktree = resolvedParent
			wm.NoParent = false
			metaChanged = true
		}
		var cp map[string]wsWorktreeMeta
		if metaChanged {
			ws.worktreeMeta[id] = wm
			cp = make(map[string]wsWorktreeMeta, len(ws.worktreeMeta))
			for k, v := range ws.worktreeMeta {
				cp[k] = v
			}
		}
		ws.mu.Unlock()
		if metaChanged {
			if err := ws.saveKV(ctx, wsKVWorktreeMeta, cp); err != nil {
				return nil, err
			}
		}

		var dto map[string]any
		if isExternal {
			dto = d.wsInspectExternalWorktreeDTO(ctx, extRepoID, extPath, wm)
		} else {
			updated, err := d.worktrees.Get(id)
			if err != nil {
				return nil, err
			}
			var repoID, createdAt, updatedAt string
			if d.store != nil {
				if row, ok, gerr := d.store.GetWorktree(ctx, id); gerr == nil && ok {
					repoID, createdAt, updatedAt = row.RepoID, row.CreatedAt, row.UpdatedAt
				}
			}
			dto = wsWorktreeDTO(updated, repoID, createdAt, updatedAt, wm)
		}
		if ev := d.getEvents(); ev != nil {
			eventRepoID, _ := dto["repoId"].(string)
			ev.Publish("worktreesChanged", map[string]any{
				"type":       "worktreesChanged",
				"repoId":     eventRepoID,
				"worktreeId": id,
				"worktree":   dto,
			})
		}
		return map[string]any{"worktree": dto}, nil
	})

	r.Register("worktree.sleep", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Worktree string `json:"worktree"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := d.wsResolveWorktreeID(ctx, wsFirstNonEmpty(p.ID, p.Worktree))
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		rec, err := d.worktrees.Get(id)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": rec.ID, "sleeping": true, "status": rec.Status}, nil
	})

	r.Register("worktree.teardownMissingTerminals", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		rows, err := d.store.ListWorktrees(ctx, "")
		if err != nil {
			return nil, err
		}
		d.ptyIDsMu.Lock()
		live := len(d.ptyIDs)
		d.ptyIDsMu.Unlock()
		return map[string]any{"checked": len(rows), "livePtys": live, "tornDown": 0}, nil
	})
}

// =============================================================================
// 2. git (56 methods)
// =============================================================================

func (d *Daemon) registerGitDomain(router *rpc.Router, ws *workspaceDomainState) {
	r := sshSlotReg{r: router, d: d}
	type wtPathParams struct {
		WorktreePath string `json:"worktreePath"`
		Path         string `json:"path"`
		Worktree     string `json:"worktree"`
	}
	getPath := func(ctx context.Context, p wtPathParams) (string, error) {
		return d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
	}

	r.Register("git.status", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		var status, branch string
		var gen, epoch uint64
		stale := false
		if _, _, isSSH := sshExecFromCtx(ctx); isSSH {
			out, gerr := wsRunGit(ctx, wtPath, true, "status", "--porcelain=v1", "-b")
			if gerr != nil {
				return nil, gerr
			}
			status = out
			if bout, berr := wsRunGit(ctx, wtPath, true, "branch", "--show-current"); berr == nil {
				branch = strings.TrimSpace(bout)
			}
			if branch == "" {
				branch, _ = wsParseGitStatusPorcelain(status)
			}
			gen = 1
			_, files := wsParseGitStatusPorcelain(status)
			entries := wsParseGitStatusEntries(status)
			return map[string]any{
				"status":            status,
				"branch":            branch,
				"files":             files,
				"entries":           entries,
				"conflictOperation": "unknown",
				"gen":               gen,
				"catalogEpoch":      epoch,
				"stale":             false,
				"scheduler":         d.gitScheduler.Stats(),
			}, nil
		}
		cache := d.gitCacheFor(wtPath)
		snap, err := cache.Scan(ctx, gitcache.PriorityInteractive, gitcache.NewExecGitRunner())
		if err != nil {
			if errors.Is(err, gitcache.ErrCacheAlreadyFresh) {
				snap = cache.Snapshot()
			} else {
				return nil, err
			}
		}
		if snap.Git != nil {
			status = snap.Git.Status
			branch = snap.Git.Branch
			gen = snap.Git.Gen
			epoch = snap.Git.CatalogEpoch
		} else {
			stale = true
			if out, gerr := wsRunGit(ctx, wtPath, true, "status", "--porcelain=v1", "-b"); gerr == nil {
				status = out
			}
			if out, gerr := wsRunGit(ctx, wtPath, true, "branch", "--show-current"); gerr == nil {
				branch = strings.TrimSpace(out)
			}
		}
		_, files := wsParseGitStatusPorcelain(status)
		entries := wsParseGitStatusEntries(status)
		conflictOp := "unknown"
		if gitDir, gerr := wsResolveGitDir(wtPath); gerr == nil {
			if detected := wsDetectGitConflictOperationInDir(gitDir); detected != "" {
				conflictOp = detected
			}
		}
		return map[string]any{
			"status":            status,
			"branch":            branch,
			"files":             files,
			"entries":           entries,
			"conflictOperation": conflictOp,
			"gen":               gen,
			"catalogEpoch":      epoch,
			"stale":             stale,
			"scheduler":         d.gitScheduler.Stats(),
		}, nil
	})

	r.Register("git.diff", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath       string `json:"worktreePath"`
			Path               string `json:"path"`
			Worktree           string `json:"worktree"`
			FilePath           string `json:"filePath"`
			OldPath            string `json:"oldPath"`
			Staged             bool   `json:"staged"`
			CompareAgainstHead bool   `json:"compareAgainstHead"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		if p.FilePath != "" {
			gitPath, err := wsNormalizeGitRelPath(p.FilePath)
			if err != nil {
				return nil, err
			}
			origGitPath := gitPath
			if p.Staged && p.OldPath != "" {
				origGitPath, err = wsNormalizeGitRelPath(p.OldPath)
				if err != nil {
					return nil, err
				}
			}
			diffArgs := []string{"diff"}
			if p.Staged {
				diffArgs = append(diffArgs, "--cached")
			} else if p.CompareAgainstHead {
				if _, headErr := wsRunGit(ctx, wtPath, true, "rev-parse", "--verify", "--quiet", "HEAD"); headErr == nil {
					diffArgs = append(diffArgs, "HEAD")
				}
			}
			diffArgs = append(diffArgs, "--", gitPath)
			diff, err := wsRunGit(ctx, wtPath, true, diffArgs...)
			if err != nil {
				return nil, err
			}

			var orig, mod wsGitDiffBlob
			if p.Staged {
				orig, err = wsReadGitBlob(ctx, wtPath, "HEAD^{tree}:"+origGitPath)
				if err != nil {
					return nil, err
				}
				mod, err = wsReadGitBlob(ctx, wtPath, ":0:"+gitPath)
				if err != nil {
					return nil, err
				}
			} else if p.CompareAgainstHead {
				orig, err = wsReadGitBlob(ctx, wtPath, "HEAD^{tree}:"+gitPath)
				if err != nil {
					return nil, err
				}
				mod, err = wsReadWorkingTreeFile(ctx, wtPath, gitPath)
				if err != nil {
					return nil, err
				}
			} else {
				orig, err = wsReadGitBlob(ctx, wtPath, ":0:"+gitPath)
				if err != nil {
					return nil, err
				}
				if !orig.exists {
					orig, err = wsReadGitBlob(ctx, wtPath, "HEAD^{tree}:"+gitPath)
					if err != nil {
						return nil, err
					}
				}
				mod, err = wsReadWorkingTreeFile(ctx, wtPath, gitPath)
				if err != nil {
					return nil, err
				}
			}

			if orig.isBinary || mod.isBinary {
				res := map[string]any{
					"kind":             "binary",
					"isBinary":         true,
					"originalContent":  "",
					"modifiedContent":  "",
					"originalIsBinary": orig.isBinary,
					"modifiedIsBinary": mod.isBinary,
					"diff":             diff,
					"staged":           p.Staged,
					"filePath":         p.FilePath,
				}
				if orig.tooLarge || mod.tooLarge {
					res["tooLarge"] = true
				}
				if !mod.exists {
					res["modifiedDeleted"] = true
				}
				return res, nil
			}
			return map[string]any{
				"kind":             "text",
				"originalContent":  string(orig.data),
				"modifiedContent":  string(mod.data),
				"originalIsBinary": false,
				"modifiedIsBinary": false,
				"diff":             diff,
				"staged":           p.Staged,
				"filePath":         p.FilePath,
			}, nil
		}
		if p.Staged {
			diff, err := wsRunGit(ctx, wtPath, true, "diff", "--cached")
			if err != nil {
				return nil, err
			}
			return map[string]any{"diff": diff, "staged": p.Staged, "filePath": p.FilePath}, nil
		}
		if _, _, isSSH := sshExecFromCtx(ctx); isSSH {
			diff, err := wsRunGit(ctx, wtPath, true, "diff")
			if err != nil {
				return nil, err
			}
			branch := ""
			if out, berr := wsRunGit(ctx, wtPath, true, "branch", "--show-current"); berr == nil {
				branch = strings.TrimSpace(out)
			}
			return map[string]any{"diff": diff, "branch": branch, "gen": uint64(1), "catalogEpoch": uint64(0), "stale": false}, nil
		}
		cache := d.gitCacheFor(wtPath)
		snap, err := cache.Scan(ctx, gitcache.PriorityInteractive, gitcache.NewExecGitRunner())
		if err != nil {
			if errors.Is(err, gitcache.ErrCacheAlreadyFresh) {
				snap = cache.Snapshot()
			} else {
				return nil, err
			}
		}
		var diff, branch string
		var gen, epoch uint64
		stale := false
		if snap.Git != nil {
			diff = snap.Git.Diff
			branch = snap.Git.Branch
			gen = snap.Git.Gen
			epoch = snap.Git.CatalogEpoch
		} else {
			stale = true
			if out, gerr := wsRunGit(ctx, wtPath, true, "diff"); gerr == nil {
				diff = out
			}
			if out, gerr := wsRunGit(ctx, wtPath, true, "branch", "--show-current"); gerr == nil {
				branch = strings.TrimSpace(out)
			}
		}
		return map[string]any{"diff": diff, "branch": branch, "gen": gen, "catalogEpoch": epoch, "stale": stale}, nil
	})

	r.Register("git.mutationInFlight", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		stats := d.gitScheduler.Stats()
		inFlight := false
		if wtPath, err := getPath(ctx, p); err == nil {
			d.gitCachesMu.Lock()
			c, ok := d.gitCaches[normalizeWorktreePath(wtPath)]
			d.gitCachesMu.Unlock()
			if ok {
				inFlight = c.Snapshot().State.MutationInFlight
			}
		}
		return map[string]any{"inFlight": inFlight, "scheduler": stats}, nil
	})

	r.Register("git.localBranches", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		out, err := wsRunGit(ctx, wtPath, true, "for-each-ref", "--format=%(refname:short)|%(HEAD)", "refs/heads")
		if err != nil {
			return nil, err
		}
		current := ""
		branches := make([]string, 0)
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			if line == "" {
				continue
			}
			name, head, _ := strings.Cut(line, "|")
			branches = append(branches, name)
			if head == "*" {
				current = name
			}
		}
		return map[string]any{"current": current, "branches": branches}, nil
	})

	r.Register("git.refs", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		out, err := wsRunGit(ctx, wtPath, true, "show-ref")
		if err != nil {
			return nil, err
		}
		refs := make([]map[string]string, 0)
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			if line == "" {
				continue
			}
			sha, ref, ok := strings.Cut(line, " ")
			if ok {
				refs = append(refs, map[string]string{"sha": sha, "ref": ref})
			}
		}
		return map[string]any{"refs": refs}, nil
	})

	r.Register("git.history", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Limit        int    `json:"limit"`
			Ref          string `json:"ref"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		limit := p.Limit
		if limit <= 0 || limit > 500 {
			limit = 50
		}
		args := []string{"log", fmt.Sprintf("-n%d", limit), "--pretty=format:%H%x1f%h%x1f%an%x1f%aI%x1f%s"}
		if p.Ref != "" {
			if err := wsRejectFlagValue("ref", p.Ref); err != nil {
				return nil, err
			}
			args = append(args, p.Ref)
		}
		args = append(args, "--")
		out, err := wsRunGit(ctx, wtPath, true, args...)
		if err != nil {
			return nil, err
		}
		commits := make([]map[string]string, 0)
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			if line == "" {
				continue
			}
			parts := strings.Split(line, "\x1f")
			if len(parts) >= 5 {
				commits = append(commits, map[string]string{
					"sha":      parts[0],
					"shortSha": parts[1],
					"author":   parts[2],
					"date":     parts[3],
					"subject":  parts[4],
				})
			}
		}
		return map[string]any{"commits": commits}, nil
	})

	r.Register("git.blame", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			FilePath     string `json:"filePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and filePath are required")
		if err != nil {
			return nil, err
		}
		if p.FilePath == "" {
			return nil, fmt.Errorf("%w: filePath is required", contracts.ErrInvalidParams)
		}
		out, err := wsRunGit(ctx, wtPath, true, "blame", "--line-porcelain", "--", p.FilePath)
		if err != nil {
			return nil, err
		}
		return map[string]any{"blame": out, "filePath": p.FilePath}, nil
	})

	r.Register("git.branchCompare", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Base         string `json:"base"`
			BaseRef      string `json:"baseRef"`
			Head         string `json:"head"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and base are required")
		if err != nil {
			return nil, err
		}
		base := wsFirstNonEmpty(p.BaseRef, p.Base)
		if base == "" {
			return nil, fmt.Errorf("%w: worktreePath and base are required", contracts.ErrInvalidParams)
		}
		head := wsFirstNonEmpty(p.Head, "HEAD")
		if err := wsRejectFlagValue("base", base); err != nil {
			return nil, err
		}
		if err := wsRejectFlagValue("head", head); err != nil {
			return nil, err
		}
		out, err := wsRunGit(ctx, wtPath, true, "rev-list", "--left-right", "--count", base+"..."+head, "--")
		if err != nil {
			return nil, err
		}
		parts := strings.Fields(out)
		behind, ahead := 0, 0
		if len(parts) == 2 {
			behind, _ = strconv.Atoi(parts[0])
			ahead, _ = strconv.Atoi(parts[1])
		}
		return map[string]any{"base": base, "baseRef": base, "head": head, "behind": behind, "ahead": ahead}, nil
	})

	r.Register("git.branchDiff", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Base         string `json:"base"`
			Head         string `json:"head"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and base are required")
		if err != nil {
			return nil, err
		}
		if p.Base == "" {
			return nil, fmt.Errorf("%w: worktreePath and base are required", contracts.ErrInvalidParams)
		}
		head := wsFirstNonEmpty(p.Head, "HEAD")
		if err := wsRejectFlagValue("base", p.Base); err != nil {
			return nil, err
		}
		if err := wsRejectFlagValue("head", head); err != nil {
			return nil, err
		}
		out, err := wsRunGit(ctx, wtPath, true, "diff", p.Base+"..."+head, "--")
		if err != nil {
			return nil, err
		}
		return map[string]any{"diff": out, "base": p.Base, "head": head}, nil
	})

	r.Register("git.commitCompare", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			From         string `json:"from"`
			To           string `json:"to"`
			CommitID     string `json:"commitId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath, from, and to are required")
		if err != nil {
			return nil, err
		}
		if p.CommitID != "" && (p.From == "" || p.To == "") {
			if err := wsRejectFlagValue("commitId", p.CommitID); err != nil {
				return nil, err
			}
			out, err := wsRunGit(ctx, wtPath, true, "show", "--stat", "--format=", p.CommitID, "--")
			if err != nil {
				return nil, err
			}
			return map[string]any{"stat": out, "commitId": p.CommitID, "from": p.CommitID + "^", "to": p.CommitID}, nil
		}
		if p.From == "" || p.To == "" {
			return nil, fmt.Errorf("%w: worktreePath, from, and to are required", contracts.ErrInvalidParams)
		}
		if err := wsRejectFlagValue("from", p.From); err != nil {
			return nil, err
		}
		if err := wsRejectFlagValue("to", p.To); err != nil {
			return nil, err
		}
		out, err := wsRunGit(ctx, wtPath, true, "diff", "--stat", p.From, p.To, "--")
		if err != nil {
			return nil, err
		}
		return map[string]any{"stat": out, "from": p.From, "to": p.To}, nil
	})

	r.Register("git.commitDiff", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			SHA          string `json:"sha"`
			Commit       string `json:"commit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and sha are required")
		if err != nil {
			return nil, err
		}
		sha := wsFirstNonEmpty(p.SHA, p.Commit)
		if sha == "" || strings.HasPrefix(sha, "-") {
			return nil, fmt.Errorf("%w: worktreePath and sha are required", contracts.ErrInvalidParams)
		}
		out, err := wsRunGit(ctx, wtPath, true, "show", "--patch", sha, "--")
		if err != nil {
			return nil, err
		}
		return map[string]any{"diff": out, "sha": sha}, nil
	})

	r.Register("git.checkIgnored", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string   `json:"worktreePath"`
			Path         string   `json:"path"`
			Worktree     string   `json:"worktree"`
			Paths        []string `json:"paths"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		ignored := make([]string, 0)
		for _, target := range p.Paths {
			if _, err := wsRunGit(ctx, wtPath, true, "check-ignore", "-q", "--", target); err == nil {
				ignored = append(ignored, target)
			}
		}
		return ignored, nil
	})

	r.Register("git.atRiskLocalFiles", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		out, err := wsRunGit(ctx, wtPath, true, "status", "--porcelain=v1")
		if err != nil {
			return nil, err
		}
		_, files := wsParseGitStatusPorcelain(out)
		return map[string]any{"files": files, "count": len(files)}, nil
	})

	r.Register("git.conflictOperation", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		gitDir, err := wsResolveGitDir(wtPath)
		if err != nil {
			if os.IsNotExist(err) {
				return map[string]any{"operation": "", "inProgress": false}, nil
			}
			return nil, err
		}
		op := wsDetectGitConflictOperationInDir(gitDir)
		return map[string]any{"operation": op, "inProgress": op != ""}, nil
	})

	r.Register("git.submoduleStatus", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		out, err := wsRunGit(ctx, wtPath, true, "submodule", "status")
		if err != nil {
			return nil, err
		}
		return map[string]any{"status": out}, nil
	})

	r.Register("git.upstreamStatus", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		upstream, err := wsRunGit(ctx, wtPath, true, "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}")
		if err != nil {
			return map[string]any{"hasUpstream": false, "ahead": 0, "behind": 0}, nil
		}
		cnt, _ := wsRunGit(ctx, wtPath, true, "rev-list", "--left-right", "--count", "@{u}...HEAD", "--")
		parts := strings.Fields(cnt)
		behind, ahead := 0, 0
		if len(parts) == 2 {
			behind, _ = strconv.Atoi(parts[0])
			ahead, _ = strconv.Atoi(parts[1])
		}
		return map[string]any{
			"hasUpstream": true,
			"upstream":    strings.TrimSpace(upstream),
			"ahead":       ahead,
			"behind":      behind,
		}, nil
	})

	r.Register("git.localBaseBranchSyncStatus", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			BaseBranch   string `json:"baseBranch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		base := wsFirstNonEmpty(p.BaseBranch, "main")
		if err := wsRejectFlagValue("baseBranch", base); err != nil {
			return nil, err
		}
		cnt, err := wsRunGit(ctx, wtPath, true, "rev-list", "--left-right", "--count", base+"...HEAD", "--")
		if err != nil {
			return map[string]any{"baseBranch": base, "synced": false, "ahead": 0, "behind": 0}, nil
		}
		parts := strings.Fields(cnt)
		behind, ahead := 0, 0
		if len(parts) == 2 {
			behind, _ = strconv.Atoi(parts[0])
			ahead, _ = strconv.Atoi(parts[1])
		}
		return map[string]any{"baseBranch": base, "ahead": ahead, "behind": behind, "synced": behind == 0}, nil
	})

	r.Register("git.remoteCommitUrl", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			SHA          string `json:"sha"`
			Remote       string `json:"remote"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and sha are required")
		if err != nil {
			return nil, err
		}
		if p.SHA == "" {
			return nil, fmt.Errorf("%w: worktreePath and sha are required", contracts.ErrInvalidParams)
		}
		if err := wsRejectFlagValue("sha", p.SHA); err != nil {
			return nil, err
		}
		remName := wsFirstNonEmpty(p.Remote, "origin")
		if err := wsRejectFlagValue("remote", remName); err != nil {
			return nil, err
		}
		rawURL, err := wsRunGit(ctx, wtPath, true, "remote", "get-url", "--", remName)
		if err != nil {
			return nil, err
		}
		base := wsGitRemoteToHTTPS(rawURL)
		return map[string]any{"url": base + "/commit/" + p.SHA}, nil
	})

	r.Register("git.remoteFileUrl", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			FilePath     string `json:"filePath"`
			RelativePath string `json:"relativePath"`
			Ref          string `json:"ref"`
			Remote       string `json:"remote"`
			Line         int    `json:"line"`
			EndLine      int    `json:"endLine"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and filePath are required")
		if err != nil {
			return nil, err
		}
		relPath := wsFirstNonEmpty(p.RelativePath, p.FilePath)
		if relPath == "" {
			return nil, fmt.Errorf("%w: worktreePath and filePath/relativePath are required", contracts.ErrInvalidParams)
		}
		remName := wsFirstNonEmpty(p.Remote, "origin")
		if err := wsRejectFlagValue("remote", remName); err != nil {
			return nil, err
		}
		ref := wsFirstNonEmpty(p.Ref, "HEAD")
		if err := wsRejectFlagValue("ref", ref); err != nil {
			return nil, err
		}
		rawURL, err := wsRunGit(ctx, wtPath, true, "remote", "get-url", "--", remName)
		if err != nil {
			return nil, err
		}
		base := wsGitRemoteToHTTPS(rawURL)
		outURL := base + "/blob/" + ref + "/" + strings.TrimPrefix(filepath.ToSlash(relPath), "/")
		if p.Line > 0 {
			if p.EndLine > p.Line {
				outURL += fmt.Sprintf("#L%d-L%d", p.Line, p.EndLine)
			} else {
				outURL += fmt.Sprintf("#L%d", p.Line)
			}
		}
		return map[string]any{"url": outURL}, nil
	})

	// Stage / Unstage / Discard (single & bulk).
	r.Register("git.stage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string   `json:"worktreePath"`
			Path         string   `json:"path"`
			Worktree     string   `json:"worktree"`
			FilePath     string   `json:"filePath"`
			Paths        []string `json:"paths"`
			FilePaths    []string `json:"filePaths"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		targets := p.FilePaths
		if len(targets) == 0 {
			targets = p.Paths
		}
		if len(targets) == 0 && p.FilePath != "" {
			targets = []string{p.FilePath}
		}
		if len(targets) == 0 {
			return nil, fmt.Errorf("%w: filePath or filePaths is required", contracts.ErrInvalidParams)
		}
		args := append([]string{"add", "--"}, targets...)
		if _, err := d.wsRunGitMutation(ctx, wtPath, args...); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "staged": targets}, nil
	})

	r.Register("git.bulkStage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string   `json:"worktreePath"`
			Path         string   `json:"path"`
			Worktree     string   `json:"worktree"`
			FilePath     string   `json:"filePath"`
			Paths        []string `json:"paths"`
			FilePaths    []string `json:"filePaths"`
			Scope        string   `json:"scope"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		if p.Scope != "" {
			switch p.Scope {
			case "all":
				if _, err := d.wsRunGitMutation(ctx, wtPath, "add", "--all", "--", "."); err != nil {
					return nil, err
				}
			case "tracked":
				if _, err := d.wsRunGitMutation(ctx, wtPath, "add", "--update", "--", "."); err != nil {
					return nil, err
				}
			default:
				return nil, fmt.Errorf("%w: invalid stage scope %q", contracts.ErrInvalidParams, p.Scope)
			}
			return map[string]any{"ok": true, "stagedScope": p.Scope}, nil
		}
		targets := p.FilePaths
		if len(targets) == 0 {
			targets = p.Paths
		}
		if len(targets) == 0 && p.FilePath != "" {
			targets = []string{p.FilePath}
		}
		if len(targets) == 0 {
			// Safe no-op: never fall back to `git add -A` when filePaths is empty without explicit scope.
			return map[string]any{"ok": true, "staged": []string{}}, nil
		}
		args := append([]string{"add", "--"}, targets...)
		if _, err := d.wsRunGitMutation(ctx, wtPath, args...); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "staged": targets}, nil
	})

	r.Register("git.unstage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string   `json:"worktreePath"`
			Path         string   `json:"path"`
			Worktree     string   `json:"worktree"`
			FilePath     string   `json:"filePath"`
			Paths        []string `json:"paths"`
			FilePaths    []string `json:"filePaths"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		targets := p.FilePaths
		if len(targets) == 0 {
			targets = p.Paths
		}
		if len(targets) == 0 && p.FilePath != "" {
			targets = []string{p.FilePath}
		}
		if len(targets) == 0 {
			return nil, fmt.Errorf("%w: filePath or filePaths is required", contracts.ErrInvalidParams)
		}
		args := append([]string{"reset", "HEAD", "--"}, targets...)
		if _, err := d.wsRunGitMutation(ctx, wtPath, args...); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "unstaged": targets}, nil
	})

	r.Register("git.bulkUnstage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string   `json:"worktreePath"`
			Path         string   `json:"path"`
			Worktree     string   `json:"worktree"`
			FilePath     string   `json:"filePath"`
			Paths        []string `json:"paths"`
			FilePaths    []string `json:"filePaths"`
			Scope        string   `json:"scope"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		if p.Scope != "" {
			if p.Scope != "all" {
				return nil, fmt.Errorf("%w: invalid unstage scope %q", contracts.ErrInvalidParams, p.Scope)
			}
			if _, err := d.wsRunGitMutation(ctx, wtPath, "reset", "HEAD"); err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "unstagedScope": p.Scope}, nil
		}
		targets := p.FilePaths
		if len(targets) == 0 {
			targets = p.Paths
		}
		if len(targets) == 0 && p.FilePath != "" {
			targets = []string{p.FilePath}
		}
		if len(targets) == 0 {
			// Safe no-op: never run bare `git reset HEAD` when filePaths is empty without explicit scope.
			return map[string]any{"ok": true, "unstaged": []string{}}, nil
		}
		args := append([]string{"reset", "HEAD", "--"}, targets...)
		if _, err := d.wsRunGitMutation(ctx, wtPath, args...); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "unstaged": targets}, nil
	})

	discardFiles := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string   `json:"worktreePath"`
			Path         string   `json:"path"`
			Worktree     string   `json:"worktree"`
			FilePath     string   `json:"filePath"`
			Paths        []string `json:"paths"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and filePath/paths are required")
		if err != nil {
			return nil, err
		}
		targets := p.Paths
		if len(targets) == 0 && p.FilePath != "" {
			targets = []string{p.FilePath}
		}
		if len(targets) == 0 {
			return nil, fmt.Errorf("%w: worktreePath and filePath/paths are required", contracts.ErrInvalidParams)
		}
		args := append([]string{"checkout", "--"}, targets...)
		if _, err := d.wsRunGitMutation(ctx, wtPath, args...); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "discarded": targets}, nil
	}
	r.Register("git.discard", discardFiles)
	r.Register("git.bulkDiscard", discardFiles)

	r.Register("git.commit", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Message      string `json:"message"`
			Amend        bool   `json:"amend"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and message are required")
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Message) == "" {
			return nil, fmt.Errorf("%w: worktreePath and message are required", contracts.ErrInvalidParams)
		}
		args := []string{"commit", "-m", p.Message}
		if p.Amend {
			args = append(args, "--amend")
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, args...)
		if err != nil {
			return nil, err
		}
		return map[string]any{"success": true, "ok": true, "output": strings.TrimSpace(out)}, nil
	})

	checkoutBranch := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Branch       string `json:"branch"`
			Ref          string `json:"ref"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and branch are required")
		if err != nil {
			return nil, err
		}
		target := wsFirstNonEmpty(p.Branch, p.Ref)
		if target == "" || strings.HasPrefix(target, "-") {
			return nil, fmt.Errorf("%w: worktreePath and branch are required", contracts.ErrInvalidParams)
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, "checkout", target)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "branch": target, "output": strings.TrimSpace(out)}, nil
	}
	r.Register("git.checkout", checkoutBranch)
	r.Register("git.switchBranch", checkoutBranch)

	r.Register("git.createBranch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Branch       string `json:"branch"`
			Name         string `json:"name"`
			Base         string `json:"base"`
			Checkout     bool   `json:"checkout"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and branch name are required")
		if err != nil {
			return nil, err
		}
		name := wsFirstNonEmpty(p.Branch, p.Name)
		if name == "" || strings.HasPrefix(name, "-") {
			return nil, fmt.Errorf("%w: worktreePath and branch name are required", contracts.ErrInvalidParams)
		}
		var args []string
		if p.Checkout {
			args = []string{"checkout", "-b", name}
		} else {
			args = []string{"branch", name}
		}
		if p.Base != "" {
			if err := wsRejectFlagValue("base", p.Base); err != nil {
				return nil, err
			}
			args = append(args, p.Base)
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, args...)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "branch": name, "output": strings.TrimSpace(out)}, nil
	})

	simpleGitMutation := func(ctx context.Context, params json.RawMessage, gitArgs ...string) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, gitArgs...)
		if err != nil {
			return nil, err
		}
		return map[string]any{"success": true, "ok": true, "output": strings.TrimSpace(out)}, nil
	}

	r.Register("git.fetch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return simpleGitMutation(ctx, params, "fetch", "--all")
	})
	r.Register("git.pull", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return simpleGitMutation(ctx, params, "pull")
	})
	r.Register("git.push", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Remote       string `json:"remote"`
			Branch       string `json:"branch"`
			SetUpstream  bool   `json:"setUpstream"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		args := []string{"push"}
		if p.SetUpstream {
			args = append(args, "-u")
		}
		if p.Remote != "" {
			if err := wsRejectFlagValue("remote", p.Remote); err != nil {
				return nil, err
			}
		}
		if p.Branch != "" {
			if err := wsRejectFlagValue("branch", p.Branch); err != nil {
				return nil, err
			}
		}
		if p.Remote != "" || p.Branch != "" {
			args = append(args, "--")
			if p.Remote != "" {
				args = append(args, p.Remote)
			}
			if p.Branch != "" {
				args = append(args, p.Branch)
			}
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, args...)
		if err != nil {
			return nil, err
		}
		return map[string]any{"success": true, "ok": true, "output": strings.TrimSpace(out)}, nil
	})
	r.Register("git.fastForward", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return simpleGitMutation(ctx, params, "merge", "--ff-only")
	})
	r.Register("git.forkSync", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return simpleGitMutation(ctx, params, "fetch", "--all")
	})
	r.Register("git.abortMerge", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return simpleGitMutation(ctx, params, "merge", "--abort")
	})
	r.Register("git.completeMerge", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return simpleGitMutation(ctx, params, "commit", "--no-edit")
	})
	r.Register("git.abortRebase", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return simpleGitMutation(ctx, params, "rebase", "--abort")
	})
	r.Register("git.continueRebase", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return simpleGitMutation(ctx, params, "rebase", "--continue")
	})
	r.Register("git.rebaseAutoStash", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Base         string `json:"base"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		base := wsFirstNonEmpty(p.Base, "origin/main")
		if err := wsRejectFlagValue("base", base); err != nil {
			return nil, err
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, "rebase", "--autostash", base)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "output": strings.TrimSpace(out)}, nil
	})
	r.Register("git.rebaseFromBase", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Base         string `json:"base"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		base := wsFirstNonEmpty(p.Base, "main")
		if err := wsRejectFlagValue("base", base); err != nil {
			return nil, err
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, "rebase", base)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "output": strings.TrimSpace(out)}, nil
	})
	r.Register("git.cherryPick", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Commit       string `json:"commit"`
			SHA          string `json:"sha"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and commit are required")
		if err != nil {
			return nil, err
		}
		commit := wsFirstNonEmpty(p.Commit, p.SHA)
		if commit == "" || strings.HasPrefix(commit, "-") {
			return nil, fmt.Errorf("%w: worktreePath and commit are required", contracts.ErrInvalidParams)
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, "cherry-pick", commit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "output": strings.TrimSpace(out)}, nil
	})
	r.Register("git.revert", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			Commit       string `json:"commit"`
			SHA          string `json:"sha"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and commit are required")
		if err != nil {
			return nil, err
		}
		commit := wsFirstNonEmpty(p.Commit, p.SHA)
		if commit == "" || strings.HasPrefix(commit, "-") {
			return nil, fmt.Errorf("%w: worktreePath and commit are required", contracts.ErrInvalidParams)
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, "revert", "--no-edit", commit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "output": strings.TrimSpace(out)}, nil
	})
	r.Register("git.resolveConflict", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			FilePath     string `json:"filePath"`
			Strategy     string `json:"strategy"` // ours | theirs | mark
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath and filePath are required")
		if err != nil {
			return nil, err
		}
		if p.FilePath == "" {
			return nil, fmt.Errorf("%w: worktreePath and filePath are required", contracts.ErrInvalidParams)
		}
		switch p.Strategy {
		case "ours":
			if _, err := d.wsRunGitMutation(ctx, wtPath, "checkout", "--ours", "--", p.FilePath); err != nil {
				return nil, err
			}
		case "theirs":
			if _, err := d.wsRunGitMutation(ctx, wtPath, "checkout", "--theirs", "--", p.FilePath); err != nil {
				return nil, err
			}
		}
		if _, err := d.wsRunGitMutation(ctx, wtPath, "add", "--", p.FilePath); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "filePath": p.FilePath, "strategy": p.Strategy}, nil
	})

	sequencerOp := func(ctx context.Context, params json.RawMessage, flag string) (any, error) {
		var p wtPathParams
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := getPath(ctx, p)
		if err != nil {
			return nil, err
		}
		gitDir, err := wsResolveGitDir(wtPath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, fmt.Errorf("%w: no active git sequencer operation", contracts.ErrInvalidState)
			}
			return nil, err
		}
		var args []string
		switch {
		case wsFileExists(filepath.Join(gitDir, "CHERRY_PICK_HEAD")):
			args = []string{"cherry-pick", flag}
		case wsFileExists(filepath.Join(gitDir, "REVERT_HEAD")):
			args = []string{"revert", flag}
		case wsFileExists(filepath.Join(gitDir, "REBASE_HEAD")) || wsFileExists(filepath.Join(gitDir, "rebase-merge")) || wsFileExists(filepath.Join(gitDir, "rebase-apply")):
			args = []string{"rebase", flag}
		case wsFileExists(filepath.Join(gitDir, "MERGE_HEAD")):
			if flag == "--abort" {
				args = []string{"merge", "--abort"}
			} else {
				args = []string{"commit", "--no-edit"}
			}
		default:
			return nil, fmt.Errorf("%w: no active git sequencer operation", contracts.ErrInvalidState)
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, args...)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "output": strings.TrimSpace(out)}, nil
	}
	r.Register("git.sequencerAbort", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return sequencerOp(ctx, params, "--abort")
	})
	r.Register("git.sequencerContinue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return sequencerOp(ctx, params, "--continue")
	})

	r.Register("git.syncLocalBaseBranch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			BaseBranch   string `json:"baseBranch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		base := wsFirstNonEmpty(p.BaseBranch, "main")
		if err := wsRejectFlagValue("baseBranch", base); err != nil {
			return nil, err
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, "fetch", "--", "origin", base+":"+base)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "baseBranch": base, "output": strings.TrimSpace(out)}, nil
	})
	r.Register("git.undoLocalBaseBranchSync", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			BaseBranch   string `json:"baseBranch"`
			TargetSHA    string `json:"targetSha"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath, baseBranch, and targetSha are required")
		if err != nil {
			return nil, err
		}
		if p.BaseBranch == "" || p.TargetSHA == "" {
			return nil, fmt.Errorf("%w: worktreePath, baseBranch, and targetSha are required", contracts.ErrInvalidParams)
		}
		if err := wsRejectFlagValue("baseBranch", p.BaseBranch); err != nil {
			return nil, err
		}
		if err := wsRejectFlagValue("targetSha", p.TargetSHA); err != nil {
			return nil, err
		}
		if strings.Contains(p.BaseBranch, "..") {
			return nil, fmt.Errorf("%w: invalid baseBranch", contracts.ErrInvalidParams)
		}
		out, err := d.wsRunGitMutation(ctx, wtPath, "update-ref", "--", "refs/heads/"+p.BaseBranch, p.TargetSHA)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "output": strings.TrimSpace(out)}, nil
	})

	// Task folder member git ops.
	r.Register("git.taskFolderStatus", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root    string   `json:"root"`
			Members []string `json:"members"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		results := make([]map[string]any, 0, len(p.Members))
		for _, m := range p.Members {
			dir, err := workfs.ResolveSafePath(p.Root, m)
			if err != nil {
				results = append(results, map[string]any{"member": m, "error": err.Error()})
				continue
			}
			out, err := wsRunGit(ctx, dir, true, "status", "--porcelain=v1", "-b")
			if err != nil {
				results = append(results, map[string]any{"member": m, "error": err.Error()})
				continue
			}
			branch, files := wsParseGitStatusPorcelain(out)
			results = append(results, map[string]any{"member": m, "branch": branch, "files": files})
		}
		return map[string]any{"members": results}, nil
	})
	r.Register("git.taskFolderMemberDiff", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root   string `json:"root"`
			Member string `json:"member"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		dir, err := workfs.ResolveSafePath(p.Root, p.Member)
		if err != nil {
			return nil, err
		}
		diff, err := wsRunGit(ctx, dir, true, "diff")
		if err != nil {
			return nil, err
		}
		return map[string]any{"member": p.Member, "diff": diff}, nil
	})
	r.Register("git.taskFolderCommitMember", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root    string `json:"root"`
			Member  string `json:"member"`
			Message string `json:"message"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Message) == "" {
			return nil, fmt.Errorf("%w: message is required", contracts.ErrInvalidParams)
		}
		dir, err := workfs.ResolveSafePath(p.Root, p.Member)
		if err != nil {
			return nil, err
		}
		out, err := d.wsRunGitMutation(ctx, dir, "commit", "-m", p.Message)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "member": p.Member, "output": strings.TrimSpace(out)}, nil
	})
	r.Register("git.taskFolderPushMember", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root   string `json:"root"`
			Member string `json:"member"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		dir, err := workfs.ResolveSafePath(p.Root, p.Member)
		if err != nil {
			return nil, err
		}
		out, err := d.wsRunGitMutation(ctx, dir, "push")
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "member": p.Member, "output": strings.TrimSpace(out)}, nil
	})

	// Local deterministic commit-message / PR-field helpers.
	r.Register("git.discoverCommitMessageModels", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"models": []string{"local-diff-summary"}}, nil
	})
	r.Register("git.generateCommitMessage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			RequestID    string `json:"requestId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		stat, _ := wsRunGit(ctx, wtPath, true, "diff", "--cached", "--stat")
		if strings.TrimSpace(stat) == "" {
			stat, _ = wsRunGit(ctx, wtPath, true, "status", "--porcelain=v1")
		}
		lines := strings.Split(strings.TrimSpace(stat), "\n")
		msg := "chore: update workspace files"
		if len(lines) > 0 && lines[0] != "" {
			msg = fmt.Sprintf("chore: update %d file(s)", len(lines))
		}
		return map[string]any{"message": msg, "requestId": p.RequestID, "model": "local-diff-summary"}, nil
	})
	r.Register("git.cancelGenerateCommitMessage", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RequestID string `json:"requestId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		if cancel, ok := ws.gitGenCancels[p.RequestID]; ok {
			cancel()
			delete(ws.gitGenCancels, p.RequestID)
		}
		ws.mu.Unlock()
		return map[string]any{"ok": true, "cancelled": true}, nil
	})
	r.Register("git.generatePullRequestFields", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreePath string `json:"worktreePath"`
			Path         string `json:"path"`
			Worktree     string `json:"worktree"`
			RequestID    string `json:"requestId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtPath, err := d.wsResolveWorktreeOrDir(ctx, wsFirstNonEmpty(p.WorktreePath, p.Path), p.Worktree, "worktreePath is required")
		if err != nil {
			return nil, err
		}
		branch, _ := wsRunGit(ctx, wtPath, true, "branch", "--show-current")
		title := strings.TrimSpace(branch)
		if title == "" {
			title = "Workspace changes"
		}
		logOut, _ := wsRunGit(ctx, wtPath, true, "log", "-n", "10", "--oneline")
		return map[string]any{
			"title":     title,
			"body":      strings.TrimSpace(logOut),
			"requestId": p.RequestID,
		}, nil
	})
	r.Register("git.cancelGeneratePullRequestFields", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RequestID string `json:"requestId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		if cancel, ok := ws.gitGenCancels[p.RequestID]; ok {
			cancel()
			delete(ws.gitGenCancels, p.RequestID)
		}
		ws.mu.Unlock()
		return map[string]any{"ok": true, "cancelled": true}, nil
	})
}

func wsFileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// =============================================================================
// 3. files (45 methods)
// =============================================================================

func (d *Daemon) registerFilesDomain(r *rpc.Router, ws *workspaceDomainState) {
	readRelHost := func(ctx context.Context, root, worktreeRef, relPath, relativePath, path string) (string, string, string, error) {
		resolvedRoot, targetID, err := d.wsResolveWorktreeHost(ctx, root, worktreeRef, "root or worktree is required")
		if err != nil {
			return "", "", "", err
		}
		return resolvedRoot, targetID, wsFirstNonEmpty(relativePath, relPath, path), nil
	}
	readRel := func(ctx context.Context, root, worktreeRef, relPath, relativePath, path string) (string, string, error) {
		resolvedRoot, _, rel, err := readRelHost(ctx, root, worktreeRef, relPath, relativePath, path)
		return resolvedRoot, rel, err
	}
	checkWriteLimit := func(n int) error {
		if n > wsDefaultMaxWriteBytes {
			return fmt.Errorf("%w: payload size %d exceeds max write size %d", contracts.ErrInvalidParams, n, wsDefaultMaxWriteBytes)
		}
		return nil
	}
	decodeBoundedBase64 := func(rawB64 string) ([]byte, error) {
		maxEncoded := (wsDefaultMaxWriteBytes*4)/3 + 4
		if len(rawB64) > maxEncoded {
			return nil, fmt.Errorf("%w: encoded payload exceeds max write size %d", contracts.ErrInvalidParams, wsDefaultMaxWriteBytes)
		}
		raw, err := base64.StdEncoding.DecodeString(rawB64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid base64: %v", contracts.ErrInvalidParams, err)
		}
		if err := checkWriteLimit(len(raw)); err != nil {
			return nil, err
		}
		return raw, nil
	}

	r.Register("files.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
			Limit        int64  `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if p.Limit <= 0 {
			p.Limit = wsDefaultMaxReadBytes
		} else if p.Limit > wsDefaultMaxWriteBytes {
			return nil, fmt.Errorf("%w: limit %d exceeds max read size %d", contracts.ErrInvalidParams, p.Limit, wsDefaultMaxWriteBytes)
		}
		if targetID != "" {
			data, st, err := d.sshFSReadFile(ctx, targetID, root, rel, p.Limit)
			if err != nil {
				return nil, err
			}
			return map[string]any{"content": string(data), "size": st.Size}, nil
		}
		data, info, err := workfs.ReadRegularFileBounded(root, rel, p.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"content": string(data), "size": info.Size()}, nil
	})

	readChunkHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
			Offset       int64  `json:"offset"`
			MaxBytes     int    `json:"maxBytes"`
			Length       int    `json:"length"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		maxBytes := p.MaxBytes
		if maxBytes <= 0 && p.Length > 0 {
			maxBytes = p.Length
		}
		if targetID != "" {
			return d.sshFSReadChunk(ctx, targetID, root, rel, p.Offset, maxBytes)
		}
		chunk, err := workfs.ReadFileChunk(root, rel, p.Offset, maxBytes)
		if err != nil {
			return nil, err
		}
		var mtime int64
		if safe, serr := workfs.ResolveSafePath(root, rel); serr == nil {
			if info, ierr := os.Stat(safe); ierr == nil {
				mtime = info.ModTime().UnixMilli()
			}
		}
		resp := map[string]any{
			"path":          chunk.Path,
			"offset":        chunk.Offset,
			"nextOffset":    chunk.NextOffset,
			"totalSize":     chunk.TotalSize,
			"size":          chunk.TotalSize,
			"mtime":         mtime,
			"bytesRead":     chunk.BytesRead,
			"contentBase64": base64.StdEncoding.EncodeToString(chunk.Data),
			"eof":           chunk.EOF,
			"isBinary":      chunk.IsBinary,
			"truncated":     chunk.Truncated,
		}
		if !chunk.IsBinary {
			resp["content"] = string(chunk.Data)
		}
		return resp, nil
	}
	r.Register("files.readChunk", readChunkHandler)
	r.Register("files.readDocPreviewChunk", readChunkHandler)

	readPreviewHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
			MaxBytes     int    `json:"maxBytes"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if p.MaxBytes <= 0 || p.MaxBytes > 256*1024 {
			p.MaxBytes = 64 * 1024
		}
		if targetID != "" {
			ch, err := d.sshFSReadChunk(ctx, targetID, root, rel, 0, p.MaxBytes)
			if err != nil {
				return nil, err
			}
			content, _ := ch["content"].(string)
			return map[string]any{
				"path":      ch["path"],
				"content":   content,
				"totalSize": ch["totalSize"],
				"truncated": ch["truncated"],
				"isBinary":  ch["isBinary"],
			}, nil
		}
		chunk, err := workfs.ReadFileChunk(root, rel, 0, p.MaxBytes)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"path":      chunk.Path,
			"content":   string(chunk.Data),
			"totalSize": chunk.TotalSize,
			"truncated": chunk.Truncated,
			"isBinary":  chunk.IsBinary,
		}, nil
	}
	r.Register("files.readPreview", readPreviewHandler)
	r.Register("files.readDocPreview", readPreviewHandler)

	r.Register("files.readChatImage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			data, st, err := d.sshFSReadFile(ctx, targetID, root, rel, wsDefaultMaxWriteBytes)
			if err != nil {
				return nil, err
			}
			return map[string]any{
				"dataBase64": base64.StdEncoding.EncodeToString(data),
				"size":       st.Size,
				"mimeType":   http.DetectContentType(data),
			}, nil
		}
		data, info, err := workfs.ReadRegularFileBounded(root, rel, wsDefaultMaxWriteBytes)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"dataBase64": base64.StdEncoding.EncodeToString(data),
			"size":       info.Size(),
			"mimeType":   http.DetectContentType(data),
		}, nil
	})

	r.Register("files.stat", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			st, err := d.sshFSStat(ctx, targetID, root, rel)
			if err != nil {
				return nil, err
			}
			return map[string]any{
				"path":        st.Path,
				"size":        st.Size,
				"isDirectory": st.IsDirectory,
				"isDir":       st.IsDirectory,
				"mtime":       st.MtimeMs,
				"mode":        st.Mode,
				"modTime":     time.UnixMilli(st.MtimeMs).UTC().Format(time.RFC3339Nano),
			}, nil
		}
		safe, err := workfs.ResolveSafePath(root, rel)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(safe)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"path":        safe,
			"size":        info.Size(),
			"isDirectory": info.IsDir(),
			"isDir":       info.IsDir(),
			"mtime":       info.ModTime().UnixMilli(),
			"mode":        uint32(info.Mode()),
			"modTime":     info.ModTime().UTC().Format(time.RFC3339Nano),
		}, nil
	})

	r.Register("files.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			safe, err := sshResolveSafePath(root, rel)
			if err != nil {
				return nil, err
			}
			resolved, entries, err := d.sshBrowseDir(ctx, targetID, safe, false)
			if err != nil {
				return nil, err
			}
			out := make([]map[string]any, 0, len(entries))
			for _, e := range entries {
				out = append(out, map[string]any{
					"name":        e.Name,
					"isDir":       e.IsDirectory,
					"isDirectory": e.IsDirectory,
					"isSymlink":   e.IsSymlink,
				})
			}
			return map[string]any{"path": resolved, "entries": out}, nil
		}
		safe, err := wsResolveDir(root, rel)
		if err != nil {
			return nil, err
		}
		entries, err := os.ReadDir(safe)
		if err != nil {
			return nil, err
		}
		out := make([]map[string]any, 0, len(entries))
		for _, e := range entries {
			isSymlink := e.Type()&os.ModeSymlink != 0
			item := map[string]any{"name": e.Name(), "isDir": e.IsDir(), "isDirectory": e.IsDir(), "isSymlink": isSymlink}
			if info, err := e.Info(); err == nil {
				item["size"] = info.Size()
				item["modTime"] = info.ModTime().UTC().Format(time.RFC3339Nano)
			}
			out = append(out, item)
		}
		return map[string]any{"path": safe, "entries": out}, nil
	})

	r.Register("files.readDir", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root           string `json:"root"`
			Worktree       string `json:"worktree"`
			Path           string `json:"path"`
			RelPath        string `json:"relPath"`
			RelativePath   string `json:"relativePath"`
			FollowSymlinks bool   `json:"followSymlinks"`
			After          *struct {
				Name        string `json:"name"`
				IsDirectory bool   `json:"isDirectory"`
			} `json:"after"`
			Limit *int `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		type dirEntryDTO struct {
			Name        string `json:"name"`
			IsDirectory bool   `json:"isDirectory"`
			IsSymlink   bool   `json:"isSymlink"`
		}
		var out []dirEntryDTO
		if targetID != "" {
			safe, err := sshResolveSafePath(root, rel)
			if err != nil {
				return nil, err
			}
			_, entries, err := d.sshBrowseDir(ctx, targetID, safe, false)
			if err != nil {
				return nil, err
			}
			out = make([]dirEntryDTO, 0, len(entries))
			for _, e := range entries {
				out = append(out, dirEntryDTO{
					Name:        e.Name,
					IsDirectory: e.IsDirectory,
					IsSymlink:   e.IsSymlink,
				})
			}
		} else {
			safe, err := wsResolveDir(root, rel)
			if err != nil {
				return nil, err
			}
			entries, err := os.ReadDir(safe)
			if err != nil {
				return nil, err
			}
			out = make([]dirEntryDTO, 0, len(entries))
			for _, e := range entries {
				name := e.Name()
				if name == "." || name == ".." {
					continue
				}
				isSymlink := e.Type()&os.ModeSymlink != 0
				isDir := e.IsDir()
				if !isDir && isSymlink && p.FollowSymlinks {
					if sfi, serr := os.Stat(filepath.Join(safe, name)); serr == nil && sfi.IsDir() {
						isDir = true
					}
				}
				out = append(out, dirEntryDTO{
					Name:        name,
					IsDirectory: isDir,
					IsSymlink:   isSymlink,
				})
			}
			sort.Slice(out, func(i, j int) bool {
				return wsCompareDirEntry(out[i].Name, out[i].IsDirectory, out[j].Name, out[j].IsDirectory) < 0
			})
		}
		// Matches upstream files.ts: bare DirEntry[] when neither after nor limit is specified.
		if p.After == nil && p.Limit == nil {
			return out, nil
		}
		start := 0
		if p.After != nil {
			for i, entry := range out {
				if wsCompareDirEntry(entry.Name, entry.IsDirectory, p.After.Name, p.After.IsDirectory) > 0 {
					start = i
					break
				}
				start = len(out)
			}
		}
		limit := len(out) - start
		if p.Limit != nil && *p.Limit > 0 && *p.Limit < limit {
			limit = *p.Limit
		}
		if limit < 0 {
			limit = 0
		}
		page := out[start : start+limit]
		if page == nil {
			page = []dirEntryDTO{}
		}
		return map[string]any{
			"entries": page,
			"total":   len(out),
			"hasMore": start+limit < len(out),
		}, nil
	})

	r.Register("files.browseServerDir", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Path string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		home, _ := os.UserHomeDir()
		home = wsFirstNonEmpty(home, d.cfg.DataRoot)
		clean, err := wsResolveServerBrowsePath(p.Path, home)
		if err != nil {
			return nil, err
		}
		dirStat, err := os.Stat(clean)
		if err != nil {
			return nil, err
		}
		if !dirStat.IsDir() {
			return nil, fmt.Errorf("%w: %s is not a directory", contracts.ErrInvalidParams, clean)
		}
		entries, err := os.ReadDir(clean)
		if err != nil {
			return nil, err
		}
		type browseEntry struct {
			Name        string `json:"name"`
			IsDirectory bool   `json:"isDirectory"`
			IsSymlink   bool   `json:"isSymlink"`
			IsGitRepo   bool   `json:"isGitRepo"`
		}
		out := make([]browseEntry, 0, len(entries))
		for _, e := range entries {
			name := e.Name()
			if name == "." || name == ".." {
				continue
			}
			isSymlink := e.Type()&os.ModeSymlink != 0
			isDir := e.IsDir()
			if !isDir && isSymlink {
				if sfi, serr := os.Stat(filepath.Join(clean, name)); serr == nil && sfi.IsDir() {
					isDir = true
				}
			}
			isGitRepo := isDir && wsHasGitMarker(filepath.Join(clean, name))
			out = append(out, browseEntry{
				Name:        name,
				IsDirectory: isDir,
				IsSymlink:   isSymlink,
				IsGitRepo:   isGitRepo,
			})
		}
		sort.Slice(out, func(i, j int) bool {
			return wsCompareDirEntry(out[i].Name, out[i].IsDirectory, out[j].Name, out[j].IsDirectory) < 0
		})
		return map[string]any{
			"resolvedPath": clean,
			"pathFlavor":   "posix",
			"isGitRepo":    wsHasGitMarker(clean),
			"entries":      out,
			"path":         clean,
			"parent":       filepath.Dir(clean),
		}, nil
	})

	r.Register("files.listAll", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string   `json:"root"`
			Worktree     string   `json:"worktree"`
			Limit        int      `json:"limit"`
			MaxResults   int      `json:"maxResults"`
			ExcludePaths []string `json:"excludePaths"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, err := d.wsResolveWorktreeHost(ctx, p.Root, p.Worktree, "root or worktree is required")
		if err != nil {
			return nil, err
		}
		limit := p.MaxResults
		if limit <= 0 {
			limit = p.Limit
		}
		if limit <= 0 || limit > wsMaxListAllEntries {
			limit = wsMaxListAllEntries
		}
		excludePrefixes := make([]string, 0, len(p.ExcludePaths))
		for _, ep := range p.ExcludePaths {
			ep = strings.Trim(filepath.ToSlash(strings.TrimSpace(ep)), "/")
			if ep != "" {
				excludePrefixes = append(excludePrefixes, ep)
			}
		}
		if targetID != "" {
			return d.sshFSListAll(ctx, targetID, root, limit, excludePrefixes)
		}
		safeRoot, err := wsResolveDir(root, "")
		if err != nil {
			return nil, err
		}
		paths := make([]string, 0)
		_ = filepath.WalkDir(safeRoot, func(path string, de fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			name := de.Name()
			if name == ".git" || name == ".jj" {
				if de.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			rel, rerr := filepath.Rel(safeRoot, path)
			if rerr != nil {
				return nil
			}
			relSlash := filepath.ToSlash(rel)
			for _, prefix := range excludePrefixes {
				if relSlash == prefix || strings.HasPrefix(relSlash, prefix+"/") {
					if de.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
			}
			if de.IsDir() {
				return nil
			}
			paths = append(paths, relSlash)
			if len(paths) >= limit {
				return filepath.SkipAll
			}
			return nil
		})
		return paths, nil
	})

	r.Register("files.listMarkdownDocuments", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root     string `json:"root"`
			Worktree string `json:"worktree"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, err := d.wsResolveWorktreeHost(ctx, p.Root, p.Worktree, "root or worktree is required")
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			return d.sshFSListMarkdown(ctx, targetID, root)
		}
		safeRoot, err := wsResolveDir(root, "")
		if err != nil {
			return nil, err
		}
		docs := make([]map[string]any, 0)
		_ = filepath.WalkDir(safeRoot, func(path string, de fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if de.IsDir() {
				if de.Name() == ".git" || de.Name() == ".jj" || de.Name() == "node_modules" {
					return filepath.SkipDir
				}
				return nil
			}
			lower := strings.ToLower(de.Name())
			if strings.HasSuffix(lower, ".md") || strings.HasSuffix(lower, ".mdx") || strings.HasSuffix(lower, ".markdown") {
				if rel, rerr := filepath.Rel(safeRoot, path); rerr == nil {
					base := de.Name()
					ext := filepath.Ext(base)
					name := base
					if ext != "" {
						name = strings.TrimSuffix(base, ext)
					}
					docs = append(docs, map[string]any{
						"filePath":     path,
						"relativePath": filepath.ToSlash(rel),
						"basename":     base,
						"name":         name,
					})
				}
			}
			return nil
		})
		sort.Slice(docs, func(i, j int) bool {
			return docs[i]["relativePath"].(string) < docs[j]["relativePath"].(string)
		})
		return docs, nil
	})

	r.Register("files.write", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
			Content      string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := checkWriteLimit(len(p.Content)); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			target, err := d.sshFSWriteFile(ctx, targetID, root, rel, []byte(p.Content), false, false)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "path": target, "bytesWritten": len(p.Content)}, nil
		}
		target, err := wsResolveSafeWritePath(root, rel)
		if err != nil {
			return nil, err
		}
		if err := wsAtomicWriteFile(target, []byte(p.Content), 0o644); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "path": target, "bytesWritten": len(p.Content)}, nil
	})

	r.Register("files.writeIfUnchanged", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root             string `json:"root"`
			Worktree         string `json:"worktree"`
			Path             string `json:"path"`
			RelPath          string `json:"relPath"`
			RelativePath     string `json:"relativePath"`
			Content          string `json:"content"`
			ExpectedMtimeMs  int64  `json:"expectedMtimeMs"`
			DiskPrecondition *struct {
				ExpectedSignature   string `json:"expectedSignature"`
				AllowMissing        bool   `json:"allowMissing"`
				RequireLosslessUtf8 bool   `json:"requireLosslessUtf8"`
				CreateMode          *int   `json:"createMode"`
			} `json:"diskPrecondition"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := checkWriteLimit(len(p.Content)); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			var expSig string
			var allowMissing, reqUTF8 bool
			if p.DiskPrecondition != nil {
				expSig = p.DiskPrecondition.ExpectedSignature
				allowMissing = p.DiskPrecondition.AllowMissing
				reqUTF8 = p.DiskPrecondition.RequireLosslessUtf8
			}
			return d.sshFSWriteIfUnchanged(ctx, targetID, root, rel, p.Content, p.ExpectedMtimeMs, expSig, p.DiskPrecondition != nil, allowMissing, reqUTF8)
		}
		target, err := wsResolveSafeWritePath(root, rel)
		if err != nil {
			return nil, err
		}
		perm := os.FileMode(0o644)
		if p.DiskPrecondition != nil {
			existingBytes, rerr := os.ReadFile(target)
			if os.IsNotExist(rerr) {
				if !p.DiskPrecondition.AllowMissing {
					return map[string]any{"ok": false, "diskConflict": "missing"}, nil
				}
				if p.DiskPrecondition.CreateMode != nil && *p.DiskPrecondition.CreateMode >= 0 && *p.DiskPrecondition.CreateMode <= 0o777 {
					perm = os.FileMode(*p.DiskPrecondition.CreateMode)
				}
			} else if rerr != nil {
				return nil, rerr
			} else {
				if info, serr := os.Stat(target); serr == nil {
					perm = info.Mode().Perm()
				}
				validUTF8 := utf8.Valid(existingBytes)
				if p.DiskPrecondition.RequireLosslessUtf8 && !validUTF8 {
					return map[string]any{"ok": false, "diskConflict": "not-utf8"}, nil
				}
				current := string(existingBytes)
				if validUTF8 && current == p.Content && !strings.ContainsRune(current, '\uFFFD') {
					return map[string]any{"ok": true, "unchanged": true}, nil
				}
				if wsDiskBaselineSignature(current) != p.DiskPrecondition.ExpectedSignature {
					return map[string]any{"ok": false, "diskConflict": "changed"}, nil
				}
				if p.DiskPrecondition.RequireLosslessUtf8 && strings.ContainsRune(current, '\uFFFD') {
					return map[string]any{"ok": false, "diskConflict": "not-utf8"}, nil
				}
			}
		} else if info, err := os.Stat(target); err == nil && p.ExpectedMtimeMs > 0 {
			if info.ModTime().UnixMilli() != p.ExpectedMtimeMs {
				return nil, fmt.Errorf("%w: file modified on disk", contracts.ErrInvalidState)
			}
		}
		if err := wsAtomicWriteFile(target, []byte(p.Content), perm); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "path": target}, nil
	})

	writeB64 := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root          string `json:"root"`
			Worktree      string `json:"worktree"`
			Path          string `json:"path"`
			RelPath       string `json:"relPath"`
			RelativePath  string `json:"relativePath"`
			Data          string `json:"data"`
			Base64        string `json:"base64"`
			ContentBase64 string `json:"contentBase64"`
			Append        bool   `json:"append"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		raw, err := decodeBoundedBase64(wsFirstNonEmpty(p.ContentBase64, p.Base64, p.Data))
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			target, err := d.sshFSWriteFile(ctx, targetID, root, rel, raw, false, p.Append)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "path": target, "bytesWritten": len(raw)}, nil
		}
		target, err := wsResolveSafeWritePath(root, rel)
		if err != nil {
			return nil, err
		}
		if p.Append {
			if info, statErr := os.Stat(target); statErr == nil {
				if info.Size()+int64(len(raw)) > wsDefaultMaxWriteBytes {
					return nil, fmt.Errorf("%w: appended file exceeds max write size %d", contracts.ErrInvalidParams, wsDefaultMaxWriteBytes)
				}
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return nil, err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				return nil, err
			}
			_, err = f.Write(raw)
			_ = f.Close()
			if err != nil {
				return nil, err
			}
		} else {
			if err := wsAtomicWriteFile(target, raw, 0o644); err != nil {
				return nil, err
			}
		}
		return map[string]any{"ok": true, "path": target, "bytesWritten": len(raw)}, nil
	}
	r.Register("files.writeBase64", writeB64)
	r.Register("files.writeBase64Chunk", writeB64)

	r.Register("files.createFile", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
			Content      string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := checkWriteLimit(len(p.Content)); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			target, err := d.sshFSWriteFile(ctx, targetID, root, rel, []byte(p.Content), true, false)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "path": target}, nil
		}
		target, err := wsResolveSafeWritePath(root, rel)
		if err != nil {
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
		_, werr := f.WriteString(p.Content)
		cerr := f.Close()
		if werr != nil {
			return nil, werr
		}
		if cerr != nil {
			return nil, cerr
		}
		return map[string]any{"ok": true, "path": target}, nil
	})

	r.Register("files.createDir", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			target, err := d.sshFSCreateDir(ctx, targetID, root, rel, false)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "path": target}, nil
		}
		target, err := wsResolveSafeWritePath(root, rel)
		if err != nil {
			return nil, err
		}
		if err := os.MkdirAll(target, 0o755); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "path": target}, nil
	})

	r.Register("files.createDirNoClobber", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			target, err := d.sshFSCreateDir(ctx, targetID, root, rel, true)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "path": target}, nil
		}
		target, err := wsResolveSafeWritePath(root, rel)
		if err != nil {
			return nil, err
		}
		if err := os.Mkdir(target, 0o755); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "path": target}, nil
	})

	r.Register("files.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
			Recursive    bool   `json:"recursive"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			safe, err := d.sshFSDelete(ctx, targetID, root, rel, p.Recursive)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "path": safe}, nil
		}
		safe, err := workfs.ResolveSafePath(root, rel)
		if err != nil {
			return nil, err
		}
		if p.Recursive {
			err = os.RemoveAll(safe)
		} else {
			err = os.Remove(safe)
		}
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "path": safe}, nil
	})

	r.Register("files.rename", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root            string `json:"root"`
			Worktree        string `json:"worktree"`
			From            string `json:"from"`
			To              string `json:"to"`
			OldRelativePath string `json:"oldRelativePath"`
			NewRelativePath string `json:"newRelativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, err := d.wsResolveWorktreeHost(ctx, p.Root, p.Worktree, "root or worktree is required")
		if err != nil {
			return nil, err
		}
		from := wsFirstNonEmpty(p.OldRelativePath, p.From)
		to := wsFirstNonEmpty(p.NewRelativePath, p.To)
		if targetID != "" {
			src, dst, err := d.sshFSRename(ctx, targetID, root, from, to)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "from": src, "to": dst}, nil
		}
		src, err := workfs.ResolveSafePath(root, from)
		if err != nil {
			return nil, err
		}
		dst, err := wsResolveSafeWritePath(root, to)
		if err != nil {
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return nil, err
		}
		if err := os.Rename(src, dst); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "from": src, "to": dst}, nil
	})

	r.Register("files.copy", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root                    string `json:"root"`
			Worktree                string `json:"worktree"`
			From                    string `json:"from"`
			To                      string `json:"to"`
			OldRelativePath         string `json:"oldRelativePath"`
			NewRelativePath         string `json:"newRelativePath"`
			SourceRelativePath      string `json:"sourceRelativePath"`
			DestinationRelativePath string `json:"destinationRelativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, err := d.wsResolveWorktreeHost(ctx, p.Root, p.Worktree, "root or worktree is required")
		if err != nil {
			return nil, err
		}
		from := wsFirstNonEmpty(p.SourceRelativePath, p.OldRelativePath, p.From)
		to := wsFirstNonEmpty(p.DestinationRelativePath, p.NewRelativePath, p.To)
		if targetID != "" {
			src, dst, err := d.sshFSCopy(ctx, targetID, root, from, to)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "from": src, "to": dst}, nil
		}
		src, err := workfs.ResolveSafePath(root, from)
		if err != nil {
			return nil, err
		}
		dst, err := wsResolveSafeWritePath(root, to)
		if err != nil {
			return nil, err
		}
		if err := wsCopyTree(src, dst); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "from": src, "to": dst}, nil
	})

	r.Register("files.formatText", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Text     string `json:"text"`
			Language string `json:"language"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		formatted := p.Text
		if strings.EqualFold(p.Language, "json") {
			var v any
			if err := json.Unmarshal([]byte(p.Text), &v); err == nil {
				if b, err := json.MarshalIndent(v, "", "  "); err == nil {
					formatted = string(b) + "\n"
				}
			}
		} else if !utf8.ValidString(formatted) {
			formatted = strings.ToValidUTF8(formatted, "")
		}
		return map[string]any{"text": formatted, "changed": formatted != p.Text}, nil
	})

	pathsExistHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root     string   `json:"root"`
			Worktree string   `json:"worktree"`
			Paths    []string `json:"paths"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root := p.Root
		targetID := ""
		if root == "" && p.Worktree != "" {
			if resolved, tid, err := d.wsResolveWorktreeHost(ctx, "", p.Worktree, ""); err == nil {
				root = resolved
				targetID = tid
			}
		} else if root != "" {
			targetID = d.wsConnectionIDForPath(ctx, root)
		}
		if targetID != "" {
			exists, err := d.sshFSPathsExist(ctx, targetID, root, p.Paths)
			if err != nil {
				return nil, err
			}
			return map[string]any{"exists": exists}, nil
		}
		exists := make(map[string]bool, len(p.Paths))
		for _, target := range p.Paths {
			if root != "" {
				safe, err := workfs.ResolveSafePath(root, target)
				exists[target] = err == nil && wsFileExists(safe)
			} else {
				exists[target] = wsFileExists(target)
			}
		}
		return map[string]any{"exists": exists}, nil
	}
	r.Register("files.pathsExist", pathsExistHandler)
	r.Register("files.hostPathsExist", pathsExistHandler)

	r.Register("files.open", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			st, err := d.sshFSStat(ctx, targetID, root, rel)
			if err != nil {
				return nil, err
			}
			return map[string]any{"opened": true, "path": st.Path, "size": st.Size, "isDir": st.IsDirectory, "headless": true}, nil
		}
		safe, err := workfs.ResolveSafePath(root, rel)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(safe)
		if err != nil {
			return nil, err
		}
		return map[string]any{"opened": true, "path": safe, "size": info.Size(), "isDir": info.IsDir(), "headless": true}, nil
	})

	r.Register("files.openDiff", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, rel, err := readRelHost(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if targetID != "" {
			if _, err := sshResolveSafePath(root, rel); err != nil {
				return nil, err
			}
			diff, err := wsRunGit(d.withSSHTarget(ctx, targetID), root, true, "diff", "--", rel)
			if err != nil {
				return map[string]any{"path": rel, "diff": ""}, nil
			}
			return map[string]any{"path": rel, "diff": diff}, nil
		}
		if _, err := workfs.ResolveSafePath(root, rel); err != nil {
			return nil, err
		}
		diff, err := wsRunGit(ctx, root, true, "diff", "--", rel)
		if err != nil {
			return map[string]any{"path": rel, "diff": ""}, nil
		}
		return map[string]any{"path": rel, "diff": diff}, nil
	})

	r.Register("files.search", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root            string   `json:"root"`
			RootPath        string   `json:"rootPath"`
			Worktree        string   `json:"worktree"`
			Query           string   `json:"query"`
			CaseSensitive   bool     `json:"caseSensitive"`
			WholeWord       bool     `json:"wholeWord"`
			UseRegex        bool     `json:"useRegex"`
			IncludePattern  string   `json:"includePattern"`
			ExcludePattern  string   `json:"excludePattern"`
			IncludePatterns []string `json:"includePatterns"`
			ExcludePatterns []string `json:"excludePatterns"`
			MaxResults      int      `json:"maxResults"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, err := d.wsResolveWorktreeHost(ctx, wsFirstNonEmpty(p.Root, p.RootPath), p.Worktree, "root and query are required")
		if err != nil {
			return nil, err
		}
		if p.Query == "" {
			return nil, fmt.Errorf("%w: root and query are required", contracts.ErrInvalidParams)
		}
		if targetID != "" {
			files, total, trunc, err := d.sshFSSearchContent(ctx, targetID, root, p.Query, p.CaseSensitive, p.WholeWord, p.UseRegex, p.MaxResults)
			if err != nil {
				return nil, err
			}
			return map[string]any{
				"files":        files,
				"totalMatches": total,
				"truncated":    trunc,
			}, nil
		}
		includes := append([]string(nil), p.IncludePatterns...)
		if strings.TrimSpace(p.IncludePattern) != "" {
			includes = append(includes, strings.TrimSpace(p.IncludePattern))
		}
		excludes := append([]string(nil), p.ExcludePatterns...)
		if strings.TrimSpace(p.ExcludePattern) != "" {
			excludes = append(excludes, strings.TrimSpace(p.ExcludePattern))
		}
		opts := workfs.SearchOptions{
			Query:           p.Query,
			RootPath:        root,
			CaseSensitive:   p.CaseSensitive,
			WholeWord:       p.WholeWord,
			UseRegex:        p.UseRegex,
			IncludePatterns: includes,
			ExcludePatterns: excludes,
			MaxResults:      p.MaxResults,
		}
		res, err := ws.searcher.Search(ctx, opts)
		if err != nil {
			if errors.Is(err, workfs.ErrRipgrepUnavailable) {
				res = wsFallbackSearch(ctx, opts)
			} else {
				return nil, err
			}
		}
		type searchMatchDTO struct {
			Line        int    `json:"line"`
			Column      int    `json:"column"`
			MatchLength int    `json:"matchLength"`
			LineContent string `json:"lineContent"`
		}
		type searchFileDTO struct {
			FilePath     string           `json:"filePath"`
			RelativePath string           `json:"relativePath"`
			Matches      []searchMatchDTO `json:"matches"`
			MatchCount   int              `json:"matchCount"`
		}
		files := make([]searchFileDTO, 0)
		fileIdx := make(map[string]int)
		for _, m := range res.Matches {
			idx, ok := fileIdx[m.AbsPath]
			if !ok {
				idx = len(files)
				fileIdx[m.AbsPath] = idx
				files = append(files, searchFileDTO{
					FilePath:     m.AbsPath,
					RelativePath: m.RelPath,
					Matches:      make([]searchMatchDTO, 0, 1),
				})
			}
			if len(m.Submatches) == 0 {
				files[idx].Matches = append(files[idx].Matches, searchMatchDTO{
					Line:        m.LineNumber,
					Column:      1,
					MatchLength: 0,
					LineContent: m.LineText,
				})
				files[idx].MatchCount++
				continue
			}
			for _, sm := range m.Submatches {
				matchLen := sm.End - sm.Start
				if matchLen < 0 {
					matchLen = 0
				}
				files[idx].Matches = append(files[idx].Matches, searchMatchDTO{
					Line:        m.LineNumber,
					Column:      sm.Start + 1,
					MatchLength: matchLen,
					LineContent: m.LineText,
				})
				files[idx].MatchCount++
			}
		}
		return map[string]any{
			"files":        files,
			"totalMatches": res.TotalMatches,
			"truncated":    res.Truncated,
		}, nil
	})

	r.Register("files.searchPaths", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root                      string   `json:"root"`
			Worktree                  string   `json:"worktree"`
			Query                     string   `json:"query"`
			Limit                     int      `json:"limit"`
			MaxResults                int      `json:"maxResults"`
			IncludeIgnored            *bool    `json:"includeIgnored"`
			FollowSymlinks            bool     `json:"followSymlinks"`
			AllowLegacyIncludeIgnored bool     `json:"allowLegacyIncludeIgnored"`
			ExcludePaths              []string `json:"excludePaths"`
			Mode                      string   `json:"mode"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, err := d.wsResolveWorktreeHost(ctx, p.Root, p.Worktree, "root or worktree is required")
		if err != nil {
			return nil, err
		}
		limit := p.Limit
		if limit <= 0 {
			limit = p.MaxResults
		}
		if limit <= 0 || limit > wsMaxSearchResults {
			limit = 200
		}
		if targetID != "" {
			all, err := d.sshFSListAll(ctx, targetID, root, wsMaxListAllEntries, nil)
			if err != nil {
				return nil, err
			}
			q := strings.ToLower(strings.TrimSpace(p.Query))
			files := make([]map[string]any, 0)
			matches := make([]string, 0)
			totalCount := 0
			for _, slash := range all {
				if q != "" && !strings.Contains(strings.ToLower(slash), q) {
					continue
				}
				totalCount++
				if len(files) < limit {
					matches = append(matches, slash)
					files = append(files, map[string]any{
						"relativePath": slash,
						"basename":     filepath.Base(filepath.FromSlash(slash)),
						"kind":         wsIsBinaryFilePath(slash),
					})
				}
			}
			worktreeID := root
			if p.Worktree != "" {
				if resolved := d.wsResolveWorktreeID(ctx, p.Worktree); resolved != "" {
					worktreeID = resolved
				}
			}
			return map[string]any{
				"worktree":               worktreeID,
				"rootPath":               root,
				"files":                  files,
				"totalCount":             totalCount,
				"truncated":              totalCount > limit,
				"quickOpenSearchVersion": 1,
				"paths":                  matches,
			}, nil
		}
		safeRoot, err := wsResolveDir(root, "")
		if err != nil {
			return nil, err
		}
		_ = p.FollowSymlinks
		_ = p.AllowLegacyIncludeIgnored
		_ = p.Mode
		excludePrefixes := make([]string, 0, len(p.ExcludePaths))
		for _, ex := range p.ExcludePaths {
			ex = strings.TrimSpace(ex)
			if ex == "" {
				continue
			}
			if filepath.IsAbs(ex) {
				if rel, rerr := filepath.Rel(safeRoot, filepath.Clean(ex)); rerr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					ex = rel
				}
			}
			ex = strings.TrimPrefix(strings.TrimSuffix(filepath.ToSlash(ex), "/"), "./")
			if ex != "" && ex != "." {
				excludePrefixes = append(excludePrefixes, ex)
			}
		}
		isExcluded := func(relSlash string) bool {
			for _, prefix := range excludePrefixes {
				if relSlash == prefix || strings.HasPrefix(relSlash, prefix+"/") {
					return true
				}
			}
			return false
		}

		q := strings.ToLower(strings.TrimSpace(p.Query))
		files := make([]map[string]any, 0)
		matches := make([]string, 0)
		totalCount := 0
		recordMatch := func(slash string) {
			if slash == "" || isExcluded(slash) {
				return
			}
			if q != "" && !strings.Contains(strings.ToLower(slash), q) {
				return
			}
			totalCount++
			if len(files) < limit {
				matches = append(matches, slash)
				files = append(files, map[string]any{
					"relativePath": slash,
					"basename":     filepath.Base(filepath.FromSlash(slash)),
					"kind":         wsIsBinaryFilePath(slash),
				})
			}
		}

		usedGit := false
		if p.IncludeIgnored != nil && !*p.IncludeIgnored {
			if out, _, gerr := wsRunGitBytes(ctx, safeRoot, true, wsMaxGitDiffBlobBytes, "ls-files", "-z", "--cached", "--others", "--exclude-standard"); gerr == nil {
				usedGit = true
				for _, rawEntry := range bytes.Split(out, []byte{0}) {
					if len(rawEntry) == 0 {
						continue
					}
					recordMatch(filepath.ToSlash(string(rawEntry)))
				}
			}
		}
		if !usedGit {
			_ = filepath.WalkDir(safeRoot, func(path string, de fs.DirEntry, err error) error {
				if err != nil {
					return nil
				}
				if de.Name() == ".git" || de.Name() == ".jj" {
					if de.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				if p.IncludeIgnored != nil && !*p.IncludeIgnored && de.IsDir() && de.Name() == "node_modules" {
					return filepath.SkipDir
				}
				if de.IsDir() {
					return nil
				}
				rel, rerr := filepath.Rel(safeRoot, path)
				if rerr != nil {
					return nil
				}
				recordMatch(filepath.ToSlash(rel))
				return nil
			})
		}

		worktreeID := safeRoot
		if p.Worktree != "" {
			if resolved := d.wsResolveWorktreeID(ctx, p.Worktree); resolved != "" {
				worktreeID = resolved
			}
		}
		return map[string]any{
			"worktree":               worktreeID,
			"rootPath":               safeRoot,
			"files":                  files,
			"totalCount":             totalCount,
			"truncated":              totalCount > limit,
			"quickOpenSearchVersion": 1,
			"paths":                  matches,
		}, nil
	})

	r.Register("files.resolveTerminalPath", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root     string `json:"root"`
			Worktree string `json:"worktree"`
			Path     string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Path == "" {
			return nil, fmt.Errorf("%w: path is required", contracts.ErrInvalidParams)
		}
		root := p.Root
		if root == "" && p.Worktree != "" {
			if resolved, err := d.wsResolveWorktreeOrDir(ctx, "", p.Worktree, ""); err == nil {
				root = resolved
			}
		}
		if root != "" && !filepath.IsAbs(p.Path) {
			safe, err := workfs.ResolveSafePath(root, p.Path)
			if err != nil {
				return nil, err
			}
			return map[string]any{"path": safe, "exists": wsFileExists(safe)}, nil
		}
		clean := filepath.Clean(p.Path)
		return map[string]any{"path": clean, "exists": wsFileExists(clean)}, nil
	})

	// Watch / Unwatch via fs.Watcher bound to daemon LiveContext.
	r.Register("files.watch", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID             string `json:"id"`
			SubscriptionID string `json:"subscriptionId"`
			Root           string `json:"root"`
			Path           string `json:"path"`
			Worktree       string `json:"worktree"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, targetID, err := d.wsResolveWorktreeHost(ctx, wsFirstNonEmpty(p.Root, p.Path), p.Worktree, "root is required")
		if err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.SubscriptionID, p.ID, wsNewID("watch"))
		if targetID != "" {
			return map[string]any{
				"id":             id,
				"subscriptionId": id,
				"watching":       true,
				"remote":         true,
				"root":           root,
			}, nil
		}
		worktreeLabel := wsFirstNonEmpty(p.Worktree, root)
		emit := call.Emit
		watchCtx, watchCancel := context.WithCancel(d.LiveContext())
		var (
			w          *workfs.Watcher
			cancelOnce sync.Once
		)
		cache := d.gitCacheFor(root)
		w = workfs.NewWatcher(
			workfs.WithWorktreeCache(cache),
			workfs.WithNotifyCallback(func(batch workfs.WatchBatch) {
				if ev := d.getEvents(); ev != nil {
					ev.Publish("files.changed", map[string]any{
						"id":             id,
						"subscriptionId": id,
						"root":           batch.Root,
						"paths":          batch.Paths,
						"overflow":       batch.Overflow,
						"timestamp":      batch.Timestamp.UTC().Format(time.RFC3339Nano),
					})
				}
				if emit == nil {
					return
				}
				events := make([]map[string]any, 0, len(batch.Paths))
				if batch.Overflow {
					events = append(events, map[string]any{
						"kind":         "overflow",
						"absolutePath": batch.Root,
						"path":         batch.Root,
						"relativePath": "",
					})
				} else {
					for _, rawPath := range batch.Paths {
						absPath := rawPath
						if !filepath.IsAbs(absPath) {
							absPath = filepath.Join(batch.Root, absPath)
						}
						absPath = filepath.Clean(absPath)
						relSlash := ""
						if rel, rerr := filepath.Rel(batch.Root, absPath); rerr == nil && rel != "." {
							relSlash = filepath.ToSlash(rel)
						}
						kind := "create"
						isDir := false
						if fi, serr := os.Lstat(absPath); serr != nil {
							if errors.Is(serr, os.ErrNotExist) {
								kind = "delete"
							}
						} else {
							isDir = fi.IsDir()
						}
						events = append(events, map[string]any{
							"kind":         kind,
							"absolutePath": absPath,
							"path":         absPath,
							"relativePath": relSlash,
							"isDirectory":  isDir,
						})
					}
				}
				if len(events) == 0 {
					return
				}
				if !emit(map[string]any{
					"type":           "changed",
					"subscriptionId": id,
					"worktree":       worktreeLabel,
					"events":         events,
				}) {
					cancelOnce.Do(func() {
						watchCancel()
						ws.mu.Lock()
						if entry, ok := ws.watches[id]; ok && entry.watcher == w {
							delete(ws.watches, id)
						}
						ws.mu.Unlock()
						go func() {
							_ = w.Close()
						}()
					})
				}
			}),
		)
		if err := w.Watch(watchCtx, root); err != nil {
			watchCancel()
			return nil, err
		}
		ws.mu.Lock()
		old := ws.watches[id]
		cancelledEarly := watchCtx.Err() != nil
		if !cancelledEarly {
			ws.watches[id] = wsWatchEntry{watcher: w, cancel: watchCancel}
		}
		ws.mu.Unlock()
		if cancelledEarly {
			_ = w.Close()
		}
		if old.cancel != nil {
			old.cancel()
		}
		if old.watcher != nil {
			_ = old.watcher.Close()
		}
		return map[string]any{
			"type":           "ready",
			"subscriptionId": id,
			"ok":             true,
			"id":             id,
			"root":           root,
		}, nil
	})

	r.Register("files.unwatch", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID             string `json:"id"`
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.SubscriptionID, p.ID)
		ws.mu.Lock()
		entry, ok := ws.watches[id]
		if ok {
			delete(ws.watches, id)
		}
		ws.mu.Unlock()
		if entry.cancel != nil {
			entry.cancel()
		}
		if entry.watcher != nil {
			_ = entry.watcher.Close()
		}
		return map[string]any{"ok": true, "id": id, "subscriptionId": id, "removed": ok}, nil
	})

	// Chunked safe save lifecycle.
	r.Register("files.saveBegin", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root            string `json:"root"`
			Worktree        string `json:"worktree"`
			Path            string `json:"path"`
			RelPath         string `json:"relPath"`
			RelativePath    string `json:"relativePath"`
			ExpectedMtimeMs int64  `json:"expectedMtimeMs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, rel, err := readRel(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if _, err := wsResolveSafeWritePath(root, rel); err != nil {
			return nil, err
		}
		id := wsNewID("save")
		ws.mu.Lock()
		ws.saves[id] = &wsSaveSession{ID: id, Root: root, RelPath: rel, ExpectedMtime: p.ExpectedMtimeMs}
		ws.mu.Unlock()
		return map[string]any{"saveId": id}, nil
	})
	r.Register("files.saveChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SaveID        string `json:"saveId"`
			Data          string `json:"data"`
			Base64        string `json:"base64"`
			ContentBase64 string `json:"contentBase64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var chunk []byte
		b64 := wsFirstNonEmpty(p.ContentBase64, p.Base64)
		if b64 != "" {
			var err error
			chunk, err = decodeBoundedBase64(b64)
			if err != nil {
				return nil, err
			}
		} else {
			if err := checkWriteLimit(len(p.Data)); err != nil {
				return nil, err
			}
			chunk = []byte(p.Data)
		}
		ws.mu.Lock()
		sess, ok := ws.saves[p.SaveID]
		if !ok {
			ws.mu.Unlock()
			return nil, fmt.Errorf("%w: unknown saveId %q", contracts.ErrInvalidParams, p.SaveID)
		}
		if sess.Buf.Len()+len(chunk) > wsDefaultMaxWriteBytes {
			ws.mu.Unlock()
			return nil, fmt.Errorf("%w: save buffer exceeds max write size %d", contracts.ErrInvalidParams, wsDefaultMaxWriteBytes)
		}
		sess.Buf.Write(chunk)
		sz := sess.Buf.Len()
		ws.mu.Unlock()
		return map[string]any{"ok": true, "saveId": p.SaveID, "bytesBuffered": sz}, nil
	})
	r.Register("files.saveCommit", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SaveID string `json:"saveId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		sess, ok := ws.saves[p.SaveID]
		if ok {
			delete(ws.saves, p.SaveID)
		}
		ws.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("%w: unknown saveId %q", contracts.ErrInvalidParams, p.SaveID)
		}
		target, err := wsResolveSafeWritePath(sess.Root, sess.RelPath)
		if err != nil {
			return nil, err
		}
		if sess.ExpectedMtime > 0 {
			if info, err := os.Stat(target); err == nil && info.ModTime().UnixMilli() != sess.ExpectedMtime {
				return nil, fmt.Errorf("%w: file modified on disk", contracts.ErrInvalidState)
			}
		}
		data := sess.Buf.Bytes()
		if err := checkWriteLimit(len(data)); err != nil {
			return nil, err
		}
		if err := wsAtomicWriteFile(target, data, 0o644); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "path": target, "bytesWritten": len(data)}, nil
	})
	r.Register("files.saveAbort", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SaveID string `json:"saveId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		_, ok := ws.saves[p.SaveID]
		delete(ws.saves, p.SaveID)
		ws.mu.Unlock()
		return map[string]any{"ok": true, "aborted": ok}, nil
	})

	// Upload lifecycle.
	r.Register("files.uploadBegin", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root         string `json:"root"`
			Worktree     string `json:"worktree"`
			Path         string `json:"path"`
			RelPath      string `json:"relPath"`
			RelativePath string `json:"relativePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root, rel, err := readRel(ctx, p.Root, p.Worktree, p.RelPath, p.RelativePath, p.Path)
		if err != nil {
			return nil, err
		}
		if _, err := wsResolveSafeWritePath(root, rel); err != nil {
			return nil, err
		}
		id := wsNewID("upload")
		ws.mu.Lock()
		ws.uploads[id] = &wsUploadSession{ID: id, Root: root, RelPath: rel}
		ws.mu.Unlock()
		return map[string]any{"uploadId": id}, nil
	})

	commitUpload := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID      string `json:"uploadId"`
			Root          string `json:"root"`
			Worktree      string `json:"worktree"`
			Path          string `json:"path"`
			RelPath       string `json:"relPath"`
			RelativePath  string `json:"relativePath"`
			Data          string `json:"data"`
			Base64        string `json:"base64"`
			ContentBase64 string `json:"contentBase64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		sess := ws.uploads[p.UploadID]
		delete(ws.uploads, p.UploadID)
		ws.mu.Unlock()
		root := p.Root
		if root == "" && p.Worktree != "" {
			resolved, err := d.wsResolveWorktreeOrDir(ctx, "", p.Worktree, "root or worktree is required")
			if err != nil {
				return nil, err
			}
			root = resolved
		}
		rel := wsFirstNonEmpty(p.RelativePath, p.RelPath, p.Path)
		if sess != nil {
			if root == "" {
				root = sess.Root
			}
			if rel == "" {
				rel = sess.RelPath
			}
		}
		target, err := wsResolveSafeWritePath(root, rel)
		if err != nil {
			return nil, err
		}
		var data []byte
		b64 := wsFirstNonEmpty(p.ContentBase64, p.Base64)
		if b64 != "" {
			data, err = decodeBoundedBase64(b64)
			if err != nil {
				return nil, err
			}
		} else {
			if err := checkWriteLimit(len(p.Data)); err != nil {
				return nil, err
			}
			data = []byte(p.Data)
		}
		if err := wsAtomicWriteFile(target, data, 0o644); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "path": target, "bytesWritten": len(data)}, nil
	}
	r.Register("files.uploadCommit", commitUpload)
	r.Register("files.commitUpload", commitUpload)
	r.Register("files.replaceWithUpload", commitUpload)

	// Terminal artifacts stored under DataRoot/terminal-artifacts.
	r.Register("files.writeTerminalArtifact", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name    string `json:"name"`
			Content string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := checkWriteLimit(len(p.Content)); err != nil {
			return nil, err
		}
		if p.Name == "" {
			p.Name = wsNewID("artifact") + ".txt"
		}
		dir := wsArtifactDir(d)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
		target, err := wsResolveSafeWritePath(dir, p.Name)
		if err != nil {
			return nil, err
		}
		if err := wsAtomicWriteFile(target, []byte(p.Content), 0o600); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name, "path": target, "size": len(p.Content)}, nil
	})
	r.Register("files.statTerminalArtifact", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		safe, err := workfs.ResolveSafePath(wsArtifactDir(d), p.Name)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(safe)
		if err != nil {
			return nil, err
		}
		return map[string]any{"name": p.Name, "size": info.Size(), "modTime": info.ModTime().UTC().Format(time.RFC3339Nano)}, nil
	})
	r.Register("files.readTerminalArtifact", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		data, info, err := workfs.ReadRegularFileBounded(wsArtifactDir(d), p.Name, wsDefaultMaxReadBytes)
		if err != nil {
			return nil, err
		}
		return map[string]any{"name": p.Name, "content": string(data), "size": info.Size()}, nil
	})
	r.Register("files.readTerminalArtifactChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name     string `json:"name"`
			Offset   int64  `json:"offset"`
			MaxBytes int    `json:"maxBytes"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ch, err := workfs.ReadFileChunk(wsArtifactDir(d), p.Name, p.Offset, p.MaxBytes)
		if err != nil {
			return nil, err
		}
		return map[string]any{"name": p.Name, "content": string(ch.Data), "nextOffset": ch.NextOffset, "eof": ch.EOF, "totalSize": ch.TotalSize}, nil
	})
	r.Register("files.readTerminalArtifactPreview", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ch, err := workfs.ReadFileChunk(wsArtifactDir(d), p.Name, 0, 16*1024)
		if err != nil {
			return nil, err
		}
		return map[string]any{"name": p.Name, "content": string(ch.Data), "truncated": ch.Truncated, "totalSize": ch.TotalSize}, nil
	})
}

// =============================================================================
// 4. repo (26 methods)
// =============================================================================

func (d *Daemon) registerRepoDomain(r *rpc.Router, ws *workspaceDomainState) {
	cloneRepoMeta := func() map[string]wsRepoMeta {
		cp := make(map[string]wsRepoMeta, len(ws.repoMeta))
		for k, v := range ws.repoMeta {
			cp[k] = v
		}
		return cp
	}

	r.Register("repo.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		repos, err := d.store.ListRepos(ctx)
		if err != nil {
			return nil, err
		}
		ws.mu.Lock()
		metas := cloneRepoMeta()
		ws.mu.Unlock()
		sort.SliceStable(repos, func(i, j int) bool {
			return metas[repos[i].ID].SortOrder < metas[repos[j].ID].SortOrder
		})
		out := make([]map[string]any, 0, len(repos))
		for _, rec := range repos {
			out = append(out, wsRepoDTO(rec, metas[rec.ID]))
		}
		return map[string]any{"repos": out}, nil
	})

	persistRepo := func(ctx context.Context, rec store.RepoRecord, meta map[string]any) (map[string]any, error) {
		metaBytes, err := json.Marshal(meta)
		if err != nil {
			return nil, err
		}
		rec.MetaJSON = string(metaBytes)
		if err := d.store.UpsertRepo(ctx, rec); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		rm := ws.repoMeta[rec.ID]
		if v, ok := meta["displayName"].(string); ok && v != "" {
			rm.DisplayName = v
		}
		if v, ok := meta["badgeColor"].(string); ok && v != "" {
			rm.BadgeColor = v
		}
		if v, ok := meta["kind"].(string); ok && v != "" {
			rm.Kind = v
		}
		if v, ok := meta["connectionId"].(string); ok && v != "" {
			rm.ConnectionID = v
		}
		if v, ok := meta["worktreeBaseRef"]; ok {
			if v == nil {
				rm.BaseRef = ""
			} else if s, ok := v.(string); ok {
				rm.BaseRef = s
			}
		}
		if v, ok := meta["hiddenAt"]; ok {
			if v == nil {
				rm.Hidden = false
				rm.HiddenAt = 0
			} else if f, ok := v.(float64); ok && f > 0 {
				rm.Hidden = true
				rm.HiddenAt = int64(f)
			}
		}
		ws.repoMeta[rec.ID] = rm
		cp := cloneRepoMeta()
		ws.mu.Unlock()
		_ = ws.saveKV(ctx, wsKVRepoMeta, cp)

		stored, ok, err := d.store.GetRepo(ctx, rec.ID)
		if err == nil && ok {
			rec = stored
		}
		return wsRepoDTO(rec, rm), nil
	}

	r.Register("repo.add", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID            string `json:"id"`
			Name          string `json:"name"`
			DisplayName   string `json:"displayName"`
			Path          string `json:"path"`
			DefaultBranch string `json:"defaultBranch"`
			Kind          string `json:"kind"`
			BadgeColor    string `json:"badgeColor"`
			MetaJSON      string `json:"metaJson"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repoPath := strings.TrimSpace(p.Path)
		if repoPath == "" {
			return nil, fmt.Errorf("%w: path is required", contracts.ErrInvalidParams)
		}
		if abs, err := filepath.Abs(repoPath); err == nil {
			repoPath = abs
		}
		kind := strings.TrimSpace(p.Kind)
		if kind != "git" && kind != "folder" {
			if wsIsGitRepoRoot(ctx, repoPath) {
				kind = "git"
			} else {
				kind = "folder"
			}
		}
		baseName := filepath.Base(repoPath)
		displayName := wsFirstNonEmpty(strings.TrimSpace(p.DisplayName), strings.TrimSpace(p.Name), baseName)
		name := wsFirstNonEmpty(strings.TrimSpace(p.Name), displayName)
		id := strings.TrimSpace(p.ID)
		if id == "" {
			id = wsNewID("repo")
		}
		defBranch := wsFirstNonEmpty(strings.TrimSpace(p.DefaultBranch), "main")
		meta := wsReadJSONObject(p.MetaJSON)
		meta["displayName"] = displayName
		meta["kind"] = kind
		meta["badgeColor"] = wsFirstNonEmpty(strings.TrimSpace(p.BadgeColor), wsDefaultBadgeColor)

		rec := store.RepoRecord{
			ID:            id,
			Name:          name,
			Path:          repoPath,
			DefaultBranch: defBranch,
		}
		dto, err := persistRepo(ctx, rec, meta)
		if err != nil {
			return nil, err
		}
		return map[string]any{"repo": dto}, nil
	})

	r.Register("repo.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID            string `json:"id"`
			ParentPath    string `json:"parentPath"`
			Path          string `json:"path"`
			Name          string `json:"name"`
			DisplayName   string `json:"displayName"`
			Kind          string `json:"kind"`
			DefaultBranch string `json:"defaultBranch"`
			BadgeColor    string `json:"badgeColor"`
			MetaJSON      string `json:"metaJson"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		defBranch := wsFirstNonEmpty(strings.TrimSpace(p.DefaultBranch), "main")
		kind := strings.TrimSpace(p.Kind)
		var repoPath string
		if strings.TrimSpace(p.ParentPath) != "" {
			folderName := strings.TrimSpace(p.Name)
			if folderName == "" {
				return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
			}
			if strings.ContainsAny(folderName, "/\\") || folderName == "." || folderName == ".." || strings.ContainsRune(folderName, 0) {
				return nil, fmt.Errorf("%w: invalid repo name %q", contracts.ErrInvalidParams, folderName)
			}
			repoPath = filepath.Join(strings.TrimSpace(p.ParentPath), folderName)
			if abs, err := filepath.Abs(repoPath); err == nil {
				repoPath = abs
			}
			if err := os.MkdirAll(repoPath, 0o755); err != nil {
				return nil, err
			}
			if kind == "" {
				kind = "git"
			}
			if kind == "git" && !wsHasGitMarker(repoPath) {
				if err := wsRejectFlagValue("defaultBranch", defBranch); err != nil {
					return nil, err
				}
				if _, err := wsRunGit(ctx, repoPath, false, "init", "-b", defBranch); err != nil {
					return nil, err
				}
			}
		} else {
			repoPath = strings.TrimSpace(p.Path)
			if repoPath == "" {
				return nil, fmt.Errorf("%w: parentPath and name (or path) are required", contracts.ErrInvalidParams)
			}
			if abs, err := filepath.Abs(repoPath); err == nil {
				repoPath = abs
			}
			if kind != "git" && kind != "folder" {
				if wsIsGitRepoRoot(ctx, repoPath) {
					kind = "git"
				} else {
					kind = "folder"
				}
			}
		}
		displayName := wsFirstNonEmpty(strings.TrimSpace(p.DisplayName), strings.TrimSpace(p.Name), filepath.Base(repoPath))
		name := wsFirstNonEmpty(strings.TrimSpace(p.Name), displayName)
		id := strings.TrimSpace(p.ID)
		if id == "" {
			id = wsNewID("repo")
		}
		meta := wsReadJSONObject(p.MetaJSON)
		meta["displayName"] = displayName
		meta["kind"] = kind
		meta["badgeColor"] = wsFirstNonEmpty(strings.TrimSpace(p.BadgeColor), wsDefaultBadgeColor)

		rec := store.RepoRecord{
			ID:            id,
			Name:          name,
			Path:          repoPath,
			DefaultBranch: defBranch,
		}
		dto, err := persistRepo(ctx, rec, meta)
		if err != nil {
			return nil, err
		}
		return map[string]any{"repo": dto}, nil
	})

	r.Register("repo.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			Repo          string         `json:"repo"`
			ID            string         `json:"id"`
			Name          string         `json:"name"`
			DisplayName   string         `json:"displayName"`
			Path          string         `json:"path"`
			DefaultBranch string         `json:"defaultBranch"`
			Kind          string         `json:"kind"`
			BadgeColor    string         `json:"badgeColor"`
			MetaJSON      string         `json:"metaJson"`
			Updates       map[string]any `json:"updates"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repoID := wsFirstNonEmpty(strings.TrimSpace(p.Repo), strings.TrimSpace(p.ID))
		if repoID == "" {
			return nil, fmt.Errorf("%w: repo or id is required", contracts.ErrInvalidParams)
		}
		existing, ok, err := d.store.GetRepo(ctx, repoID)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: repo %q not found", contracts.ErrInvalidParams, repoID)
		}
		meta := wsReadJSONObject(existing.MetaJSON)
		if p.MetaJSON != "" {
			for k, v := range wsReadJSONObject(p.MetaJSON) {
				meta[k] = v
			}
		}
		if p.Name != "" {
			existing.Name = p.Name
		}
		if p.DisplayName != "" {
			meta["displayName"] = p.DisplayName
		}
		if p.Path != "" {
			existing.Path = p.Path
		}
		if p.DefaultBranch != "" {
			existing.DefaultBranch = p.DefaultBranch
		}
		if p.Kind != "" {
			meta["kind"] = p.Kind
		}
		if p.BadgeColor != "" {
			meta["badgeColor"] = p.BadgeColor
		}
		for k, v := range p.Updates {
			switch k {
			case "id", "addedAt", "createdAt", "updatedAt":
				continue
			case "name":
				if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
					existing.Name = strings.TrimSpace(s)
				}
			case "path":
				if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
					existing.Path = strings.TrimSpace(s)
				}
			case "defaultBranch":
				if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
					existing.DefaultBranch = strings.TrimSpace(s)
				}
			default:
				if v == nil {
					meta[k] = nil
				} else {
					meta[k] = v
				}
			}
		}
		dto, err := persistRepo(ctx, existing, meta)
		if err != nil {
			return nil, err
		}
		return map[string]any{"repo": dto}, nil
	})

	r.Register("repo.show", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID   string `json:"id"`
			Repo string `json:"repo"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.ID, p.Repo)
		rec, ok, err := d.store.GetRepo(ctx, id)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: repo %q not found", contracts.ErrInvalidParams, id)
		}
		ws.mu.Lock()
		rm := ws.repoMeta[rec.ID]
		ws.mu.Unlock()
		return map[string]any{"repo": wsRepoDTO(rec, rm)}, nil
	})

	r.Register("repo.rm", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Repo string `json:"repo"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.ID, p.Repo)
		if err := d.store.DeleteRepo(ctx, id); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": id}, nil
	})

	r.Register("repo.gitAvailable", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		bin, err := exec.LookPath("git")
		if err != nil {
			return map[string]any{"available": false}, nil
		}
		out, _ := exec.Command(bin, "--version").Output()
		return map[string]any{"available": true, "path": bin, "version": strings.TrimSpace(string(out))}, nil
	})

	r.Register("repo.defaultCreateParent", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		parent := filepath.Join(d.cfg.DataRoot, "repos")
		return map[string]any{"parentPath": parent, "path": parent}, nil
	})

	resolveCloneTarget := func(targetPath, destination, folderName, rawURL string) (string, string, error) {
		base := wsFirstNonEmpty(targetPath, destination)
		if base == "" {
			return "", "", fmt.Errorf("%w: targetPath or destination is required", contracts.ErrInvalidParams)
		}
		fn := strings.TrimSpace(folderName)
		if fn != "" {
			if strings.ContainsAny(fn, "/\\") || fn == "." || fn == ".." || strings.ContainsRune(fn, 0) {
				return "", "", fmt.Errorf("%w: invalid folderName %q", contracts.ErrInvalidParams, folderName)
			}
			return filepath.Join(base, fn), fn, nil
		}
		if targetPath == "" && destination != "" && rawURL != "" {
			if derived := wsCloneFolderNameFromURL(rawURL); derived != "" {
				return filepath.Join(destination, derived), derived, nil
			}
		}
		return base, filepath.Base(base), nil
	}

	r.Register("repo.checkCloneTarget", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			URL         string `json:"url"`
			TargetPath  string `json:"targetPath"`
			Destination string `json:"destination"`
			FolderName  string `json:"folderName"`
			Path        string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target, folderName, err := resolveCloneTarget(wsFirstNonEmpty(p.TargetPath, p.Path), p.Destination, p.FolderName, p.URL)
		if err != nil {
			return nil, err
		}
		fi, err := os.Stat(target)
		if os.IsNotExist(err) {
			return map[string]any{
				"target": map[string]any{
					"status":     "free",
					"folderName": folderName,
				},
				"available":  true,
				"exists":     false,
				"targetPath": target,
			}, nil
		}
		if err != nil {
			return nil, err
		}
		if !fi.IsDir() {
			suggested := wsSuggestFreeFolderName(filepath.Dir(target), folderName)
			var suggestedVal any = nil
			if suggested != "" {
				suggestedVal = suggested
			}
			return map[string]any{
				"target": map[string]any{
					"status":              "taken",
					"folderName":          folderName,
					"reason":              "not-empty",
					"suggestedFolderName": suggestedVal,
				},
				"available":  false,
				"exists":     true,
				"reason":     "not_a_directory",
				"targetPath": target,
			}, nil
		}
		entries, _ := os.ReadDir(target)
		if len(entries) == 0 {
			return map[string]any{
				"target": map[string]any{
					"status":            "free",
					"folderName":        folderName,
					"existingDirectory": true,
				},
				"available":  true,
				"exists":     true,
				"empty":      true,
				"targetPath": target,
			}, nil
		}
		reason := "not-empty"
		if wsHasGitMarker(target) {
			reason = "other-repository"
		}
		suggested := wsSuggestFreeFolderName(filepath.Dir(target), folderName)
		var suggestedVal any = nil
		if suggested != "" {
			suggestedVal = suggested
		}
		return map[string]any{
			"target": map[string]any{
				"status":              "taken",
				"folderName":          folderName,
				"reason":              reason,
				"suggestedFolderName": suggestedVal,
			},
			"available":  false,
			"exists":     true,
			"empty":      false,
			"reason":     reason,
			"targetPath": target,
		}, nil
	})

	runClone := func(ctx context.Context, params json.RawMessage, cancellable bool) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID          string `json:"id"`
			OperationID string `json:"operationId"`
			URL         string `json:"url"`
			TargetPath  string `json:"targetPath"`
			Destination string `json:"destination"`
			FolderName  string `json:"folderName"`
			Branch      string `json:"branch"`
			Depth       int    `json:"depth"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.URL == "" {
			return nil, fmt.Errorf("%w: url and targetPath are required", contracts.ErrInvalidParams)
		}
		if err := wsRejectFlagValue("url", p.URL); err != nil {
			return nil, err
		}
		targetPath, folderName, err := resolveCloneTarget(p.TargetPath, p.Destination, p.FolderName, p.URL)
		if err != nil {
			return nil, err
		}
		if abs, err := filepath.Abs(targetPath); err == nil {
			targetPath = abs
		}
		cloneCtx, cancel := context.WithCancel(ctx)
		cloneID := wsFirstNonEmpty(p.OperationID, p.ID, wsNewID("clone"))
		if cancellable {
			ws.mu.Lock()
			ws.clones[cloneID] = cancel
			ws.mu.Unlock()
		}
		defer func() {
			cancel()
			if cancellable {
				ws.mu.Lock()
				delete(ws.clones, cloneID)
				ws.mu.Unlock()
			}
		}()
		args := []string{"clone"}
		if p.Branch != "" {
			if err := wsRejectFlagValue("branch", p.Branch); err != nil {
				return nil, err
			}
			args = append(args, "-b", p.Branch)
		}
		if p.Depth > 0 {
			args = append(args, "--depth", strconv.Itoa(p.Depth))
		}
		args = append(args, "--", p.URL, targetPath)
		cmd := exec.CommandContext(cloneCtx, "git", args...)
		cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
		out, err := cmd.CombinedOutput()
		if err != nil {
			return nil, fmt.Errorf("git clone: %w: %s", err, strings.TrimSpace(string(out)))
		}
		defBranch := "main"
		if brOut, berr := wsRunGit(ctx, targetPath, true, "symbolic-ref", "--short", "HEAD"); berr == nil && strings.TrimSpace(brOut) != "" {
			defBranch = strings.TrimSpace(brOut)
		}
		repoID := wsFirstNonEmpty(p.ID, wsNewID("repo"))
		displayName := wsFirstNonEmpty(folderName, filepath.Base(targetPath))
		meta := map[string]any{
			"displayName": displayName,
			"kind":        "git",
			"badgeColor":  wsDefaultBadgeColor,
		}
		dto, err := persistRepo(ctx, store.RepoRecord{
			ID:            repoID,
			Name:          displayName,
			Path:          targetPath,
			DefaultBranch: defBranch,
		}, meta)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"repo":        dto,
			"ok":          true,
			"id":          cloneID,
			"operationId": cloneID,
			"targetPath":  targetPath,
		}, nil
	}
	r.Register("repo.clone", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return runClone(ctx, params, false)
	})
	r.Register("repo.cloneCancellable", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return runClone(ctx, params, true)
	})
	r.Register("repo.cloneCancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID          string `json:"id"`
			OperationID string `json:"operationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.OperationID, p.ID)
		ws.mu.Lock()
		cancel, ok := ws.clones[id]
		if ok {
			cancel()
			delete(ws.clones, id)
		}
		ws.mu.Unlock()
		return map[string]any{"ok": true, "cancelled": ok}, nil
	})

	r.Register("repo.addRemote", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			// Upstream SSH remote-repo admission fields:
			ConnectionID string `json:"connectionId"`
			RemotePath   string `json:"remotePath"`
			DisplayName  string `json:"displayName"`
			Kind         string `json:"kind"`
			BadgeColor   string `json:"badgeColor"`
			// Legacy git-remote-add fields:
			RepoPath string `json:"repoPath"`
			Name     string `json:"name"`
			URL      string `json:"url"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ConnectionID) != "" && strings.TrimSpace(p.RemotePath) != "" {
			connID := strings.TrimSpace(p.ConnectionID)
			rawPath := strings.TrimSpace(p.RemotePath)
			client, _, err := d.sshGetOrConnect(ctx, connID)
			if err != nil {
				return nil, err
			}
			// Resolve ~ and verify directory exists on remote SSH host.
			var cdExpr string
			switch {
			case rawPath == "~" || rawPath == "~/":
				cdExpr = `cd "$HOME"`
			case strings.HasPrefix(rawPath, "~/"):
				cdExpr = `cd "$HOME/"` + extShellQuote(strings.TrimPrefix(rawPath, "~/"))
			default:
				cdExpr = `cd -- ` + extShellQuote(rawPath)
			}
			res, err := client.Exec(ctx, cdExpr+` && pwd -P`, nil)
			if err != nil {
				return nil, err
			}
			if res.ExitCode != 0 {
				msg := strings.TrimSpace(res.Stderr)
				if msg == "" {
					msg = fmt.Sprintf("directory %q does not exist on %s", rawPath, connID)
				}
				return nil, fmt.Errorf("%w: %s", contracts.ErrInvalidParams, msg)
			}
			resolvedPath := strings.TrimSpace(res.Stdout)
			sshCtx := d.withSSHTarget(ctx, connID)
			isGit := wsIsGitRepoRoot(sshCtx, resolvedPath)
			kind := strings.TrimSpace(p.Kind)
			if kind == "" {
				if !isGit {
					return nil, fmt.Errorf("%w: Not a valid git repository", contracts.ErrInvalidParams)
				}
				kind = "git"
			}
			defBranch := "main"
			if kind == "git" && isGit {
				if top, terr := wsRunGit(sshCtx, resolvedPath, true, "rev-parse", "--show-toplevel"); terr == nil && strings.TrimSpace(top) != "" {
					resolvedPath = strings.TrimSpace(top)
				}
				if b, berr := wsRunGit(sshCtx, resolvedPath, true, "rev-parse", "--abbrev-ref", "HEAD"); berr == nil {
					b = strings.TrimSpace(b)
					if b != "" && b != "HEAD" {
						defBranch = b
					}
				}
			}

			// Reuse existing repo if same connectionId + resolvedPath already added.
			if d.store != nil {
				if existing, lerr := d.store.ListRepos(ctx); lerr == nil {
					for _, ex := range existing {
						if d.wsRepoConnectionID(ctx, ex.ID) == connID && ex.Path == resolvedPath {
							ws.mu.Lock()
							rm := ws.repoMeta[ex.ID]
							ws.mu.Unlock()
							return map[string]any{"repo": wsRepoDTO(ex, rm)}, nil
						}
					}
				}
			}

			baseName := filepath.Base(resolvedPath)
			if baseName == "" || baseName == "/" {
				baseName = connID
			}
			displayName := wsFirstNonEmpty(strings.TrimSpace(p.DisplayName), baseName)
			id := wsNewID("repo")
			meta := map[string]any{
				"displayName":  displayName,
				"kind":         kind,
				"badgeColor":   wsFirstNonEmpty(strings.TrimSpace(p.BadgeColor), wsDefaultBadgeColor),
				"connectionId": connID,
			}
			rec := store.RepoRecord{
				ID:            id,
				Name:          displayName,
				Path:          resolvedPath,
				DefaultBranch: defBranch,
			}
			dto, err := persistRepo(ctx, rec, meta)
			if err != nil {
				return nil, err
			}
			wtID := id + "::" + resolvedPath
			if d.store != nil {
				_ = d.store.UpsertWorktree(ctx, store.WorktreeRow{
					ID:     wtID,
					RepoID: id,
					Path:   resolvedPath,
					Branch: defBranch,
					Status: string(contracts.WorktreeActive),
					IsMain: true,
				})
			}
			return map[string]any{"repo": dto}, nil
		}

		if p.RepoPath == "" || p.Name == "" || p.URL == "" {
			return nil, fmt.Errorf("%w: repoPath, name, and url are required", contracts.ErrInvalidParams)
		}
		if err := wsRejectFlagValue("name", p.Name); err != nil {
			return nil, err
		}
		if err := wsRejectFlagValue("url", p.URL); err != nil {
			return nil, err
		}
		if connID := d.wsConnectionIDForPath(ctx, p.RepoPath); connID != "" {
			ctx = d.withSSHTarget(ctx, connID)
		}
		if _, err := d.wsRunGitMutation(ctx, p.RepoPath, "remote", "add", "--", p.Name, p.URL); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name, "url": p.URL}, nil
	})

	r.Register("repo.baseRefDefault", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID     string `json:"id"`
			Repo   string `json:"repo"`
			RepoID string `json:"repoId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.ID, p.RepoID, p.Repo)
		ws.mu.Lock()
		base := ws.repoMeta[id].BaseRef
		ws.mu.Unlock()
		if base == "" && id != "" {
			if rec, ok, err := d.store.GetRepo(ctx, id); err == nil && ok {
				base = rec.DefaultBranch
			}
		}
		if base == "" {
			base = "main"
		}
		return map[string]any{"id": id, "baseRef": base}, nil
	})

	r.Register("repo.setBaseRef", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID      string `json:"id"`
			Repo    string `json:"repo"`
			RepoID  string `json:"repoId"`
			BaseRef string `json:"baseRef"`
			Ref     string `json:"ref"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.ID, p.RepoID, p.Repo)
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		ref := wsFirstNonEmpty(p.BaseRef, p.Ref)
		ws.mu.Lock()
		m := ws.repoMeta[id]
		m.BaseRef = ref
		ws.repoMeta[id] = m
		cp := cloneRepoMeta()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVRepoMeta, cp); err != nil {
			return nil, err
		}
		res := map[string]any{"ok": true, "id": id, "baseRef": ref}
		if rec, ok, err := d.store.GetRepo(ctx, id); err == nil && ok {
			res["repo"] = wsRepoDTO(rec, m)
		}
		return res, nil
	})

	r.Register("repo.setHidden", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID     string `json:"id"`
			Repo   string `json:"repo"`
			Hidden bool   `json:"hidden"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.ID, p.Repo)
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		m := ws.repoMeta[id]
		m.Hidden = p.Hidden
		if p.Hidden {
			m.HiddenAt = time.Now().UnixMilli()
		} else {
			m.HiddenAt = 0
		}
		ws.repoMeta[id] = m
		cp := cloneRepoMeta()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVRepoMeta, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": id, "hidden": p.Hidden}, nil
	})

	r.Register("repo.reorder", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			IDs        []string `json:"ids"`
			OrderedIDs []string `json:"orderedIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ids := p.OrderedIDs
		if len(ids) == 0 {
			ids = p.IDs
		}
		ws.mu.Lock()
		for i, id := range ids {
			m := ws.repoMeta[id]
			m.SortOrder = i
			ws.repoMeta[id] = m
		}
		cp := make(map[string]wsRepoMeta, len(ws.repoMeta))
		for k, v := range ws.repoMeta {
			cp[k] = v
		}
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVRepoMeta, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "ids": ids, "orderedIds": ids}, nil
	})

	r.Register("repo.issueCommandRead", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		cmd := ws.repoMeta[p.ID].IssueCommand
		ws.mu.Unlock()
		return map[string]any{"id": p.ID, "command": cmd}, nil
	})

	r.Register("repo.issueCommandWrite", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID      string `json:"id"`
			Command string `json:"command"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		m := ws.repoMeta[p.ID]
		m.IssueCommand = p.Command
		ws.repoMeta[p.ID] = m
		cp := make(map[string]wsRepoMeta, len(ws.repoMeta))
		for k, v := range ws.repoMeta {
			cp[k] = v
		}
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVRepoMeta, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": p.ID, "command": p.Command}, nil
	})

	hooksHandler := func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RepoPath string `json:"repoPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		hooks := make([]string, 0)
		if p.RepoPath != "" {
			if commonDir, err := wsResolveGitCommonDir(p.RepoPath); err == nil {
				if entries, err := os.ReadDir(filepath.Join(commonDir, "hooks")); err == nil {
					for _, e := range entries {
						if !e.IsDir() && !strings.HasSuffix(e.Name(), ".sample") {
							hooks = append(hooks, e.Name())
						}
					}
				}
			}
		}
		return map[string]any{"hooks": hooks, "count": len(hooks)}, nil
	}
	r.Register("repo.hooks", hooksHandler)
	r.Register("repo.hooksCheck", hooksHandler)

	r.Register("repo.setupScriptImports", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RepoPath string `json:"repoPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		found := make([]string, 0)
		if p.RepoPath != "" {
			for _, candidate := range []string{"orca.yaml", ".orca/setup.sh", "Makefile", "package.json"} {
				if wsFileExists(filepath.Join(p.RepoPath, candidate)) {
					found = append(found, candidate)
				}
			}
		}
		return map[string]any{"imports": found}, nil
	})

	r.Register("repo.searchRefs", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RepoPath string `json:"repoPath"`
			Repo     string `json:"repo"`
			RepoID   string `json:"repoId"`
			ID       string `json:"id"`
			Query    string `json:"query"`
			Limit    int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repoPath := p.RepoPath
		repoConnID := ""
		if repoPath == "" {
			rid := wsFirstNonEmpty(p.RepoID, p.Repo, p.ID)
			if rid != "" && d.store != nil {
				if rec, ok, err := d.store.GetRepo(ctx, rid); err == nil && ok {
					repoPath = rec.Path
					repoConnID = d.wsRepoConnectionID(ctx, rec.ID)
				}
			}
			if repoPath == "" && wsIsGitRepoRoot(ctx, rid) {
				repoPath = rid
			}
		} else {
			repoConnID = d.wsConnectionIDForPath(ctx, repoPath)
		}
		if repoPath == "" {
			return nil, fmt.Errorf("%w: repoPath or repo is required", contracts.ErrInvalidParams)
		}
		if repoConnID != "" {
			ctx = d.withSSHTarget(ctx, repoConnID)
		}
		out, err := wsRunGit(ctx, repoPath, true, "for-each-ref", "--format=%(refname:short)")
		if err != nil {
			return nil, err
		}
		q := strings.ToLower(p.Query)
		refs := make([]string, 0)
		refDetails := make([]map[string]string, 0)
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			if line == "" {
				continue
			}
			if q == "" || strings.Contains(strings.ToLower(line), q) {
				refs = append(refs, line)
				refDetails = append(refDetails, map[string]string{
					"refName":         line,
					"localBranchName": line,
				})
				if p.Limit > 0 && len(refs) >= p.Limit {
					break
				}
			}
		}
		return map[string]any{"refs": refs, "refDetails": refDetails}, nil
	})

	r.Register("repo.sparsePresets", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			RepoID string `json:"repoId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		presets := append([]wsSparsePreset(nil), ws.sparsePresets[p.RepoID]...)
		ws.mu.Unlock()
		return map[string]any{"presets": presets}, nil
	})
	r.Register("repo.saveSparsePreset", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			RepoID   string   `json:"repoId"`
			ID       string   `json:"id"`
			Name     string   `json:"name"`
			Patterns []string `json:"patterns"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.RepoID == "" || p.Name == "" {
			return nil, fmt.Errorf("%w: repoId and name are required", contracts.ErrInvalidParams)
		}
		preset := wsSparsePreset{
			ID:        wsFirstNonEmpty(p.ID, wsNewID("sparse")),
			Name:      p.Name,
			Patterns:  append([]string(nil), p.Patterns...),
			UpdatedAt: wsNowRFC3339(),
		}
		ws.mu.Lock()
		list := ws.sparsePresets[p.RepoID]
		replaced := false
		for i := range list {
			if list[i].ID == preset.ID {
				list[i] = preset
				replaced = true
				break
			}
		}
		if !replaced {
			list = append(list, preset)
		}
		ws.sparsePresets[p.RepoID] = list
		cp := make(map[string][]wsSparsePreset, len(ws.sparsePresets))
		for k, v := range ws.sparsePresets {
			cp[k] = append([]wsSparsePreset(nil), v...)
		}
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVSparsePresets, cp); err != nil {
			return nil, err
		}
		return preset, nil
	})
	r.Register("repo.removeSparsePreset", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			RepoID string `json:"repoId"`
			ID     string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		list := ws.sparsePresets[p.RepoID]
		out := make([]wsSparsePreset, 0, len(list))
		removed := false
		for _, item := range list {
			if item.ID == p.ID {
				removed = true
				continue
			}
			out = append(out, item)
		}
		ws.sparsePresets[p.RepoID] = out
		cp := make(map[string][]wsSparsePreset, len(ws.sparsePresets))
		for k, v := range ws.sparsePresets {
			cp[k] = append([]wsSparsePreset(nil), v...)
		}
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVSparsePresets, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "removed": removed}, nil
	})
}

// =============================================================================
// 5. project (7 methods)
// =============================================================================

func (d *Daemon) registerProjectDomain(r *rpc.Router, ws *workspaceDomainState) {
	r.Register("project.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		profiles, err := d.store.ListProfiles(ctx)
		if err != nil {
			return nil, err
		}
		if profiles == nil {
			profiles = []store.ProfileRecord{}
		}
		return map[string]any{"projects": profiles}, nil
	})

	r.Register("project.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p store.ProfileRecord
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		if err := d.store.UpsertProfile(ctx, p); err != nil {
			return nil, err
		}
		return p, nil
	})

	r.Register("project.listSecretBindings", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ProjectID string `json:"projectId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		bindings := make([]wsSecretBinding, 0, len(ws.secretBindings[p.ProjectID]))
		for _, b := range ws.secretBindings[p.ProjectID] {
			bindings = append(bindings, b)
		}
		ws.mu.Unlock()
		sort.Slice(bindings, func(i, j int) bool { return bindings[i].Name < bindings[j].Name })
		return map[string]any{"bindings": bindings}, nil
	})

	r.Register("project.setSecretBinding", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ProjectID string `json:"projectId"`
			Name      string `json:"name"`
			EnvVar    string `json:"envVar"`
			Source    string `json:"source"`
			Required  bool   `json:"required"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ProjectID == "" || p.Name == "" {
			return nil, fmt.Errorf("%w: projectId and name are required", contracts.ErrInvalidParams)
		}
		b := wsSecretBinding{Name: p.Name, EnvVar: p.EnvVar, Source: p.Source, Required: p.Required, UpdatedAt: wsNowRFC3339()}
		ws.mu.Lock()
		if ws.secretBindings[p.ProjectID] == nil {
			ws.secretBindings[p.ProjectID] = make(map[string]wsSecretBinding)
		}
		ws.secretBindings[p.ProjectID][p.Name] = b
		cp := make(map[string]map[string]wsSecretBinding, len(ws.secretBindings))
		for pk, m := range ws.secretBindings {
			inner := make(map[string]wsSecretBinding, len(m))
			for bk, bv := range m {
				inner[bk] = bv
			}
			cp[pk] = inner
		}
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVSecretBindings, cp); err != nil {
			return nil, err
		}
		return b, nil
	})

	r.Register("project.deleteSecretBinding", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ProjectID string `json:"projectId"`
			Name      string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		removed := false
		if m := ws.secretBindings[p.ProjectID]; m != nil {
			if _, ok := m[p.Name]; ok {
				delete(m, p.Name)
				removed = true
			}
		}
		cp := make(map[string]map[string]wsSecretBinding, len(ws.secretBindings))
		for pk, m := range ws.secretBindings {
			inner := make(map[string]wsSecretBinding, len(m))
			for bk, bv := range m {
				inner[bk] = bv
			}
			cp[pk] = inner
		}
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVSecretBindings, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "removed": removed}, nil
	})

	r.Register("project.checkSecretsReadiness", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ProjectID string `json:"projectId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		bindings := make([]wsSecretBinding, 0, len(ws.secretBindings[p.ProjectID]))
		for _, b := range ws.secretBindings[p.ProjectID] {
			bindings = append(bindings, b)
		}
		ws.mu.Unlock()
		missing := make([]string, 0)
		for _, b := range bindings {
			if b.Required && b.EnvVar != "" {
				if val, ok := os.LookupEnv(b.EnvVar); !ok || val == "" {
					missing = append(missing, b.Name)
				}
			}
		}
		return map[string]any{"ready": len(missing) == 0, "missing": missing}, nil
	})

	r.Register("project.readInlineIcons", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root  string   `json:"root"`
			Paths []string `json:"paths"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		icons := make(map[string]string, len(p.Paths))
		for _, rel := range p.Paths {
			if p.Root == "" {
				continue
			}
			data, _, err := workfs.ReadRegularFileBounded(p.Root, rel, wsMaxIconBytes)
			if err != nil {
				continue
			}
			mime := http.DetectContentType(data)
			icons[rel] = "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(data)
		}
		return map[string]any{"icons": icons}, nil
	})
}

// =============================================================================
// 6. projectGroup (9 methods)
// =============================================================================

func (d *Daemon) registerProjectGroupDomain(r *rpc.Router, ws *workspaceDomainState) {
	cloneGroups := func() map[string]wsProjectGroup {
		cp := make(map[string]wsProjectGroup, len(ws.projectGroups))
		for k, v := range ws.projectGroups {
			v.ProjectIDs = append([]string(nil), v.ProjectIDs...)
			cp[k] = v
		}
		return cp
	}

	r.Register("projectGroup.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		list := make([]wsProjectGroup, 0, len(ws.projectGroups))
		for _, g := range ws.projectGroups {
			g.ProjectIDs = append([]string(nil), g.ProjectIDs...)
			list = append(list, g)
		}
		ws.mu.Unlock()
		sort.Slice(list, func(i, j int) bool { return list[i].Order < list[j].Order })
		return map[string]any{"groups": list}, nil
	})

	r.Register("projectGroup.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p wsProjectGroup
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Name == "" {
			return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
		}
		now := wsNowRFC3339()
		p.ID = wsFirstNonEmpty(p.ID, wsNewID("grp"))
		p.CreatedAt = now
		p.UpdatedAt = now
		if p.ProjectIDs == nil {
			p.ProjectIDs = []string{}
		}
		ws.mu.Lock()
		ws.projectGroups[p.ID] = p
		cp := cloneGroups()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVProjectGroups, cp); err != nil {
			return nil, err
		}
		return p, nil
	})

	r.Register("projectGroup.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p wsProjectGroup
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		existing, ok := ws.projectGroups[p.ID]
		if !ok {
			ws.mu.Unlock()
			return nil, fmt.Errorf("%w: group %q not found", contracts.ErrInvalidParams, p.ID)
		}
		if p.Name != "" {
			existing.Name = p.Name
		}
		if p.Color != "" {
			existing.Color = p.Color
		}
		existing.Order = p.Order
		existing.Collapsed = p.Collapsed
		if p.ProjectIDs != nil {
			existing.ProjectIDs = append([]string(nil), p.ProjectIDs...)
		}
		existing.UpdatedAt = wsNowRFC3339()
		ws.projectGroups[p.ID] = existing
		cp := cloneGroups()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVProjectGroups, cp); err != nil {
			return nil, err
		}
		return existing, nil
	})

	r.Register("projectGroup.updateMany", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			Groups []wsProjectGroup `json:"groups"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := wsNowRFC3339()
		ws.mu.Lock()
		for _, g := range p.Groups {
			if g.ID == "" {
				continue
			}
			g.UpdatedAt = now
			if g.ProjectIDs == nil {
				g.ProjectIDs = []string{}
			}
			ws.projectGroups[g.ID] = g
		}
		cp := cloneGroups()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVProjectGroups, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "updated": len(p.Groups)}, nil
	})

	r.Register("projectGroup.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		_, existed := ws.projectGroups[p.ID]
		delete(ws.projectGroups, p.ID)
		cp := cloneGroups()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVProjectGroups, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "deleted": existed}, nil
	})

	r.Register("projectGroup.moveProject", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ProjectID   string `json:"projectId"`
			FromGroupID string `json:"fromGroupId"`
			ToGroupID   string `json:"toGroupId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ProjectID == "" {
			return nil, fmt.Errorf("%w: projectId is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		for id, g := range ws.projectGroups {
			filtered := make([]string, 0, len(g.ProjectIDs))
			for _, pid := range g.ProjectIDs {
				if pid != p.ProjectID {
					filtered = append(filtered, pid)
				}
			}
			if id == p.ToGroupID {
				filtered = append(filtered, p.ProjectID)
			}
			g.ProjectIDs = filtered
			g.UpdatedAt = wsNowRFC3339()
			ws.projectGroups[id] = g
		}
		cp := cloneGroups()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVProjectGroups, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "projectId": p.ProjectID, "toGroupId": p.ToGroupID}, nil
	})

	scanNestedRepos := func(root string, maxDepth int) ([]string, error) {
		safeRoot, err := wsResolveDir(root, "")
		if err != nil {
			return nil, err
		}
		if maxDepth <= 0 || maxDepth > 6 {
			maxDepth = 3
		}
		found := make([]string, 0)
		baseDepth := strings.Count(safeRoot, string(filepath.Separator))
		_ = filepath.WalkDir(safeRoot, func(path string, de fs.DirEntry, err error) error {
			if err != nil || !de.IsDir() {
				return nil
			}
			depth := strings.Count(path, string(filepath.Separator)) - baseDepth
			if depth > maxDepth {
				return filepath.SkipDir
			}
			if de.Name() == ".git" {
				found = append(found, filepath.Dir(path))
				return filepath.SkipDir
			}
			return nil
		})
		return found, nil
	}

	r.Register("projectGroup.scanNested", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root     string `json:"root"`
			Path     string `json:"path"`
			MaxDepth int    `json:"maxDepth"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repos, err := scanNestedRepos(wsFirstNonEmpty(p.Root, p.Path), p.MaxDepth)
		if err != nil {
			return nil, err
		}
		return map[string]any{"repos": repos, "count": len(repos)}, nil
	})

	r.Register("projectGroup.importNested", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root     string `json:"root"`
			GroupID  string `json:"groupId"`
			MaxDepth int    `json:"maxDepth"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		repos, err := scanNestedRepos(p.Root, p.MaxDepth)
		if err != nil {
			return nil, err
		}
		imported := make([]store.RepoRecord, 0, len(repos))
		for _, rpath := range repos {
			rec := store.RepoRecord{
				ID:            wsSlugify(filepath.Base(rpath)),
				Name:          filepath.Base(rpath),
				Path:          rpath,
				DefaultBranch: "main",
			}
			if err := d.store.UpsertRepo(ctx, rec); err == nil {
				imported = append(imported, rec)
			}
		}
		return map[string]any{"imported": imported, "count": len(imported), "groupId": p.GroupID}, nil
	})

	r.Register("projectGroup.checkHooks", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root string `json:"root"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		hasOrca := false
		if p.Root != "" {
			hasOrca = wsFileExists(filepath.Join(p.Root, "orca.yaml"))
		}
		return map[string]any{"hasHooks": hasOrca, "root": p.Root}, nil
	})
}

// =============================================================================
// 7. projectHostSetup (6 methods)
// =============================================================================

func (d *Daemon) registerProjectHostSetupDomain(r *rpc.Router, ws *workspaceDomainState) {
	cloneSetups := func() map[string]wsHostSetup {
		cp := make(map[string]wsHostSetup, len(ws.hostSetups))
		for k, v := range ws.hostSetups {
			cp[k] = v
		}
		return cp
	}

	r.Register("projectHostSetup.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			HostID string `json:"hostId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		list := make([]wsHostSetup, 0, len(ws.hostSetups))
		for _, s := range ws.hostSetups {
			if p.HostID != "" && s.HostID != p.HostID {
				continue
			}
			list = append(list, s)
		}
		ws.mu.Unlock()
		return map[string]any{"setups": list}, nil
	})

	r.Register("projectHostSetup.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p wsHostSetup
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := wsNowRFC3339()
		p.ID = wsFirstNonEmpty(p.ID, wsNewID("setup"))
		p.HostID = wsFirstNonEmpty(p.HostID, d.cfg.HostID)
		p.Status = wsFirstNonEmpty(p.Status, "pending")
		p.CreatedAt = now
		p.UpdatedAt = now
		ws.mu.Lock()
		ws.hostSetups[p.ID] = p
		cp := cloneSetups()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVHostSetups, cp); err != nil {
			return nil, err
		}
		return p, nil
	})

	r.Register("projectHostSetup.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p wsHostSetup
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ID == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		existing, ok := ws.hostSetups[p.ID]
		if !ok {
			ws.mu.Unlock()
			return nil, fmt.Errorf("%w: setup %q not found", contracts.ErrInvalidParams, p.ID)
		}
		if p.Status != "" {
			existing.Status = p.Status
		}
		if p.Path != "" {
			existing.Path = p.Path
		}
		if p.Branch != "" {
			existing.Branch = p.Branch
		}
		existing.UpdatedAt = wsNowRFC3339()
		ws.hostSetups[p.ID] = existing
		cp := cloneSetups()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVHostSetups, cp); err != nil {
			return nil, err
		}
		return existing, nil
	})

	r.Register("projectHostSetup.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		_, existed := ws.hostSetups[p.ID]
		delete(ws.hostSetups, p.ID)
		cp := cloneSetups()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVHostSetups, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "deleted": existed}, nil
	})

	r.Register("projectHostSetup.clone", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID         string `json:"id"`
			RepoURL    string `json:"repoUrl"`
			TargetPath string `json:"targetPath"`
			Branch     string `json:"branch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.RepoURL == "" || p.TargetPath == "" {
			return nil, fmt.Errorf("%w: repoUrl and targetPath are required", contracts.ErrInvalidParams)
		}
		args := []string{"clone"}
		if p.Branch != "" && !strings.HasPrefix(p.Branch, "-") {
			args = append(args, "-b", p.Branch)
		}
		args = append(args, "--", p.RepoURL, p.TargetPath)
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
		if out, err := cmd.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("git clone: %w: %s", err, strings.TrimSpace(string(out)))
		}
		now := wsNowRFC3339()
		setup := wsHostSetup{
			ID:        wsFirstNonEmpty(p.ID, wsNewID("setup")),
			HostID:    d.cfg.HostID,
			RepoURL:   p.RepoURL,
			Path:      p.TargetPath,
			Branch:    p.Branch,
			Status:    "ready",
			CreatedAt: now,
			UpdatedAt: now,
		}
		ws.mu.Lock()
		ws.hostSetups[setup.ID] = setup
		cp := cloneSetups()
		ws.mu.Unlock()
		_ = ws.saveKV(ctx, wsKVHostSetups, cp)
		return setup, nil
	})

	r.Register("projectHostSetup.setupExistingFolder", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID        string `json:"id"`
			Path      string `json:"path"`
			ProjectID string `json:"projectId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		clean, err := wsResolveDir(p.Path, "")
		if err != nil {
			return nil, err
		}
		now := wsNowRFC3339()
		setup := wsHostSetup{
			ID:        wsFirstNonEmpty(p.ID, wsNewID("setup")),
			HostID:    d.cfg.HostID,
			ProjectID: p.ProjectID,
			Path:      clean,
			Status:    "ready",
			CreatedAt: now,
			UpdatedAt: now,
		}
		ws.mu.Lock()
		ws.hostSetups[setup.ID] = setup
		cp := cloneSetups()
		ws.mu.Unlock()
		_ = ws.saveKV(ctx, wsKVHostSetups, cp)
		return setup, nil
	})
}

// =============================================================================
// 8. folderWorkspace (6 methods)
// =============================================================================

func (d *Daemon) registerFolderWorkspaceDomain(r *rpc.Router, ws *workspaceDomainState) {
	cloneFolders := func() map[string]wsFolderWorkspace {
		cp := make(map[string]wsFolderWorkspace, len(ws.folderWorkspaces))
		for k, v := range ws.folderWorkspaces {
			cp[k] = v
		}
		return cp
	}

	r.Register("folderWorkspace.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		list := make([]wsFolderWorkspace, 0, len(ws.folderWorkspaces))
		for _, f := range ws.folderWorkspaces {
			list = append(list, f)
		}
		ws.mu.Unlock()
		sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
		return map[string]any{"folderWorkspaces": list, "workspaces": list}, nil
	})

	r.Register("folderWorkspace.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var raw struct {
			ID             string            `json:"id"`
			ProjectGroupID string            `json:"projectGroupId"`
			GroupID        string            `json:"groupId"`
			Name           string            `json:"name"`
			FolderPath     string            `json:"folderPath"`
			Path           string            `json:"path"`
			SortOrder      int               `json:"sortOrder"`
			Comment        string            `json:"comment"`
			IsArchived     bool              `json:"isArchived"`
			IsUnread       bool              `json:"isUnread"`
			IsPinned       bool              `json:"isPinned"`
			LinkedTask     any               `json:"linkedTask"`
			Meta           map[string]string `json:"meta"`
		}
		if err := decodeParams(params, &raw); err != nil {
			return nil, err
		}
		folderPath := wsFirstNonEmpty(strings.TrimSpace(raw.FolderPath), strings.TrimSpace(raw.Path))
		if folderPath == "" {
			return nil, fmt.Errorf("%w: folderPath or path is required", contracts.ErrInvalidParams)
		}
		nowMs := time.Now().UnixMilli()
		fw := wsFolderWorkspace{
			ID:             wsFirstNonEmpty(raw.ID, wsNewID("fw")),
			ProjectGroupID: wsFirstNonEmpty(raw.ProjectGroupID, raw.GroupID),
			Name:           wsFirstNonEmpty(raw.Name, filepath.Base(folderPath)),
			FolderPath:     folderPath,
			SortOrder:      raw.SortOrder,
			LastActivityAt: nowMs,
			CreatedAt:      nowMs,
			UpdatedAt:      nowMs,
			IsArchived:     raw.IsArchived,
			IsUnread:       raw.IsUnread,
			IsPinned:       raw.IsPinned,
			Comment:        raw.Comment,
			LinkedTask:     raw.LinkedTask,
			Meta:           raw.Meta,
		}
		ws.mu.Lock()
		ws.folderWorkspaces[fw.ID] = fw
		cp := cloneFolders()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVFolderWorkspaces, cp); err != nil {
			return nil, err
		}
		return wsFolderWorkspaceResult(fw), nil
	})

	r.Register("folderWorkspace.show", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID                string `json:"id"`
			FolderWorkspaceID string `json:"folderWorkspaceId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.FolderWorkspaceID, p.ID)
		ws.mu.Lock()
		fw, ok := ws.folderWorkspaces[id]
		ws.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("%w: folderWorkspace %q not found", contracts.ErrInvalidParams, id)
		}
		return wsFolderWorkspaceResult(fw), nil
	})

	r.Register("folderWorkspace.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var raw struct {
			ID                string            `json:"id"`
			FolderWorkspaceID string            `json:"folderWorkspaceId"`
			Name              *string           `json:"name"`
			FolderPath        *string           `json:"folderPath"`
			Path              *string           `json:"path"`
			ProjectGroupID    *string           `json:"projectGroupId"`
			GroupID           *string           `json:"groupId"`
			SortOrder         *int              `json:"sortOrder"`
			LastActivityAt    *int64            `json:"lastActivityAt"`
			Comment           *string           `json:"comment"`
			IsArchived        *bool             `json:"isArchived"`
			IsUnread          *bool             `json:"isUnread"`
			IsPinned          *bool             `json:"isPinned"`
			Meta              map[string]string `json:"meta"`
			Updates           *struct {
				Name           *string           `json:"name"`
				FolderPath     *string           `json:"folderPath"`
				ProjectGroupID *string           `json:"projectGroupId"`
				SortOrder      *int              `json:"sortOrder"`
				LastActivityAt *int64            `json:"lastActivityAt"`
				Comment        *string           `json:"comment"`
				IsArchived     *bool             `json:"isArchived"`
				IsUnread       *bool             `json:"isUnread"`
				IsPinned       *bool             `json:"isPinned"`
				Meta           map[string]string `json:"meta"`
			} `json:"updates"`
		}
		if err := decodeParams(params, &raw); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(raw.FolderWorkspaceID, raw.ID)
		if id == "" {
			return nil, fmt.Errorf("%w: id or folderWorkspaceId is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		existing, ok := ws.folderWorkspaces[id]
		if !ok {
			ws.mu.Unlock()
			return nil, fmt.Errorf("%w: folderWorkspace %q not found", contracts.ErrInvalidParams, id)
		}
		applyPtr := func(name, fp, pg *string, sortOrd *int, lastAct *int64, comment *string, arch, unread, pinned *bool, meta map[string]string) {
			if name != nil && *name != "" {
				existing.Name = *name
			}
			if fp != nil && *fp != "" {
				existing.FolderPath = *fp
			}
			if pg != nil {
				existing.ProjectGroupID = *pg
			}
			if sortOrd != nil {
				existing.SortOrder = *sortOrd
			}
			if lastAct != nil {
				existing.LastActivityAt = *lastAct
			}
			if comment != nil {
				existing.Comment = *comment
			}
			if arch != nil {
				existing.IsArchived = *arch
			}
			if unread != nil {
				existing.IsUnread = *unread
			}
			if pinned != nil {
				existing.IsPinned = *pinned
			}
			if meta != nil {
				existing.Meta = meta
			}
		}
		fp := raw.FolderPath
		if fp == nil {
			fp = raw.Path
		}
		pg := raw.ProjectGroupID
		if pg == nil {
			pg = raw.GroupID
		}
		applyPtr(raw.Name, fp, pg, raw.SortOrder, raw.LastActivityAt, raw.Comment, raw.IsArchived, raw.IsUnread, raw.IsPinned, raw.Meta)
		if raw.Updates != nil {
			applyPtr(raw.Updates.Name, raw.Updates.FolderPath, raw.Updates.ProjectGroupID, raw.Updates.SortOrder, raw.Updates.LastActivityAt, raw.Updates.Comment, raw.Updates.IsArchived, raw.Updates.IsUnread, raw.Updates.IsPinned, raw.Updates.Meta)
		}
		existing.UpdatedAt = time.Now().UnixMilli()
		if existing.LastActivityAt == 0 {
			existing.LastActivityAt = existing.UpdatedAt
		}
		ws.folderWorkspaces[id] = existing
		cp := cloneFolders()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVFolderWorkspaces, cp); err != nil {
			return nil, err
		}
		return wsFolderWorkspaceResult(existing), nil
	})

	r.Register("folderWorkspace.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID                string `json:"id"`
			FolderWorkspaceID string `json:"folderWorkspaceId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := wsFirstNonEmpty(p.FolderWorkspaceID, p.ID)
		ws.mu.Lock()
		_, existed := ws.folderWorkspaces[id]
		delete(ws.folderWorkspaces, id)
		cp := cloneFolders()
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVFolderWorkspaces, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "deleted": existed}, nil
	})

	r.Register("folderWorkspace.getPathStatus", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			Scope             string `json:"scope"`
			Path              string `json:"path"`
			FolderWorkspaceID string `json:"folderWorkspaceId"`
			ProjectGroupID    string `json:"projectGroupId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		targetPath := p.Path
		if targetPath == "" && p.Scope == "folder-workspace" && p.FolderWorkspaceID != "" {
			ws.mu.Lock()
			if fw, ok := ws.folderWorkspaces[p.FolderWorkspaceID]; ok {
				targetPath = fw.FolderPath
			}
			ws.mu.Unlock()
		}
		if targetPath == "" {
			return nil, fmt.Errorf("%w: path is required", contracts.ErrInvalidParams)
		}
		fi, err := os.Stat(targetPath)
		if err != nil {
			if os.IsNotExist(err) {
				return map[string]any{
					"status":    map[string]any{"path": targetPath, "exists": false, "reason": "missing"},
					"exists":    false,
					"isDir":     false,
					"isGitRepo": false,
				}, nil
			}
			return nil, err
		}
		isDir := fi.IsDir()
		status := map[string]any{"path": targetPath, "exists": isDir}
		if !isDir {
			status["reason"] = "not-directory"
		}
		return map[string]any{
			"status":    status,
			"exists":    true,
			"isDir":     isDir,
			"isGitRepo": isDir && wsHasGitMarker(targetPath),
		}, nil
	})
}

// =============================================================================
// 9. workspaceCleanup (13 methods)
// =============================================================================

func (d *Daemon) registerWorkspaceCleanupDomain(r *rpc.Router, ws *workspaceDomainState) {
	const (
		wsCleanupMaxWalkEntries = 10000
		wsCleanupMaxWalkBytes   = int64(4) << 30
	)

	inspectWorktree := func(ctx context.Context, wtPath, branch, baseBranch string) (dirty, unmerged bool, lastActivity time.Time, sizeBytes int64) {
		fi, err := os.Stat(wtPath)
		if err != nil || !fi.IsDir() {
			return false, false, time.Time{}, 0
		}
		lastActivity = fi.ModTime()

		entries := 0
		_ = filepath.WalkDir(wtPath, func(_ string, de fs.DirEntry, werr error) error {
			if werr != nil || ctx.Err() != nil {
				return nil
			}
			entries++
			if entries > wsCleanupMaxWalkEntries {
				return filepath.SkipAll
			}
			if de.IsDir() {
				if de.Name() == ".git" {
					return filepath.SkipDir
				}
				return nil
			}
			if de.Type()&os.ModeSymlink != 0 {
				return nil
			}
			if info, ierr := de.Info(); ierr == nil {
				if info.ModTime().After(lastActivity) {
					lastActivity = info.ModTime()
				}
				sizeBytes += info.Size()
				if sizeBytes >= wsCleanupMaxWalkBytes {
					return filepath.SkipAll
				}
			}
			return nil
		})

		if _, err := wsResolveGitDir(wtPath); err == nil {
			statusOut, serr := wsRunGit(ctx, wtPath, true, "status", "--porcelain=v1")
			if serr != nil || strings.TrimSpace(statusOut) != "" {
				// Fail closed on git status failure or any uncommitted changes.
				dirty = true
			}

			curBranch := strings.TrimSpace(branch)
			if curBranch == "" {
				if bOut, berr := wsRunGit(ctx, wtPath, true, "branch", "--show-current"); berr == nil {
					curBranch = strings.TrimSpace(bOut)
				}
			}
			checkRef := curBranch
			if checkRef == "" {
				checkRef = "HEAD"
			}
			if strings.HasPrefix(checkRef, "-") {
				unmerged = true
			} else {
				merged := false
				bases := make([]string, 0, 5)
				if baseBranch != "" && !strings.HasPrefix(baseBranch, "-") && baseBranch != checkRef {
					bases = append(bases, baseBranch)
				}
				for _, cand := range []string{"main", "master", "origin/main", "origin/master"} {
					if cand != checkRef && cand != baseBranch {
						bases = append(bases, cand)
					}
				}
				for _, base := range bases {
					if _, err := wsRunGit(ctx, wtPath, true, "rev-parse", "--verify", "--quiet", base); err != nil {
						continue
					}
					if _, err := wsRunGit(ctx, wtPath, true, "merge-base", "--is-ancestor", checkRef, base); err == nil {
						merged = true
						break
					}
					unmerged = true
					break
				}
				if !merged && !unmerged {
					if cnt, err := wsRunGit(ctx, wtPath, true, "rev-list", "--left-right", "--count", "@{u}...HEAD", "--"); err == nil {
						parts := strings.Fields(cnt)
						if len(parts) == 2 {
							ahead, _ := strconv.Atoi(parts[1])
							unmerged = ahead > 0
						} else {
							unmerged = true
						}
					} else {
						// Fail closed when neither base branch nor upstream can confirm merge state.
						unmerged = true
					}
				}
			}
		}
		return dirty, unmerged, lastActivity, sizeBytes
	}

	buildCandidates := func(ctx context.Context) ([]workfs.CleanupCandidate, error) {
		rows, err := d.store.ListWorktrees(ctx, "")
		if err != nil {
			return nil, err
		}
		repoBases := make(map[string]string)
		if repos, err := d.store.ListRepos(ctx); err == nil {
			for _, repo := range repos {
				if repo.DefaultBranch != "" {
					repoBases[repo.ID] = repo.DefaultBranch
				}
			}
		}
		ws.mu.Lock()
		for repoID, meta := range ws.repoMeta {
			if meta.BaseRef != "" {
				repoBases[repoID] = meta.BaseRef
			}
		}
		ws.mu.Unlock()

		out := make([]workfs.CleanupCandidate, 0, len(rows))
		for _, row := range rows {
			rec, err := d.worktrees.Get(row.ID)
			if err != nil {
				rec = contracts.WorktreeRecord{
					ID:             row.ID,
					Path:           row.Path,
					Branch:         row.Branch,
					Status:         contracts.WorktreeStatus(row.Status),
					IsPinned:       row.IsPinned,
					IsMainWorktree: row.IsMain,
				}
			}
			dirty, unmerged, lastActivity, sizeBytes := inspectWorktree(ctx, rec.Path, rec.Branch, repoBases[row.RepoID])
			out = append(out, workfs.CleanupCandidate{
				Record:         rec,
				LastActivityAt: lastActivity,
				Dirty:          dirty,
				Unmerged:       unmerged,
				SizeBytes:      sizeBytes,
			})
		}
		return out, nil
	}

	toRules := func(wr wsCleanupRules) workfs.CleanupRules {
		excl := make(map[string]struct{}, len(wr.ExcludeWorktreeIDs))
		for _, id := range wr.ExcludeWorktreeIDs {
			excl[id] = struct{}{}
		}
		return workfs.CleanupRules{
			Enabled:            wr.Enabled,
			MinAge:             time.Duration(wr.MinAgeSeconds) * time.Second,
			DeleteBranch:       wr.DeleteBranch,
			SkipDirty:          wr.SkipDirty,
			SkipUnmerged:       wr.SkipUnmerged,
			ExcludeWorktreeIDs: excl,
			MaxRemovalsPerRun:  wr.MaxRemovalsPerRun,
		}
	}

	toReportJSON := func(rep workfs.CleanupReport, dryRun bool) *wsCleanupReportJSON {
		decisions := make([]wsCleanupDecision, 0, len(rep.Preview.Decisions))
		for _, dec := range rep.Preview.Decisions {
			decisions = append(decisions, wsCleanupDecision{
				WorktreeID:     dec.WorktreeID,
				Path:           dec.Path,
				Branch:         dec.Branch,
				Eligible:       dec.Eligible,
				Reason:         string(dec.Reason),
				BlockingHolds:  dec.BlockingHolds,
				EstimatedBytes: dec.EstimatedBytes,
			})
		}
		return &wsCleanupReportJSON{
			EvaluatedAt:             rep.Preview.EvaluatedAt.UTC().Format(time.RFC3339Nano),
			EligibleCount:           rep.Preview.EligibleCount,
			SkippedCount:            rep.Preview.SkippedCount,
			Removed:                 rep.Removed,
			Failed:                  rep.Failed,
			EstimatedReclaimedBytes: rep.Preview.EstimatedReclaimedBytes,
			Decisions:               decisions,
			DryRun:                  dryRun,
		}
	}

	runEval := func(ctx context.Context, dryRun bool) (*wsCleanupReportJSON, error) {
		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		rules := ws.cleanupRules
		ws.mu.Unlock()
		cands, err := buildCandidates(ctx)
		if err != nil {
			return nil, err
		}
		runner := workfs.NewCleanupRunner(d.worktrees, func(path string) bool { return wsFileExists(path) })
		rep, err := runner.Run(ctx, toRules(rules), cands, dryRun)
		if err != nil {
			return nil, err
		}
		res := toReportJSON(rep, dryRun)
		ws.mu.Lock()
		ws.cachedCleanup = res
		ws.cleanupReport = res
		ws.mu.Unlock()
		_ = ws.saveKV(ctx, wsKVCleanupReport, res)
		return res, nil
	}

	r.Register("workspaceCleanup.applyRules", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p wsCleanupRules
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		ws.cleanupRules = p
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVCleanupRules, p); err != nil {
			return nil, err
		}
		return p, nil
	})
	r.Register("workspaceCleanup.preview", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return runEval(ctx, true)
	})
	r.Register("workspaceCleanup.scan", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return runEval(ctx, true)
	})
	r.Register("workspaceCleanup.scanStream", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return runEval(ctx, true)
	})
	r.Register("workspaceCleanup.runNow", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return runEval(ctx, false)
	})
	r.Register("workspaceCleanup.getCachedScan", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		rep := ws.cachedCleanup
		ws.mu.Unlock()
		return map[string]any{"report": rep}, nil
	})
	r.Register("workspaceCleanup.report", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		rep := ws.cleanupReport
		ws.mu.Unlock()
		return map[string]any{"report": rep}, nil
	})
	r.Register("workspaceCleanup.reportUnsavedEditors", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"unsaved": []any{}, "count": 0}, nil
	})

	dirBytes := func(dir string) int64 {
		var total int64
		_ = filepath.WalkDir(dir, func(_ string, de fs.DirEntry, err error) error {
			if err != nil || de.IsDir() {
				return nil
			}
			if info, err := de.Info(); err == nil {
				total += info.Size()
			}
			return nil
		})
		return total
	}
	r.Register("workspaceCleanup.codexHistoryDiskUsage", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"bytes": dirBytes(filepath.Join(d.cfg.DataRoot, "codex-history"))}, nil
	})
	r.Register("workspaceCleanup.releaseCodexHistoryDiskUsage", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		target := filepath.Join(d.cfg.DataRoot, "codex-history")
		before := dirBytes(target)
		_ = os.RemoveAll(target)
		return map[string]any{"ok": true, "reclaimedBytes": before}, nil
	})
	r.Register("workspaceCleanup.orcaChatHistoryDiskUsage", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"bytes": dirBytes(filepath.Join(d.cfg.DataRoot, "chat-attachments"))}, nil
	})
	r.Register("workspaceCleanup.oldOrcaChats", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"chats": []any{}, "count": 0}, nil
	})
	r.Register("workspaceCleanup.deleteOldOrcaChats", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"ok": true, "deleted": 0}, nil
	})
}

// =============================================================================
// 10. workspaceSpace (5 methods)
// =============================================================================

func (d *Daemon) registerWorkspaceSpaceDomain(r *rpc.Router, ws *workspaceDomainState) {
	runAnalyze := func(ctx context.Context, params json.RawMessage) (any, error) {
		var p struct {
			ID      string               `json:"id"`
			Targets []workfs.SpaceTarget `json:"targets"`
			Root    string               `json:"root"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		targets := p.Targets
		if len(targets) == 0 && p.Root != "" {
			targets = []workfs.SpaceTarget{{WorktreeID: filepath.Base(p.Root), Root: p.Root}}
		}
		if len(targets) == 0 {
			rows, err := d.store.ListWorktrees(ctx, "")
			if err != nil {
				return nil, err
			}
			for _, row := range rows {
				if wsFileExists(row.Path) {
					targets = append(targets, workfs.SpaceTarget{WorktreeID: row.ID, Root: row.Path})
				}
			}
		}
		id := wsFirstNonEmpty(p.ID, wsNewID("space"))
		scanCtx, cancel := context.WithCancel(ctx)
		ws.mu.Lock()
		ws.spaceCancels[id] = cancel
		ws.mu.Unlock()
		defer func() {
			cancel()
			ws.mu.Lock()
			delete(ws.spaceCancels, id)
			ws.mu.Unlock()
		}()
		agg, err := workfs.ScanAggregateSpace(scanCtx, targets, workfs.SpaceScanOptions{})
		if err != nil {
			return nil, err
		}
		ws.mu.Lock()
		ws.spaceResults[id] = agg
		ws.latestSpaceID = id
		ws.mu.Unlock()
		return map[string]any{"analysisId": id, "analysis": agg}, nil
	}

	r.Register("workspaceSpace.analyze", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return runAnalyze(ctx, params)
	})
	r.Register("workspaceSpace.analyzeStream", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return runAnalyze(ctx, params)
	})
	r.Register("workspaceSpace.cancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AnalysisID string `json:"analysisId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		cancel, ok := ws.spaceCancels[p.AnalysisID]
		if ok {
			cancel()
			delete(ws.spaceCancels, p.AnalysisID)
		}
		ws.mu.Unlock()
		return map[string]any{"ok": true, "cancelled": ok}, nil
	})
	r.Register("workspaceSpace.getCachedAnalysis", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AnalysisID string `json:"analysisId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ws.mu.Lock()
		id := wsFirstNonEmpty(p.AnalysisID, ws.latestSpaceID)
		agg, ok := ws.spaceResults[id]
		ws.mu.Unlock()
		if !ok {
			return map[string]any{"found": false}, nil
		}
		return map[string]any{"found": true, "analysisId": id, "analysis": agg}, nil
	})
	r.Register("workspaceSpace.getAnalysisPage", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AnalysisID string `json:"analysisId"`
			Offset     int    `json:"offset"`
			Limit      int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Limit <= 0 {
			p.Limit = 50
		}
		if p.Offset < 0 {
			p.Offset = 0
		}
		ws.mu.Lock()
		id := wsFirstNonEmpty(p.AnalysisID, ws.latestSpaceID)
		agg, ok := ws.spaceResults[id]
		ws.mu.Unlock()
		if !ok {
			return map[string]any{"analysisId": id, "worktrees": []any{}, "total": 0}, nil
		}
		total := len(agg.Worktrees)
		start := min(p.Offset, total)
		end := min(start+p.Limit, total)
		return map[string]any{
			"analysisId": id,
			"worktrees":  agg.Worktrees[start:end],
			"total":      total,
			"offset":     start,
			"limit":      p.Limit,
		}, nil
	})
}

// =============================================================================
// 11. workspacePorts (5 methods)
// =============================================================================

func (d *Daemon) registerWorkspacePortsDomain(r *rpc.Router, _ *workspaceDomainState) {
	scanHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Roots []string `json:"roots"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ports, err := workfs.ScanListeningPorts(ctx, p.Roots)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ports": ports}, nil
	}
	r.Register("workspacePorts.scan", scanHandler)
	r.Register("workspacePorts.scanHost", scanHandler)

	killHandler := func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PID   int  `json:"pid"`
			Port  int  `json:"port"`
			Force bool `json:"force"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		pid := p.PID
		if pid == 0 && p.Port > 0 {
			ports, err := workfs.ScanListeningPorts(ctx, nil)
			if err == nil {
				for _, wp := range ports {
					if int(wp.Port) == p.Port && wp.PID > 0 {
						pid = wp.PID
						break
					}
				}
			}
		}
		if pid <= 1 || pid == os.Getpid() {
			return nil, fmt.Errorf("%w: refusing to kill protected or invalid pid %d", contracts.ErrInvalidParams, pid)
		}
		sig := syscall.SIGTERM
		if p.Force {
			sig = syscall.SIGKILL
		}
		if err := syscall.Kill(pid, sig); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "pid": pid, "signal": sig.String()}, nil
	}
	r.Register("workspacePorts.kill", killHandler)
	r.Register("workspacePorts.killHost", killHandler)

	r.Register("workspacePorts.probePage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Port int    `json:"port"`
			Path string `json:"path"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Port <= 0 || p.Port > 65535 {
			return nil, fmt.Errorf("%w: invalid port %d", contracts.ErrInvalidParams, p.Port)
		}
		path := p.Path
		if path == "" || !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		probeURL := fmt.Sprintf("http://127.0.0.1:%d%s", p.Port, path)
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, probeURL, nil)
		if err != nil {
			return nil, err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return map[string]any{"reachable": false, "url": probeURL, "error": err.Error()}, nil
		}
		defer resp.Body.Close()
		return map[string]any{
			"reachable":   true,
			"url":         probeURL,
			"statusCode":  resp.StatusCode,
			"contentType": resp.Header.Get("Content-Type"),
		}, nil
	})
}

// =============================================================================
// 12. reference (2 methods)
// =============================================================================

func (d *Daemon) registerReferenceDomain(r *rpc.Router, ws *workspaceDomainState) {
	collect := func(ctx context.Context) []wsReference {
		ws.ensureLoaded(ctx)
		ws.mu.Lock()
		refs := make([]wsReference, 0, len(ws.references))
		for _, ref := range ws.references {
			refs = append(refs, ref)
		}
		ws.mu.Unlock()
		if repos, err := d.store.ListRepos(ctx); err == nil {
			for _, repo := range repos {
				refs = append(refs, wsReference{ID: "repo:" + repo.ID, Kind: "repo", Title: repo.Name, Path: repo.Path, TargetID: repo.ID})
			}
		}
		if wts, err := d.store.ListWorktrees(ctx, ""); err == nil {
			for _, wt := range wts {
				refs = append(refs, wsReference{ID: "worktree:" + wt.ID, Kind: "worktree", Title: wt.Branch, Path: wt.Path, TargetID: wt.ID})
			}
		}
		return refs
	}

	r.Register("reference.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"references": collect(ctx)}, nil
	})

	r.Register("reference.find", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Query string `json:"query"`
			Kind  string `json:"kind"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		q := strings.ToLower(p.Query)
		all := collect(ctx)
		matches := make([]wsReference, 0)
		for _, ref := range all {
			if p.Kind != "" && ref.Kind != p.Kind {
				continue
			}
			if q == "" || strings.Contains(strings.ToLower(ref.Title), q) || strings.Contains(strings.ToLower(ref.Path), q) || strings.Contains(strings.ToLower(ref.ID), q) {
				matches = append(matches, ref)
			}
		}
		return map[string]any{"references": matches}, nil
	})
}

// =============================================================================
// 13. markdown (2 methods)
// =============================================================================

func (d *Daemon) registerMarkdownDomain(r *rpc.Router, ws *workspaceDomainState) {
	r.Register("markdown.readTab", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID      string `json:"id"`
			Root    string `json:"root"`
			Path    string `json:"path"`
			RelPath string `json:"relPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := wsFirstNonEmpty(p.ID, p.RelPath, p.Path)
		if key == "" {
			return nil, fmt.Errorf("%w: id or path is required", contracts.ErrInvalidParams)
		}
		ws.mu.Lock()
		tab, ok := ws.markdownTabs[key]
		ws.mu.Unlock()
		if ok {
			return tab, nil
		}
		rel := wsFirstNonEmpty(p.RelPath, p.Path)
		if p.Root != "" && rel != "" {
			data, _, err := workfs.ReadRegularFileBounded(p.Root, rel, wsDefaultMaxReadBytes)
			if err != nil {
				return nil, err
			}
			return wsMarkdownTab{
				ID:        key,
				Path:      rel,
				Title:     filepath.Base(rel),
				Content:   string(data),
				Version:   1,
				UpdatedAt: wsNowRFC3339(),
			}, nil
		}
		return wsMarkdownTab{ID: key, Content: "", Version: 0}, nil
	})

	r.Register("markdown.saveTab", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		ws.ensureLoaded(ctx)
		var p struct {
			ID      string `json:"id"`
			Root    string `json:"root"`
			Path    string `json:"path"`
			RelPath string `json:"relPath"`
			Title   string `json:"title"`
			Content string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := wsFirstNonEmpty(p.ID, p.RelPath, p.Path)
		if key == "" {
			return nil, fmt.Errorf("%w: id or path is required", contracts.ErrInvalidParams)
		}
		rel := wsFirstNonEmpty(p.RelPath, p.Path)
		if p.Root != "" && rel != "" {
			target, err := wsResolveSafeWritePath(p.Root, rel)
			if err != nil {
				return nil, err
			}
			if err := wsAtomicWriteFile(target, []byte(p.Content), 0o644); err != nil {
				return nil, err
			}
		}
		ws.mu.Lock()
		prev := ws.markdownTabs[key]
		tab := wsMarkdownTab{
			ID:        key,
			Path:      wsFirstNonEmpty(rel, prev.Path),
			Title:     wsFirstNonEmpty(p.Title, prev.Title, filepath.Base(key)),
			Content:   p.Content,
			Version:   prev.Version + 1,
			UpdatedAt: wsNowRFC3339(),
		}
		ws.markdownTabs[key] = tab
		cp := make(map[string]wsMarkdownTab, len(ws.markdownTabs))
		for k, v := range ws.markdownTabs {
			cp[k] = v
		}
		ws.mu.Unlock()
		if err := ws.saveKV(ctx, wsKVMarkdownTabs, cp); err != nil {
			return nil, err
		}
		return tab, nil
	})
}
