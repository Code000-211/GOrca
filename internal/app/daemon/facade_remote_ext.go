package daemon

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/runtime/mcp"
	"github.com/Code000-211/GORCA/internal/ext/runtime/plugins"
	"github.com/Code000-211/GORCA/internal/ext/runtime/skills"
	"github.com/Code000-211/GORCA/internal/remote/transport"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/workspace/fs"
)

const (
	extKeyPluginsCatalog      = "ext.plugins.catalog"
	extKeyPluginsInstalled    = "ext.plugins.installed"
	extKeyPluginsSystem       = "ext.plugins.systemEnabled"
	extKeyPluginsConsent      = "ext.plugins.consent"
	extKeyMCPServers          = "ext.mcpServers.configs"
	extKeyMCPAgentFilesAllow  = "ext.mcpServers.agentFilesAllowed"
	extKeySkillsManaged       = "ext.skills.managedInstalls"
	extKeySkillsBundled       = "ext.skills.bundledPlan"
	extKeySSHTargets          = "ext.ssh.targets"
	extKeySSHRemovedLabels    = "ext.ssh.removedLabels"
	extKeyOrcadLastMigration  = "ext.orcad.lastCommittedMigration"
	extKeyHostAccounts        = "ext.host.declaredAccounts"
	extKeyHostClients         = "ext.host.declaredClients"
	extKeyManagedServerState  = "ext.managedServer.state"
	extKeyManagedRuntimes     = "ext.managedRuntime.items"
	extKeyLegacyJournalClaims = "ext.runtime.legacyJournalRetirements"
	extKeyPairedServerAccess  = "ext.pairedServerAsks.access"
	extKeyUpdaterState        = "ext.updater.state"

	maxPluginLogsPerID = 500
	maxBundleReadBytes = 4 * 1024 * 1024
)

var (
	remoteExtStatesMu sync.Mutex
	remoteExtStates   = make(map[*Daemon]*remoteExtState)
)

type forwardRef struct {
	mgr   *transport.PortForwardManager
	rawID string
}

type localTCPForwardBackend struct{}

func (localTCPForwardBackend) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", addr)
}

func (localTCPForwardBackend) ListenTCP(addr string) (net.Listener, error) {
	return net.Listen("tcp", addr)
}

// remoteExtState holds transient, per-Daemon runtime bookkeeping for the 16
// remote/extension RPC namespaces. Durable records live in d.store (SQLite).
//
// Lock discipline:
//   - mu is a leaf lock (never held while calling d.store, d.pluginBridge,
//     d.mcpHost, d.skillManager, d.hostMgr, d.ephemeralVMs, d.portForwards,
//     d.cloudRelay, d.events, or any Daemon mutex).
//   - storeMu serializes read-modify-write JSON setting updates against d.store
//     and is never nested inside mu or daemon.mu.
type remoteExtState struct {
	storeMu     sync.Mutex
	cleanupOnce sync.Once

	mu                  sync.Mutex
	seq                 uint64
	pluginsHydrated     bool
	startedPlugins      map[string]struct{}
	pluginLogs          map[string][]pluginLogEntry
	devPlugins          map[string]*devPluginRecord
	panelActions        map[string][]panelActionRecord
	pluginShots         map[string]pluginShotRecord
	mcpSignIns          map[string]*mcpSignInSession
	mcpProblems         map[string][]mcpProblemRecord
	mcpStaleSessions    map[string]uint64
	skillUploads        map[string]*skillUploadSession
	skillProgress       map[string]*skillInstallProgress
	sshClients          map[string]*transport.SSHClient
	sshConnGen          map[string]uint64
	sshLastErr          map[string]string
	sshDialMu           sync.Mutex
	localPortForwards   *transport.PortForwardManager
	sshPortForwards     map[string]*transport.PortForwardManager
	forwardByExternalID map[string]forwardRef
	migrations          map[string]*migrationStage
	activeMigrationID   string
	runtimeSubs         map[string]managedRuntimeSub
	clientEventSubs     map[string]clientEventSub
	relayWatches        map[string]map[string]struct{}
	pairedAsks          map[string]*pairedServerAskRecord
	browserTunnels      map[string]*browserTunnelRecord
}

func (d *Daemon) extState() *remoteExtState {
	remoteExtStatesMu.Lock()
	defer remoteExtStatesMu.Unlock()
	st, ok := remoteExtStates[d]
	if !ok {
		st = &remoteExtState{
			startedPlugins:      make(map[string]struct{}),
			pluginLogs:          make(map[string][]pluginLogEntry),
			devPlugins:          make(map[string]*devPluginRecord),
			panelActions:        make(map[string][]panelActionRecord),
			pluginShots:         make(map[string]pluginShotRecord),
			mcpSignIns:          make(map[string]*mcpSignInSession),
			mcpProblems:         make(map[string][]mcpProblemRecord),
			mcpStaleSessions:    make(map[string]uint64),
			skillUploads:        make(map[string]*skillUploadSession),
			skillProgress:       make(map[string]*skillInstallProgress),
			sshClients:          make(map[string]*transport.SSHClient),
			sshConnGen:          make(map[string]uint64),
			sshLastErr:          make(map[string]string),
			sshPortForwards:     make(map[string]*transport.PortForwardManager),
			forwardByExternalID: make(map[string]forwardRef),
			migrations:          make(map[string]*migrationStage),
			runtimeSubs:         make(map[string]managedRuntimeSub),
			clientEventSubs:     make(map[string]clientEventSub),
			relayWatches:        make(map[string]map[string]struct{}),
			pairedAsks:          make(map[string]*pairedServerAskRecord),
			browserTunnels:      make(map[string]*browserTunnelRecord),
		}
		remoteExtStates[d] = st
	}
	return st
}

func (d *Daemon) registerRemoteExtCleanup(st *remoteExtState) {
	st.cleanupOnce.Do(func() {
		d.AddCleanup(func() {
			st.mu.Lock()
			sshClients := st.sshClients
			st.sshClients = make(map[string]*transport.SSHClient)
			sshFwdMgrs := st.sshPortForwards
			st.sshPortForwards = make(map[string]*transport.PortForwardManager)
			localFwd := st.localPortForwards
			st.localPortForwards = nil
			st.forwardByExternalID = make(map[string]forwardRef)
			startedIDs := make([]string, 0, len(st.startedPlugins))
			for id := range st.startedPlugins {
				startedIDs = append(startedIDs, id)
			}
			st.startedPlugins = make(map[string]struct{})
			eventSubs := make([]clientEventSub, 0, len(st.clientEventSubs))
			for _, sub := range st.clientEventSubs {
				eventSubs = append(eventSubs, sub)
			}
			st.clientEventSubs = make(map[string]clientEventSub)
			st.mu.Unlock()

			for _, sub := range eventSubs {
				if sub.cancel != nil {
					sub.cancel()
				}
				if sub.unsub != nil {
					sub.unsub()
				}
			}

			if localFwd != nil {
				localFwd.CloseAll()
			}
			for _, mgr := range sshFwdMgrs {
				if mgr != nil {
					mgr.CloseAll()
				}
			}
			for _, c := range sshClients {
				if c != nil {
					_ = c.Close()
				}
			}
			if d.pluginBridge != nil && len(startedIDs) > 0 {
				stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				for _, id := range startedIDs {
					if d.pluginBridge.Status(id) == contracts.SupervisorRunning {
						_ = d.pluginBridge.Stop(stopCtx, id)
					}
				}
			}

			remoteExtStatesMu.Lock()
			delete(remoteExtStates, d)
			remoteExtStatesMu.Unlock()
		})
	})
}

func expandSSHPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if p == "~" {
				return home
			}
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

func fileExistsRegular(p string) bool {
	if p == "" {
		return false
	}
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}

func buildSSHDialOptions(host string, port int, user, identityFile, knownHostsFile string, timeout time.Duration) transport.SSHDialOptions {
	opts := transport.SSHDialOptions{
		Host:              host,
		Port:              port,
		User:              user,
		ConnectTimeout:    timeout,
		KeepAliveInterval: 30 * time.Second,
		KeepAliveCountMax: 4,
		Auth: transport.SSHAuthConfig{
			AgentSocketPath: os.Getenv("SSH_AUTH_SOCK"),
		},
	}

	seen := make(map[string]struct{})
	addIdentity := func(raw string) {
		p := expandSSHPath(raw)
		if p == "" {
			return
		}
		if _, dup := seen[p]; dup {
			return
		}
		if fileExistsRegular(p) {
			seen[p] = struct{}{}
			opts.Auth.IdentityFiles = append(opts.Auth.IdentityFiles, p)
		}
	}
	addIdentity(identityFile)
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		addIdentity(filepath.Join(home, ".ssh", "id_ed25519"))
		addIdentity(filepath.Join(home, ".ssh", "id_rsa"))
	}

	var khPath string
	if kh := expandSSHPath(knownHostsFile); kh != "" {
		khPath = kh
		opts.KnownHostsFiles = []string{kh}
	} else if home, err := os.UserHomeDir(); err == nil && home != "" {
		defaultKH := filepath.Join(home, ".ssh", "known_hosts")
		khPath = defaultKH
		if fileExistsRegular(defaultKH) {
			opts.KnownHostsFiles = []string{defaultKH}
		}
	}
	// Accept first-seen host keys (matching OpenSSH StrictHostKeyChecking=accept-new)
	// and persist them to known_hosts; mismatched/revoked keys still fail closed in
	// transport.NewHostKeyCallback.
	opts.AcceptUnknownKey = func(hostname string, _ net.Addr, key ssh.PublicKey) bool {
		if khPath != "" && key != nil {
			h := host
			if port > 0 && port != 22 {
				h = fmt.Sprintf("[%s]:%d", host, port)
			}
			line := transport.FormatKnownHostsLine([]string{h}, key) + "\n"
			_ = os.MkdirAll(filepath.Dir(khPath), 0o700)
			if f, err := os.OpenFile(khPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
				_, _ = f.WriteString(line)
				_ = f.Close()
			}
		}
		return true
	}
	return opts
}

func hasExecutableEntrypoint(rootDir, entrypoint string) bool {
	if strings.TrimSpace(rootDir) == "" || strings.TrimSpace(entrypoint) == "" {
		return false
	}
	entryPath, err := plugins.ResolveArtifactPath(rootDir, entrypoint)
	if err != nil {
		return false
	}
	info, err := os.Stat(entryPath)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Mode()&0o111 != 0
}

func (d *Daemon) hydratePersistedPlugins(ctx context.Context, st *remoteExtState) {
	if d.pluginBridge == nil || d.store == nil {
		return
	}
	st.mu.Lock()
	if st.pluginsHydrated {
		st.mu.Unlock()
		return
	}
	st.mu.Unlock()

	installed, err := loadExtJSON(ctx, d, extKeyPluginsInstalled, map[string]installedPluginRecord{})
	if err != nil {
		return
	}
	for id, rec := range installed {
		if rec.Manifest == nil || strings.TrimSpace(rec.RootDir) == "" {
			continue
		}
		if d.pluginBridge.Status(id) == contracts.SupervisorRunning {
			continue
		}
		if err := d.pluginBridge.Register(*rec.Manifest, rec.RootDir); err != nil {
			st.appendPluginLog(id, "warn", "failed to hydrate persisted plugin", map[string]any{"error": err.Error()})
		}
	}
	st.mu.Lock()
	st.pluginsHydrated = true
	st.mu.Unlock()
}

func (d *Daemon) maybeStartPlugin(st *remoteExtState, pluginID string, manifest *plugins.PluginManifest, rootDir string) (contracts.SupervisorStatus, string) {
	if d.pluginBridge == nil || pluginID == "" {
		return contracts.SupervisorStopped, ""
	}
	if manifest != nil && !hasExecutableEntrypoint(rootDir, manifest.Entrypoint) {
		return d.pluginBridge.Status(pluginID), ""
	}
	if d.pluginBridge.Status(pluginID) == contracts.SupervisorRunning {
		return contracts.SupervisorRunning, ""
	}
	liveCtx := d.LiveContext()
	if err := d.pluginBridge.Start(liveCtx, pluginID); err != nil {
		st.appendPluginLog(pluginID, "warn", "plugin start failed", map[string]any{"error": err.Error()})
		return d.pluginBridge.Status(pluginID), err.Error()
	}
	st.mu.Lock()
	st.startedPlugins[pluginID] = struct{}{}
	st.mu.Unlock()
	st.appendPluginLog(pluginID, "info", "plugin started", nil)
	return d.pluginBridge.Status(pluginID), ""
}

func (d *Daemon) disconnectSSHTarget(st *remoteExtState, id string) bool {
	st.mu.Lock()
	client, hadClient := st.sshClients[id]
	delete(st.sshClients, id)
	fwdMgr := st.sshPortForwards[id]
	delete(st.sshPortForwards, id)
	if fwdMgr != nil {
		for extID, ref := range st.forwardByExternalID {
			if ref.mgr == fwdMgr {
				delete(st.forwardByExternalID, extID)
			}
		}
	}
	st.mu.Unlock()

	if fwdMgr != nil {
		fwdMgr.CloseAll()
	}
	if client != nil {
		_ = client.Close()
	}
	if d.hostMgr != nil {
		if hc, ok := d.hostMgr.Get(id); ok && hc != nil && hc != client {
			_ = hc.Close()
			hadClient = true
		}
		d.hostMgr.SetStatus(id, transport.HostStatusClosed, nil)
	}
	return hadClient
}

func (d *Daemon) localPortForwardManager(st *remoteExtState) *transport.PortForwardManager {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.localPortForwards == nil {
		st.localPortForwards = transport.NewPortForwardManager(localTCPForwardBackend{}, transport.NewSavedForwardRegistry())
	}
	return st.localPortForwards
}

type mcpInvokeRequest struct {
	ID         string            `json:"id"`
	Name       string            `json:"name"`
	Tool       string            `json:"tool"`
	Args       any               `json:"args"`
	URI        string            `json:"uri"`
	Prompt     string            `json:"prompt"`
	PromptArgs map[string]string `json:"promptArgs"`
}

func (d *Daemon) invokeMCPServerOp(ctx context.Context, p mcpInvokeRequest) (map[string]any, error) {
	if strings.TrimSpace(p.Name) == "" {
		return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
	}
	if d.mcpHost == nil {
		return nil, fmt.Errorf("%w: mcp host unavailable", contracts.ErrUnavailable)
	}
	switch {
	case strings.TrimSpace(p.Tool) != "":
		res, err := d.mcpHost.CallTool(ctx, p.Name, p.Tool, p.Args)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name, "tool": p.Tool, "result": res}, nil
	case strings.TrimSpace(p.URI) != "":
		contents, err := d.mcpHost.ReadResource(ctx, p.Name, p.URI)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name, "uri": p.URI, "contents": contents}, nil
	case strings.TrimSpace(p.Prompt) != "":
		res, err := d.mcpHost.GetPrompt(ctx, p.Name, p.Prompt, p.PromptArgs)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name, "prompt": p.Prompt, "result": res}, nil
	default:
		return nil, fmt.Errorf("%w: tool, uri, or prompt is required", contracts.ErrInvalidParams)
	}
}

func (st *remoteExtState) nextID(prefix string) string {
	st.mu.Lock()
	st.seq++
	seq := st.seq
	st.mu.Unlock()
	var buf [4]byte
	_, _ = rand.Read(buf[:])
	return fmt.Sprintf("%s-%d-%s", prefix, seq, hex.EncodeToString(buf[:]))
}

func (st *remoteExtState) appendPluginLog(pluginID, level, message string, data any) pluginLogEntry {
	entry := pluginLogEntry{
		Timestamp: extNowISO(),
		PluginID:  pluginID,
		Level:     level,
		Message:   message,
		Data:      data,
	}
	st.mu.Lock()
	logs := append(st.pluginLogs[pluginID], entry)
	if len(logs) > maxPluginLogsPerID {
		logs = logs[len(logs)-maxPluginLogsPerID:]
	}
	st.pluginLogs[pluginID] = logs
	st.mu.Unlock()
	return entry
}

func (d *Daemon) publishExtEvent(topic string, payload any) {
	if d.events != nil {
		d.events.Publish(topic, payload)
	}
}

func extNowISO() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func extFirstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func loadExtJSON[T any](ctx context.Context, d *Daemon, key string, fallback T) (T, error) {
	if d.store == nil {
		return fallback, nil
	}
	rec, ok, err := d.store.GetSetting(ctx, key)
	if err != nil {
		return fallback, err
	}
	if !ok || strings.TrimSpace(rec.ValueJSON) == "" {
		return fallback, nil
	}
	var out T
	if err := json.Unmarshal([]byte(rec.ValueJSON), &out); err != nil {
		return fallback, fmt.Errorf("%w: corrupt setting %s: %v", contracts.ErrInvalidState, key, err)
	}
	return out, nil
}

func saveExtJSON[T any](ctx context.Context, d *Daemon, key string, val T) error {
	if d.store == nil {
		return nil
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("%w: marshal setting %s: %v", contracts.ErrInvalidState, key, err)
	}
	return d.store.SetSetting(ctx, key, string(raw))
}

func updateExtJSON[T any](ctx context.Context, d *Daemon, st *remoteExtState, key string, zero T, fn func(*T) error) (T, error) {
	st.storeMu.Lock()
	defer st.storeMu.Unlock()
	cur, err := loadExtJSON(ctx, d, key, zero)
	if err != nil {
		return zero, err
	}
	if err := fn(&cur); err != nil {
		return zero, err
	}
	if err := saveExtJSON(ctx, d, key, cur); err != nil {
		return zero, err
	}
	return cur, nil
}

func extCallClientKey(call rpc.CallContext, explicit string) string {
	if s := strings.TrimSpace(explicit); s != "" {
		return s
	}
	if s := strings.TrimSpace(call.SocketID); s != "" {
		return s
	}
	if s := strings.TrimSpace(call.DeviceID); s != "" {
		return s
	}
	return "local"
}

// ============================================================================
// Domain record types
// ============================================================================

type pluginCatalogRecord struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Version     string   `json:"version"`
	Description string   `json:"description,omitempty"`
	IconURL     string   `json:"iconUrl,omitempty"`
	CoverURL    string   `json:"coverUrl,omitempty"`
	Source      string   `json:"source,omitempty"`
	URL         string   `json:"url,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	AddedAt     string   `json:"addedAt"`
}

type installedPluginRecord struct {
	ID          string                  `json:"id"`
	Name        string                  `json:"name"`
	Version     string                  `json:"version"`
	Source      string                  `json:"source,omitempty"`
	RootDir     string                  `json:"rootDir,omitempty"`
	Enabled     bool                    `json:"enabled"`
	Manifest    *plugins.PluginManifest `json:"manifest,omitempty"`
	InstalledAt string                  `json:"installedAt"`
	UpdatedAt   string                  `json:"updatedAt"`
}

type pluginSystemState struct {
	Enabled bool `json:"enabled"`
}

type pluginLogEntry struct {
	Timestamp string `json:"timestamp"`
	PluginID  string `json:"pluginId"`
	Level     string `json:"level"`
	Message   string `json:"message"`
	Data      any    `json:"data,omitempty"`
}

type devPluginRecord struct {
	PluginID string                  `json:"pluginId"`
	RootDir  string                  `json:"rootDir,omitempty"`
	Manifest *plugins.PluginManifest `json:"manifest,omitempty"`
	LoadedAt string                  `json:"loadedAt"`
	Hooks    []string                `json:"hooks,omitempty"`
	Requests uint64                  `json:"requests"`
	Events   uint64                  `json:"events"`
}

type panelActionRecord struct {
	Seq       uint64 `json:"seq"`
	PluginID  string `json:"pluginId"`
	PanelID   string `json:"panelId,omitempty"`
	Action    string `json:"action"`
	Payload   any    `json:"payload,omitempty"`
	Timestamp string `json:"timestamp"`
}

type pluginShotRecord struct {
	ID         string   `json:"id"`
	Kind       string   `json:"kind"`
	PluginID   string   `json:"pluginId,omitempty"`
	Target     string   `json:"target,omitempty"`
	Label      string   `json:"label,omitempty"`
	StepCount  int      `json:"stepCount,omitempty"`
	Headless   bool     `json:"headless"`
	CapturedAt string   `json:"capturedAt"`
	Metadata   any      `json:"metadata,omitempty"`
	Steps      []string `json:"steps,omitempty"`
}

type mcpWorkspacesDTO struct {
	Later bool     `json:"later"`
	On    []string `json:"on"`
	Off   []string `json:"off"`
}

type mcpServerView struct {
	ID            string           `json:"id"`
	Name          string           `json:"name"`
	Detail        string           `json:"detail"`
	Transport     string           `json:"transport"`
	Remote        bool             `json:"remote"`
	AgentsOff     []string         `json:"agentsOff"`
	Workspaces    mcpWorkspacesDTO `json:"workspaces"`
	SharedProcess bool             `json:"sharedProcess"`
}

type discoveredMcpServerDTO struct {
	Key          string   `json:"key"`
	Name         string   `json:"name"`
	Detail       string   `json:"detail"`
	Transport    string   `json:"transport"`
	Agents       []string `json:"agents"`
	RemovesFrom  []string `json:"removesFrom"`
	Files        []string `json:"files"`
	ProjectNames []string `json:"projectNames"`
	Movable      bool     `json:"movable"`
}

type mcpServerRecord struct {
	ID            string            `json:"id,omitempty"`
	Config        mcp.ServerConfig  `json:"config"`
	Enabled       bool              `json:"enabled"`
	Workspaces    []string          `json:"workspaces,omitempty"`
	WorkspacesObj *mcpWorkspacesDTO `json:"workspacesObj,omitempty"`
	AgentEnabled  map[string]bool   `json:"agentEnabled,omitempty"`
	LastError     string            `json:"lastError,omitempty"`
	CreatedAt     string            `json:"createdAt"`
	UpdatedAt     string            `json:"updatedAt"`
}

func mcpServerIDFor(name string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(name)))
	return "mcp_" + hex.EncodeToString(sum[:6])
}

func ensureMCPServerID(rec *mcpServerRecord) string {
	if strings.TrimSpace(rec.ID) == "" {
		rec.ID = mcpServerIDFor(rec.Config.Name)
	}
	return rec.ID
}

func resolveMCPServerKey(configs map[string]mcpServerRecord, idOrName string) (string, mcpServerRecord, bool) {
	target := strings.TrimSpace(idOrName)
	if target == "" {
		return "", mcpServerRecord{}, false
	}
	if rec, ok := configs[target]; ok {
		return target, rec, true
	}
	for k, rec := range configs {
		id := rec.ID
		if strings.TrimSpace(id) == "" {
			id = mcpServerIDFor(rec.Config.Name)
		}
		if id == target {
			return k, rec, true
		}
	}
	return "", mcpServerRecord{}, false
}

func normalizeMCPWorkspacesDTO(rec mcpServerRecord) mcpWorkspacesDTO {
	if rec.WorkspacesObj != nil {
		on := rec.WorkspacesObj.On
		if on == nil {
			on = []string{}
		}
		off := rec.WorkspacesObj.Off
		if off == nil {
			off = []string{}
		}
		return mcpWorkspacesDTO{
			Later: rec.WorkspacesObj.Later,
			On:    append([]string(nil), on...),
			Off:   append([]string(nil), off...),
		}
	}
	if len(rec.Workspaces) > 0 {
		return mcpWorkspacesDTO{
			Later: false,
			On:    append([]string(nil), rec.Workspaces...),
			Off:   []string{},
		}
	}
	return mcpWorkspacesDTO{
		Later: true,
		On:    []string{},
		Off:   []string{},
	}
}

func parseMCPWorkspacesRaw(raw json.RawMessage) ([]string, *mcpWorkspacesDTO, bool, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil, false, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal(raw, &list); err != nil {
			return nil, nil, true, err
		}
		return list, nil, true, nil
	}
	var obj mcpWorkspacesDTO
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, nil, true, err
	}
	if obj.On == nil {
		obj.On = []string{}
	}
	if obj.Off == nil {
		obj.Off = []string{}
	}
	return append([]string(nil), obj.On...), &obj, true, nil
}

func mcpServerTransportAndDetail(cfg mcp.ServerConfig) (transport, detail string, remote bool) {
	if cfg.URL != "" || cfg.Transport == mcp.TransportHTTP || cfg.Transport == "sse" {
		return "http", cfg.URL, true
	}
	parts := make([]string, 0, 1+len(cfg.Args))
	if cfg.Command != "" {
		parts = append(parts, cfg.Command)
	}
	parts = append(parts, cfg.Args...)
	return "command", strings.Join(parts, " "), false
}

func buildMCPServerView(rec mcpServerRecord) mcpServerView {
	id := rec.ID
	if strings.TrimSpace(id) == "" {
		id = mcpServerIDFor(rec.Config.Name)
	}
	tr, detail, remote := mcpServerTransportAndDetail(rec.Config)
	agentsOff := make([]string, 0)
	for agent, enabled := range rec.AgentEnabled {
		if !enabled {
			agentsOff = append(agentsOff, agent)
		}
	}
	sort.Strings(agentsOff)
	return mcpServerView{
		ID:            id,
		Name:          rec.Config.Name,
		Detail:        detail,
		Transport:     tr,
		Remote:        remote,
		AgentsOff:     agentsOff,
		Workspaces:    normalizeMCPWorkspacesDTO(rec),
		SharedProcess: rec.Config.Shared,
	}
}

func buildMCPServerDetails(rec mcpServerRecord) (version string, server map[string]any) {
	raw, _ := json.Marshal(rec.Config)
	sum := sha256.Sum256(raw)
	version = hex.EncodeToString(sum[:])

	tr, _, _ := mcpServerTransportAndDetail(rec.Config)
	if tr == "http" {
		headers := make([]map[string]any, 0, len(rec.Config.Headers))
		hKeys := make([]string, 0, len(rec.Config.Headers))
		for k := range rec.Config.Headers {
			hKeys = append(hKeys, k)
		}
		sort.Strings(hKeys)
		for _, k := range hKeys {
			headers = append(headers, map[string]any{"key": k, "configured": rec.Config.Headers[k] != ""})
		}
		return version, map[string]any{
			"name":      rec.Config.Name,
			"url":       rec.Config.URL,
			"transport": "http",
			"headers":   headers,
		}
	}
	args := rec.Config.Args
	if args == nil {
		args = []string{}
	}
	env := make([]map[string]any, 0, len(rec.Config.Env))
	eKeys := make([]string, 0, len(rec.Config.Env))
	for k := range rec.Config.Env {
		eKeys = append(eKeys, k)
	}
	sort.Strings(eKeys)
	for _, k := range eKeys {
		env = append(env, map[string]any{"key": k, "configured": rec.Config.Env[k] != ""})
	}
	return version, map[string]any{
		"name":    rec.Config.Name,
		"command": rec.Config.Command,
		"args":    args,
		"env":     env,
	}
}

func buildMCPAgentFiles(allowed map[string]bool) map[string]bool {
	return map[string]bool{
		"grok":        allowed["grok"],
		"cursor":      allowed["cursor"],
		"droid":       allowed["droid"],
		"antigravity": allowed["antigravity"],
	}
}

type mcpSecretRowInput struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	Keep  bool   `json:"keep"`
}

func parseMCPBotToolInput(raw json.RawMessage, existing *mcp.ServerConfig) (mcp.ServerConfig, error) {
	var in struct {
		Name      string              `json:"name"`
		URL       string              `json:"url"`
		Transport string              `json:"transport"`
		Headers   []mcpSecretRowInput `json:"headers"`
		Command   string              `json:"command"`
		Args      []string            `json:"args"`
		Env       []mcpSecretRowInput `json:"env"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return mcp.ServerConfig{}, err
	}
	cfg := mcp.ServerConfig{
		Name:    strings.TrimSpace(in.Name),
		URL:     strings.TrimSpace(in.URL),
		Command: in.Command,
		Args:    in.Args,
	}
	if existing != nil {
		cfg.Shared = existing.Shared
		cfg.Disabled = existing.Disabled
		cfg.Dir = existing.Dir
	}
	if cfg.URL != "" || in.Transport == "http" {
		cfg.Transport = mcp.TransportHTTP
		if len(in.Headers) > 0 {
			cfg.Headers = make(map[string]string, len(in.Headers))
			for _, row := range in.Headers {
				if row.Keep && existing != nil && existing.Headers != nil {
					if v, ok := existing.Headers[row.Key]; ok {
						cfg.Headers[row.Key] = v
					}
					continue
				}
				cfg.Headers[row.Key] = row.Value
			}
		}
	} else {
		cfg.Transport = mcp.TransportStdio
		if len(in.Env) > 0 {
			cfg.Env = make(map[string]string, len(in.Env))
			for _, row := range in.Env {
				if row.Keep && existing != nil && existing.Env != nil {
					if v, ok := existing.Env[row.Key]; ok {
						cfg.Env[row.Key] = v
					}
					continue
				}
				cfg.Env[row.Key] = row.Value
			}
		}
	}
	return cfg, nil
}

type mcpSignInSession struct {
	ID         string `json:"id"`
	ServerName string `json:"serverName"`
	State      string `json:"state"`
	AuthURL    string `json:"authUrl,omitempty"`
	StartedAt  string `json:"startedAt"`
	UpdatedAt  string `json:"updatedAt"`
	Cancelled  bool   `json:"cancelled"`
}

type mcpProblemRecord struct {
	ID         string `json:"id"`
	ServerName string `json:"serverName"`
	Severity   string `json:"severity"`
	Message    string `json:"message"`
	Timestamp  string `json:"timestamp"`
}

type managedSkillRecord struct {
	Name        string               `json:"name"`
	Source      string               `json:"source"`
	Path        string               `json:"path,omitempty"`
	Digest      string               `json:"digest,omitempty"`
	Metadata    skills.SkillMetadata `json:"metadata"`
	InstalledAt string               `json:"installedAt"`
}

type bundledOrcaSkillState struct {
	AutoUpdate     bool   `json:"autoUpdate"`
	LastPlanID     string `json:"lastPlanId,omitempty"`
	LastExecutedAt string `json:"lastExecutedAt,omitempty"`
	UpdatedAt      string `json:"updatedAt,omitempty"`
}

type skillUploadSession struct {
	ID            string `json:"uploadId"`
	Name          string `json:"name"`
	Filename      string `json:"filename"`
	TempPath      string `json:"-"`
	TotalBytes    int64  `json:"totalBytes"`
	BytesReceived int64  `json:"bytesReceived"`
	ChunkCount    int    `json:"chunkCount"`
	CreatedAt     string `json:"createdAt"`
	Committed     bool   `json:"committed"`
	Cancelled     bool   `json:"cancelled"`
}

type skillInstallProgress struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	State     string `json:"state"`
	Percent   int    `json:"percent"`
	Message   string `json:"message,omitempty"`
	Cancelled bool   `json:"cancelled"`
	UpdatedAt string `json:"updatedAt"`
}

type sshTargetRecord struct {
	ID             string   `json:"id"`
	Label          string   `json:"label"`
	ConfigHost     string   `json:"configHost,omitempty"`
	Host           string   `json:"host"`
	Port           int      `json:"port"`
	User           string   `json:"user,omitempty"`
	Username       string   `json:"username,omitempty"`
	IdentityFile   string   `json:"identityFile,omitempty"`
	KnownHostsFile string   `json:"knownHostsFile,omitempty"`
	JumpHost       string   `json:"jumpHost,omitempty"`
	Source         string   `json:"source,omitempty"`
	Generation     uint64   `json:"generation,omitempty"`
	Tags           []string `json:"tags,omitempty"`
	CreatedAt      string   `json:"createdAt"`
	UpdatedAt      string   `json:"updatedAt"`
}

type migrationStage struct {
	ID             string           `json:"id"`
	Ref            string           `json:"ref,omitempty"`
	Phase          string           `json:"phase"`
	Epoch          uint64           `json:"epoch"`
	SnapshotChunks int              `json:"snapshotChunks"`
	SnapshotBytes  int64            `json:"snapshotBytes"`
	BlobChunks     int              `json:"blobChunks"`
	BlobBytes      int64            `json:"blobBytes"`
	Blobs          map[string]int64 `json:"blobs,omitempty"`
	Metadata       json.RawMessage  `json:"metadata,omitempty"`
	Reason         string           `json:"reason,omitempty"`
	UpdatedAt      string           `json:"updatedAt"`
}

type declaredAccountRecord struct {
	AccountID   string `json:"accountId"`
	Provider    string `json:"provider,omitempty"`
	DisplayName string `json:"displayName,omitempty"`
	Email       string `json:"email,omitempty"`
	DeclaredAt  string `json:"declaredAt"`
}

type declaredClientRecord struct {
	ClientID     string   `json:"clientId"`
	Name         string   `json:"name,omitempty"`
	Version      string   `json:"version,omitempty"`
	Platform     string   `json:"platform,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	DeclaredAt   string   `json:"declaredAt"`
}

type managedServerStateRecord struct {
	Forgotten      bool   `json:"forgotten"`
	ForgottenID    string `json:"forgottenId,omitempty"`
	Reason         string `json:"reason,omitempty"`
	LastRecoveryAt string `json:"lastRecoveryAt,omitempty"`
	LastRollbackAt string `json:"lastRollbackAt,omitempty"`
	LastUpdateAt   string `json:"lastUpdateAt,omitempty"`
	TargetVersion  string `json:"targetVersion,omitempty"`
	Channel        string `json:"channel,omitempty"`
}

type managedRuntimeRecord struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Version   string `json:"version,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Status    string `json:"status"`
	UpdatedAt string `json:"updatedAt"`
}

type managedRuntimeSub struct {
	SubscriptionID string `json:"subscriptionId"`
	ClientID       string `json:"clientId"`
	RuntimeID      string `json:"runtimeId,omitempty"`
	CreatedAt      string `json:"createdAt"`
}

type legacyJournalClaim struct {
	ClaimID   string `json:"claimId"`
	ClientID  string `json:"clientId"`
	Source    string `json:"source,omitempty"`
	ClaimedAt string `json:"claimedAt"`
}

type clientEventSub struct {
	SubscriptionID string             `json:"subscriptionId"`
	ClientID       string             `json:"clientId"`
	Topics         []string           `json:"topics,omitempty"`
	CreatedAt      string             `json:"createdAt"`
	cancel         context.CancelFunc `json:"-"`
	unsub          func()             `json:"-"`
}

func mapDaemonEventToClientEvent(ev DaemonEvent, filter map[string]struct{}) (map[string]any, bool) {
	var clientType string
	switch ev.Topic {
	case "worktreesChanged":
		clientType = "worktreesChanged"
	case "workspaceMetadataSet":
		clientType = "workspaceMetadataSet"
	case "reposChanged":
		clientType = "reposChanged"
	case "botsChanged", "bots.change":
		clientType = "botsChanged"
	case "automationsChanged", "automation.run":
		clientType = "automationsChanged"
	case "mcpServersChanged":
		clientType = "mcpServersChanged"
	default:
		return nil, false
	}
	if len(filter) > 0 {
		if _, ok := filter[clientType]; !ok {
			if _, rawOK := filter[ev.Topic]; !rawOK {
				return nil, false
			}
		}
	}
	payload := make(map[string]any)
	switch src := ev.Payload.(type) {
	case map[string]any:
		for k, v := range src {
			payload[k] = v
		}
	case nil:
	default:
		if raw, err := json.Marshal(src); err == nil {
			_ = json.Unmarshal(raw, &payload)
		}
	}
	payload["type"] = clientType
	switch ev.Topic {
	case "bots.change":
		if _, hasBotIDs := payload["botIds"]; !hasBotIDs {
			if botID, ok := payload["botId"].(string); ok && strings.TrimSpace(botID) != "" {
				payload["botIds"] = []string{botID}
			}
		}
		if _, hasKinds := payload["kinds"]; !hasKinds {
			if src, ok := payload["source"].(string); ok && strings.HasPrefix(src, "automation.") {
				payload["kinds"] = []string{"automations"}
			} else {
				payload["kinds"] = []string{"bot"}
			}
		}
		delete(payload, "kind")
	case "automation.run":
		if _, hasReason := payload["reason"]; !hasReason {
			payload["reason"] = "run"
		}
	}
	return payload, true
}

var defaultBundledSkillNames = []string{"orca-cli", "orca-computer-use", "orchestration"}

func isValidBundledSkillName(name string) bool {
	if len(name) == 0 || len(name) > 64 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isLower && !isDigit {
				return false
			}
			continue
		}
		if !isLower && !isDigit && c != '-' {
			return false
		}
	}
	return true
}

func sha256HexLF(data []byte) string {
	normalized := strings.ReplaceAll(string(data), "\r\n", "\n")
	sum := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(sum[:])
}

func loadBundledSkillContent(name string) []byte {
	if wd, err := os.Getwd(); err == nil {
		dir := wd
		for i := 0; i < 6; i++ {
			candidate := filepath.Join(dir, "upstream", "skills", name, "SKILL.md")
			if data, readErr := os.ReadFile(candidate); readErr == nil && len(data) > 0 {
				return data
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	return []byte(fmt.Sprintf("---\nname: %s\ndescription: %s bundled Orca skill.\n---\n\n# %s\n\nBundled Orca skill installed locally.\n", name, name, name))
}

func normalizeBundledSkillNames(raw []string, useDefaults bool) ([]string, error) {
	if len(raw) == 0 {
		if !useDefaults {
			return []string{}, nil
		}
		out := make([]string, len(defaultBundledSkillNames))
		copy(out, defaultBundledSkillNames)
		return out, nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		name := strings.TrimSpace(item)
		if name == "" {
			continue
		}
		if !isValidBundledSkillName(name) {
			return nil, fmt.Errorf("%w: invalid bundled skill name %q", contracts.ErrInvalidParams, name)
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out, nil
}

type pairedServerAskRecord struct {
	ID        string `json:"id"`
	ServerID  string `json:"serverId"`
	Kind      string `json:"kind,omitempty"`
	Summary   string `json:"summary,omitempty"`
	Status    string `json:"status"`
	Decision  string `json:"decision,omitempty"`
	ByPerson  bool   `json:"byPerson,omitempty"`
	UpdatedAt string `json:"updatedAt"`
}

type pairedServerAccessRecord struct {
	ServerID  string   `json:"serverId"`
	Access    string   `json:"access"`
	Allowed   bool     `json:"allowed"`
	Scopes    []string `json:"scopes,omitempty"`
	UpdatedAt string   `json:"updatedAt"`
}

type browserTunnelRecord struct {
	ID        string `json:"id"`
	PageID    string `json:"pageId,omitempty"`
	TargetURL string `json:"targetUrl,omitempty"`
	LocalPort int    `json:"localPort,omitempty"`
	ForwardID string `json:"forwardId,omitempty"`
	Active    bool   `json:"active"`
	CreatedAt string `json:"createdAt"`
}

type updaterStateRecord struct {
	Status           string `json:"status"`
	CurrentVersion   string `json:"currentVersion"`
	AvailableVersion string `json:"availableVersion,omitempty"`
	Downloaded       bool   `json:"downloaded"`
	Channel          string `json:"channel,omitempty"`
	LastCheckedAt    string `json:"lastCheckedAt,omitempty"`
	LastError        string `json:"lastError,omitempty"`
}

// ============================================================================
// Registration entrypoint
// ============================================================================

// registerRemoteExtDomainFacades registers all 133 RPC methods across the 16
// plugins, mcpServers, skills, ssh, orcad, host, managedServer, managedRuntime,
// runtime, runtimeEnvironment, environment, mobileWeb, mobileRelay,
// pairedServerAsks, network, and updater namespaces.
func (d *Daemon) registerRemoteExtDomainFacades(r *rpc.Router) {
	d.registerRemoteExtCleanup(d.extState())
	d.registerExtPluginsFacades(r)            // 27
	d.registerExtMCPServersFacades(r)         // 23
	d.registerExtSkillsFacades(r)             // 18
	d.registerExtSSHFacades(r)                // 10
	d.registerExtOrcadFacades(r)              // 8
	d.registerExtHostFacades(r)               // 8
	d.registerExtManagedServerFacades(r)      // 7
	d.registerExtManagedRuntimeFacades(r)     // 4
	d.registerExtRuntimeFacades(r)            // 6
	d.registerExtRuntimeEnvironmentFacades(r) // 1
	d.registerExtEnvironmentFacades(r)        // 1
	d.registerExtMobileWebFacades(r)          // 5
	d.registerExtMobileRelayFacades(r)        // 4
	d.registerExtPairedServerAsksFacades(r)   // 4
	d.registerExtNetworkFacades(r)            // 2
	d.registerExtUpdaterFacades(r)            // 5
}

// ============================================================================
// 1. plugins (27 methods)
// ============================================================================

func (d *Daemon) registerExtPluginsFacades(r *rpc.Router) {
	st := d.extState()

	r.Register("plugins.catalogAdd", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID          string   `json:"id"`
			Name        string   `json:"name"`
			Version     string   `json:"version"`
			Description string   `json:"description"`
			IconURL     string   `json:"iconUrl"`
			CoverURL    string   `json:"coverUrl"`
			Source      string   `json:"source"`
			URL         string   `json:"url"`
			Tags        []string `json:"tags"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.ID, p.URL, p.Source)
		if id == "" {
			return nil, fmt.Errorf("%w: id, source, or url is required", contracts.ErrInvalidParams)
		}
		entry := pluginCatalogRecord{
			ID:          id,
			Name:        extFirstNonEmpty(p.Name, id),
			Version:     extFirstNonEmpty(p.Version, "0.0.0"),
			Description: p.Description,
			IconURL:     p.IconURL,
			CoverURL:    p.CoverURL,
			Source:      p.Source,
			URL:         p.URL,
			Tags:        p.Tags,
			AddedAt:     extNowISO(),
		}
		_, err := updateExtJSON(ctx, d, st, extKeyPluginsCatalog, []pluginCatalogRecord{}, func(items *[]pluginCatalogRecord) error {
			for i := range *items {
				if (*items)[i].ID == id {
					(*items)[i] = entry
					return nil
				}
			}
			*items = append(*items, entry)
			return nil
		})
		if err != nil {
			return nil, err
		}
		d.publishExtEvent("plugins.catalog.updated", map[string]any{"op": "add", "id": id})
		return map[string]any{"ok": true, "entry": entry}, nil
	})

	r.Register("plugins.catalogList", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		items, err := loadExtJSON(ctx, d, extKeyPluginsCatalog, []pluginCatalogRecord{})
		if err != nil {
			return nil, err
		}
		if items == nil {
			items = []pluginCatalogRecord{}
		}
		return map[string]any{"entries": items, "count": len(items)}, nil
	})

	r.Register("plugins.catalogRemove", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		removed := false
		_, err := updateExtJSON(ctx, d, st, extKeyPluginsCatalog, []pluginCatalogRecord{}, func(items *[]pluginCatalogRecord) error {
			out := (*items)[:0]
			for _, it := range *items {
				if it.ID == p.ID {
					removed = true
					continue
				}
				out = append(out, it)
			}
			*items = out
			return nil
		})
		if err != nil {
			return nil, err
		}
		d.publishExtEvent("plugins.catalog.updated", map[string]any{"op": "remove", "id": p.ID})
		return map[string]any{"ok": true, "id": p.ID, "removed": removed}, nil
	})

	r.Register("plugins.consent", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID     string   `json:"pluginId"`
			Capabilities []string `json:"capabilities"`
			Granted      *bool    `json:"granted"`
			Approve      *bool    `json:"approve"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" {
			return nil, fmt.Errorf("%w: pluginId is required", contracts.ErrInvalidParams)
		}
		granted := true
		if p.Granted != nil {
			granted = *p.Granted
		} else if p.Approve != nil {
			granted = *p.Approve
		}
		for _, capName := range p.Capabilities {
			if _, ok := plugins.KnownCapabilities[capName]; !ok {
				return nil, fmt.Errorf("%w: unknown capability %q", contracts.ErrInvalidParams, capName)
			}
		}
		var saved []string
		_, err := updateExtJSON(ctx, d, st, extKeyPluginsConsent, map[string][]string{}, func(m *map[string][]string) error {
			if *m == nil {
				*m = make(map[string][]string)
			}
			if granted {
				cp := append([]string(nil), p.Capabilities...)
				sort.Strings(cp)
				(*m)[p.PluginID] = cp
				saved = cp
			} else {
				delete(*m, p.PluginID)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		st.appendPluginLog(p.PluginID, "info", "consent updated", map[string]any{"granted": granted, "capabilities": saved})
		d.publishExtEvent("plugins.consent", map[string]any{"pluginId": p.PluginID, "granted": granted, "capabilities": saved})
		return map[string]any{"ok": true, "pluginId": p.PluginID, "granted": granted, "capabilities": saved}, nil
	})

	r.Register("plugins.devEmit", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
			Event    string `json:"event"`
			Payload  any    `json:"payload"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" || strings.TrimSpace(p.Event) == "" {
			return nil, fmt.Errorf("%w: pluginId and event are required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		if rec, ok := st.devPlugins[p.PluginID]; ok {
			rec.Events++
		}
		st.mu.Unlock()
		st.appendPluginLog(p.PluginID, "debug", "devEmit:"+p.Event, p.Payload)
		d.publishExtEvent("plugins.dev.event", map[string]any{"pluginId": p.PluginID, "event": p.Event, "payload": p.Payload})
		return map[string]any{"ok": true, "pluginId": p.PluginID, "event": p.Event}, nil
	})

	r.Register("plugins.devHook", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
			Hook     string `json:"hook"`
			Payload  any    `json:"payload"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" || strings.TrimSpace(p.Hook) == "" {
			return nil, fmt.Errorf("%w: pluginId and hook are required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		loaded := false
		if rec, ok := st.devPlugins[p.PluginID]; ok {
			loaded = true
			rec.Hooks = append(rec.Hooks, p.Hook)
		}
		st.mu.Unlock()
		st.appendPluginLog(p.PluginID, "debug", "devHook:"+p.Hook, p.Payload)
		return map[string]any{"ok": true, "pluginId": p.PluginID, "hook": p.Hook, "handled": loaded}, nil
	})

	r.Register("plugins.devInspect", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		var devRec *devPluginRecord
		if p.PluginID != "" {
			if rec, ok := st.devPlugins[p.PluginID]; ok {
				cp := *rec
				cp.Hooks = append([]string(nil), rec.Hooks...)
				devRec = &cp
			}
		}
		allIDs := make([]string, 0, len(st.devPlugins))
		for id := range st.devPlugins {
			allIDs = append(allIDs, id)
		}
		sort.Strings(allIDs)
		var logs []pluginLogEntry
		if p.PluginID != "" {
			logs = append([]pluginLogEntry(nil), st.pluginLogs[p.PluginID]...)
		}
		st.mu.Unlock()

		var status contracts.SupervisorStatus
		if d.pluginBridge != nil && p.PluginID != "" {
			status = d.pluginBridge.Status(p.PluginID)
		}
		resp := map[string]any{
			"pluginId":   p.PluginID,
			"loaded":     devRec != nil,
			"devPlugin":  devRec,
			"devPlugins": allIDs,
			"status":     status,
			"logs":       logs,
		}
		if d.pluginSlotPool != nil {
			resp["slotPool"] = d.pluginSlotPool.Stats()
		}
		return resp, nil
	})

	r.Register("plugins.devLoad", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydratePersistedPlugins(ctx, st)
		var p struct {
			PluginID string                  `json:"pluginId"`
			RootDir  string                  `json:"rootDir"`
			Manifest *plugins.PluginManifest `json:"manifest"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		pluginID := strings.TrimSpace(p.PluginID)
		var status contracts.SupervisorStatus
		var startErr string
		if p.Manifest != nil {
			if err := plugins.ValidateManifest(*p.Manifest); err != nil {
				return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
			}
			if pluginID == "" {
				pluginID = p.Manifest.ID
			}
			if d.pluginBridge != nil && p.RootDir != "" {
				if err := d.pluginBridge.Register(*p.Manifest, p.RootDir); err != nil {
					return nil, err
				}
				status, startErr = d.maybeStartPlugin(st, pluginID, p.Manifest, p.RootDir)
			}
		}
		if pluginID == "" {
			return nil, fmt.Errorf("%w: pluginId or manifest is required", contracts.ErrInvalidParams)
		}
		if d.pluginBridge != nil && status == "" {
			status = d.pluginBridge.Status(pluginID)
		}
		rec := &devPluginRecord{
			PluginID: pluginID,
			RootDir:  p.RootDir,
			Manifest: p.Manifest,
			LoadedAt: extNowISO(),
		}
		st.mu.Lock()
		st.devPlugins[pluginID] = rec
		st.mu.Unlock()
		st.appendPluginLog(pluginID, "info", "dev plugin loaded", map[string]any{"rootDir": p.RootDir, "status": status})
		d.publishExtEvent("plugins.dev.loaded", map[string]any{"pluginId": pluginID, "status": status})
		resp := map[string]any{"ok": true, "pluginId": pluginID, "devPlugin": rec, "status": status}
		if startErr != "" {
			resp["startError"] = startErr
		}
		return resp, nil
	})

	r.Register("plugins.devRequest", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
			Method   string `json:"method"`
			Params   any    `json:"params"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" || strings.TrimSpace(p.Method) == "" {
			return nil, fmt.Errorf("%w: pluginId and method are required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		if rec, ok := st.devPlugins[p.PluginID]; ok {
			rec.Requests++
		}
		st.mu.Unlock()
		if d.pluginBridge != nil {
			var result any
			if err := d.pluginBridge.Call(ctx, p.PluginID, p.Method, p.Params, &result); err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "pluginId": p.PluginID, "method": p.Method, "result": result}, nil
		}
		return nil, fmt.Errorf("%w: plugin bridge unavailable", contracts.ErrUnavailable)
	})

	r.Register("plugins.devUnload", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" {
			return nil, fmt.Errorf("%w: pluginId is required", contracts.ErrInvalidParams)
		}
		if d.pluginBridge != nil && d.pluginBridge.Status(p.PluginID) == contracts.SupervisorRunning {
			if err := d.pluginBridge.Stop(ctx, p.PluginID); err != nil {
				return nil, err
			}
		}
		st.mu.Lock()
		_, existed := st.devPlugins[p.PluginID]
		delete(st.devPlugins, p.PluginID)
		st.mu.Unlock()
		st.appendPluginLog(p.PluginID, "info", "dev plugin unloaded", nil)
		d.publishExtEvent("plugins.dev.unloaded", map[string]any{"pluginId": p.PluginID})
		return map[string]any{"ok": true, "pluginId": p.PluginID, "unloaded": existed}, nil
	})

	r.Register("plugins.getLogs", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
			Limit    int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		var out []pluginLogEntry
		if p.PluginID != "" {
			out = append(out, st.pluginLogs[p.PluginID]...)
		} else {
			for _, entries := range st.pluginLogs {
				out = append(out, entries...)
			}
		}
		st.mu.Unlock()
		if p.Limit > 0 && len(out) > p.Limit {
			out = out[len(out)-p.Limit:]
		}
		if out == nil {
			out = []pluginLogEntry{}
		}
		return map[string]any{"logs": out, "count": len(out)}, nil
	})

	r.Register("plugins.install", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydratePersistedPlugins(ctx, st)
		var p struct {
			ID       string                  `json:"id"`
			PluginID string                  `json:"pluginId"`
			Name     string                  `json:"name"`
			Version  string                  `json:"version"`
			Source   string                  `json:"source"`
			RootDir  string                  `json:"rootDir"`
			Manifest *plugins.PluginManifest `json:"manifest"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.PluginID, p.ID)
		var registered bool
		if p.Manifest != nil {
			if err := plugins.ValidateManifest(*p.Manifest); err != nil {
				return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
			}
			if id == "" {
				id = p.Manifest.ID
			}
			if d.pluginBridge != nil && p.RootDir != "" {
				if err := d.pluginBridge.Register(*p.Manifest, p.RootDir); err != nil {
					return nil, err
				}
				registered = true
			}
		}
		if id == "" {
			return nil, fmt.Errorf("%w: pluginId or manifest is required", contracts.ErrInvalidParams)
		}
		now := extNowISO()
		name := extFirstNonEmpty(p.Name, id)
		ver := extFirstNonEmpty(p.Version, "0.0.0")
		if p.Manifest != nil {
			name = extFirstNonEmpty(p.Manifest.Name, name)
			ver = extFirstNonEmpty(p.Manifest.Version, ver)
		}
		rec := installedPluginRecord{
			ID:          id,
			Name:        name,
			Version:     ver,
			Source:      p.Source,
			RootDir:     p.RootDir,
			Enabled:     true,
			Manifest:    p.Manifest,
			InstalledAt: now,
			UpdatedAt:   now,
		}
		_, err := updateExtJSON(ctx, d, st, extKeyPluginsInstalled, map[string]installedPluginRecord{}, func(m *map[string]installedPluginRecord) error {
			if *m == nil {
				*m = make(map[string]installedPluginRecord)
			}
			if prev, ok := (*m)[id]; ok {
				rec.InstalledAt = prev.InstalledAt
			}
			(*m)[id] = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		var status contracts.SupervisorStatus
		var startErr string
		if registered {
			sys, sysErr := loadExtJSON(ctx, d, extKeyPluginsSystem, pluginSystemState{Enabled: true})
			if sysErr == nil && sys.Enabled {
				status, startErr = d.maybeStartPlugin(st, id, p.Manifest, p.RootDir)
			} else if d.pluginBridge != nil {
				status = d.pluginBridge.Status(id)
			}
		}
		st.appendPluginLog(id, "info", "plugin installed", map[string]any{"version": ver, "source": p.Source, "status": status})
		d.publishExtEvent("plugins.installed", map[string]any{"pluginId": id, "version": ver, "status": status})
		resp := map[string]any{"ok": true, "plugin": rec}
		if status != "" {
			resp["status"] = status
		}
		if startErr != "" {
			resp["startError"] = startErr
		}
		return resp, nil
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
		if strings.TrimSpace(p.PluginID) == "" || strings.TrimSpace(p.CommandID) == "" {
			return nil, fmt.Errorf("%w: pluginId and commandId are required", contracts.ErrInvalidParams)
		}
		if d.pluginBridge == nil {
			return nil, fmt.Errorf("%w: plugin bridge unavailable", contracts.ErrUnavailable)
		}
		var result any
		if err := d.pluginBridge.DispatchCommand(ctx, p.PluginID, p.CommandID, p.Args, &result); err != nil {
			return nil, err
		}
		return map[string]any{"result": result}, nil
	})

	r.Register("plugins.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return d.buildPluginsListPayload(ctx, st)
	})

	r.Register("plugins.open", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
			PanelID  string `json:"panelId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" {
			return nil, fmt.Errorf("%w: pluginId is required", contracts.ErrInvalidParams)
		}
		installed, err := loadExtJSON(ctx, d, extKeyPluginsInstalled, map[string]installedPluginRecord{})
		if err != nil {
			return nil, err
		}
		var rec *installedPluginRecord
		if r, ok := installed[p.PluginID]; ok {
			cp := r
			rec = &cp
		}
		var status contracts.SupervisorStatus
		if d.pluginBridge != nil {
			status = d.pluginBridge.Status(p.PluginID)
		}
		st.appendPluginLog(p.PluginID, "info", "plugin opened", map[string]any{"panelId": p.PanelID})
		return map[string]any{
			"ok":       true,
			"pluginId": p.PluginID,
			"panelId":  p.PanelID,
			"plugin":   rec,
			"status":   status,
		}, nil
	})

	r.Register("plugins.panelAction", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
			PanelID  string `json:"panelId"`
			Action   string `json:"action"`
			Payload  any    `json:"payload"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" || strings.TrimSpace(p.Action) == "" {
			return nil, fmt.Errorf("%w: pluginId and action are required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		st.seq++
		rec := panelActionRecord{
			Seq:       st.seq,
			PluginID:  p.PluginID,
			PanelID:   p.PanelID,
			Action:    p.Action,
			Payload:   p.Payload,
			Timestamp: extNowISO(),
		}
		acts := append(st.panelActions[p.PluginID], rec)
		if len(acts) > maxPluginLogsPerID {
			acts = acts[len(acts)-maxPluginLogsPerID:]
		}
		st.panelActions[p.PluginID] = acts
		st.mu.Unlock()
		d.publishExtEvent("plugins.panelAction", rec)
		return map[string]any{"ok": true, "pluginId": p.PluginID, "panelId": p.PanelID, "action": p.Action, "seq": rec.Seq}, nil
	})

	r.Register("plugins.readPanelEntry", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
			PanelID  string `json:"panelId"`
			Entry    string `json:"entry"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" {
			return nil, fmt.Errorf("%w: pluginId is required", contracts.ErrInvalidParams)
		}
		installed, err := loadExtJSON(ctx, d, extKeyPluginsInstalled, map[string]installedPluginRecord{})
		if err != nil {
			return nil, err
		}
		rec, ok := installed[p.PluginID]
		if !ok || rec.RootDir == "" {
			st.mu.Lock()
			dev, hasDev := st.devPlugins[p.PluginID]
			var devRoot string
			if hasDev {
				devRoot = dev.RootDir
			}
			st.mu.Unlock()
			if devRoot == "" {
				return map[string]any{"pluginId": p.PluginID, "panelId": p.PanelID, "entry": p.Entry, "available": false, "content": ""}, nil
			}
			rec.RootDir = devRoot
		}
		entry := strings.TrimSpace(p.Entry)
		if entry == "" && rec.Manifest != nil {
			for _, panel := range rec.Manifest.Panels {
				if panel.ID == p.PanelID && panel.Entry != "" {
					entry = panel.Entry
					break
				}
			}
		}
		if entry == "" {
			return nil, fmt.Errorf("%w: entry is required", contracts.ErrInvalidParams)
		}
		resolved, err := plugins.ResolveArtifactPath(rec.RootDir, entry)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
		}
		data, err := extReadFileBounded(resolved, maxBundleReadBytes)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"pluginId":  p.PluginID,
			"panelId":   p.PanelID,
			"entry":     entry,
			"available": true,
			"content":   string(data),
			"size":      len(data),
		}, nil
	})

	r.Register("plugins.refresh", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		payload, err := d.buildPluginsListPayload(ctx, st)
		if err != nil {
			return nil, err
		}
		catalog, err := loadExtJSON(ctx, d, extKeyPluginsCatalog, []pluginCatalogRecord{})
		if err != nil {
			return nil, err
		}
		payload["ok"] = true
		payload["catalogCount"] = len(catalog)
		d.publishExtEvent("plugins.refreshed", map[string]any{"count": payload["count"], "catalogCount": len(catalog)})
		return payload, nil
	})

	r.Register("plugins.restart", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" {
			return nil, fmt.Errorf("%w: pluginId is required", contracts.ErrInvalidParams)
		}
		if d.pluginBridge == nil {
			return nil, fmt.Errorf("%w: plugin bridge unavailable", contracts.ErrUnavailable)
		}
		if err := d.pluginBridge.Restart(ctx, p.PluginID); err != nil {
			return nil, err
		}
		st.appendPluginLog(p.PluginID, "info", "plugin restarted", nil)
		return map[string]any{"ok": true, "status": d.pluginBridge.Status(p.PluginID)}, nil
	})

	r.Register("plugins.setEnabled", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydratePersistedPlugins(ctx, st)
		var p struct {
			PluginID string `json:"pluginId"`
			Enabled  bool   `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" {
			return nil, fmt.Errorf("%w: pluginId is required", contracts.ErrInvalidParams)
		}
		var updated installedPluginRecord
		_, err := updateExtJSON(ctx, d, st, extKeyPluginsInstalled, map[string]installedPluginRecord{}, func(m *map[string]installedPluginRecord) error {
			if *m == nil {
				*m = make(map[string]installedPluginRecord)
			}
			rec, ok := (*m)[p.PluginID]
			if !ok {
				return fmt.Errorf("%w: plugin %q not installed", plugins.ErrPluginNotFound, p.PluginID)
			}
			rec.Enabled = p.Enabled
			rec.UpdatedAt = extNowISO()
			(*m)[p.PluginID] = rec
			updated = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		var status contracts.SupervisorStatus
		var startErr string
		if d.pluginBridge != nil {
			if !p.Enabled {
				if d.pluginBridge.Status(p.PluginID) == contracts.SupervisorRunning {
					_ = d.pluginBridge.Stop(ctx, p.PluginID)
				}
				st.mu.Lock()
				delete(st.startedPlugins, p.PluginID)
				st.mu.Unlock()
				status = d.pluginBridge.Status(p.PluginID)
			} else {
				if updated.Manifest != nil && updated.RootDir != "" {
					if d.pluginBridge.Status(p.PluginID) != contracts.SupervisorRunning {
						_ = d.pluginBridge.Register(*updated.Manifest, updated.RootDir)
					}
				}
				status, startErr = d.maybeStartPlugin(st, p.PluginID, updated.Manifest, updated.RootDir)
			}
		}
		st.appendPluginLog(p.PluginID, "info", "plugin enabled state changed", map[string]any{"enabled": p.Enabled, "status": status})
		d.publishExtEvent("plugins.enabledChanged", map[string]any{"pluginId": p.PluginID, "enabled": p.Enabled, "status": status})
		resp := map[string]any{"ok": true, "plugin": updated}
		if status != "" {
			resp["status"] = status
		}
		if startErr != "" {
			resp["startError"] = startErr
		}
		return resp, nil
	})

	r.Register("plugins.setSystemEnabled", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Enabled bool `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		_, err := updateExtJSON(ctx, d, st, extKeyPluginsSystem, pluginSystemState{Enabled: true}, func(s *pluginSystemState) error {
			s.Enabled = p.Enabled
			return nil
		})
		if err != nil {
			return nil, err
		}
		if !p.Enabled && d.pluginBridge != nil {
			installed, loadErr := loadExtJSON(ctx, d, extKeyPluginsInstalled, map[string]installedPluginRecord{})
			if loadErr == nil {
				for id := range installed {
					if d.pluginBridge.Status(id) == contracts.SupervisorRunning {
						_ = d.pluginBridge.Stop(ctx, id)
					}
				}
			}
		}
		d.publishExtEvent("plugins.systemEnabledChanged", map[string]any{"enabled": p.Enabled})
		return map[string]any{"ok": true, "enabled": p.Enabled}, nil
	})

	registerShot := func(method, kind string) {
		r.Register(method, func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
			var p struct {
				PluginID string   `json:"pluginId"`
				Target   string   `json:"target"`
				Label    string   `json:"label"`
				Metadata any      `json:"metadata"`
				Steps    []string `json:"steps"`
			}
			if err := decodeParams(params, &p); err != nil {
				return nil, err
			}
			rec := pluginShotRecord{
				ID:         st.nextID("shot"),
				Kind:       kind,
				PluginID:   p.PluginID,
				Target:     p.Target,
				Label:      p.Label,
				StepCount:  len(p.Steps),
				Steps:      p.Steps,
				Headless:   true,
				CapturedAt: extNowISO(),
				Metadata:   p.Metadata,
			}
			st.mu.Lock()
			st.pluginShots[rec.ID] = rec
			st.mu.Unlock()
			return map[string]any{"ok": true, "shot": rec}, nil
		})
	}
	registerShot("plugins.shot", "plugin")
	registerShot("plugins.shotChrome", "chrome")
	registerShot("plugins.shotEditor", "editor")
	registerShot("plugins.shotReplay", "replay")

	r.Register("plugins.uninstall", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PluginID string `json:"pluginId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" {
			return nil, fmt.Errorf("%w: pluginId is required", contracts.ErrInvalidParams)
		}
		if d.pluginBridge != nil && d.pluginBridge.Status(p.PluginID) == contracts.SupervisorRunning {
			if err := d.pluginBridge.Stop(ctx, p.PluginID); err != nil {
				return nil, err
			}
		}
		removed := false
		_, err := updateExtJSON(ctx, d, st, extKeyPluginsInstalled, map[string]installedPluginRecord{}, func(m *map[string]installedPluginRecord) error {
			if _, ok := (*m)[p.PluginID]; ok {
				delete(*m, p.PluginID)
				removed = true
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		_, _ = updateExtJSON(ctx, d, st, extKeyPluginsConsent, map[string][]string{}, func(m *map[string][]string) error {
			delete(*m, p.PluginID)
			return nil
		})
		st.mu.Lock()
		delete(st.pluginLogs, p.PluginID)
		delete(st.panelActions, p.PluginID)
		st.mu.Unlock()
		d.publishExtEvent("plugins.uninstalled", map[string]any{"pluginId": p.PluginID})
		return map[string]any{"ok": true, "pluginId": p.PluginID, "removed": removed}, nil
	})

	r.Register("plugins.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydratePersistedPlugins(ctx, st)
		var p struct {
			PluginID string                  `json:"pluginId"`
			Version  string                  `json:"version"`
			RootDir  string                  `json:"rootDir"`
			Manifest *plugins.PluginManifest `json:"manifest"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PluginID) == "" {
			return nil, fmt.Errorf("%w: pluginId is required", contracts.ErrInvalidParams)
		}
		var registered bool
		if p.Manifest != nil {
			if err := plugins.ValidateManifest(*p.Manifest); err != nil {
				return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
			}
			if d.pluginBridge != nil && p.RootDir != "" {
				if d.pluginBridge.Status(p.PluginID) == contracts.SupervisorRunning {
					_ = d.pluginBridge.Stop(ctx, p.PluginID)
					st.mu.Lock()
					delete(st.startedPlugins, p.PluginID)
					st.mu.Unlock()
				}
				if err := d.pluginBridge.Register(*p.Manifest, p.RootDir); err != nil {
					return nil, err
				}
				registered = true
			}
		}
		var updated installedPluginRecord
		_, err := updateExtJSON(ctx, d, st, extKeyPluginsInstalled, map[string]installedPluginRecord{}, func(m *map[string]installedPluginRecord) error {
			if *m == nil {
				*m = make(map[string]installedPluginRecord)
			}
			rec, ok := (*m)[p.PluginID]
			if !ok {
				return fmt.Errorf("%w: plugin %q not installed", plugins.ErrPluginNotFound, p.PluginID)
			}
			if p.Version != "" {
				rec.Version = p.Version
			}
			if p.RootDir != "" {
				rec.RootDir = p.RootDir
			}
			if p.Manifest != nil {
				rec.Manifest = p.Manifest
				if p.Manifest.Name != "" {
					rec.Name = p.Manifest.Name
				}
				if p.Manifest.Version != "" {
					rec.Version = p.Manifest.Version
				}
			}
			rec.UpdatedAt = extNowISO()
			(*m)[p.PluginID] = rec
			updated = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		var status contracts.SupervisorStatus
		var startErr string
		if registered && updated.Enabled {
			status, startErr = d.maybeStartPlugin(st, p.PluginID, updated.Manifest, updated.RootDir)
		}
		st.appendPluginLog(p.PluginID, "info", "plugin updated", map[string]any{"version": updated.Version, "status": status})
		d.publishExtEvent("plugins.updated", map[string]any{"pluginId": p.PluginID, "version": updated.Version, "status": status})
		resp := map[string]any{"ok": true, "plugin": updated}
		if status != "" {
			resp["status"] = status
		}
		if startErr != "" {
			resp["startError"] = startErr
		}
		return resp, nil
	})
}

func (d *Daemon) buildPluginsListPayload(ctx context.Context, st *remoteExtState) (map[string]any, error) {
	d.hydratePersistedPlugins(ctx, st)
	installed, err := loadExtJSON(ctx, d, extKeyPluginsInstalled, map[string]installedPluginRecord{})
	if err != nil {
		return nil, err
	}
	sys, err := loadExtJSON(ctx, d, extKeyPluginsSystem, pluginSystemState{Enabled: true})
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(installed))
	for _, rec := range installed {
		var status contracts.SupervisorStatus
		if d.pluginBridge != nil {
			status = d.pluginBridge.Status(rec.ID)
		}
		items = append(items, map[string]any{
			"id":          rec.ID,
			"name":        rec.Name,
			"version":     rec.Version,
			"source":      rec.Source,
			"rootDir":     rec.RootDir,
			"enabled":     rec.Enabled,
			"status":      status,
			"manifest":    rec.Manifest,
			"installedAt": rec.InstalledAt,
			"updatedAt":   rec.UpdatedAt,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i]["id"].(string) < items[j]["id"].(string)
	})
	resp := map[string]any{
		"plugins":       items,
		"count":         len(items),
		"systemEnabled": sys.Enabled,
	}
	if d.pluginSlotPool != nil {
		resp["slotPool"] = d.pluginSlotPool.Stats()
	}
	return resp, nil
}

// ============================================================================
// 2. mcpServers (23 methods)
// ============================================================================

func (d *Daemon) registerExtMCPServersFacades(r *rpc.Router) {
	st := d.extState()

	r.Register("mcpServers.add", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var env struct {
			mcp.ServerConfig
			Config       json.RawMessage `json:"config"`
			Source       string          `json:"source"`
			Workspaces   json.RawMessage `json:"workspaces"`
			AgentEnabled map[string]bool `json:"agentEnabled"`
		}
		if err := decodeParams(params, &env); err != nil {
			return nil, err
		}
		var cfg mcp.ServerConfig
		switch {
		case len(env.Config) > 0 && string(env.Config) != "null":
			var err error
			cfg, err = parseMCPBotToolInput(env.Config, nil)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
			}
		case strings.TrimSpace(env.Source) != "":
			candidates, _ := parseMCPPasteConfigs(strings.TrimSpace(env.Source))
			if len(candidates) > 0 {
				cfg = candidates[0]
				if strings.TrimSpace(env.Name) != "" {
					cfg.Name = strings.TrimSpace(env.Name)
				}
			} else {
				src := strings.TrimSpace(env.Source)
				name := strings.TrimSpace(env.Name)
				if name == "" {
					name = "mcp-server"
				}
				if strings.HasPrefix(src, "http://") || strings.HasPrefix(src, "https://") {
					cfg = mcp.ServerConfig{Name: name, URL: src, Transport: mcp.TransportHTTP}
				} else {
					parts := strings.Fields(src)
					if len(parts) > 0 {
						cfg = mcp.ServerConfig{Name: name, Command: parts[0], Args: parts[1:], Transport: mcp.TransportStdio}
					}
				}
			}
		default:
			cfg = env.ServerConfig
		}
		if strings.TrimSpace(cfg.Name) == "" {
			return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
		}
		if cfg.Transport == "" {
			if cfg.URL != "" {
				cfg.Transport = mcp.TransportHTTP
			} else {
				cfg.Transport = mcp.TransportStdio
			}
		}
		wsList, wsObj, _, err := parseMCPWorkspacesRaw(env.Workspaces)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid workspaces: %v", contracts.ErrInvalidParams, err)
		}
		now := extNowISO()
		rec := mcpServerRecord{
			ID:            mcpServerIDFor(cfg.Name),
			Config:        cfg,
			Enabled:       !cfg.Disabled,
			Workspaces:    wsList,
			WorkspacesObj: wsObj,
			AgentEnabled:  env.AgentEnabled,
			CreatedAt:     now,
			UpdatedAt:     now,
		}
		// Match upstream addMcpServers (mcp-host-list-add.ts): persist the MCP
		// server config atomically without blocking or failing on stdio spawn/EOF.
		// Connections are started explicitly via mcpServers.connect.
		var info mcp.InitializeResult
		started := false
		_, err = updateExtJSON(ctx, d, st, extKeyMCPServers, map[string]mcpServerRecord{}, func(m *map[string]mcpServerRecord) error {
			if *m == nil {
				*m = make(map[string]mcpServerRecord)
			}
			if prev, ok := (*m)[cfg.Name]; ok {
				rec.CreatedAt = prev.CreatedAt
				if strings.TrimSpace(prev.ID) != "" {
					rec.ID = prev.ID
				}
			}
			(*m)[cfg.Name] = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.AdvanceEpoch()
		}
		view := buildMCPServerView(rec)
		return map[string]any{
			"ok":      true,
			"server":  view,
			"servers": []mcpServerView{view},
			"record":  rec,
			"info":    info,
			"started": started,
			"epoch":   epoch,
		}, nil
	})

	r.Register("mcpServers.agentFiles.allow", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agent   string `json:"agent"`
			Path    string `json:"path"`
			Allow   *bool  `json:"allow"`
			Allowed *bool  `json:"allowed"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := extFirstNonEmpty(p.Path, p.Agent, "*")
		allow := true
		if p.Allowed != nil {
			allow = *p.Allowed
		} else if p.Allow != nil {
			allow = *p.Allow
		}
		saved, err := updateExtJSON(ctx, d, st, extKeyMCPAgentFilesAllow, map[string]bool{}, func(m *map[string]bool) error {
			if *m == nil {
				*m = make(map[string]bool)
			}
			(*m)[key] = allow
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":         true,
			"key":        key,
			"allow":      allow,
			"allowed":    saved,
			"agentFiles": buildMCPAgentFiles(saved),
		}, nil
	})

	r.Register("mcpServers.cancelProblems", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name       string `json:"name"`
			ServerName string `json:"serverName"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		name := extFirstNonEmpty(p.Name, p.ServerName)
		st.mu.Lock()
		cleared := 0
		if name == "" {
			for k, v := range st.mcpProblems {
				cleared += len(v)
				delete(st.mcpProblems, k)
			}
		} else {
			cleared = len(st.mcpProblems[name])
			delete(st.mcpProblems, name)
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "cleared": cleared}, nil
	})

	r.Register("mcpServers.connect", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
		}
		configs, err := loadExtJSON(ctx, d, extKeyMCPServers, map[string]mcpServerRecord{})
		if err != nil {
			return nil, err
		}
		rec, ok := configs[p.Name]
		if !ok {
			return nil, fmt.Errorf("%w: %s", mcp.ErrServerNotFound, p.Name)
		}
		if d.mcpHost == nil {
			return nil, fmt.Errorf("%w: mcp host unavailable", contracts.ErrUnavailable)
		}
		info, err := d.mcpHost.RegisterAndStart(ctx, rec.Config)
		if err != nil {
			st.mu.Lock()
			st.mcpProblems[p.Name] = append(st.mcpProblems[p.Name], mcpProblemRecord{
				ID:         st.nextID("mcp-prob"),
				ServerName: p.Name,
				Severity:   "error",
				Message:    err.Error(),
				Timestamp:  extNowISO(),
			})
			st.mu.Unlock()
			return nil, err
		}
		st.mu.Lock()
		delete(st.mcpStaleSessions, p.Name)
		st.mu.Unlock()
		return map[string]any{"ok": true, "name": p.Name, "info": info, "epoch": d.mcpHost.Epoch()}, nil
	})

	r.Register("mcpServers.copy", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name       string   `json:"name"`
			TargetName string   `json:"targetName"`
			Workspaces []string `json:"workspaces"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" || strings.TrimSpace(p.TargetName) == "" {
			return nil, fmt.Errorf("%w: name and targetName are required", contracts.ErrInvalidParams)
		}
		var copied mcpServerRecord
		_, err := updateExtJSON(ctx, d, st, extKeyMCPServers, map[string]mcpServerRecord{}, func(m *map[string]mcpServerRecord) error {
			src, ok := (*m)[p.Name]
			if !ok {
				return fmt.Errorf("%w: %s", mcp.ErrServerNotFound, p.Name)
			}
			now := extNowISO()
			copied = src
			copied.Config.Name = p.TargetName
			if p.Workspaces != nil {
				copied.Workspaces = append([]string(nil), p.Workspaces...)
			}
			copied.CreatedAt = now
			copied.UpdatedAt = now
			(*m)[p.TargetName] = copied
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "server": copied}, nil
	})

	r.Register("mcpServers.details", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p mcpInvokeRequest
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := extFirstNonEmpty(p.Name, p.ID)
		if target == "" {
			return nil, fmt.Errorf("%w: id or name is required", contracts.ErrInvalidParams)
		}
		configs, err := loadExtJSON(ctx, d, extKeyMCPServers, map[string]mcpServerRecord{})
		if err != nil {
			return nil, err
		}
		resolvedName, rec, ok := resolveMCPServerKey(configs, target)
		if !ok {
			resolvedName = target
		}
		p.Name = resolvedName
		if strings.TrimSpace(p.Tool) != "" || strings.TrimSpace(p.URI) != "" || strings.TrimSpace(p.Prompt) != "" {
			return d.invokeMCPServerOp(ctx, p)
		}
		connected := false
		var epoch uint64
		tools := make([]mcp.Tool, 0)
		resources := make([]mcp.Resource, 0)
		prompts := make([]mcp.Prompt, 0)
		if d.mcpHost != nil {
			epoch = d.mcpHost.Epoch()
			for _, name := range d.mcpHost.Servers() {
				if name == resolvedName {
					connected = true
					if listedTools, err := d.mcpHost.ListTools(ctx, resolvedName); err == nil && listedTools != nil {
						tools = listedTools
					}
					if listedRes, err := d.mcpHost.ListResources(ctx, resolvedName); err == nil && listedRes != nil {
						resources = listedRes
					}
					if listedPrompts, err := d.mcpHost.ListPrompts(ctx, resolvedName); err == nil && listedPrompts != nil {
						prompts = listedPrompts
					}
					break
				}
			}
		}
		st.mu.Lock()
		probs := make([]mcpProblemRecord, 0, len(st.mcpProblems[resolvedName]))
		probs = append(probs, st.mcpProblems[resolvedName]...)
		var signIn *mcpSignInSession
		if s, has := st.mcpSignIns[resolvedName]; has {
			cp := *s
			signIn = &cp
		}
		st.mu.Unlock()
		if !ok && !connected {
			return nil, fmt.Errorf("%w: %s", mcp.ErrServerNotFound, target)
		}
		if !ok {
			rec.Config.Name = resolvedName
		}
		id := ensureMCPServerID(&rec)
		version, serverDetail := buildMCPServerDetails(rec)
		return map[string]any{
			"id":        id,
			"version":   version,
			"name":      resolvedName,
			"connected": connected,
			"server":    serverDetail,
			"tools":     tools,
			"resources": resources,
			"prompts":   prompts,
			"problems":  probs,
			"signIn":    signIn,
			"epoch":     epoch,
		}, nil
	})

	r.Register("mcpServers.invoke", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p mcpInvokeRequest
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.invokeMCPServerOp(ctx, p)
	})

	r.Register("mcpServers.discover", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agents      []string          `json:"agents"`
			ConfigPaths map[string]string `json:"configPaths"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		agents := p.Agents
		if len(agents) == 0 {
			agents = mcp.KnownAgentConfigs
		}
		discovered := make([]map[string]any, 0)
		serverViews := make([]discoveredMcpServerDTO, 0)
		for agent, cfgPath := range p.ConfigPaths {
			canon, ok := mcp.CanonicalConfigAgent(agent)
			if !ok {
				canon = agent
			}
			servers, err := mcp.ImportAgentConfig(canon, cfgPath)
			if err != nil {
				discovered = append(discovered, map[string]any{"agent": canon, "path": cfgPath, "error": err.Error()})
				continue
			}
			own, _ := mcp.ReadAgentOwnServerNames(canon, cfgPath)
			discovered = append(discovered, map[string]any{
				"agent":    canon,
				"path":     cfgPath,
				"servers":  servers,
				"ownNames": own,
			})
			for _, srv := range servers {
				tr, detail, _ := mcpServerTransportAndDetail(srv)
				serverViews = append(serverViews, discoveredMcpServerDTO{
					Key:          canon + ":" + srv.Name + ":" + cfgPath,
					Name:         srv.Name,
					Detail:       detail,
					Transport:    tr,
					Agents:       []string{canon},
					RemovesFrom:  []string{canon},
					Files:        []string{cfgPath},
					ProjectNames: []string{},
					Movable:      true,
				})
			}
		}
		return map[string]any{
			"servers":     serverViews,
			"knownAgents": agents,
			"discovered":  discovered,
			"count":       len(discovered),
		}, nil
	})

	r.Register("mcpServers.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		configs, err := loadExtJSON(ctx, d, extKeyMCPServers, map[string]mcpServerRecord{})
		if err != nil {
			return nil, err
		}
		allowed, _ := loadExtJSON(ctx, d, extKeyMCPAgentFilesAllow, map[string]bool{})
		var live []string
		var epoch uint64
		var shared int
		if d.mcpHost != nil {
			live = d.mcpHost.Servers()
			epoch = d.mcpHost.Epoch()
			shared = d.mcpHost.SharedConnectionCount()
		}
		if live == nil {
			live = []string{}
		}
		names := make([]string, 0, len(configs))
		for name := range configs {
			names = append(names, name)
		}
		sort.Strings(names)
		views := make([]mcpServerView, 0, len(names))
		seen := make(map[string]struct{}, len(names))
		for _, name := range names {
			rec := configs[name]
			if strings.TrimSpace(rec.Config.Name) == "" {
				rec.Config.Name = name
			}
			views = append(views, buildMCPServerView(rec))
			seen[name] = struct{}{}
		}
		for _, name := range live {
			if _, ok := seen[name]; ok {
				continue
			}
			views = append(views, buildMCPServerView(mcpServerRecord{
				Config:  mcp.ServerConfig{Name: name, Transport: mcp.TransportStdio},
				Enabled: true,
			}))
		}
		return map[string]any{
			"servers":           views,
			"agentFiles":        buildMCPAgentFiles(allowed),
			"configs":           configs,
			"epoch":             epoch,
			"sharedConnections": shared,
		}, nil
	})

	r.Register("mcpServers.move", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name       string   `json:"name"`
			TargetName string   `json:"targetName"`
			Workspaces []string `json:"workspaces"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
		}
		target := extFirstNonEmpty(p.TargetName, p.Name)
		var moved mcpServerRecord
		_, err := updateExtJSON(ctx, d, st, extKeyMCPServers, map[string]mcpServerRecord{}, func(m *map[string]mcpServerRecord) error {
			src, ok := (*m)[p.Name]
			if !ok {
				return fmt.Errorf("%w: %s", mcp.ErrServerNotFound, p.Name)
			}
			moved = src
			moved.Config.Name = target
			if p.Workspaces != nil {
				moved.Workspaces = append([]string(nil), p.Workspaces...)
			}
			moved.UpdatedAt = extNowISO()
			if target != p.Name {
				delete(*m, p.Name)
			}
			(*m)[target] = moved
			return nil
		})
		if err != nil {
			return nil, err
		}
		if target != p.Name && d.mcpHost != nil {
			_ = d.mcpHost.Remove(ctx, p.Name)
		}
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.AdvanceEpoch()
		}
		return map[string]any{"ok": true, "server": moved, "epoch": epoch}, nil
	})

	r.Register("mcpServers.previewPaste", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Raw    string          `json:"raw"`
			Text   string          `json:"text"`
			JSON   string          `json:"json"`
			Config json.RawMessage `json:"config"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		raw := extFirstNonEmpty(p.Raw, p.Text, p.JSON, string(p.Config))
		if raw == "" {
			return map[string]any{"valid": false, "servers": []mcp.ServerConfig{}, "conflicts": []string{}, "errors": []string{"empty paste payload"}}, nil
		}
		candidates, parseErrs := parseMCPPasteConfigs(raw)
		existing, _ := loadExtJSON(ctx, d, extKeyMCPServers, map[string]mcpServerRecord{})
		conflicts := make([]string, 0)
		for _, c := range candidates {
			if _, ok := existing[c.Name]; ok {
				conflicts = append(conflicts, c.Name)
			}
		}
		return map[string]any{
			"valid":     len(parseErrs) == 0 && len(candidates) > 0,
			"servers":   candidates,
			"conflicts": conflicts,
			"errors":    parseErrs,
		}, nil
	})

	r.Register("mcpServers.problems", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		probs := make([]mcpProblemRecord, 0)
		if p.Name != "" {
			probs = append(probs, st.mcpProblems[p.Name]...)
		} else {
			for _, list := range st.mcpProblems {
				probs = append(probs, list...)
			}
		}
		st.mu.Unlock()
		configs, _ := loadExtJSON(ctx, d, extKeyMCPServers, map[string]mcpServerRecord{})
		for name, rec := range configs {
			if p.Name != "" && name != p.Name {
				continue
			}
			if rec.LastError != "" {
				probs = append(probs, mcpProblemRecord{
					ID:         "cfg-" + name,
					ServerName: name,
					Severity:   "error",
					Message:    rec.LastError,
					Timestamp:  rec.UpdatedAt,
				})
			}
		}
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.Epoch()
		}
		return map[string]any{"problems": probs, "count": len(probs), "epoch": epoch}, nil
	})

	r.Register("mcpServers.remove", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := extFirstNonEmpty(p.Name, p.ID)
		if target == "" {
			return nil, fmt.Errorf("%w: id or name is required", contracts.ErrInvalidParams)
		}
		removedCfg := false
		resolvedName := target
		resolvedID := target
		_, err := updateExtJSON(ctx, d, st, extKeyMCPServers, map[string]mcpServerRecord{}, func(m *map[string]mcpServerRecord) error {
			if key, rec, ok := resolveMCPServerKey(*m, target); ok {
				resolvedName = key
				resolvedID = ensureMCPServerID(&rec)
				delete(*m, key)
				removedCfg = true
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		var liveErr error
		if d.mcpHost != nil {
			liveErr = d.mcpHost.Remove(ctx, resolvedName)
		}
		if liveErr != nil && !removedCfg {
			return nil, liveErr
		}
		st.mu.Lock()
		delete(st.mcpProblems, resolvedName)
		delete(st.mcpStaleSessions, resolvedName)
		delete(st.mcpSignIns, resolvedName)
		st.mu.Unlock()
		return map[string]any{"ok": true, "name": resolvedName, "id": resolvedID, "removed": resolvedID}, nil
	})

	r.Register("mcpServers.sessions.restart", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name       string `json:"name"`
			ServerName string `json:"serverName"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := extFirstNonEmpty(p.Name, p.ServerName)
		configs, err := loadExtJSON(ctx, d, extKeyMCPServers, map[string]mcpServerRecord{})
		if err != nil {
			return nil, err
		}
		restarted := make([]string, 0)
		errs := make(map[string]string)
		names := make([]string, 0, len(configs))
		if target != "" {
			names = append(names, target)
		} else {
			for k := range configs {
				names = append(names, k)
			}
			sort.Strings(names)
		}
		for _, name := range names {
			rec, ok := configs[name]
			if !ok {
				if target != "" {
					return nil, fmt.Errorf("%w: %s", mcp.ErrServerNotFound, name)
				}
				continue
			}
			if d.mcpHost != nil {
				_ = d.mcpHost.Remove(ctx, name)
				if rec.Config.Command != "" || rec.Config.URL != "" {
					if _, rerr := d.mcpHost.RegisterAndStart(ctx, rec.Config); rerr != nil {
						errs[name] = rerr.Error()
						continue
					}
				}
			}
			st.mu.Lock()
			delete(st.mcpStaleSessions, name)
			st.mu.Unlock()
			restarted = append(restarted, name)
		}
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.AdvanceEpoch()
		}
		return map[string]any{"ok": len(errs) == 0, "restarted": restarted, "errors": errs, "epoch": epoch}, nil
	})

	r.Register("mcpServers.sessions.stale", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name       string `json:"name"`
			ServerName string `json:"serverName"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		filter := extFirstNonEmpty(p.Name, p.ServerName)
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.Epoch()
		}
		st.mu.Lock()
		stale := make([]map[string]any, 0, len(st.mcpStaleSessions))
		for name, markedEpoch := range st.mcpStaleSessions {
			if filter != "" && name != filter {
				continue
			}
			stale = append(stale, map[string]any{"name": name, "markedEpoch": markedEpoch, "currentEpoch": epoch})
		}
		st.mu.Unlock()
		return map[string]any{"stale": stale, "count": len(stale), "restartable": len(stale), "busy": 0, "epoch": epoch}, nil
	})

	r.Register("mcpServers.setAgentEnabled", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID      string `json:"id"`
			Name    string `json:"name"`
			Agent   string `json:"agent"`
			Enabled bool   `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := extFirstNonEmpty(p.Name, p.ID)
		if target == "" || strings.TrimSpace(p.Agent) == "" {
			return nil, fmt.Errorf("%w: id/name and agent are required", contracts.ErrInvalidParams)
		}
		agent := p.Agent
		if canon, ok := mcp.CanonicalConfigAgent(agent); ok {
			agent = canon
		}
		var updated mcpServerRecord
		resolvedName := target
		_, err := updateExtJSON(ctx, d, st, extKeyMCPServers, map[string]mcpServerRecord{}, func(m *map[string]mcpServerRecord) error {
			key, rec, ok := resolveMCPServerKey(*m, target)
			if !ok {
				return fmt.Errorf("%w: %s", mcp.ErrServerNotFound, target)
			}
			resolvedName = key
			if rec.AgentEnabled == nil {
				rec.AgentEnabled = make(map[string]bool)
			}
			rec.AgentEnabled[agent] = p.Enabled
			rec.UpdatedAt = extNowISO()
			ensureMCPServerID(&rec)
			(*m)[key] = rec
			updated = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.AdvanceEpoch()
			st.mu.Lock()
			st.mcpStaleSessions[resolvedName] = epoch
			st.mu.Unlock()
		}
		return map[string]any{"ok": true, "server": buildMCPServerView(updated), "agent": agent, "enabled": p.Enabled, "epoch": epoch}, nil
	})

	r.Register("mcpServers.setSharedProcess", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID      string `json:"id"`
			Name    string `json:"name"`
			Shared  *bool  `json:"shared"`
			Enabled *bool  `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := extFirstNonEmpty(p.Name, p.ID)
		if target == "" {
			return nil, fmt.Errorf("%w: id or name is required", contracts.ErrInvalidParams)
		}
		shared := false
		if p.Enabled != nil {
			shared = *p.Enabled
		} else if p.Shared != nil {
			shared = *p.Shared
		}
		var updated mcpServerRecord
		_, err := updateExtJSON(ctx, d, st, extKeyMCPServers, map[string]mcpServerRecord{}, func(m *map[string]mcpServerRecord) error {
			key, rec, ok := resolveMCPServerKey(*m, target)
			if !ok {
				return fmt.Errorf("%w: %s", mcp.ErrServerNotFound, target)
			}
			rec.Config.Shared = shared
			rec.UpdatedAt = extNowISO()
			ensureMCPServerID(&rec)
			(*m)[key] = rec
			updated = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.AdvanceEpoch()
		}
		return map[string]any{"ok": true, "server": buildMCPServerView(updated), "epoch": epoch}, nil
	})

	r.Register("mcpServers.setWorkspaces", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string          `json:"id"`
			Name       string          `json:"name"`
			Workspaces json.RawMessage `json:"workspaces"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := extFirstNonEmpty(p.Name, p.ID)
		if target == "" {
			return nil, fmt.Errorf("%w: id or name is required", contracts.ErrInvalidParams)
		}
		wsList, wsObj, _, err := parseMCPWorkspacesRaw(p.Workspaces)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid workspaces: %v", contracts.ErrInvalidParams, err)
		}
		var updated mcpServerRecord
		_, err = updateExtJSON(ctx, d, st, extKeyMCPServers, map[string]mcpServerRecord{}, func(m *map[string]mcpServerRecord) error {
			key, rec, ok := resolveMCPServerKey(*m, target)
			if !ok {
				return fmt.Errorf("%w: %s", mcp.ErrServerNotFound, target)
			}
			rec.Workspaces = append([]string(nil), wsList...)
			rec.WorkspacesObj = wsObj
			rec.UpdatedAt = extNowISO()
			ensureMCPServerID(&rec)
			(*m)[key] = rec
			updated = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.AdvanceEpoch()
		}
		return map[string]any{"ok": true, "server": buildMCPServerView(updated), "epoch": epoch}, nil
	})

	r.Register("mcpServers.signIn.start", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name    string `json:"name"`
			AuthURL string `json:"authUrl"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
		}
		now := extNowISO()
		sess := &mcpSignInSession{
			ID:         st.nextID("mcp-signin"),
			ServerName: p.Name,
			State:      "pending",
			AuthURL:    p.AuthURL,
			StartedAt:  now,
			UpdatedAt:  now,
		}
		st.mu.Lock()
		st.mcpSignIns[p.Name] = sess
		cp := *sess
		st.mu.Unlock()
		return map[string]any{"ok": true, "session": cp}, nil
	})

	r.Register("mcpServers.signIn.wait", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
			ID   string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		st.mu.Lock()
		sess := findMCPSignInLocked(st, p.Name, p.ID)
		var cp *mcpSignInSession
		if sess != nil {
			v := *sess
			cp = &v
		}
		st.mu.Unlock()
		if cp == nil {
			return map[string]any{"ok": true, "found": false, "state": "none"}, nil
		}
		return map[string]any{"ok": true, "found": true, "session": cp, "state": cp.State}, nil
	})

	r.Register("mcpServers.signIn.finish", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
			ID   string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		sess := findMCPSignInLocked(st, p.Name, p.ID)
		if sess == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: no active sign-in session", contracts.ErrInvalidState)
		}
		if sess.Cancelled {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: sign-in session cancelled", contracts.ErrInvalidState)
		}
		sess.State = "completed"
		sess.UpdatedAt = extNowISO()
		cp := *sess
		st.mu.Unlock()
		return map[string]any{"ok": true, "session": cp}, nil
	})

	r.Register("mcpServers.signIn.cancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
			ID   string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		sess := findMCPSignInLocked(st, p.Name, p.ID)
		if sess == nil {
			st.mu.Unlock()
			return map[string]any{"ok": true, "cancelled": false}, nil
		}
		sess.Cancelled = true
		sess.State = "cancelled"
		sess.UpdatedAt = extNowISO()
		cp := *sess
		st.mu.Unlock()
		return map[string]any{"ok": true, "cancelled": true, "session": cp}, nil
	})

	r.Register("mcpServers.signOut", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		delete(st.mcpSignIns, p.Name)
		st.mu.Unlock()
		return map[string]any{"ok": true, "name": p.Name}, nil
	})

	r.Register("mcpServers.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string            `json:"id"`
			Name       string            `json:"name"`
			Config     json.RawMessage   `json:"config"`
			Transport  string            `json:"transport"`
			Command    *string           `json:"command"`
			Args       []string          `json:"args"`
			Env        map[string]string `json:"env"`
			Dir        *string           `json:"dir"`
			URL        *string           `json:"url"`
			Headers    map[string]string `json:"headers"`
			Shared     *bool             `json:"shared"`
			Disabled   *bool             `json:"disabled"`
			Workspaces json.RawMessage   `json:"workspaces"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := extFirstNonEmpty(p.Name, p.ID)
		if target == "" {
			return nil, fmt.Errorf("%w: id or name is required", contracts.ErrInvalidParams)
		}
		wsList, wsObj, hasWS, err := parseMCPWorkspacesRaw(p.Workspaces)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid workspaces: %v", contracts.ErrInvalidParams, err)
		}
		var updated mcpServerRecord
		_, err = updateExtJSON(ctx, d, st, extKeyMCPServers, map[string]mcpServerRecord{}, func(m *map[string]mcpServerRecord) error {
			key, rec, ok := resolveMCPServerKey(*m, target)
			if !ok {
				return fmt.Errorf("%w: %s", mcp.ErrServerNotFound, target)
			}
			ensureMCPServerID(&rec)
			if len(p.Config) > 0 && string(p.Config) != "null" {
				cfg, cfgErr := parseMCPBotToolInput(p.Config, &rec.Config)
				if cfgErr != nil {
					return fmt.Errorf("%w: %v", contracts.ErrInvalidParams, cfgErr)
				}
				rec.Config = cfg
			}
			if p.Transport != "" {
				rec.Config.Transport = p.Transport
			}
			if p.Command != nil {
				rec.Config.Command = *p.Command
			}
			if p.Args != nil {
				rec.Config.Args = append([]string(nil), p.Args...)
			}
			if p.Env != nil {
				rec.Config.Env = p.Env
			}
			if p.Dir != nil {
				rec.Config.Dir = *p.Dir
			}
			if p.URL != nil {
				rec.Config.URL = *p.URL
			}
			if p.Headers != nil {
				rec.Config.Headers = p.Headers
			}
			if p.Shared != nil {
				rec.Config.Shared = *p.Shared
			}
			if p.Disabled != nil {
				rec.Config.Disabled = *p.Disabled
				rec.Enabled = !*p.Disabled
			}
			if hasWS {
				rec.Workspaces = append([]string(nil), wsList...)
				rec.WorkspacesObj = wsObj
			}
			rec.UpdatedAt = extNowISO()
			newKey := rec.Config.Name
			if strings.TrimSpace(newKey) == "" {
				newKey = key
				rec.Config.Name = key
			}
			if newKey != key {
				delete(*m, key)
			}
			(*m)[newKey] = rec
			updated = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		var epoch uint64
		if d.mcpHost != nil {
			epoch = d.mcpHost.AdvanceEpoch()
		}
		return map[string]any{"ok": true, "server": buildMCPServerView(updated), "epoch": epoch}, nil
	})
}

func findMCPSignInLocked(st *remoteExtState, name, id string) *mcpSignInSession {
	if name != "" {
		if s, ok := st.mcpSignIns[name]; ok {
			return s
		}
	}
	if id != "" {
		for _, s := range st.mcpSignIns {
			if s.ID == id {
				return s
			}
		}
	}
	return nil
}

func parseMCPPasteConfigs(raw string) ([]mcp.ServerConfig, []string) {
	var single mcp.ServerConfig
	if err := json.Unmarshal([]byte(raw), &single); err == nil && strings.TrimSpace(single.Name) != "" {
		return []mcp.ServerConfig{single}, nil
	}
	var wrapper struct {
		MCPServers map[string]mcp.ServerConfig `json:"mcpServers"`
	}
	if err := json.Unmarshal([]byte(raw), &wrapper); err == nil && len(wrapper.MCPServers) > 0 {
		keys := make([]string, 0, len(wrapper.MCPServers))
		for k := range wrapper.MCPServers {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]mcp.ServerConfig, 0, len(keys))
		for _, k := range keys {
			c := wrapper.MCPServers[k]
			if c.Name == "" {
				c.Name = k
			}
			out = append(out, c)
		}
		return out, nil
	}
	var list []mcp.ServerConfig
	if err := json.Unmarshal([]byte(raw), &list); err == nil && len(list) > 0 {
		return list, nil
	}
	return []mcp.ServerConfig{}, []string{"invalid MCP JSON configuration"}
}

// ============================================================================
// 3. skills (18 methods)
// ============================================================================

func (d *Daemon) registerExtSkillsFacades(r *rpc.Router) {
	st := d.extState()

	skillsRoot := func() string {
		return filepath.Join(d.cfg.DataRoot, "skills")
	}

	r.Register("skills.autoUpdateBundledOrca", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Enabled *bool `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		enabled := true
		if p.Enabled != nil {
			enabled = *p.Enabled
		}
		saved, err := updateExtJSON(ctx, d, st, extKeySkillsBundled, bundledOrcaSkillState{}, func(s *bundledOrcaSkillState) error {
			s.AutoUpdate = enabled
			s.UpdatedAt = extNowISO()
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "autoUpdate": saved.AutoUpdate, "updatedAt": saved.UpdatedAt}, nil
	})

	r.Register("skills.beginUpload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name       string `json:"name"`
			Filename   string `json:"filename"`
			TotalBytes int64  `json:"totalBytes"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Name != "" && !skills.ValidateSkillName(p.Name) {
			return nil, fmt.Errorf("%w: invalid skill name %q", skills.ErrInvalidSkill, p.Name)
		}
		if p.TotalBytes > skills.DefaultMaxTotalBytes {
			return nil, fmt.Errorf("%w: totalBytes %d exceeds limit %d", skills.ErrArchiveLimitExceeded, p.TotalBytes, skills.DefaultMaxTotalBytes)
		}
		uploadDir := filepath.Join(d.cfg.DataRoot, "skill-uploads")
		if err := os.MkdirAll(uploadDir, 0o700); err != nil {
			return nil, err
		}
		id := st.nextID("skill-up")
		ext := ".zip"
		if strings.HasSuffix(strings.ToLower(p.Filename), ".tar.gz") || strings.HasSuffix(strings.ToLower(p.Filename), ".tgz") {
			ext = ".tar.gz"
		}
		tempPath := filepath.Join(uploadDir, id+ext)
		f, err := os.OpenFile(tempPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, err
		}
		_ = f.Close()
		sess := &skillUploadSession{
			ID:         id,
			Name:       p.Name,
			Filename:   p.Filename,
			TempPath:   tempPath,
			TotalBytes: p.TotalBytes,
			CreatedAt:  extNowISO(),
		}
		st.mu.Lock()
		st.skillUploads[id] = sess
		cp := *sess
		st.mu.Unlock()
		return map[string]any{"ok": true, "upload": cp, "uploadId": id}, nil
	})

	r.Register("skills.uploadChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID string `json:"uploadId"`
			Data     string `json:"data"`
			Base64   string `json:"base64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.UploadID) == "" {
			return nil, fmt.Errorf("%w: uploadId is required", contracts.ErrInvalidParams)
		}
		encoded := extFirstNonEmpty(p.Base64, p.Data)
		chunk, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid base64 chunk: %v", contracts.ErrInvalidParams, err)
		}
		st.mu.Lock()
		sess, ok := st.skillUploads[p.UploadID]
		if !ok || sess.Cancelled || sess.Committed {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: upload %q not active", contracts.ErrInvalidState, p.UploadID)
		}
		if sess.BytesReceived+int64(len(chunk)) > skills.DefaultMaxTotalBytes {
			st.mu.Unlock()
			return nil, skills.ErrArchiveLimitExceeded
		}
		tempPath := sess.TempPath
		st.mu.Unlock()

		f, err := os.OpenFile(tempPath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, err
		}
		n, werr := f.Write(chunk)
		cerr := f.Close()
		if werr != nil {
			return nil, werr
		}
		if cerr != nil {
			return nil, cerr
		}

		st.mu.Lock()
		sess.BytesReceived += int64(n)
		sess.ChunkCount++
		bytesRec := sess.BytesReceived
		chunks := sess.ChunkCount
		st.mu.Unlock()
		return map[string]any{"ok": true, "uploadId": p.UploadID, "bytesReceived": bytesRec, "chunkCount": chunks}, nil
	})

	r.Register("skills.commitUpload", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID  string `json:"uploadId"`
			Overwrite bool   `json:"overwrite"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.UploadID) == "" {
			return nil, fmt.Errorf("%w: uploadId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		sess, ok := st.skillUploads[p.UploadID]
		if !ok || sess.Cancelled || sess.Committed {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: upload %q not active", contracts.ErrInvalidState, p.UploadID)
		}
		tempPath := sess.TempPath
		sess.Committed = true
		st.mu.Unlock()
		defer func() { _ = os.Remove(tempPath) }()

		if d.skillManager == nil {
			return nil, fmt.Errorf("%w: skill manager unavailable", contracts.ErrUnavailable)
		}
		rec, err := d.skillManager.InstallFromArchive(ctx, tempPath, p.Overwrite)
		if err != nil {
			return nil, err
		}
		if err := d.recordManagedSkill(ctx, st, rec); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "uploadId": p.UploadID, "skill": rec}, nil
	})

	r.Register("skills.cancelUpload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID string `json:"uploadId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.UploadID) == "" {
			return nil, fmt.Errorf("%w: uploadId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		sess, ok := st.skillUploads[p.UploadID]
		var tempPath string
		if ok {
			sess.Cancelled = true
			tempPath = sess.TempPath
			delete(st.skillUploads, p.UploadID)
		}
		st.mu.Unlock()
		if tempPath != "" {
			_ = os.Remove(tempPath)
		}
		return map[string]any{"ok": true, "uploadId": p.UploadID, "cancelled": ok}, nil
	})

	r.Register("skills.cancelInstall", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		cancelled := false
		st.mu.Lock()
		for k, prog := range st.skillProgress {
			if (p.ID != "" && k == p.ID) || (p.Name != "" && prog.Name == p.Name) {
				prog.Cancelled = true
				prog.State = "cancelled"
				prog.UpdatedAt = extNowISO()
				cancelled = true
			}
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "cancelled": cancelled}, nil
	})

	r.Register("skills.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
		}
		if err := d.skillManager.Delete(ctx, p.Name); err != nil {
			return nil, err
		}
		_, _ = updateExtJSON(ctx, d, st, extKeySkillsManaged, map[string]managedSkillRecord{}, func(m *map[string]managedSkillRecord) error {
			delete(*m, p.Name)
			return nil
		})
		return map[string]any{"ok": true, "name": p.Name}, nil
	})

	r.Register("skills.discover", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Roots       []string `json:"roots"`
			ArchivePath string   `json:"archivePath"`
			Names       []string `json:"names"`
			SourceKinds []string `json:"sourceKinds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		type skillRootSpec struct {
			path        string
			label       string
			sourceKind  string
			providers   []string
			alwaysExist bool
		}
		var (
			recs          []skills.SkillRecord
			recMeta       []skillRootSpec
			sources       []map[string]any
			err           error
		)
		kindFilter := make(map[string]struct{}, len(p.SourceKinds))
		for _, k := range p.SourceKinds {
			if norm := strings.ToLower(strings.TrimSpace(k)); norm != "" {
				kindFilter[norm] = struct{}{}
			}
		}
		nameFilter := make(map[string]struct{}, len(p.Names))
		for _, n := range p.Names {
			if norm := strings.ToLower(strings.TrimSpace(n)); norm != "" {
				nameFilter[norm] = struct{}{}
			}
		}
		if p.ArchivePath != "" {
			recs, err = skills.DiscoverArchive(p.ArchivePath, skills.ArchiveLimits{})
			recMeta = make([]skillRootSpec, len(recs))
			for i := range recs {
				recMeta[i] = skillRootSpec{
					label:      "Home",
					sourceKind: "home",
					providers:  []string{"agent-skills", "claude", "codex", "micropi", "pi"},
				}
			}
			sources = []map[string]any{}
		} else {
			var rootSpecs []skillRootSpec
			if len(p.Roots) > 0 {
				rootSpecs = make([]skillRootSpec, 0, len(p.Roots))
				for _, root := range p.Roots {
					rootSpecs = append(rootSpecs, skillRootSpec{
						path:        root,
						label:       "Home",
						sourceKind:  "home",
						providers:   []string{"agent-skills", "claude", "codex"},
						alwaysExist: true,
					})
				}
			} else {
				rootSpecs = append(rootSpecs, skillRootSpec{
					path:        skillsRoot(),
					label:       "Home",
					sourceKind:  "home",
					providers:   []string{"agent-skills", "claude", "codex", "micropi", "pi"},
					alwaysExist: true,
				})
				if home, homeErr := os.UserHomeDir(); homeErr == nil && home != "" {
					userRoots := []skillRootSpec{
						{
							path:       filepath.Join(home, ".micropi", "agent", "skills"),
							label:      "µPi",
							sourceKind: "home",
							providers:  []string{"micropi", "pi"},
						},
						{
							path:       filepath.Join(home, ".pi", "agent", "skills"),
							label:      "Pi",
							sourceKind: "home",
							providers:  []string{"pi"},
						},
						{
							path:       filepath.Join(home, ".claude", "skills"),
							label:      "Claude",
							sourceKind: "home",
							providers:  []string{"claude"},
						},
						{
							path:       filepath.Join(home, ".agents", "skills"),
							label:      "Shared",
							sourceKind: "home",
							providers:  []string{"agent-skills", "claude", "codex", "micropi", "pi"},
						},
					}
					for _, spec := range userRoots {
						absRoot, absErr := filepath.Abs(spec.path)
						if absErr != nil {
							continue
						}
						if fi, statErr := os.Stat(absRoot); statErr == nil && fi.IsDir() {
							spec.path = absRoot
							rootSpecs = append(rootSpecs, spec)
						}
					}
				}
			}
			sources = make([]map[string]any, 0, len(rootSpecs))
			_, includeHome := kindFilter["home"]
			seenRoots := make(map[string]struct{}, len(rootSpecs))
			for _, spec := range rootSpecs {
				if strings.TrimSpace(spec.path) == "" {
					continue
				}
				absRoot, absErr := filepath.Abs(spec.path)
				if absErr != nil {
					continue
				}
				if _, dup := seenRoots[absRoot]; dup {
					continue
				}
				seenRoots[absRoot] = struct{}{}
				_, statErr := os.Stat(absRoot)
				if !spec.alwaysExist && statErr != nil {
					continue
				}
				spec.path = absRoot
				if len(kindFilter) == 0 || includeHome {
					sources = append(sources, map[string]any{
						"id":         spec.sourceKind + ":" + absRoot,
						"label":      spec.label,
						"path":       absRoot,
						"sourceKind": spec.sourceKind,
						"providers":  spec.providers,
						"owner":      nil,
						"exists":     statErr == nil,
					})
				}
				foundRecs, discoverErr := skills.DiscoverLocal([]string{absRoot})
				if discoverErr != nil {
					err = discoverErr
					break
				}
				for _, r := range foundRecs {
					recs = append(recs, r)
					recMeta = append(recMeta, spec)
				}
			}
		}
		if err != nil {
			return nil, err
		}
		type discoveredSkillDTO struct {
			ID            string               `json:"id"`
			Name          string               `json:"name"`
			Description   *string              `json:"description"`
			Providers     []string             `json:"providers"`
			SourceKind    string               `json:"sourceKind"`
			SourceLabel   string               `json:"sourceLabel"`
			RootPath      string               `json:"rootPath"`
			DirectoryPath string               `json:"directoryPath"`
			SkillFilePath string               `json:"skillFilePath"`
			Installed     bool                 `json:"installed"`
			UpdatedAt     *int64               `json:"updatedAt"`
			Metadata      skills.SkillMetadata `json:"metadata"`
			Source        string               `json:"source"`
			RootDir       string               `json:"rootDir,omitempty"`
			Path          string               `json:"path"`
			Digest        string               `json:"digest,omitempty"`
		}
		out := make([]discoveredSkillDTO, 0, len(recs))
		seenSkills := make(map[string]struct{}, len(recs))
		for i, rec := range recs {
			spec := recMeta[i]
			sourceKind := spec.sourceKind
			if sourceKind == "" {
				sourceKind = "home"
			}
			sourceLabel := spec.label
			if sourceLabel == "" {
				sourceLabel = "Home"
			}
			if rec.Source == "bundle" {
				sourceKind = "bundled"
				sourceLabel = "Bundled"
			}
			if len(kindFilter) > 0 {
				if _, ok := kindFilter[sourceKind]; !ok {
					continue
				}
			}
			name := rec.Metadata.Name
			dirPath := rec.Path
			if len(nameFilter) > 0 {
				_, matchName := nameFilter[strings.ToLower(strings.TrimSpace(name))]
				_, matchBase := nameFilter[strings.ToLower(strings.TrimSpace(filepath.Base(dirPath)))]
				if !matchName && !matchBase {
					continue
				}
			}
			rootPath := rec.RootDir
			if rootPath == "" && dirPath != "" {
				rootPath = filepath.Dir(dirPath)
			}
			dedupKey := filepath.Clean(rootPath) + "\x00" + strings.ToLower(strings.TrimSpace(name))
			if _, dup := seenSkills[dedupKey]; dup {
				continue
			}
			seenSkills[dedupKey] = struct{}{}
			skillFilePath := ""
			var updatedAt *int64
			if sourceKind != "bundled" && dirPath != "" {
				skillFilePath = filepath.Join(dirPath, skills.SkillFilename)
				if fi, statErr := os.Stat(skillFilePath); statErr == nil {
					ms := fi.ModTime().UnixMilli()
					updatedAt = &ms
				}
			}
			var desc *string
			if d := strings.TrimSpace(rec.Metadata.Description); d != "" {
				desc = &d
			}
			provs := spec.providers
			if len(provs) == 0 {
				provs = []string{"agent-skills", "claude", "codex"}
			}
			out = append(out, discoveredSkillDTO{
				ID:            sourceKind + ":" + name + ":" + dirPath,
				Name:          name,
				Description:   desc,
				Providers:     provs,
				SourceKind:    sourceKind,
				SourceLabel:   sourceLabel,
				RootPath:      rootPath,
				DirectoryPath: dirPath,
				SkillFilePath: skillFilePath,
				Installed:     true,
				UpdatedAt:     updatedAt,
				Metadata:      rec.Metadata,
				Source:        rec.Source,
				RootDir:       rec.RootDir,
				Path:          rec.Path,
				Digest:        rec.Digest,
			})
		}
		return map[string]any{
			"skills":    out,
			"sources":   sources,
			"scannedAt": time.Now().UnixMilli(),
			"count":     len(out),
		}, nil
	})

	r.Register("skills.planBundledOrca", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Scope       string   `json:"scope"`
			TargetRoots []string `json:"targetRoots"`
			Names       []string `json:"names"`
			Force       []string `json:"force"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		scope := "global"
		if strings.TrimSpace(p.Scope) == "workspace" {
			scope = "workspace"
		}
		names, err := normalizeBundledSkillNames(p.Names, true)
		if err != nil {
			return nil, err
		}
		type bundledSkillPlanEntry struct {
			Name   string           `json:"name"`
			Digest string           `json:"digest"`
			Ops    []map[string]any `json:"ops"`
		}
		root := skillsRoot()
		entries := make([]bundledSkillPlanEntry, 0, len(names))
		for _, name := range names {
			skillDir := filepath.Join(root, name)
			skillMDPath := filepath.Join(skillDir, "SKILL.md")
			sourceBytes := loadBundledSkillContent(name)
			digest := sha256HexLF(sourceBytes)

			var op map[string]any
			if installedBytes, readErr := os.ReadFile(skillMDPath); readErr == nil {
				installedDigest := sha256HexLF(installedBytes)
				op = map[string]any{
					"kind":   "keep",
					"path":   skillDir,
					"role":   "shared",
					"agents": []string{},
					"observed": map[string]any{
						"kind":        "folder",
						"entries":     []string{"SKILL.md:file"},
						"skillDigest": installedDigest,
					},
					"cleanup": []any{},
				}
			} else if errors.Is(readErr, os.ErrNotExist) {
				op = map[string]any{
					"kind":     "write",
					"path":     skillDir,
					"role":     "shared",
					"agents":   []string{},
					"observed": map[string]any{"kind": "absent"},
					"content":  "files",
					"cleanup":  []any{},
				}
			} else {
				op = map[string]any{
					"kind":     "leave",
					"path":     skillDir,
					"role":     "shared",
					"agents":   []string{},
					"observed": map[string]any{"kind": "unreadable"},
					"reason":   "unreadable",
					"cleanup":  []any{},
				}
			}
			entries = append(entries, bundledSkillPlanEntry{
				Name:   name,
				Digest: digest,
				Ops:    []map[string]any{op},
			})
		}
		canonical, _ := json.Marshal(entries)
		planSum := sha256.Sum256(canonical)
		planDigest := hex.EncodeToString(planSum[:])
		homeDir, _ := os.UserHomeDir()
		targets := p.TargetRoots
		if targets == nil {
			targets = []string{}
		}
		planID := st.nextID("skill-plan")
		bState, _ := updateExtJSON(ctx, d, st, extKeySkillsBundled, bundledOrcaSkillState{}, func(s *bundledOrcaSkillState) error {
			s.LastPlanID = planID
			s.UpdatedAt = extNowISO()
			return nil
		})
		return map[string]any{
			"scope":         scope,
			"homeDirectory": homeDir,
			"skills":        entries,
			"planDigest":    planDigest,
			"planId":        planID,
			"targets":       targets,
			"autoUpdate":    bState.AutoUpdate,
			"actions":       []any{},
		}, nil
	})

	r.Register("skills.executeBundledOrca", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PlanID      string   `json:"planId"`
			PlanDigest  string   `json:"planDigest"`
			Scope       string   `json:"scope"`
			TargetRoots []string `json:"targetRoots"`
			Request     struct {
				Names []string `json:"names"`
				Force []string `json:"force"`
			} `json:"request"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		scope := "global"
		if strings.TrimSpace(p.Scope) == "workspace" {
			scope = "workspace"
		}
		names, err := normalizeBundledSkillNames(p.Request.Names, false)
		if err != nil {
			return nil, err
		}
		if len(p.TargetRoots) > 0 && d.skillManager != nil {
			if err := d.skillManager.SyncTargets(ctx, p.TargetRoots); err != nil {
				return nil, err
			}
		}
		forceSet := make(map[string]struct{}, len(p.Request.Force))
		for _, f := range p.Request.Force {
			if trimmed := strings.TrimSpace(f); trimmed != "" {
				forceSet[trimmed] = struct{}{}
			}
		}
		root := skillsRoot()
		outcomes := make([]map[string]any, 0, len(names))
		for _, name := range names {
			skillDir := filepath.Join(root, name)
			skillMDPath := filepath.Join(skillDir, "SKILL.md")
			_, forcedByPath := forceSet[skillDir]
			_, forcedByName := forceSet[name]
			forced := forcedByPath || forcedByName
			if _, statErr := os.Stat(skillMDPath); statErr == nil && !forced {
				outcomes = append(outcomes, map[string]any{
					"name":   name,
					"status": "ran",
					"ops": []map[string]any{{
						"path":             skillDir,
						"kind":             "keep",
						"status":           "done",
						"currentConfirmed": true,
					}},
				})
				continue
			}
			if mkErr := os.MkdirAll(skillDir, 0o755); mkErr != nil {
				outcomes = append(outcomes, map[string]any{
					"name":   name,
					"status": "ran",
					"ops": []map[string]any{{
						"path":   skillDir,
						"kind":   "write",
						"status": "failed",
						"error":  mkErr.Error(),
					}},
				})
				continue
			}
			content := loadBundledSkillContent(name)
			if writeErr := os.WriteFile(skillMDPath, content, 0o644); writeErr != nil {
				outcomes = append(outcomes, map[string]any{
					"name":   name,
					"status": "ran",
					"ops": []map[string]any{{
						"path":   skillDir,
						"kind":   "write",
						"status": "failed",
						"error":  writeErr.Error(),
					}},
				})
				continue
			}
			outcomes = append(outcomes, map[string]any{
				"name":   name,
				"status": "ran",
				"ops": []map[string]any{{
					"path":           skillDir,
					"kind":           "write",
					"status":         "done",
					"contentApplied": true,
				}},
			})
		}
		_, _ = updateExtJSON(ctx, d, st, extKeySkillsBundled, bundledOrcaSkillState{}, func(s *bundledOrcaSkillState) error {
			if p.PlanID != "" {
				s.LastPlanID = p.PlanID
			}
			s.LastExecutedAt = extNowISO()
			s.UpdatedAt = s.LastExecutedAt
			return nil
		})
		needsRecovery := false
		if d.skillJournal != nil {
			needsRecovery = d.skillJournal.NeedsRecovery()
		}
		targets := p.TargetRoots
		if targets == nil {
			targets = []string{}
		}
		return map[string]any{
			"ok":            true,
			"scope":         scope,
			"skills":        outcomes,
			"planId":        p.PlanID,
			"planDigest":    p.PlanDigest,
			"syncedTargets": targets,
			"needsRecovery": needsRecovery,
		}, nil
	})

	r.Register("skills.getInstallProgress", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		items := make([]skillInstallProgress, 0, len(st.skillProgress))
		for k, prog := range st.skillProgress {
			if p.ID != "" && k != p.ID {
				continue
			}
			if p.Name != "" && prog.Name != p.Name {
				continue
			}
			items = append(items, *prog)
		}
		st.mu.Unlock()
		return map[string]any{"progress": items, "count": len(items)}, nil
	})

	r.Register("skills.install", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SrcDir      string `json:"srcDir"`
			ArchivePath string `json:"archivePath"`
			Overwrite   bool   `json:"overwrite"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.SrcDir == "" && p.ArchivePath == "" {
			return nil, fmt.Errorf("%w: srcDir or archivePath is required", contracts.ErrInvalidParams)
		}
		if d.skillManager == nil {
			return nil, fmt.Errorf("%w: skill manager unavailable", contracts.ErrUnavailable)
		}
		progID := st.nextID("skill-inst")
		st.mu.Lock()
		st.skillProgress[progID] = &skillInstallProgress{ID: progID, State: "installing", Percent: 10, UpdatedAt: extNowISO()}
		st.mu.Unlock()
		var (
			rec skills.SkillRecord
			err error
		)
		if p.ArchivePath != "" {
			rec, err = d.skillManager.InstallFromArchive(ctx, p.ArchivePath, p.Overwrite)
		} else {
			rec, err = d.skillManager.Install(ctx, p.SrcDir, p.Overwrite)
		}
		st.mu.Lock()
		if err != nil {
			st.skillProgress[progID] = &skillInstallProgress{ID: progID, State: "failed", Message: err.Error(), UpdatedAt: extNowISO()}
			st.mu.Unlock()
			return nil, err
		}
		st.skillProgress[progID] = &skillInstallProgress{ID: progID, Name: rec.Metadata.Name, State: "completed", Percent: 100, UpdatedAt: extNowISO()}
		st.mu.Unlock()
		if err := d.recordManagedSkill(ctx, st, rec); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": progID, "skill": rec}, nil
	})

	r.Register("skills.installBundle", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ArchivePath string   `json:"archivePath"`
			SrcDirs     []string `json:"srcDirs"`
			Overwrite   bool     `json:"overwrite"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ArchivePath == "" && len(p.SrcDirs) == 0 {
			return nil, fmt.Errorf("%w: archivePath or srcDirs is required", contracts.ErrInvalidParams)
		}
		if d.skillManager == nil {
			return nil, fmt.Errorf("%w: skill manager unavailable", contracts.ErrUnavailable)
		}
		installed := make([]skills.SkillRecord, 0)
		errs := make([]string, 0)
		if p.ArchivePath != "" {
			rec, err := d.skillManager.InstallFromArchive(ctx, p.ArchivePath, p.Overwrite)
			if err != nil {
				errs = append(errs, err.Error())
			} else {
				installed = append(installed, rec)
				_ = d.recordManagedSkill(ctx, st, rec)
			}
		}
		for _, dir := range p.SrcDirs {
			rec, err := d.skillManager.Install(ctx, dir, p.Overwrite)
			if err != nil {
				errs = append(errs, err.Error())
				continue
			}
			installed = append(installed, rec)
			_ = d.recordManagedSkill(ctx, st, rec)
		}
		return map[string]any{"ok": len(errs) == 0, "installed": installed, "errors": errs}, nil
	})

	r.Register("skills.listManagedInstalls", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		managed, err := loadExtJSON(ctx, d, extKeySkillsManaged, map[string]managedSkillRecord{})
		if err != nil {
			return nil, err
		}
		list := make([]managedSkillRecord, 0, len(managed))
		for _, rec := range managed {
			list = append(list, rec)
		}
		sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
		local, _ := skills.DiscoverLocal([]string{skillsRoot()})
		if local == nil {
			local = []skills.SkillRecord{}
		}
		needsRecovery := false
		var pending any
		if d.skillJournal != nil {
			needsRecovery = d.skillJournal.NeedsRecovery()
			pending = d.skillJournal.Pending()
		}
		return map[string]any{
			"needsRecovery": needsRecovery,
			"pendingOp":     pending,
			"skills":        list,
			"discovered":    local,
		}, nil
	})

	r.Register("skills.previewDelete", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if !skills.ValidateSkillName(p.Name) {
			return nil, fmt.Errorf("%w: invalid skill name %q", skills.ErrInvalidSkill, p.Name)
		}
		dir := filepath.Join(skillsRoot(), p.Name)
		entries, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			return map[string]any{"name": p.Name, "exists": false, "path": dir, "files": []string{}}, nil
		}
		if err != nil {
			return nil, err
		}
		files := make([]string, 0, len(entries))
		for _, e := range entries {
			files = append(files, e.Name())
		}
		return map[string]any{"name": p.Name, "exists": true, "path": dir, "files": files}, nil
	})

	r.Register("skills.previewInstall", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SrcDir      string `json:"srcDir"`
			ArchivePath string `json:"archivePath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.SrcDir == "" && p.ArchivePath == "" {
			return nil, fmt.Errorf("%w: srcDir or archivePath is required", contracts.ErrInvalidParams)
		}
		var (
			found []skills.SkillRecord
			err   error
		)
		if p.ArchivePath != "" {
			found, err = skills.DiscoverArchive(p.ArchivePath, skills.ArchiveLimits{})
		} else {
			found, err = skills.DiscoverLocal([]string{p.SrcDir})
		}
		if err != nil {
			return nil, err
		}
		managed, _ := loadExtJSON(ctx, d, extKeySkillsManaged, map[string]managedSkillRecord{})
		conflicts := make([]string, 0)
		for _, s := range found {
			if _, exists := managed[s.Metadata.Name]; exists {
				conflicts = append(conflicts, s.Metadata.Name)
			}
		}
		return map[string]any{"valid": len(found) > 0, "skills": found, "conflicts": conflicts}, nil
	})

	r.Register("skills.removeInstall", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("%w: name is required", contracts.ErrInvalidParams)
		}
		if err := d.skillManager.Remove(ctx, p.Name); err != nil {
			return nil, err
		}
		_, _ = updateExtJSON(ctx, d, st, extKeySkillsManaged, map[string]managedSkillRecord{}, func(m *map[string]managedSkillRecord) error {
			delete(*m, p.Name)
			return nil
		})
		return map[string]any{"ok": true, "name": p.Name}, nil
	})

	r.Register("skills.share", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Name       string `json:"name"`
			OutputPath string `json:"outputPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if !skills.ValidateSkillName(p.Name) {
			return nil, fmt.Errorf("%w: invalid skill name %q", skills.ErrInvalidSkill, p.Name)
		}
		srcDir := filepath.Join(skillsRoot(), p.Name)
		if info, err := os.Stat(srcDir); err != nil || !info.IsDir() {
			return nil, fmt.Errorf("%w: skill %q not installed", skills.ErrSkillNotFound, p.Name)
		}
		outPath := p.OutputPath
		if outPath == "" {
			shareDir := filepath.Join(d.cfg.DataRoot, "skill-shares")
			if err := os.MkdirAll(shareDir, 0o700); err != nil {
				return nil, err
			}
			outPath = filepath.Join(shareDir, p.Name+".zip")
		}
		if err := skills.CreateZip(srcDir, outPath); err != nil {
			return nil, err
		}
		info, err := os.Stat(outPath)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "name": p.Name, "archivePath": outPath, "size": info.Size()}, nil
	})
}

func (d *Daemon) recordManagedSkill(ctx context.Context, st *remoteExtState, rec skills.SkillRecord) error {
	_, err := updateExtJSON(ctx, d, st, extKeySkillsManaged, map[string]managedSkillRecord{}, func(m *map[string]managedSkillRecord) error {
		if *m == nil {
			*m = make(map[string]managedSkillRecord)
		}
		(*m)[rec.Metadata.Name] = managedSkillRecord{
			Name:        rec.Metadata.Name,
			Source:      rec.Source,
			Path:        rec.Path,
			Digest:      rec.Digest,
			Metadata:    rec.Metadata,
			InstalledAt: extNowISO(),
		}
		return nil
	})
	return err
}

// ============================================================================
// 4. ssh (10 methods)
// ============================================================================

func (d *Daemon) registerExtSSHFacades(r *rpc.Router) {
	st := d.extState()

	targetStatus := func(id string) transport.HostConnStatus {
		if d.hostMgr == nil {
			return transport.HostStatusDisconnected
		}
		if s, ok := d.hostMgr.Status(id); ok {
			return s
		}
		return transport.HostStatusDisconnected
	}

	r.Register("ssh.addTarget", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var wrapper struct {
			Target *sshTargetRecord `json:"target"`
			sshTargetRecord
		}
		if err := decodeParams(params, &wrapper); err != nil {
			return nil, err
		}
		p := wrapper.sshTargetRecord
		if wrapper.Target != nil {
			p = *wrapper.Target
		}
		if strings.TrimSpace(p.Host) == "" {
			return nil, fmt.Errorf("%w: host is required", contracts.ErrInvalidParams)
		}
		if p.ID == "" {
			p.ID = st.nextID("ssh")
		}
		if p.Label == "" {
			p.Label = p.Host
		}
		if p.Port <= 0 {
			p.Port = 22
		}
		user := sshTargetUsername(p)
		p.User = user
		p.Username = user
		if p.Source == "" {
			p.Source = "manual"
		}
		if p.Generation == 0 {
			p.Generation = 1
		}
		now := extNowISO()
		p.CreatedAt = now
		p.UpdatedAt = now
		_, err := updateExtJSON(ctx, d, st, extKeySSHTargets, map[string]sshTargetRecord{}, func(m *map[string]sshTargetRecord) error {
			if *m == nil {
				*m = make(map[string]sshTargetRecord)
			}
			(*m)[p.ID] = p
			return nil
		})
		if err != nil {
			return nil, err
		}
		if d.hostMgr != nil {
			d.hostMgr.SetStatus(p.ID, transport.HostStatusDisconnected, nil)
		}
		return map[string]any{
			"ok":              true,
			"target":          d.sshTargetDTO(p),
			"repoReadoptions": []any{},
			"status":          targetStatus(p.ID),
		}, nil
	})

	r.Register("ssh.browseDir", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TargetID string `json:"targetId"`
			HostID   string `json:"hostId"`
			Path     string `json:"path"`
			DirPath  string `json:"dirPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.TargetID, p.HostID)
		if id == "" {
			return nil, fmt.Errorf("%w: targetId is required", contracts.ErrInvalidParams)
		}
		dir := extFirstNonEmpty(p.DirPath, p.Path, "~")
		// Upstream web UI passes dirPath; auto-connect if needed when dirPath is used,
		// while keeping strict requireConnected when called with legacy `path` only and disconnected.
		requireConnected := p.DirPath == ""
		resolvedPath, entries, err := d.sshBrowseDir(ctx, id, dir, requireConnected)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"targetId":     id,
			"path":         resolvedPath,
			"resolvedPath": resolvedPath,
			"pathFlavor":   "posix",
			"entries":      entries,
		}, nil
	})

	r.Register("ssh.connect", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TargetID       string `json:"targetId"`
			ID             string `json:"id"`
			Host           string `json:"host"`
			Port           int    `json:"port"`
			User           string `json:"user"`
			Username       string `json:"username"`
			IdentityFile   string `json:"identityFile"`
			KnownHostsFile string `json:"knownHostsFile"`
			TimeoutMs      int    `json:"timeoutMs"`
			Automatic      bool   `json:"automatic"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.TargetID, p.ID)
		timeout := 10 * time.Second
		if p.TimeoutMs > 0 {
			timeout = time.Duration(p.TimeoutMs) * time.Millisecond
		}
		client, _, gen, err := d.sshConnectTarget(
			ctx,
			id,
			p.Host,
			p.Port,
			extFirstNonEmpty(p.Username, p.User),
			p.IdentityFile,
			p.KnownHostsFile,
			timeout,
		)
		if err != nil {
			return nil, err
		}
		if id == "" {
			port := p.Port
			if port <= 0 {
				port = 22
			}
			id = fmt.Sprintf("%s:%d", p.Host, port)
		}
		probe, probeErr := client.ProbeRemoteOrcad(ctx, "", "")
		resp := map[string]any{
			"ok":         true,
			"targetId":   id,
			"status":     targetStatus(id),
			"generation": gen,
			"state":      d.sshConnectionStateDTO(id),
			"orcadProbe": probe,
		}
		if probeErr != nil {
			resp["orcadProbeError"] = probeErr.Error()
		}
		return resp, nil
	})

	r.Register("ssh.disconnect", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TargetID string `json:"targetId"`
			ID       string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.TargetID, p.ID)
		if id == "" {
			return nil, fmt.Errorf("%w: targetId is required", contracts.ErrInvalidParams)
		}
		closed := d.disconnectSSHTarget(st, id)
		return map[string]any{
			"ok":       true,
			"targetId": id,
			"closed":   closed,
			"status":   targetStatus(id),
			"state":    d.sshConnectionStateDTO(id),
		}, nil
	})

	r.Register("ssh.getState", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TargetID string `json:"targetId"`
			ID       string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		targets, err := loadExtJSON(ctx, d, extKeySSHTargets, map[string]sshTargetRecord{})
		if err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.TargetID, p.ID)
		if id != "" {
			rec, ok := targets[id]
			var state any
			if ok {
				state = d.sshConnectionStateDTO(id)
			}
			return map[string]any{
				"targetId": id,
				"found":    ok,
				"target":   rec,
				"status":   targetStatus(id),
				"state":    state,
			}, nil
		}
		states := make([]map[string]any, 0, len(targets))
		connected := 0
		for tid, rec := range targets {
			status := targetStatus(tid)
			if status == transport.HostStatusConnected {
				connected++
			}
			stDTO := d.sshConnectionStateDTO(tid)
			stDTO["label"] = rec.Label
			stDTO["host"] = rec.Host
			states = append(states, stDTO)
		}
		sort.Slice(states, func(i, j int) bool { return states[i]["targetId"].(string) < states[j]["targetId"].(string) })
		return map[string]any{"states": states, "count": len(states), "connected": connected}, nil
	})

	listTargets := func(ctx context.Context) ([]map[string]any, error) {
		targets, err := loadExtJSON(ctx, d, extKeySSHTargets, map[string]sshTargetRecord{})
		if err != nil {
			return nil, err
		}
		out := make([]map[string]any, 0, len(targets))
		for _, rec := range targets {
			out = append(out, d.sshTargetDTO(rec))
		}
		sort.Slice(out, func(i, j int) bool { return out[i]["id"].(string) < out[j]["id"].(string) })
		return out, nil
	}

	r.Register("ssh.listTargets", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		items, err := listTargets(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"targets": items, "count": len(items)}, nil
	})

	r.Register("ssh.listEditableTargets", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		items, err := listTargets(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"targets": items, "count": len(items)}, nil
	})

	r.Register("ssh.listTargetSummaries", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		targets, err := loadExtJSON(ctx, d, extKeySSHTargets, map[string]sshTargetRecord{})
		if err != nil {
			return nil, err
		}
		summaries := make([]map[string]any, 0, len(targets))
		for _, rec := range targets {
			summaries = append(summaries, d.sshTargetSummaryDTO(rec))
		}
		sort.Slice(summaries, func(i, j int) bool { return summaries[i]["id"].(string) < summaries[j]["id"].(string) })
		return map[string]any{"targets": summaries, "count": len(summaries)}, nil
	})

	r.Register("ssh.listRemovedTargetLabels", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		labels := d.loadSSHRemovedLabelsMap(ctx)
		return map[string]any{"labels": labels, "count": len(labels)}, nil
	})

	r.Register("ssh.removeTarget", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TargetID string `json:"targetId"`
			ID       string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.TargetID, p.ID)
		if id == "" {
			return nil, fmt.Errorf("%w: targetId is required", contracts.ErrInvalidParams)
		}
		var removedLabel string
		removed := false
		_, err := updateExtJSON(ctx, d, st, extKeySSHTargets, map[string]sshTargetRecord{}, func(m *map[string]sshTargetRecord) error {
			if rec, ok := (*m)[id]; ok {
				removedLabel = rec.Label
				delete(*m, id)
				removed = true
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if removedLabel != "" {
			removedMap := d.loadSSHRemovedLabelsMap(ctx)
			removedMap[id] = removedLabel
			_ = saveExtJSON(ctx, d, extKeySSHRemovedLabels, removedMap)
		}
		d.disconnectSSHTarget(st, id)
		return map[string]any{"ok": true, "targetId": id, "removed": removed}, nil
	})

	r.Register("ssh.updateTarget", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID             string   `json:"id"`
			TargetID       string   `json:"targetId"`
			Label          *string  `json:"label"`
			ConfigHost     *string  `json:"configHost"`
			Host           *string  `json:"host"`
			Port           *int     `json:"port"`
			User           *string  `json:"user"`
			Username       *string  `json:"username"`
			IdentityFile   *string  `json:"identityFile"`
			KnownHostsFile *string  `json:"knownHostsFile"`
			JumpHost       *string  `json:"jumpHost"`
			Tags           []string `json:"tags"`
			Target         *struct {
				Label          *string  `json:"label"`
				ConfigHost     *string  `json:"configHost"`
				Host           *string  `json:"host"`
				Port           *int     `json:"port"`
				User           *string  `json:"user"`
				Username       *string  `json:"username"`
				IdentityFile   *string  `json:"identityFile"`
				KnownHostsFile *string  `json:"knownHostsFile"`
				JumpHost       *string  `json:"jumpHost"`
				Tags           []string `json:"tags"`
			} `json:"target"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.TargetID, p.ID)
		if id == "" {
			return nil, fmt.Errorf("%w: targetId is required", contracts.ErrInvalidParams)
		}
		if p.Target != nil {
			if p.Target.Label != nil {
				p.Label = p.Target.Label
			}
			if p.Target.ConfigHost != nil {
				p.ConfigHost = p.Target.ConfigHost
			}
			if p.Target.Host != nil {
				p.Host = p.Target.Host
			}
			if p.Target.Port != nil {
				p.Port = p.Target.Port
			}
			if p.Target.Username != nil {
				p.Username = p.Target.Username
			}
			if p.Target.User != nil {
				p.User = p.Target.User
			}
			if p.Target.IdentityFile != nil {
				p.IdentityFile = p.Target.IdentityFile
			}
			if p.Target.KnownHostsFile != nil {
				p.KnownHostsFile = p.Target.KnownHostsFile
			}
			if p.Target.JumpHost != nil {
				p.JumpHost = p.Target.JumpHost
			}
			if p.Target.Tags != nil {
				p.Tags = p.Target.Tags
			}
		}
		var updated sshTargetRecord
		_, err := updateExtJSON(ctx, d, st, extKeySSHTargets, map[string]sshTargetRecord{}, func(m *map[string]sshTargetRecord) error {
			rec, ok := (*m)[id]
			if !ok {
				return fmt.Errorf("%w: ssh target %q not found", contracts.ErrInvalidParams, id)
			}
			if p.Label != nil {
				rec.Label = *p.Label
			}
			if p.ConfigHost != nil {
				rec.ConfigHost = *p.ConfigHost
			}
			if p.Host != nil && strings.TrimSpace(*p.Host) != "" {
				rec.Host = *p.Host
			}
			if p.Port != nil && *p.Port > 0 {
				rec.Port = *p.Port
			}
			if p.Username != nil {
				rec.Username = *p.Username
				rec.User = *p.Username
			} else if p.User != nil {
				rec.User = *p.User
				rec.Username = *p.User
			}
			if p.IdentityFile != nil {
				rec.IdentityFile = *p.IdentityFile
			}
			if p.KnownHostsFile != nil {
				rec.KnownHostsFile = *p.KnownHostsFile
			}
			if p.JumpHost != nil {
				rec.JumpHost = *p.JumpHost
			}
			if p.Tags != nil {
				rec.Tags = append([]string(nil), p.Tags...)
			}
			rec.UpdatedAt = extNowISO()
			(*m)[id] = rec
			updated = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "target": d.sshTargetDTO(updated)}, nil
	})
}

func extShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}

// ============================================================================
// 5. orcad (8 methods)
// ============================================================================

func (d *Daemon) registerExtOrcadFacades(r *rpc.Router) {
	st := d.extState()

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
		var phase any = "none"
		var epoch uint64
		if d.store != nil {
			phase = d.store.Cutover().Phase()
			epoch = d.store.Cutover().Epoch()
		}
		st.mu.Lock()
		var active *migrationStage
		if st.activeMigrationID != "" {
			if m, ok := st.migrations[st.activeMigrationID]; ok {
				cp := *m
				active = &cp
			}
		}
		st.mu.Unlock()
		return map[string]any{
			"phase":  phase,
			"epoch":  epoch,
			"active": active,
		}, nil
	})

	r.Register("orcad.migration.stageCatalog", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string          `json:"id"`
			Ref      string          `json:"ref"`
			Epoch    uint64          `json:"epoch"`
			Metadata json.RawMessage `json:"metadata"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.ID, st.nextID("mig"))
		epoch := p.Epoch
		if epoch == 0 && d.store != nil {
			epoch = d.store.Cutover().Epoch()
		}
		m := &migrationStage{
			ID:        id,
			Ref:       p.Ref,
			Phase:     "staged",
			Epoch:     epoch,
			Blobs:     make(map[string]int64),
			Metadata:  p.Metadata,
			UpdatedAt: extNowISO(),
		}
		st.mu.Lock()
		st.migrations[id] = m
		st.activeMigrationID = id
		cp := *m
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": id, "migration": cp}, nil
	})

	r.Register("orcad.migration.stageSnapshotChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			Data   string `json:"data"`
			Base64 string `json:"base64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rawLen := int64(len(p.Data))
		if p.Base64 != "" {
			b, err := base64.StdEncoding.DecodeString(p.Base64)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid base64: %v", contracts.ErrInvalidParams, err)
			}
			rawLen = int64(len(b))
		}
		st.mu.Lock()
		id := extFirstNonEmpty(p.ID, st.activeMigrationID)
		m, ok := st.migrations[id]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: migration %q not staged", contracts.ErrInvalidState, id)
		}
		m.SnapshotChunks++
		m.SnapshotBytes += rawLen
		m.UpdatedAt = extNowISO()
		chunks, nbytes := m.SnapshotChunks, m.SnapshotBytes
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": id, "snapshotChunks": chunks, "snapshotBytes": nbytes}, nil
	})

	r.Register("orcad.migration.stageBlobChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			BlobID string `json:"blobId"`
			Data   string `json:"data"`
			Base64 string `json:"base64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rawLen := int64(len(p.Data))
		if p.Base64 != "" {
			b, err := base64.StdEncoding.DecodeString(p.Base64)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid base64: %v", contracts.ErrInvalidParams, err)
			}
			rawLen = int64(len(b))
		}
		st.mu.Lock()
		id := extFirstNonEmpty(p.ID, st.activeMigrationID)
		m, ok := st.migrations[id]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: migration %q not staged", contracts.ErrInvalidState, id)
		}
		m.BlobChunks++
		m.BlobBytes += rawLen
		if p.BlobID != "" {
			if m.Blobs == nil {
				m.Blobs = make(map[string]int64)
			}
			m.Blobs[p.BlobID] += rawLen
		}
		m.UpdatedAt = extNowISO()
		chunks, nbytes := m.BlobChunks, m.BlobBytes
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": id, "blobId": p.BlobID, "blobChunks": chunks, "blobBytes": nbytes}, nil
	})

	r.Register("orcad.migration.commitCatalog", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		id := extFirstNonEmpty(p.ID, st.activeMigrationID)
		m, ok := st.migrations[id]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: migration %q not staged", contracts.ErrInvalidState, id)
		}
		m.Phase = "committed"
		m.UpdatedAt = extNowISO()
		cp := *m
		if st.activeMigrationID == id {
			st.activeMigrationID = ""
		}
		st.mu.Unlock()
		if err := saveExtJSON(ctx, d, extKeyOrcadLastMigration, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": id, "phase": "committed", "epoch": cp.Epoch}, nil
	})

	r.Register("orcad.migration.abortCatalog", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			Reason string `json:"reason"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		id := extFirstNonEmpty(p.ID, st.activeMigrationID)
		m, ok := st.migrations[id]
		if !ok {
			st.mu.Unlock()
			return map[string]any{"ok": true, "id": id, "aborted": false, "phase": "none"}, nil
		}
		m.Phase = "aborted"
		m.Reason = p.Reason
		m.UpdatedAt = extNowISO()
		if st.activeMigrationID == id {
			st.activeMigrationID = ""
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": id, "aborted": true, "phase": "aborted"}, nil
	})

	r.Register("orcad.migration.abortCatalogByReference", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Ref    string `json:"ref"`
			Reason string `json:"reason"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Ref) == "" {
			return nil, fmt.Errorf("%w: ref is required", contracts.ErrInvalidParams)
		}
		aborted := 0
		st.mu.Lock()
		for id, m := range st.migrations {
			if m.Ref == p.Ref && m.Phase == "staged" {
				m.Phase = "aborted"
				m.Reason = p.Reason
				m.UpdatedAt = extNowISO()
				if st.activeMigrationID == id {
					st.activeMigrationID = ""
				}
				aborted++
			}
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "ref": p.Ref, "aborted": aborted}, nil
	})
}

// ============================================================================
// 6. host (8 methods)
// ============================================================================

func (d *Daemon) registerExtHostFacades(r *rpc.Router) {
	st := d.extState()

	r.Register("host.platform", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"os": runtime.GOOS, "arch": runtime.GOARCH, "hostId": d.cfg.HostID}, nil
	})
	r.Register("host.pwsh.isAvailable", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return runtime.GOOS == "windows", nil
	})
	r.Register("host.gitBash.isAvailable", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return runtime.GOOS == "windows", nil
	})
	r.Register("host.wsl.isAvailable", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return false, nil
	})
	r.Register("host.wsl.listDistros", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return []string{}, nil
	})
	r.Register("host.peerDesktops", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"peers": []any{}, "relayConnected": d.RelayConnected()}, nil
	})
	r.Register("host.declareAccount", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AccountID   string `json:"accountId"`
			Provider    string `json:"provider"`
			DisplayName string `json:"displayName"`
			Email       string `json:"email"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.AccountID) == "" {
			return nil, fmt.Errorf("%w: accountId is required", contracts.ErrInvalidParams)
		}
		rec := declaredAccountRecord{
			AccountID:   p.AccountID,
			Provider:    p.Provider,
			DisplayName: p.DisplayName,
			Email:       p.Email,
			DeclaredAt:  extNowISO(),
		}
		_, err := updateExtJSON(ctx, d, st, extKeyHostAccounts, map[string]declaredAccountRecord{}, func(m *map[string]declaredAccountRecord) error {
			if *m == nil {
				*m = make(map[string]declaredAccountRecord)
			}
			(*m)[rec.AccountID] = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "account": rec}, nil
	})
	r.Register("host.declareClient", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ClientID     string   `json:"clientId"`
			Name         string   `json:"name"`
			Version      string   `json:"version"`
			Platform     string   `json:"platform"`
			Capabilities []string `json:"capabilities"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		cid := extCallClientKey(call, p.ClientID)
		rec := declaredClientRecord{
			ClientID:     cid,
			Name:         p.Name,
			Version:      p.Version,
			Platform:     p.Platform,
			Capabilities: append([]string(nil), p.Capabilities...),
			DeclaredAt:   extNowISO(),
		}
		_, err := updateExtJSON(ctx, d, st, extKeyHostClients, map[string]declaredClientRecord{}, func(m *map[string]declaredClientRecord) error {
			if *m == nil {
				*m = make(map[string]declaredClientRecord)
			}
			(*m)[cid] = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		if p.Capabilities != nil {
			cp := append([]string(nil), p.Capabilities...)
			d.clientCapsMu.Lock()
			d.clientCaps[cid] = cp
			d.clientCapsMu.Unlock()
		}
		return map[string]any{"ok": true, "client": rec}, nil
	})
}

// ============================================================================
// 7. managedServer (7 methods)
// ============================================================================

func (d *Daemon) registerExtManagedServerFacades(r *rpc.Router) {
	st := d.extState()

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
		if err := d.ManagedStopAsync(ctx, p.ReceiptID); err != nil {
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

	r.Register("managedServer.forget", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ServerID  string `json:"serverId"`
			ReceiptID string `json:"receiptId"`
			Reason    string `json:"reason"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		fid := extFirstNonEmpty(p.ServerID, p.ReceiptID, d.cfg.HostID)
		saved, err := updateExtJSON(ctx, d, st, extKeyManagedServerState, managedServerStateRecord{}, func(s *managedServerStateRecord) error {
			s.Forgotten = true
			s.ForgottenID = fid
			s.Reason = p.Reason
			return nil
		})
		if err != nil {
			return nil, err
		}
		d.publishExtEvent("managedServer.forgotten", map[string]any{"serverId": fid, "reason": p.Reason})
		return map[string]any{"ok": true, "serverId": fid, "state": saved}, nil
	})

	r.Register("managedServer.recover", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		reconciled := make([]string, 0)
		if d.skillJournal != nil && d.skillJournal.NeedsRecovery() {
			if err := d.skillJournal.Reconcile(ctx); err != nil {
				return nil, err
			}
			reconciled = append(reconciled, "skillJournal")
		}
		if d.store != nil && d.store.NeedsReconciliation() {
			if err := d.store.ReconcileFromDisk(ctx); err != nil {
				return nil, err
			}
			reconciled = append(reconciled, "store")
		}
		saved, err := updateExtJSON(ctx, d, st, extKeyManagedServerState, managedServerStateRecord{}, func(s *managedServerStateRecord) error {
			s.Forgotten = false
			s.LastRecoveryAt = extNowISO()
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "reconciled": reconciled, "state": saved, "health": d.Health()}, nil
	})

	r.Register("managedServer.rollback", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TargetVersion string `json:"targetVersion"`
			Reason        string `json:"reason"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		saved, err := updateExtJSON(ctx, d, st, extKeyManagedServerState, managedServerStateRecord{}, func(s *managedServerStateRecord) error {
			s.TargetVersion = p.TargetVersion
			s.Reason = p.Reason
			s.LastRollbackAt = extNowISO()
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":             true,
			"currentVersion": d.cfg.AppVersion,
			"targetVersion":  p.TargetVersion,
			"status":         "rollback_recorded",
			"state":          saved,
		}, nil
	})

	r.Register("managedServer.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TargetVersion string `json:"targetVersion"`
			Channel       string `json:"channel"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		saved, err := updateExtJSON(ctx, d, st, extKeyManagedServerState, managedServerStateRecord{}, func(s *managedServerStateRecord) error {
			s.TargetVersion = p.TargetVersion
			s.Channel = extFirstNonEmpty(p.Channel, "stable")
			s.LastUpdateAt = extNowISO()
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":             true,
			"currentVersion": d.cfg.AppVersion,
			"targetVersion":  p.TargetVersion,
			"channel":        saved.Channel,
			"status":         "up_to_date",
			"phase":          "current",
			"state":          saved,
		}, nil
	})
}

// ============================================================================
// 8. managedRuntime (4 methods)
// ============================================================================

func (d *Daemon) registerExtManagedRuntimeFacades(r *rpc.Router) {
	st := d.extState()

	r.Register("managedRuntime.install", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID      string `json:"id"`
			Name    string `json:"name"`
			Version string `json:"version"`
			Kind    string `json:"kind"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.ID, p.Name)
		if id == "" {
			return nil, fmt.Errorf("%w: id or name is required", contracts.ErrInvalidParams)
		}
		rec := managedRuntimeRecord{
			ID:        id,
			Name:      extFirstNonEmpty(p.Name, id),
			Version:   p.Version,
			Kind:      p.Kind,
			Status:    "installed",
			UpdatedAt: extNowISO(),
		}
		_, err := updateExtJSON(ctx, d, st, extKeyManagedRuntimes, map[string]managedRuntimeRecord{}, func(m *map[string]managedRuntimeRecord) error {
			if *m == nil {
				*m = make(map[string]managedRuntimeRecord)
			}
			(*m)[id] = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		d.publishExtEvent("managedRuntime.installed", rec)
		return map[string]any{"ok": true, "runtime": rec}, nil
	})

	r.Register("managedRuntime.cancel", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.ID, p.Name)
		if id == "" {
			return nil, fmt.Errorf("%w: id or name is required", contracts.ErrInvalidParams)
		}
		_, err := updateExtJSON(ctx, d, st, extKeyManagedRuntimes, map[string]managedRuntimeRecord{}, func(m *map[string]managedRuntimeRecord) error {
			if rec, ok := (*m)[id]; ok {
				rec.Status = "cancelled"
				rec.UpdatedAt = extNowISO()
				(*m)[id] = rec
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": id, "status": "cancelled"}, nil
	})

	r.Register("managedRuntime.remove", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.ID, p.Name)
		if id == "" {
			return nil, fmt.Errorf("%w: id or name is required", contracts.ErrInvalidParams)
		}
		removed := false
		_, err := updateExtJSON(ctx, d, st, extKeyManagedRuntimes, map[string]managedRuntimeRecord{}, func(m *map[string]managedRuntimeRecord) error {
			if _, ok := (*m)[id]; ok {
				delete(*m, id)
				removed = true
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": id, "removed": removed}, nil
	})

	r.Register("managedRuntime.subscribe", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			ClientID string `json:"clientId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sub := managedRuntimeSub{
			SubscriptionID: st.nextID("mr-sub"),
			ClientID:       extCallClientKey(call, p.ClientID),
			RuntimeID:      p.ID,
			CreatedAt:      extNowISO(),
		}
		st.mu.Lock()
		st.runtimeSubs[sub.SubscriptionID] = sub
		st.mu.Unlock()
		items, err := loadExtJSON(ctx, d, extKeyManagedRuntimes, map[string]managedRuntimeRecord{})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "subscriptionId": sub.SubscriptionID, "runtimes": items}, nil
	})
}

// ============================================================================
// 9. runtime (6 methods)
// ============================================================================

func (d *Daemon) registerExtRuntimeFacades(r *rpc.Router) {
	st := d.extState()

	r.Register("runtime.automaticWork.status", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"enabled": true, "state": d.lifecycleState()}, nil
	})

	r.Register("runtime.automaticWork.resume", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Reason string `json:"reason"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.publishExtEvent("runtime.automaticWork.resumed", map[string]any{"reason": p.Reason, "state": d.lifecycleState()})
		return map[string]any{"ok": true, "enabled": true, "state": d.lifecycleState()}, nil
	})

	r.Register("runtime.clientCapabilities.update", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Capabilities []string `json:"capabilities"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := extCallClientKey(call, "")
		cp := make([]string, len(p.Capabilities))
		copy(cp, p.Capabilities)
		d.clientCapsMu.Lock()
		d.clientCaps[key] = cp
		d.clientCapsMu.Unlock()
		return map[string]any{"ok": true, "capabilities": cp}, nil
	})

	r.Register("runtime.clientEvents.claimLegacyJournalRetirement", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ClaimID  string `json:"claimId"`
			ClientID string `json:"clientId"`
			Source   string `json:"source"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		cid := extCallClientKey(call, p.ClientID)
		claimID := extFirstNonEmpty(p.ClaimID, "legacy-"+cid)
		var claim legacyJournalClaim
		alreadyClaimed := false
		_, err := updateExtJSON(ctx, d, st, extKeyLegacyJournalClaims, map[string]legacyJournalClaim{}, func(m *map[string]legacyJournalClaim) error {
			if *m == nil {
				*m = make(map[string]legacyJournalClaim)
			}
			if prev, ok := (*m)[claimID]; ok {
				claim = prev
				alreadyClaimed = true
				return nil
			}
			claim = legacyJournalClaim{
				ClaimID:   claimID,
				ClientID:  cid,
				Source:    p.Source,
				ClaimedAt: extNowISO(),
			}
			(*m)[claimID] = claim
			return nil
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "claimed": true, "alreadyClaimed": alreadyClaimed, "claim": claim}, nil
	})

	r.Register("runtime.clientEvents.subscribe", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ClientID string   `json:"clientId"`
			Topics   []string `json:"topics"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		topics := make([]string, 0, len(p.Topics))
		topicFilter := make(map[string]struct{}, len(p.Topics))
		for _, rawTopic := range p.Topics {
			t := strings.TrimSpace(rawTopic)
			if t == "" {
				continue
			}
			topics = append(topics, t)
			topicFilter[t] = struct{}{}
		}
		subID := st.nextID("ce-sub")
		sub := clientEventSub{
			SubscriptionID: subID,
			ClientID:       extCallClientKey(call, p.ClientID),
			Topics:         topics,
			CreatedAt:      extNowISO(),
		}
		var (
			evCh   <-chan DaemonEvent
			unsub  func()
			subCtx context.Context
			cancel context.CancelFunc
		)
		if evBus := d.getEvents(); call.Emit != nil && evBus != nil {
			evCh, unsub = evBus.Subscribe(128)
			subCtx, cancel = context.WithCancel(d.LiveContext())
			sub.cancel = cancel
			sub.unsub = unsub
		}
		st.mu.Lock()
		st.clientEventSubs[sub.SubscriptionID] = sub
		st.mu.Unlock()
		if evCh != nil {
			emit := call.Emit
			go func() {
				defer func() {
					unsub()
					cancel()
					st.mu.Lock()
					delete(st.clientEventSubs, subID)
					st.mu.Unlock()
				}()
				for {
					select {
					case <-subCtx.Done():
						return
					case ev, ok := <-evCh:
						if !ok {
							return
						}
						payload, matched := mapDaemonEventToClientEvent(ev, topicFilter)
						if !matched {
							continue
						}
						if !emit(payload) {
							return
						}
					}
				}
			}()
		}
		return map[string]any{
			"type":           "ready",
			"active":         true,
			"ok":             true,
			"subscriptionId": sub.SubscriptionID,
			"topics":         sub.Topics,
		}, nil
	})

	r.Register("runtime.clientEvents.unsubscribe", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
			ClientID       string `json:"clientId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var toStop []clientEventSub
		st.mu.Lock()
		if p.SubscriptionID != "" {
			if sub, ok := st.clientEventSubs[p.SubscriptionID]; ok {
				delete(st.clientEventSubs, p.SubscriptionID)
				toStop = append(toStop, sub)
			}
		} else {
			cid := extCallClientKey(call, p.ClientID)
			for id, sub := range st.clientEventSubs {
				if sub.ClientID == cid {
					delete(st.clientEventSubs, id)
					toStop = append(toStop, sub)
				}
			}
		}
		st.mu.Unlock()
		for _, sub := range toStop {
			if sub.cancel != nil {
				sub.cancel()
			}
			if sub.unsub != nil {
				sub.unsub()
			}
		}
		return map[string]any{"ok": true, "removed": len(toStop)}, nil
	})
}

// ============================================================================
// 10. runtimeEnvironment (1 method)
// ============================================================================

func (d *Daemon) registerExtRuntimeEnvironmentFacades(r *rpc.Router) {
	r.Register("runtimeEnvironment.wakeRecipeVm", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			VMID     string `json:"vmId"`
			DeviceID string `json:"deviceId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := extFirstNonEmpty(p.ID, p.VMID)
		if id == "" {
			return nil, fmt.Errorf("%w: id or vmId is required", contracts.ErrInvalidParams)
		}
		if d.ephemeralVMs == nil {
			return nil, fmt.Errorf("%w: ephemeral VM manager unavailable", contracts.ErrUnavailable)
		}
		deviceID := extFirstNonEmpty(p.DeviceID, call.DeviceID)
		rec, err := d.ephemeralVMs.Resume(ctx, id, deviceID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "vm": rec, "asleep": d.ephemeralVMs.IsAsleep(id)}, nil
	})
}

// ============================================================================
// 11. environment (1 method)
// ============================================================================

func (d *Daemon) registerExtEnvironmentFacades(r *rpc.Router) {
	r.Register("environment.doctor", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		health := d.Health()
		checks := []map[string]any{
			{"name": "daemon", "ok": health.State == StateReady, "detail": string(health.State)},
			{"name": "sqlite", "ok": d.store != nil && !health.WALResetUnsafe, "detail": health.SQLiteVersion},
			{"name": "skillJournal", "ok": !health.SkillNeedsRecovery, "detail": fmt.Sprintf("needsRecovery=%v", health.SkillNeedsRecovery)},
			{"name": "reconciliation", "ok": !health.NeedsReconciliation, "detail": fmt.Sprintf("needsReconciliation=%v", health.NeedsReconciliation)},
		}
		if d.store != nil {
			if sv, err := d.store.SchemaVersion(ctx); err == nil {
				checks = append(checks, map[string]any{"name": "schema", "ok": sv > 0, "detail": fmt.Sprintf("v%d", sv)})
			}
		}
		var agents any = []any{}
		if d.agentRegistry != nil {
			agents = d.agentRegistry.DetectAllCLI()
		}
		var relayEpoch uint64
		if d.relayEpochs != nil {
			relayEpoch = d.relayEpochs.Current()
		}
		healthy := health.State == StateReady && !health.SkillNeedsRecovery && !health.NeedsReconciliation
		return map[string]any{
			"healthy":    healthy,
			"checks":     checks,
			"health":     health,
			"platform":   map[string]any{"os": runtime.GOOS, "arch": runtime.GOARCH, "hostId": d.cfg.HostID},
			"dataRoot":   d.cfg.DataRoot,
			"socketPath": d.cfg.SocketPath,
			"relayEpoch": relayEpoch,
			"agents":     agents,
		}, nil
	})
}

// ============================================================================
// 12. mobileWeb (5 methods)
// ============================================================================

func (d *Daemon) registerExtMobileWebFacades(r *rpc.Router) {
	readBundleSlice := func(rel string, start, end int64, brotli bool) (map[string]any, error) {
		if strings.TrimSpace(d.cfg.WebRoot) == "" {
			return map[string]any{"available": false, "data": "", "bytes": 0, "total": 0}, nil
		}
		if strings.TrimSpace(rel) == "" {
			rel = "index.html"
		}
		if brotli && !strings.HasSuffix(rel, ".br") {
			rel += ".br"
		}
		safe, err := fs.ResolveSafePath(d.cfg.WebRoot, rel)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
		}
		f, err := os.Open(safe)
		if errors.Is(err, os.ErrNotExist) {
			return map[string]any{"available": false, "path": rel, "data": "", "bytes": 0, "total": 0}, nil
		}
		if err != nil {
			return nil, err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return nil, err
		}
		total := info.Size()
		if start < 0 {
			start = 0
		}
		if start > total {
			start = total
		}
		if end <= 0 || end > total {
			end = total
		}
		if end < start {
			end = start
		}
		length := end - start
		if length > maxBundleReadBytes {
			length = maxBundleReadBytes
			end = start + length
		}
		buf := make([]byte, length)
		if length > 0 {
			if _, err := f.ReadAt(buf, start); err != nil && !errors.Is(err, io.EOF) {
				return nil, err
			}
		}
		resp := map[string]any{
			"available": true,
			"path":      rel,
			"start":     start,
			"end":       end,
			"total":     total,
			"bytes":     len(buf),
			"data":      base64.StdEncoding.EncodeToString(buf),
		}
		if brotli {
			resp["encoding"] = "br"
		}
		return resp, nil
	}

	r.Register("mobileWeb.bundle.manifest", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if strings.TrimSpace(d.cfg.WebRoot) == "" {
			return map[string]any{"available": false, "version": d.cfg.AppVersion, "files": []any{}, "totalBytes": 0}, nil
		}
		files := make([]map[string]any, 0)
		var totalBytes int64
		err := filepath.WalkDir(d.cfg.WebRoot, func(path string, de os.DirEntry, werr error) error {
			if werr != nil || de.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(d.cfg.WebRoot, path)
			if err != nil {
				return nil
			}
			info, err := de.Info()
			if err != nil {
				return nil
			}
			totalBytes += info.Size()
			sum := ""
			if data, rerr := extReadFileBounded(path, maxBundleReadBytes); rerr == nil {
				h := sha256.Sum256(data)
				sum = hex.EncodeToString(h[:])
			}
			files = append(files, map[string]any{"path": filepath.ToSlash(rel), "size": info.Size(), "sha256": sum})
			return nil
		})
		if err != nil {
			return map[string]any{"available": false, "version": d.cfg.AppVersion, "files": []any{}, "totalBytes": 0}, nil
		}
		return map[string]any{"available": true, "version": d.cfg.AppVersion, "files": files, "totalBytes": totalBytes}, nil
	})

	r.Register("mobileWeb.bundle.chunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Path   string `json:"path"`
			File   string `json:"file"`
			Offset int64  `json:"offset"`
			Length int64  `json:"length"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		end := int64(0)
		if p.Length > 0 {
			end = p.Offset + p.Length
		}
		return readBundleSlice(extFirstNonEmpty(p.Path, p.File), p.Offset, end, false)
	})

	r.Register("mobileWeb.bundle.range", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Path  string `json:"path"`
			File  string `json:"file"`
			Start int64  `json:"start"`
			End   int64  `json:"end"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return readBundleSlice(extFirstNonEmpty(p.Path, p.File), p.Start, p.End, false)
	})

	r.Register("mobileWeb.bundle.brotliRange", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Path  string `json:"path"`
			File  string `json:"file"`
			Start int64  `json:"start"`
			End   int64  `json:"end"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return readBundleSlice(extFirstNonEmpty(p.Path, p.File), p.Start, p.End, true)
	})

	r.Register("mobileWeb.bundle.localeCatalog", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Locale string `json:"locale"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		locale := extFirstNonEmpty(p.Locale, "en")
		if strings.TrimSpace(d.cfg.WebRoot) == "" {
			return map[string]any{"available": false, "locale": locale, "messages": map[string]string{}}, nil
		}
		rel := filepath.ToSlash(filepath.Join("locales", locale+".json"))
		safe, err := fs.ResolveSafePath(d.cfg.WebRoot, rel)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
		}
		data, err := extReadFileBounded(safe, maxBundleReadBytes)
		if errors.Is(err, os.ErrNotExist) {
			return map[string]any{"available": false, "locale": locale, "messages": map[string]string{}}, nil
		}
		if err != nil {
			return nil, err
		}
		var msgs map[string]any
		if err := json.Unmarshal(data, &msgs); err != nil {
			return nil, fmt.Errorf("%w: invalid locale catalog: %v", contracts.ErrInvalidState, err)
		}
		return map[string]any{"available": true, "locale": locale, "messages": msgs}, nil
	})
}

// ============================================================================
// 13. mobileRelay (4 methods)
// ============================================================================

func (d *Daemon) registerExtMobileRelayFacades(r *rpc.Router) {
	st := d.extState()

	relayMeta := func() map[string]any {
		meta := map[string]any{
			"connected": d.RelayConnected(),
		}
		if d.relayEpochs != nil {
			meta["epoch"] = d.relayEpochs.Current()
		}
		if d.relayCursor != nil {
			meta["cursor"] = d.relayCursor.Snapshot()
		}
		if d.relayQueue != nil {
			meta["queueLen"] = d.relayQueue.Len()
		}
		if d.cloudRelay != nil {
			meta["cohort"] = d.cloudRelay.Cohort()
		}
		return meta
	}

	r.Register("mobileRelay.hosts.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		hosts := []map[string]any{
			{
				"id":     d.cfg.HostID,
				"label":  "local",
				"local":  true,
				"status": transport.HostStatusConnected,
			},
		}
		targets, err := loadExtJSON(ctx, d, extKeySSHTargets, map[string]sshTargetRecord{})
		if err != nil {
			return nil, err
		}
		for id, rec := range targets {
			status := transport.HostStatusDisconnected
			if d.hostMgr != nil {
				if s, ok := d.hostMgr.Status(id); ok {
					status = s
				}
			}
			hosts = append(hosts, map[string]any{
				"id":     id,
				"label":  rec.Label,
				"host":   rec.Host,
				"local":  false,
				"status": status,
			})
		}
		resp := relayMeta()
		resp["hosts"] = hosts
		resp["count"] = len(hosts)
		return resp, nil
	})

	r.Register("mobileRelay.hosts.unwatchRows", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID   string   `json:"hostId"`
			Instance string   `json:"instance"`
			RelayID  string   `json:"relayId"`
			RowIDs   []string `json:"rowIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := extFirstNonEmpty(p.HostID, p.Instance, d.cfg.HostID)
		unwatched := 0
		st.mu.Lock()
		if rows, ok := st.relayWatches[key]; ok {
			if len(p.RowIDs) == 0 {
				unwatched = len(rows)
				delete(st.relayWatches, key)
			} else {
				for _, rid := range p.RowIDs {
					if _, exists := rows[rid]; exists {
						delete(rows, rid)
						unwatched++
					}
				}
			}
		}
		st.mu.Unlock()
		var epoch uint64
		if d.relayEpochs != nil {
			epoch = d.relayEpochs.Bump(p.Instance, p.RelayID)
		}
		return map[string]any{"ok": true, "hostId": key, "unwatched": unwatched, "epoch": epoch}, nil
	})

	r.Register("mobileRelay.hosts.worktrees", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string `json:"hostId"`
			RepoID string `json:"repoId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var rows any = []any{}
		if d.store != nil {
			wts, err := d.store.ListWorktrees(ctx, p.RepoID)
			if err != nil {
				return nil, err
			}
			rows = wts
		}
		resp := relayMeta()
		resp["hostId"] = extFirstNonEmpty(p.HostID, d.cfg.HostID)
		resp["worktrees"] = rows
		return resp, nil
	})

	r.Register("mobileRelay.projectSections", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string `json:"hostId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sections := make([]map[string]any, 0)
		if d.store != nil {
			repos, err := d.store.ListRepos(ctx)
			if err != nil {
				return nil, err
			}
			for _, repo := range repos {
				sections = append(sections, map[string]any{
					"id":   repo.ID,
					"name": repo.Name,
					"kind": "repo",
				})
			}
			profiles, err := d.store.ListProfiles(ctx)
			if err == nil {
				for _, prof := range profiles {
					sections = append(sections, map[string]any{
						"id":   prof.ID,
						"name": prof.Name,
						"kind": "project",
					})
				}
			}
		}
		resp := relayMeta()
		resp["hostId"] = extFirstNonEmpty(p.HostID, d.cfg.HostID)
		resp["sections"] = sections
		resp["count"] = len(sections)
		return resp, nil
	})
}

// ============================================================================
// 14. pairedServerAsks (4 methods)
// ============================================================================

func (d *Daemon) registerExtPairedServerAsksFacades(r *rpc.Router) {
	st := d.extState()

	r.Register("pairedServerAsks.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ServerID string `json:"serverId"`
			Status   string `json:"status"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		items := make([]pairedServerAskRecord, 0, len(st.pairedAsks))
		for _, ask := range st.pairedAsks {
			if p.ServerID != "" && ask.ServerID != p.ServerID {
				continue
			}
			if p.Status != "" && ask.Status != p.Status {
				continue
			}
			items = append(items, *ask)
		}
		st.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
		return map[string]any{"cards": []any{}, "asks": items, "count": len(items)}, nil
	})

	r.Register("pairedServerAsks.decide", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Decision string `json:"decision"`
			ByPerson bool   `json:"byPerson"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		dec := strings.ToLower(strings.TrimSpace(p.Decision))
		if dec != "allow" && dec != "deny" && dec != "approve" && dec != "reject" {
			return nil, fmt.Errorf("%w: decision must be allow, deny, approve, or reject", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		ask, ok := st.pairedAsks[p.ID]
		if !ok {
			ask = &pairedServerAskRecord{ID: p.ID}
			st.pairedAsks[p.ID] = ask
		}
		ask.Decision = dec
		ask.ByPerson = p.ByPerson
		ask.Status = "decided"
		ask.UpdatedAt = extNowISO()
		cp := *ask
		st.mu.Unlock()
		d.publishExtEvent("pairedServerAsks.decided", cp)
		return map[string]any{"ok": true, "ask": cp}, nil
	})

	r.Register("pairedServerAsks.servers", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		access, err := loadExtJSON(ctx, d, extKeyPairedServerAccess, map[string]pairedServerAccessRecord{})
		if err != nil {
			return nil, err
		}
		items := make([]pairedServerAccessRecord, 0, len(access))
		for _, rec := range access {
			items = append(items, rec)
		}
		sort.Slice(items, func(i, j int) bool { return items[i].ServerID < items[j].ServerID })
		return map[string]any{"servers": items, "count": len(items)}, nil
	})

	r.Register("pairedServerAsks.setServerAccess", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ServerID string   `json:"serverId"`
			Access   string   `json:"access"`
			Allowed  *bool    `json:"allowed"`
			Scopes   []string `json:"scopes"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ServerID) == "" {
			return nil, fmt.Errorf("%w: serverId is required", contracts.ErrInvalidParams)
		}
		allowed := true
		if p.Allowed != nil {
			allowed = *p.Allowed
		} else if strings.EqualFold(p.Access, "deny") || strings.EqualFold(p.Access, "none") {
			allowed = false
		}
		rec := pairedServerAccessRecord{
			ServerID:  p.ServerID,
			Access:    extFirstNonEmpty(p.Access, map[bool]string{true: "allow", false: "deny"}[allowed]),
			Allowed:   allowed,
			Scopes:    append([]string(nil), p.Scopes...),
			UpdatedAt: extNowISO(),
		}
		_, err := updateExtJSON(ctx, d, st, extKeyPairedServerAccess, map[string]pairedServerAccessRecord{}, func(m *map[string]pairedServerAccessRecord) error {
			if *m == nil {
				*m = make(map[string]pairedServerAccessRecord)
			}
			(*m)[p.ServerID] = rec
			return nil
		})
		if err != nil {
			return nil, err
		}
		d.publishExtEvent("pairedServerAsks.accessUpdated", rec)
		return map[string]any{"ok": true, "server": rec}, nil
	})
}

// ============================================================================
// 15. network (2 methods)
// ============================================================================

func (d *Daemon) registerExtNetworkFacades(r *rpc.Router) {
	st := d.extState()

	r.Register("network.portForward", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Op                 string `json:"op"`
			Action             string `json:"action"`
			ID                 string `json:"id"`
			TargetID           string `json:"targetId"`
			Target             string `json:"target"`
			Direction          string `json:"direction"`
			LocalHost          string `json:"localHost"`
			LocalPort          int    `json:"localPort"`
			PreferredLocalPort int    `json:"preferredLocalPort"`
			RemoteHost         string `json:"remoteHost"`
			RemotePort         int    `json:"remotePort"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		op := strings.ToLower(extFirstNonEmpty(p.Op, p.Action, "list"))
		targetID := extFirstNonEmpty(p.TargetID, p.Target)
		switch op {
		case "list":
			active := []transport.ForwardEntry{}
			if d.portForwards != nil {
				active = append(active, d.portForwards.Active()...)
			}
			st.mu.Lock()
			localMgr := st.localPortForwards
			sshMgrs := make(map[string]*transport.PortForwardManager, len(st.sshPortForwards))
			for tid, mgr := range st.sshPortForwards {
				sshMgrs[tid] = mgr
			}
			st.mu.Unlock()
			if localMgr != nil {
				active = append(active, localMgr.Active()...)
			}
			for tid, mgr := range sshMgrs {
				if mgr == nil {
					continue
				}
				for _, entry := range mgr.Active() {
					entry.ID = tid + ":" + entry.ID
					active = append(active, entry)
				}
			}
			return map[string]any{"forwards": active, "count": len(active)}, nil
		case "stop", "remove", "close":
			if strings.TrimSpace(p.ID) == "" {
				return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
			}
			st.mu.Lock()
			ref, ok := st.forwardByExternalID[p.ID]
			if ok {
				delete(st.forwardByExternalID, p.ID)
			}
			st.mu.Unlock()
			if ok && ref.mgr != nil {
				if err := ref.mgr.Stop(ref.rawID); err != nil {
					return nil, err
				}
				return map[string]any{"ok": true, "id": p.ID}, nil
			}
			if d.portForwards != nil {
				if err := d.portForwards.Stop(p.ID); err == nil {
					return map[string]any{"ok": true, "id": p.ID}, nil
				}
			}
			return nil, fmt.Errorf("%w: port forward %q not found", contracts.ErrInvalidState, p.ID)
		case "start", "create", "add":
			var mgr *transport.PortForwardManager
			isRemoteTarget := targetID != "" && !strings.EqualFold(targetID, "local")
			if isRemoteTarget {
				st.mu.Lock()
				mgr = st.sshPortForwards[targetID]
				st.mu.Unlock()
				if mgr == nil && d.hostMgr != nil {
					if client, ok := d.hostMgr.Get(targetID); ok && client != nil {
						mgr = transport.NewPortForwardManager(client, transport.NewSavedForwardRegistry())
						st.mu.Lock()
						st.sshPortForwards[targetID] = mgr
						st.mu.Unlock()
					}
				}
				if mgr == nil {
					return nil, fmt.Errorf("%w: ssh target %q is not connected", contracts.ErrUnavailable, targetID)
				}
			} else {
				mgr = d.localPortForwardManager(st)
			}
			spec := transport.ForwardSpec{
				LocalHost:          extFirstNonEmpty(p.LocalHost, "127.0.0.1"),
				LocalPort:          p.LocalPort,
				PreferredLocalPort: p.PreferredLocalPort,
				RemoteHost:         extFirstNonEmpty(p.RemoteHost, "127.0.0.1"),
				RemotePort:         p.RemotePort,
			}
			var (
				entry transport.ForwardEntry
				err   error
			)
			if strings.EqualFold(p.Direction, "remote") || p.Direction == "R" {
				spec.Direction = transport.ForwardRemote
				entry, err = mgr.StartRemote(ctx, spec)
			} else {
				spec.Direction = transport.ForwardLocal
				entry, err = mgr.StartLocal(ctx, spec)
			}
			if err != nil {
				return nil, err
			}
			rawID := entry.ID
			if isRemoteTarget {
				entry.ID = targetID + ":" + rawID
			}
			st.mu.Lock()
			st.forwardByExternalID[entry.ID] = forwardRef{mgr: mgr, rawID: rawID}
			st.mu.Unlock()
			return map[string]any{"ok": true, "forward": entry}, nil
		default:
			return nil, fmt.Errorf("%w: unknown portForward op %q", contracts.ErrInvalidParams, op)
		}
	})

	r.Register("network.browserTunnel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Op        string `json:"op"`
			Action    string `json:"action"`
			ID        string `json:"id"`
			PageID    string `json:"pageId"`
			TargetURL string `json:"targetUrl"`
			LocalPort int    `json:"localPort"`
			ForwardID string `json:"forwardId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		op := strings.ToLower(extFirstNonEmpty(p.Op, p.Action, "list"))
		switch op {
		case "list":
			st.mu.Lock()
			items := make([]browserTunnelRecord, 0, len(st.browserTunnels))
			for _, t := range st.browserTunnels {
				items = append(items, *t)
			}
			st.mu.Unlock()
			sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
			return map[string]any{"tunnels": items, "count": len(items)}, nil
		case "open", "start", "create":
			id := extFirstNonEmpty(p.ID, st.nextID("btun"))
			rec := &browserTunnelRecord{
				ID:        id,
				PageID:    p.PageID,
				TargetURL: p.TargetURL,
				LocalPort: p.LocalPort,
				ForwardID: p.ForwardID,
				Active:    true,
				CreatedAt: extNowISO(),
			}
			st.mu.Lock()
			st.browserTunnels[id] = rec
			cp := *rec
			st.mu.Unlock()
			return map[string]any{"ok": true, "tunnel": cp}, nil
		case "close", "stop", "remove":
			if strings.TrimSpace(p.ID) == "" {
				return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
			}
			st.mu.Lock()
			_, existed := st.browserTunnels[p.ID]
			delete(st.browserTunnels, p.ID)
			st.mu.Unlock()
			return map[string]any{"ok": true, "id": p.ID, "removed": existed}, nil
		default:
			return nil, fmt.Errorf("%w: unknown browserTunnel op %q", contracts.ErrInvalidParams, op)
		}
	})
}

// ============================================================================
// 16. updater (5 methods)
// ============================================================================

func (d *Daemon) registerExtUpdaterFacades(r *rpc.Router) {
	st := d.extState()

	loadUpdater := func(ctx context.Context) (updaterStateRecord, error) {
		cur, err := loadExtJSON(ctx, d, extKeyUpdaterState, updaterStateRecord{
			Status:         "idle",
			CurrentVersion: d.cfg.AppVersion,
			Channel:        "stable",
		})
		if err != nil {
			return updaterStateRecord{}, err
		}
		cur.CurrentVersion = d.cfg.AppVersion
		if cur.Status == "" {
			cur.Status = "idle"
		}
		if cur.Channel == "" {
			cur.Channel = "stable"
		}
		return cur, nil
	}

	r.Register("updater.getStatus", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		cur, err := loadUpdater(ctx)
		if err != nil {
			return nil, err
		}
		state := "idle"
		switch cur.Status {
		case "up_to_date", "not-available", "no_update_available":
			state = "not-available"
		case "checking", "downloading", "downloaded", "available", "error":
			state = cur.Status
		}
		return map[string]any{
			"appVersion": cur.CurrentVersion,
			"runtimeId":  d.cfg.HostID,
			"phase":      "current",
			"status": map[string]any{
				"state": state,
			},
			"support": map[string]any{
				"installMode": "unsupported-headless-serve",
				"automatic":   false,
				"reason":      "updater-unavailable",
			},
			"state":            state,
			"currentVersion":   cur.CurrentVersion,
			"availableVersion": cur.AvailableVersion,
			"downloaded":       cur.Downloaded,
			"channel":          cur.Channel,
			"lastCheckedAt":    cur.LastCheckedAt,
			"lastError":        cur.LastError,
			"managed":          d.cfg.Managed,
			"headless":         true,
		}, nil
	})

	r.Register("updater.check", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Channel string `json:"channel"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		checkedAt := extNowISO()
		saved, err := updateExtJSON(ctx, d, st, extKeyUpdaterState, updaterStateRecord{CurrentVersion: d.cfg.AppVersion}, func(s *updaterStateRecord) error {
			s.CurrentVersion = d.cfg.AppVersion
			s.Channel = extFirstNonEmpty(p.Channel, s.Channel, "stable")
			s.Status = "up_to_date"
			s.LastCheckedAt = checkedAt
			s.LastError = ""
			return nil
		})
		if err != nil {
			return nil, err
		}
		updateAvail := saved.AvailableVersion != "" && saved.AvailableVersion != saved.CurrentVersion
		state := "not-available"
		statusObj := map[string]any{"state": state}
		phase := "current"
		if updateAvail {
			state = "available"
			statusObj["state"] = state
			statusObj["version"] = saved.AvailableVersion
			statusObj["changelog"] = nil
			phase = "available"
		}
		return map[string]any{
			"ok":              true,
			"appVersion":      saved.CurrentVersion,
			"runtimeId":       d.cfg.HostID,
			"phase":           phase,
			"state":           state,
			"status":          statusObj,
			"support": map[string]any{
				"installMode": "unsupported-headless-serve",
				"automatic":   false,
				"reason":      "updater-unavailable",
			},
			"updateAvailable": updateAvail,
			"currentVersion":  saved.CurrentVersion,
			"channel":         saved.Channel,
			"checkedAt":       checkedAt,
		}, nil
	})

	r.Register("updater.download", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		cur, err := loadUpdater(ctx)
		if err != nil {
			return nil, err
		}
		if cur.AvailableVersion == "" || cur.AvailableVersion == cur.CurrentVersion {
			return map[string]any{
				"ok":             true,
				"downloaded":     false,
				"currentVersion": cur.CurrentVersion,
				"status":         "no_update_available",
			}, nil
		}
		return map[string]any{
			"ok":               true,
			"downloaded":       cur.Downloaded,
			"currentVersion":   cur.CurrentVersion,
			"availableVersion": cur.AvailableVersion,
			"status":           cur.Status,
		}, nil
	})

	r.Register("updater.install", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		cur, err := loadUpdater(ctx)
		if err != nil {
			return nil, err
		}
		if !cur.Downloaded || cur.AvailableVersion == "" {
			return map[string]any{
				"ok":             true,
				"installed":      false,
				"currentVersion": cur.CurrentVersion,
				"status":         "no_update_available",
			}, nil
		}
		return map[string]any{
			"ok":               true,
			"installed":        false,
			"currentVersion":   cur.CurrentVersion,
			"availableVersion": cur.AvailableVersion,
			"status":           "restart_required",
		}, nil
	})

	r.Register("updater.restartImpact", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ptyIDsMu.Lock()
		activeTerms := len(d.ptyIDs)
		d.ptyIDsMu.Unlock()

		activeForwards := 0
		if d.portForwards != nil {
			activeForwards = len(d.portForwards.Active())
		}
		activeMCP := 0
		if d.mcpHost != nil {
			activeMCP = len(d.mcpHost.Servers())
		}
		activePluginSlots := 0
		if d.pluginSlotPool != nil {
			activePluginSlots = d.pluginSlotPool.Stats().ActiveSlots
		}
		activeBrowserPages := 0
		if d.browserPool != nil {
			activeBrowserPages = d.browserPool.CountActive()
		}
		pendingSkillRecovery := false
		if d.skillJournal != nil {
			pendingSkillRecovery = d.skillJournal.NeedsRecovery()
		}
		safe := activeTerms == 0 && activeForwards == 0 && activePluginSlots == 0 && !pendingSkillRecovery
		return map[string]any{
			"safeToRestart":        safe,
			"activeTerminals":      activeTerms,
			"activePortForwards":   activeForwards,
			"activeMcpServers":     activeMCP,
			"activePluginSlots":    activePluginSlots,
			"activeBrowserPages":   activeBrowserPages,
			"pendingSkillRecovery": pendingSkillRecovery,
		}, nil
	})
}

func extReadFileBounded(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, maxBytes))
}
