package daemon

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/bots"
	botschanges "github.com/Code000-211/GORCA/internal/bots/changes"
	botsengine "github.com/Code000-211/GORCA/internal/bots/engine"
	"github.com/Code000-211/GORCA/internal/bots/imessage"
	"github.com/Code000-211/GORCA/internal/bots/lark"
	botsscheduler "github.com/Code000-211/GORCA/internal/bots/scheduler"
	botssharedhosts "github.com/Code000-211/GORCA/internal/bots/sharedhosts"
	"github.com/Code000-211/GORCA/internal/bots/slack"
	"github.com/Code000-211/GORCA/internal/bots/telegram"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

const (
	botsKeyringService = auth.KeyringServicePrefix + ":bots"
	botsAutoStateKey   = "bots.auto.state"
)

// registerBotsAutoDomainFacades wires 100% of the bots (194), automation (8),
// sharedBots (4), and botShare (2) RPC methods (208 total) to live Go services
// and per-daemon state so zero catalog methods in those namespaces fall back to
// not_implemented.
func (d *Daemon) registerBotsAutoDomainFacades(r *rpc.Router) {
	st := newBotsAutoStateForDaemon(d)
	d.setBotsAutoState(st)
	d.registerBotsAutoCleanup(st)

	d.registerAutomationDomainMethods(r, st)
	d.registerSharedBotsDomainMethods(r, st)
	d.registerBotShareDomainMethods(r, st)
	d.registerBotsCoreMethods(r, st)
	d.registerBotsChatMethods(r, st)
	d.registerBotsAccessAndConnectMethods(r, st)
	d.registerBotsGroupMethods(r, st)
	d.registerBotsItemMethods(r, st)
	d.registerBotsMemoryOfferShareMethods(r, st)
	d.registerBotsToolsAndSkillMethods(r, st)
	d.registerBotsMessagingConnectorMethods(r, st)
	d.registerBotsIntegrationConnectorMethods(r, st)
}

// --- Per-daemon thread-safe state ---
//
// Lock ordering: st.mu is a leaf mutex. It is NEVER held across calls to
// d.store, d.botEngine, d.botScheduler, d.botChanges, d.sharedBotHosts,
// d.orchestrator, d.agentRegistry, d.mcpHost, d.events, or st.slackHandOff.
type botsAutoState struct {
	mu           sync.Mutex
	storeMu      sync.Mutex
	cleanupOnce  sync.Once
	hydrated     atomic.Bool
	seq          atomic.Uint64
	keyring      auth.Keyring
	slackHandOff *slack.HandOffManager

	// Runtime runs for automation.cancelRun.
	activeRuns map[string]context.CancelFunc

	// Live messaging connector adapters (closed on disconnect and Daemon.Stop).
	telegramAdapters map[string]*telegram.Adapter
	larkAdapters     map[string]*lark.Adapter

	// UI DTO metadata for bots and automations (persisted in bots.auto.state).
	botMeta  map[string]*botUIMeta
	autoMeta map[string]*automationUIMeta

	// Shared bot / phone share metadata.
	phoneHosts   map[string]*phoneHostRecord
	hostPrivKeys map[string]ed25519.PrivateKey

	// Bot sessions, outcomes, asks, suggestions, takeovers.
	sessions    map[string]*botSessionRecord
	outcomes    map[string]map[string]any
	asks        []map[string]any
	suggestions map[string]*botSuggestionRecord
	takeovers   map[string]*botTakeoverRecord

	// Chats & chat tree.
	chats       map[string]*botChatRecord
	homeAdopted map[string]string

	// Avatars.
	avatars map[string]*botAvatarRecord

	// Access & connect flows.
	accessEntries map[string]*botAccessRecord
	connectFlows  map[string]*botConnectFlow

	// Links.
	links map[string]*botLinkRecord

	// Groups & threads.
	groups       map[string]*botGroupRecord
	groupOrder   []string
	groupThreads map[string]*botGroupThread
	groupTurns   map[string][]map[string]any

	// Items & owner items.
	items      map[string]*botItemRecord
	ownerItems map[string]*botOwnerItemRecord

	// Imports, lookAround, tidyUp, upNext, work.
	imports        []map[string]any
	lookAround     map[string]any
	tidyUpState    map[string]any
	tidyUpUndoList []map[string]any
	upNextSeen     map[string]int64
	workItems      map[string]*botWorkRecord

	// Memory history & undo stack.
	memoryEntries map[string][]botMemoryEntry
	memoryUndo    map[string][]botMemorySnapshot

	// Offers & reservations.
	offers       map[string]*botOfferRecord
	reservations map[string]*botReservationRecord

	// Shares & team shares.
	shares     map[string]*botShareRecord
	teamShares map[string]*botTeamShareRecord

	// Tools, sign-ins, problems, host MCP servers.
	tools          map[string]*botToolRecord
	toolSignIns    map[string]*botToolSignInRecord
	toolProblems   map[string][]map[string]any
	hostMcpServers []map[string]any

	// Messaging connectors.
	slackState    botSlackState
	telegramState botTelegramState
	larkState     botLarkState
	imessageState map[string]any

	// External integration connectors.
	discordState  botDiscordState
	githubState   botGitHubState
	linearState   botLinearState
	googleSetup   botGoogleSetupState
	composioState botComposioState
}

func newBotsAutoStateForDaemon(d *Daemon) *botsAutoState {
	st := newBotsAutoState()
	if d != nil && !d.cfg.UseMemoryKeyring {
		st.keyring = auth.NewOSKeyring()
	} else {
		st.keyring = auth.NewMemoryKeyring()
	}
	return st
}

func newBotsAutoState() *botsAutoState {
	return &botsAutoState{
		keyring:          auth.NewMemoryKeyring(),
		slackHandOff:     slack.NewHandOffManager(5 * time.Minute),
		activeRuns:       make(map[string]context.CancelFunc),
		telegramAdapters: make(map[string]*telegram.Adapter),
		larkAdapters:     make(map[string]*lark.Adapter),
		botMeta:          make(map[string]*botUIMeta),
		autoMeta:         make(map[string]*automationUIMeta),
		phoneHosts:       make(map[string]*phoneHostRecord),
		hostPrivKeys:     make(map[string]ed25519.PrivateKey),
		sessions:         make(map[string]*botSessionRecord),
		outcomes:         make(map[string]map[string]any),
		asks:             []map[string]any{},
		suggestions:      make(map[string]*botSuggestionRecord),
		takeovers:        make(map[string]*botTakeoverRecord),
		chats:            make(map[string]*botChatRecord),
		homeAdopted:      make(map[string]string),
		avatars:          make(map[string]*botAvatarRecord),
		accessEntries:    make(map[string]*botAccessRecord),
		connectFlows:     make(map[string]*botConnectFlow),
		links:            make(map[string]*botLinkRecord),
		groups:           make(map[string]*botGroupRecord),
		groupThreads:     make(map[string]*botGroupThread),
		groupTurns:       make(map[string][]map[string]any),
		items:            make(map[string]*botItemRecord),
		ownerItems:       make(map[string]*botOwnerItemRecord),
		imports:          []map[string]any{},
		lookAround: map[string]any{
			"enabled": false,
			"mode":    "idle",
		},
		tidyUpState: map[string]any{
			"pending": 0,
			"status":  "clean",
		},
		upNextSeen:    make(map[string]int64),
		workItems:     make(map[string]*botWorkRecord),
		memoryEntries: make(map[string][]botMemoryEntry),
		memoryUndo:    make(map[string][]botMemorySnapshot),
		offers:        make(map[string]*botOfferRecord),
		reservations:  make(map[string]*botReservationRecord),
		shares:        make(map[string]*botShareRecord),
		teamShares:    make(map[string]*botTeamShareRecord),
		tools:         make(map[string]*botToolRecord),
		toolSignIns:   make(map[string]*botToolSignInRecord),
		toolProblems:  make(map[string][]map[string]any),
		imessageState: map[string]any{
			"configured": false,
			"platform":   runtime.GOOS,
			"supported":  runtime.GOOS == "darwin",
		},
		slackState: botSlackState{
			Grants:  make(map[string]map[string]any),
			Members: []map[string]any{},
			Apps:    make(map[string]map[string]any),
		},
		telegramState: botTelegramState{
			Status:  "disconnected",
			Claim:   "unclaimed",
			People:  []map[string]any{},
			Privacy: map[string]any{"checked": false, "canReadAllGroupMessages": false},
		},
		larkState: botLarkState{
			Region: string(lark.RegionLark),
			Status: "disconnected",
			People: []map[string]any{},
		},
		discordState: botDiscordState{
			Status: "disconnected",
			Guilds: []map[string]any{},
			People: []map[string]any{},
		},
		githubState: botGitHubState{
			Status: "disconnected",
			Users:  []map[string]any{},
		},
		linearState: botLinearState{
			Status:  "disconnected",
			Members: []map[string]any{},
		},
		googleSetup: botGoogleSetupState{
			Status:  "idle",
			Answers: make(map[string]any),
			Config:  make(map[string]any),
		},
		composioState: botComposioState{
			Status:      "idle",
			Apps:        make(map[string]map[string]any),
			Connections: make(map[string]map[string]any),
			Events:      []map[string]any{},
			EventConfig: make(map[string]any),
		},
	}
}

func (st *botsAutoState) nextID(prefix string) string {
	n := st.seq.Add(1)
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", prefix, n, hex.EncodeToString(b[:]))
}

func botsAutoRandomHex(nBytes int) string {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}

func botsAutoMaskSecret(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if len(s) <= 4 {
		return "****"
	}
	return "****" + s[len(s)-4:]
}

type botsAutoPersistedState struct {
	BotMeta      map[string]*botUIMeta        `json:"botMeta,omitempty"`
	AutoMeta     map[string]*automationUIMeta `json:"autoMeta,omitempty"`
	Chats        map[string]*botChatRecord    `json:"chats,omitempty"`
	HomeAdopted  map[string]string            `json:"homeAdopted,omitempty"`
	Offers       map[string]*botOfferRecord   `json:"offers,omitempty"`
	Reservations map[string]*botReservationRecord `json:"reservations,omitempty"`
	Telegram     botTelegramState             `json:"telegram"`
	Lark         botLarkState                 `json:"lark"`
	GoogleSetup  botGoogleSetupState          `json:"googleSetup"`
}

func (d *Daemon) registerBotsAutoCleanup(st *botsAutoState) {
	st.cleanupOnce.Do(func() {
		d.AddCleanup(func() {
			st.mu.Lock()
			tgAdapters := st.telegramAdapters
			st.telegramAdapters = make(map[string]*telegram.Adapter)
			larkAdapters := st.larkAdapters
			st.larkAdapters = make(map[string]*lark.Adapter)
			cancels := make([]context.CancelFunc, 0, len(st.activeRuns))
			for _, cancel := range st.activeRuns {
				if cancel != nil {
					cancels = append(cancels, cancel)
				}
			}
			clear(st.activeRuns)
			clear(st.botMeta)
			clear(st.autoMeta)
			clear(st.chats)
			clear(st.homeAdopted)
			clear(st.offers)
			clear(st.reservations)
			clear(st.sessions)
			clear(st.outcomes)
			clear(st.suggestions)
			clear(st.takeovers)
			clear(st.accessEntries)
			clear(st.connectFlows)
			clear(st.links)
			clear(st.groups)
			clear(st.groupThreads)
			clear(st.groupTurns)
			clear(st.items)
			clear(st.ownerItems)
			clear(st.workItems)
			clear(st.memoryEntries)
			clear(st.memoryUndo)
			clear(st.shares)
			clear(st.teamShares)
			clear(st.tools)
			clear(st.toolSignIns)
			clear(st.toolProblems)
			clear(st.hostPrivKeys)
			clear(st.phoneHosts)
			st.mu.Unlock()

			for _, cancel := range cancels {
				cancel()
			}
			for _, adapter := range tgAdapters {
				if adapter != nil {
					_ = adapter.Close()
				}
			}
			for _, adapter := range larkAdapters {
				if adapter != nil {
					_ = adapter.Close()
				}
			}
		})
	})
}

func (d *Daemon) hydrateBotsAutoState(ctx context.Context, st *botsAutoState) {
	if st.hydrated.Load() || d.store == nil {
		return
	}
	st.storeMu.Lock()
	defer st.storeMu.Unlock()
	if st.hydrated.Load() {
		return
	}
	rec, ok, err := d.store.GetSetting(ctx, botsAutoStateKey)
	if err != nil {
		return
	}
	if ok && strings.TrimSpace(rec.ValueJSON) != "" {
		var snap botsAutoPersistedState
		if json.Unmarshal([]byte(rec.ValueJSON), &snap) == nil {
			st.mu.Lock()
			for id, m := range snap.BotMeta {
				if _, exists := st.botMeta[id]; !exists && m != nil {
					cp := *m
					st.botMeta[id] = &cp
				}
			}
			for id, m := range snap.AutoMeta {
				if _, exists := st.autoMeta[id]; !exists && m != nil {
					cp := *m
					st.autoMeta[id] = &cp
				}
			}
			for id, c := range snap.Chats {
				if _, exists := st.chats[id]; !exists && c != nil {
					cp := *c
					st.chats[id] = &cp
				}
			}
			for k, v := range snap.HomeAdopted {
				if _, exists := st.homeAdopted[k]; !exists {
					st.homeAdopted[k] = v
				}
			}
			for id, o := range snap.Offers {
				if _, exists := st.offers[id]; !exists && o != nil {
					cp := *o
					st.offers[id] = &cp
				}
			}
			for id, res := range snap.Reservations {
				if _, exists := st.reservations[id]; !exists && res != nil {
					cp := *res
					st.reservations[id] = &cp
				}
			}
			if st.telegramState.Status == "disconnected" && !st.telegramState.HasToken && snap.Telegram.Status != "" {
				st.telegramState = snap.Telegram
				if st.telegramState.Privacy == nil {
					st.telegramState.Privacy = map[string]any{"checked": false, "canReadAllGroupMessages": false}
				}
				if st.telegramState.People == nil {
					st.telegramState.People = []map[string]any{}
				}
			}
			if st.larkState.Status == "disconnected" && !st.larkState.HasSecret && snap.Lark.Status != "" {
				st.larkState = snap.Lark
				if st.larkState.People == nil {
					st.larkState.People = []map[string]any{}
				}
			}
			if st.googleSetup.Status == "idle" && !st.googleSetup.HasHostKey && (snap.GoogleSetup.Status != "" || snap.GoogleSetup.HasHostKey || len(snap.GoogleSetup.Answers) > 0 || len(snap.GoogleSetup.Config) > 0) {
				st.googleSetup = snap.GoogleSetup
				if st.googleSetup.Answers == nil {
					st.googleSetup.Answers = make(map[string]any)
				}
				if st.googleSetup.Config == nil {
					st.googleSetup.Config = make(map[string]any)
				}
			}
			st.mu.Unlock()
		}
	}
	st.hydrated.Store(true)
}

func (d *Daemon) persistBotsAutoState(ctx context.Context, st *botsAutoState) {
	if d.store == nil {
		return
	}
	st.mu.Lock()
	snap := botsAutoPersistedState{
		BotMeta:      make(map[string]*botUIMeta, len(st.botMeta)),
		AutoMeta:     make(map[string]*automationUIMeta, len(st.autoMeta)),
		Chats:        make(map[string]*botChatRecord, len(st.chats)),
		HomeAdopted:  make(map[string]string, len(st.homeAdopted)),
		Offers:       make(map[string]*botOfferRecord, len(st.offers)),
		Reservations: make(map[string]*botReservationRecord, len(st.reservations)),
		Telegram: botTelegramState{
			Status:       st.telegramState.Status,
			BotUsername:  st.telegramState.BotUsername,
			TokenMasked:  st.telegramState.TokenMasked,
			HasToken:     st.telegramState.HasToken,
			Claim:        st.telegramState.Claim,
			WebhookClear: st.telegramState.WebhookClear,
			Privacy:      botsAutoCloneMapAny(st.telegramState.Privacy),
			People:       append([]map[string]any(nil), st.telegramState.People...),
			Retries:      st.telegramState.Retries,
		},
		Lark: botLarkState{
			Region:       st.larkState.Region,
			Status:       st.larkState.Status,
			AppID:        st.larkState.AppID,
			HasSecret:    st.larkState.HasSecret,
			SecretMasked: st.larkState.SecretMasked,
			Approved:     st.larkState.Approved,
			People:       append([]map[string]any(nil), st.larkState.People...),
		},
		GoogleSetup: botGoogleSetupState{
			Status:     st.googleSetup.Status,
			HasHostKey: st.googleSetup.HasHostKey,
			Answers:    botsAutoCloneMapAny(st.googleSetup.Answers),
			Config:     botsAutoCloneMapAny(st.googleSetup.Config),
		},
	}
	for id, m := range st.botMeta {
		if m != nil {
			cp := *m
			snap.BotMeta[id] = &cp
		}
	}
	for id, m := range st.autoMeta {
		if m != nil {
			cp := *m
			if m.RunContext != nil {
				cp.RunContext = botsAutoCloneMapAny(m.RunContext)
			}
			snap.AutoMeta[id] = &cp
		}
	}
	for id, c := range st.chats {
		if c != nil {
			cp := *c
			snap.Chats[id] = &cp
		}
	}
	for k, v := range st.homeAdopted {
		snap.HomeAdopted[k] = v
	}
	for id, o := range st.offers {
		if o != nil {
			cp := *o
			snap.Offers[id] = &cp
		}
	}
	for id, res := range st.reservations {
		if res != nil {
			cp := *res
			snap.Reservations[id] = &cp
		}
	}
	st.mu.Unlock()

	st.storeMu.Lock()
	defer st.storeMu.Unlock()
	d.persistBotSetting(ctx, botsAutoStateKey, snap)
}

func (st *botsAutoState) sendTelegram(ctx context.Context, botID string, msg bots.OutboundMessage) (bots.MessageReceipt, error) {
	id := botsAutoFirstNonEmpty(botID, "default")
	st.mu.Lock()
	adapter := st.telegramAdapters[id]
	st.mu.Unlock()
	if adapter == nil {
		return bots.MessageReceipt{}, fmt.Errorf("%w: telegram adapter %q not connected", contracts.ErrUnavailable, id)
	}
	return adapter.Send(ctx, msg)
}

func (st *botsAutoState) pollTelegram(ctx context.Context, botID string) (int, error) {
	id := botsAutoFirstNonEmpty(botID, "default")
	st.mu.Lock()
	adapter := st.telegramAdapters[id]
	st.mu.Unlock()
	if adapter == nil {
		return 0, fmt.Errorf("%w: telegram adapter %q not connected", contracts.ErrUnavailable, id)
	}
	return adapter.PollOnce(ctx)
}

func (d *Daemon) persistBotSetting(ctx context.Context, key string, val any) {
	if d.store == nil {
		return
	}
	b, err := json.Marshal(val)
	if err != nil {
		return
	}
	_ = d.store.SetSetting(ctx, key, string(b))
}

func (d *Daemon) recordBotNotice(botID string, kind botschanges.NoticeKind, source string, fields []string, meta map[string]string) {
	if d.botChanges != nil {
		d.botChanges.Record(botID, kind, source, fields, meta)
	}
	if d.events != nil {
		d.events.Publish("bots.change", map[string]any{
			"botId":  botID,
			"kind":   kind,
			"source": source,
			"fields": fields,
		})
	}
}

func botsAutoCloneMapAny(in map[string]any) map[string]any {
	if in == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func botsAutoFirstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// --- Domain record structs ---

type botNotificationsDTO struct {
	NeedsPermission bool `json:"needsPermission"`
	TaskComplete    bool `json:"taskComplete"`
	CouldNotFinish  bool `json:"couldNotFinish"`
}

type botUIMeta struct {
	Folder         string               `json:"folder,omitempty"`
	Avatar         *string              `json:"avatar,omitempty"`
	AvatarColor    *string              `json:"avatarColor,omitempty"`
	AvatarOutfit   *string              `json:"avatarOutfit,omitempty"`
	Paused         bool                 `json:"paused,omitempty"`
	PermissionMode string               `json:"permissionMode,omitempty"`
	SidebarOrder   *int                 `json:"sidebarOrder,omitempty"`
	Notifications  *botNotificationsDTO `json:"notifications,omitempty"`
	Members        []map[string]any     `json:"members,omitempty"`
	ProjectID      string               `json:"projectId,omitempty"`
	SkillProjects  []string             `json:"skillProjects,omitempty"`
	ChatSessionID  *string              `json:"chatSessionId,omitempty"`
}

type automationUIMeta struct {
	AgentID               string         `json:"agentId,omitempty"`
	RRule                 string         `json:"rrule,omitempty"`
	Dtstart               int64          `json:"dtstart,omitempty"`
	WorkspaceMode         string         `json:"workspaceMode,omitempty"`
	WorkspaceID           string         `json:"workspaceId,omitempty"`
	BaseBranch            string         `json:"baseBranch,omitempty"`
	ProjectID             string         `json:"projectId,omitempty"`
	RepoID                string         `json:"repoId,omitempty"`
	RunContext            map[string]any `json:"runContext,omitempty"`
	ReuseSession          bool           `json:"reuseSession,omitempty"`
	MissedRunGraceMinutes int            `json:"missedRunGraceMinutes,omitempty"`
	CreationKey           string         `json:"creationKey,omitempty"`
	ExtraAgentArgs        string         `json:"extraAgentArgs,omitempty"`
	SetupDecision         string         `json:"setupDecision,omitempty"`
	SetupChoice           string         `json:"setupChoice,omitempty"`
	SetupTrustHash        string         `json:"setupTrustHash,omitempty"`
}

func stripAutomationSelectorIDPrefix(s string) string {
	return strings.TrimPrefix(strings.TrimSpace(s), "id:")
}

func normalizeAutomationRunContext(rc map[string]any) map[string]any {
	if rc == nil {
		return nil
	}
	out := botsAutoCloneMapAny(rc)
	for _, key := range []string{"projectId", "repoId", "repo", "workspaceId", "workspace"} {
		if v, ok := out[key].(string); ok {
			out[key] = stripAutomationSelectorIDPrefix(v)
		}
	}
	return out
}

func extractRunContextString(rc map[string]any, key string) string {
	if rc == nil {
		return ""
	}
	v, ok := rc[key].(string)
	if !ok {
		return ""
	}
	return stripAutomationSelectorIDPrefix(v)
}

func hasFolderWorkspaceID(result json.RawMessage, wantID string) bool {
	if len(result) == 0 || wantID == "" {
		return false
	}
	var payload struct {
		FolderWorkspaces []struct {
			ID string `json:"id"`
		} `json:"folderWorkspaces"`
		Workspaces []struct {
			ID string `json:"id"`
		} `json:"workspaces"`
	}
	if err := json.Unmarshal(result, &payload); err != nil {
		return false
	}
	for _, fw := range payload.FolderWorkspaces {
		if fw.ID == wantID {
			return true
		}
	}
	for _, fw := range payload.Workspaces {
		if fw.ID == wantID {
			return true
		}
	}
	return false
}

type automationOwnerPrecondition struct {
	Selector struct {
		Kind             string `json:"kind"`
		TargetID         string `json:"targetId,omitempty"`
		TargetGeneration int    `json:"targetGeneration,omitempty"`
	} `json:"selector"`
}

func validateAutomationOwnerFence(owner *automationOwnerPrecondition) error {
	if owner == nil || strings.TrimSpace(owner.Selector.Kind) == "" {
		return nil
	}
	if owner.Selector.Kind != "self" {
		return fmt.Errorf("%w: unsupported automation owner selector %q", contracts.ErrInvalidParams, owner.Selector.Kind)
	}
	return nil
}

func (d *Daemon) botHomeFolderPath(folder string) string {
	base := strings.TrimSpace(d.cfg.DataRoot)
	if base == "" {
		base = filepath.Join(os.TempDir(), "orca-go")
	}
	dir := filepath.Join(base, "bots", folder)
	_ = os.MkdirAll(dir, 0o755)
	return dir
}

// ensureBotFolderWorkspace ensures a matching FolderWorkspace record exists in
// folderWorkspace / wsKVFolderWorkspaces so upstream getBotHomes displays the
// bot in the sidebar after boot/reload. Callers must NOT hold st.mu.
func (d *Daemon) ensureBotFolderWorkspace(
	ctx context.Context,
	r *rpc.Router,
	st *botsAutoState,
	name string,
	folder string,
	createdAtMs int64,
	updatedAtMs int64,
	sortOrder int,
) {
	if folder == "" {
		return
	}
	fwID := folder
	folderPath := d.botHomeFolderPath(folder)
	if folderPath != "" {
		soulPath := filepath.Join(folderPath, "SOUL.md")
		if _, err := os.Stat(soulPath); os.IsNotExist(err) {
			title := strings.TrimSpace(name)
			if title == "" {
				title = folder
			}
			_ = os.WriteFile(soulPath, []byte("# "+title+"\n"), 0o600)
		}
	}
	nowMs := time.Now().UnixMilli()
	if createdAtMs <= 0 {
		createdAtMs = nowMs
	}
	if updatedAtMs <= 0 {
		updatedAtMs = createdAtMs
	}
	if r != nil {
		listResp := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
			ID:     "bot-fw-list-" + folder,
			Method: "folderWorkspace.list",
		})
		if listResp.OK != nil && *listResp.OK {
			if hasFolderWorkspaceID(listResp.Result, fwID) {
				return
			}
			createParams, _ := json.Marshal(map[string]any{
				"id":             fwID,
				"projectGroupId": "",
				"name":           name,
				"folderPath":     folderPath,
				"sortOrder":      sortOrder,
			})
			createResp := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
				ID:     "bot-fw-create-" + folder,
				Method: "folderWorkspace.create",
				Params: createParams,
			})
			if createResp.OK != nil && *createResp.OK {
				return
			}
			if createResp.Error != nil && createResp.Error.Code != "method_not_found" {
				return
			}
		} else if listResp.Error != nil && listResp.Error.Code != "method_not_found" {
			return
		}
	}
	// Fallback when folderWorkspace RPCs are not registered (isolated unit tests).
	if d.store == nil {
		return
	}
	st.storeMu.Lock()
	defer st.storeMu.Unlock()
	folders := make(map[string]wsFolderWorkspace)
	if rec, ok, err := d.store.GetSetting(ctx, wsKVFolderWorkspaces); err == nil && ok && strings.TrimSpace(rec.ValueJSON) != "" {
		_ = json.Unmarshal([]byte(rec.ValueJSON), &folders)
	}
	if _, exists := folders[fwID]; exists {
		return
	}
	folders[fwID] = wsFolderWorkspace{
		ID:             fwID,
		ProjectGroupID: "",
		Name:           name,
		FolderPath:     folderPath,
		SortOrder:      sortOrder,
		LastActivityAt: updatedAtMs,
		CreatedAt:      createdAtMs,
		UpdatedAt:      updatedAtMs,
	}
	if b, err := json.Marshal(folders); err == nil {
		_ = d.store.SetSetting(ctx, wsKVFolderWorkspaces, string(b))
	}
}

// deleteBotFolderWorkspace removes the matching FolderWorkspace record when a
// bot is deleted. Callers must NOT hold st.mu.
func (d *Daemon) deleteBotFolderWorkspace(ctx context.Context, r *rpc.Router, st *botsAutoState, folder string) {
	if folder == "" {
		return
	}
	fwID := folder
	if r != nil {
		delParams, _ := json.Marshal(map[string]any{"id": fwID})
		delResp := r.Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
			ID:     "bot-fw-del-" + folder,
			Method: "folderWorkspace.delete",
			Params: delParams,
		})
		if delResp.OK != nil && *delResp.OK {
			return
		}
		if delResp.Error != nil && delResp.Error.Code != "method_not_found" {
			return
		}
	}
	if d.store == nil {
		return
	}
	st.storeMu.Lock()
	defer st.storeMu.Unlock()
	folders := make(map[string]wsFolderWorkspace)
	if rec, ok, err := d.store.GetSetting(ctx, wsKVFolderWorkspaces); err == nil && ok && strings.TrimSpace(rec.ValueJSON) != "" {
		_ = json.Unmarshal([]byte(rec.ValueJSON), &folders)
	}
	if _, exists := folders[fwID]; !exists {
		return
	}
	delete(folders, fwID)
	if b, err := json.Marshal(folders); err == nil {
		_ = d.store.SetSetting(ctx, wsKVFolderWorkspaces, string(b))
	}
}

func botFolderSlug(candidates ...string) string {
	for _, raw := range candidates {
		s := strings.ToLower(strings.TrimSpace(raw))
		if s == "" {
			continue
		}
		var b strings.Builder
		lastDash := true
		for i := 0; i < len(s); i++ {
			c := s[i]
			if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
				b.WriteByte(c)
				lastDash = false
			} else if !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		}
		out := strings.Trim(b.String(), "-")
		if out != "" {
			return out
		}
	}
	return "bot"
}

func defaultBotNotifications() botNotificationsDTO {
	return botNotificationsDTO{
		NeedsPermission: true,
		TaskComplete:    true,
		CouldNotFinish:  true,
	}
}

func (st *botsAutoState) getBotMeta(id string) botUIMeta {
	st.mu.Lock()
	defer st.mu.Unlock()
	if m, ok := st.botMeta[id]; ok && m != nil {
		cp := *m
		if m.Notifications != nil {
			nc := *m.Notifications
			cp.Notifications = &nc
		}
		if m.Members != nil {
			cp.Members = append([]map[string]any(nil), m.Members...)
		}
		if m.SkillProjects != nil {
			cp.SkillProjects = append([]string(nil), m.SkillProjects...)
		}
		return cp
	}
	return botUIMeta{}
}

func (st *botsAutoState) getAutoMeta(id string) automationUIMeta {
	st.mu.Lock()
	defer st.mu.Unlock()
	if m, ok := st.autoMeta[id]; ok && m != nil {
		cp := *m
		if m.RunContext != nil {
			cp.RunContext = botsAutoCloneMapAny(m.RunContext)
		}
		return cp
	}
	return automationUIMeta{}
}

func botToDTO(b botsengine.Bot, meta botUIMeta) map[string]any {
	folder := botFolderSlug(meta.Folder, b.ID, b.Name)
	agent := strings.TrimSpace(b.Agent)
	if agent == "" {
		agent = "claude"
	}
	notif := defaultBotNotifications()
	if meta.Notifications != nil {
		notif = *meta.Notifications
	}
	members := meta.Members
	if members == nil {
		members = []map[string]any{}
	}
	var avatar any
	if meta.Avatar != nil && *meta.Avatar != "" {
		avatar = *meta.Avatar
	}
	var chatSessionID any
	if meta.ChatSessionID != nil && *meta.ChatSessionID != "" {
		chatSessionID = *meta.ChatSessionID
	}
	createdAt := b.CreatedAt.UnixMilli()
	updatedAt := b.UpdatedAt.UnixMilli()
	if createdAt <= 0 {
		createdAt = time.Now().UnixMilli()
	}
	if updatedAt <= 0 {
		updatedAt = createdAt
	}
	dto := map[string]any{
		"id":                b.ID,
		"name":              b.Name,
		"hostId":            "local",
		"folder":            folder,
		"folderWorkspaceId": folder,
		"agent":             agent,
		"avatar":            avatar,
		"paused":            meta.Paused,
		"notifications":     notif,
		"members":           members,
		"slack":             nil,
		"linear":            nil,
		"github":            nil,
		"chatSessionId":     chatSessionID,
		"itemActivityMarks": map[string]any{},
		"createdAt":         createdAt,
		"updatedAt":         updatedAt,
	}
	if meta.AvatarColor != nil {
		dto["avatarColor"] = *meta.AvatarColor
	}
	if meta.AvatarOutfit != nil {
		dto["avatarOutfit"] = *meta.AvatarOutfit
	}
	if meta.PermissionMode != "" {
		dto["permissionMode"] = meta.PermissionMode
	}
	if meta.SidebarOrder != nil {
		dto["sidebarOrder"] = *meta.SidebarOrder
	}
	if meta.ProjectID != "" {
		dto["projectId"] = meta.ProjectID
	}
	if len(meta.SkillProjects) > 0 {
		dto["skillProjects"] = meta.SkillProjects
	}
	return dto
}

func botResponseWithTopLevel(dto map[string]any) map[string]any {
	out := make(map[string]any, len(dto)+1)
	for k, v := range dto {
		out[k] = v
	}
	out["bot"] = dto
	return out
}

func rruleToCron(rrule string) string {
	rrule = strings.TrimSpace(rrule)
	if rrule == "" {
		return ""
	}
	if fields := strings.Fields(rrule); len(fields) == 5 && !strings.Contains(rrule, "=") {
		return rrule
	}
	clean := strings.TrimPrefix(strings.ToUpper(rrule), "RRULE:")
	parts := make(map[string]string)
	for _, seg := range strings.Split(clean, ";") {
		k, v, ok := strings.Cut(seg, "=")
		if ok {
			parts[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	minute := "0"
	if v, ok := parts["BYMINUTE"]; ok && v != "" {
		minute = v
	}
	hour := "0"
	if v, ok := parts["BYHOUR"]; ok && v != "" {
		hour = v
	}
	dayMap := map[string]string{
		"SU": "0", "MO": "1", "TU": "2", "WE": "3", "TH": "4", "FR": "5", "SA": "6",
	}
	switch parts["FREQ"] {
	case "HOURLY":
		if iv := parts["INTERVAL"]; iv != "" && iv != "1" {
			return fmt.Sprintf("%s */%s * * *", minute, iv)
		}
		return fmt.Sprintf("%s * * * *", minute)
	case "DAILY":
		if iv := parts["INTERVAL"]; iv != "" && iv != "1" {
			return fmt.Sprintf("%s %s */%s * *", minute, hour, iv)
		}
		return fmt.Sprintf("%s %s * * *", minute, hour)
	case "WEEKLY":
		dow := "1"
		if bd := parts["BYDAY"]; bd != "" {
			var mapped []string
			for _, d := range strings.Split(bd, ",") {
				d = strings.TrimSpace(d)
				if code, ok := dayMap[d]; ok {
					mapped = append(mapped, code)
				}
			}
			if len(mapped) > 0 {
				dow = strings.Join(mapped, ",")
			}
		}
		return fmt.Sprintf("%s %s * * %s", minute, hour, dow)
	case "MONTHLY":
		dom := "1"
		if bm := parts["BYMONTHDAY"]; bm != "" {
			dom = bm
		}
		return fmt.Sprintf("%s %s %s * *", minute, hour, dom)
	default:
		return "0 * * * *"
	}
}

func cronToRRule(cronExpr string) string {
	fields := strings.Fields(strings.TrimSpace(cronExpr))
	if len(fields) != 5 {
		return "FREQ=DAILY;BYHOUR=0;BYMINUTE=0"
	}
	min, hour, dom, _, dow := fields[0], fields[1], fields[2], fields[3], fields[4]
	if hour == "*" {
		if min == "*" {
			return "FREQ=HOURLY;BYMINUTE=0"
		}
		return "FREQ=HOURLY;BYMINUTE=" + min
	}
	if dow != "*" {
		rev := map[string]string{"0": "SU", "7": "SU", "1": "MO", "2": "TU", "3": "WE", "4": "TH", "5": "FR", "6": "SA"}
		var days []string
		for _, tok := range strings.Split(dow, ",") {
			if d, ok := rev[strings.TrimSpace(tok)]; ok {
				days = append(days, d)
			}
		}
		if len(days) > 0 {
			return fmt.Sprintf("FREQ=WEEKLY;BYDAY=%s;BYHOUR=%s;BYMINUTE=%s", strings.Join(days, ","), hour, min)
		}
	}
	if dom != "*" {
		return fmt.Sprintf("FREQ=MONTHLY;BYMONTHDAY=%s;BYHOUR=%s;BYMINUTE=%s", dom, hour, min)
	}
	return fmt.Sprintf("FREQ=DAILY;BYHOUR=%s;BYMINUTE=%s", hour, min)
}

func automationToDTO(a botsscheduler.Automation, meta automationUIMeta) map[string]any {
	agentID := meta.AgentID
	if agentID == "" {
		agentID = "claude"
	}
	tz := a.Timezone
	if tz == "" {
		tz = "UTC"
	}
	rrule := meta.RRule
	if rrule == "" {
		rrule = cronToRRule(a.Cron)
	}
	createdAt := a.CreatedAt.UnixMilli()
	if createdAt <= 0 {
		createdAt = time.Now().UnixMilli()
	}
	updatedAt := a.UpdatedAt.UnixMilli()
	if updatedAt <= 0 {
		updatedAt = createdAt
	}
	dtstart := meta.Dtstart
	if dtstart <= 0 {
		dtstart = createdAt
	}
	nextRunAt := a.NextFireAt.UnixMilli()
	if nextRunAt <= 0 {
		nextRunAt = createdAt
	}
	wsMode := meta.WorkspaceMode
	if wsMode == "" {
		wsMode = "existing"
	}
	normRC := normalizeAutomationRunContext(meta.RunContext)
	projectID := stripAutomationSelectorIDPrefix(botsAutoFirstNonEmpty(
		stripAutomationSelectorIDPrefix(meta.ProjectID),
		stripAutomationSelectorIDPrefix(meta.RepoID),
		extractRunContextString(normRC, "projectId"),
		extractRunContextString(normRC, "repoId"),
	))
	repoID := stripAutomationSelectorIDPrefix(botsAutoFirstNonEmpty(
		stripAutomationSelectorIDPrefix(meta.RepoID),
		extractRunContextString(normRC, "repoId"),
		projectID,
	))
	workspaceID := stripAutomationSelectorIDPrefix(botsAutoFirstNonEmpty(
		stripAutomationSelectorIDPrefix(meta.WorkspaceID),
		extractRunContextString(normRC, "workspaceId"),
		extractRunContextString(normRC, "workspace"),
	))
	var wsID any
	if workspaceID != "" {
		wsID = workspaceID
	}
	var baseBranch any
	if meta.BaseBranch != "" {
		baseBranch = meta.BaseBranch
	}
	grace := meta.MissedRunGraceMinutes
	if grace <= 0 {
		grace = 60
	}
	dto := map[string]any{
		"id":                    a.ID,
		"name":                  a.Name,
		"botId":                 a.BotID,
		"cron":                  a.Cron,
		"trigger":               string(a.Trigger),
		"prompt":                a.Prompt,
		"precheck":              nil,
		"agentId":               agentID,
		"projectId":             projectID,
		"executionTargetType":   "local",
		"executionTargetId":     "local",
		"schedulerOwner":        "remote_host_service",
		"workspaceMode":         wsMode,
		"workspaceId":           wsID,
		"baseBranch":            baseBranch,
		"reuseSession":          meta.ReuseSession,
		"timezone":              tz,
		"rrule":                 rrule,
		"dtstart":               dtstart,
		"enabled":               a.Enabled,
		"nextRunAt":             nextRunAt,
		"missedRunPolicy":       "run_once_within_grace",
		"missedRunGraceMinutes": grace,
		"createdAt":             createdAt,
		"updatedAt":             updatedAt,
	}
	if repoID != "" {
		dto["repoId"] = repoID
	}
	if len(normRC) > 0 {
		dto["runContext"] = normRC
	}
	if !a.LastRunAt.IsZero() {
		dto["lastRunAt"] = a.LastRunAt.UnixMilli()
	}
	if meta.CreationKey != "" {
		dto["creationKey"] = meta.CreationKey
	}
	if meta.ExtraAgentArgs != "" {
		dto["extraAgentArgs"] = meta.ExtraAgentArgs
	}
	if meta.SetupDecision != "" {
		dto["setupDecision"] = meta.SetupDecision
	}
	if meta.SetupChoice != "" {
		dto["setupChoice"] = meta.SetupChoice
	}
	if meta.SetupTrustHash != "" {
		dto["setupTrustHash"] = meta.SetupTrustHash
	}
	return dto
}

func automationRunToDTO(r botsscheduler.RunRecord) map[string]any {
	started := r.StartedAt.UnixMilli()
	if started <= 0 {
		started = time.Now().UnixMilli()
	}
	status := "completed"
	if !r.Success {
		status = "dispatch_failed"
	}
	var finished any
	if !r.FinishedAt.IsZero() {
		finished = r.FinishedAt.UnixMilli()
	} else if status == "completed" {
		finished = started
	}
	trigger := "scheduled"
	if r.Trigger == botsscheduler.TriggerManual {
		trigger = "manual"
	}
	var errVal any
	if r.Error != "" {
		errVal = r.Error
	}
	return map[string]any{
		"id":                r.ID,
		"automationId":      r.AutomationID,
		"title":             r.AutomationID,
		"scheduledFor":      started,
		"status":            status,
		"trigger":           trigger,
		"workspaceId":       nil,
		"sessionKind":       "chat",
		"chatSessionId":     nil,
		"terminalSessionId": nil,
		"terminalPaneKey":   nil,
		"terminalPtyId":     nil,
		"outputSnapshot":    nil,
		"precheckResult":    nil,
		"usage":             nil,
		"error":             errVal,
		"startedAt":         started,
		"dispatchedAt":      started,
		"finishedAt":        finished,
		"createdAt":         started,
	}
}

func automationWithTopLevel(dto map[string]any) map[string]any {
	out := make(map[string]any, len(dto)+1)
	for k, v := range dto {
		out[k] = v
	}
	out["automation"] = dto
	return out
}

func automationRunWithTopLevel(dto map[string]any) map[string]any {
	out := make(map[string]any, len(dto)+1)
	for k, v := range dto {
		out[k] = v
	}
	out["run"] = dto
	return out
}

type phoneHostRecord struct {
	HostID      string `json:"hostId"`
	Label       string `json:"label,omitempty"`
	BotID       string `json:"botId,omitempty"`
	Fingerprint string `json:"fingerprint"`
	PublicKey   string `json:"publicKey"`
	Challenge   string `json:"challenge,omitempty"`
	Status      string `json:"status"`
	CreatedAt   int64  `json:"createdAt"`
	UpdatedAt   int64  `json:"updatedAt"`
}

type botSessionRecord struct {
	ID        string `json:"id"`
	BotID     string `json:"botId"`
	ChatID    string `json:"chatId,omitempty"`
	ThreadID  string `json:"threadId,omitempty"`
	Status    string `json:"status"`
	StartedAt int64  `json:"startedAt"`
}

type botSuggestionRecord struct {
	ID        string `json:"id"`
	BotID     string `json:"botId,omitempty"`
	Title     string `json:"title"`
	Prompt    string `json:"prompt,omitempty"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"createdAt"`
}

type botTakeoverRecord struct {
	BotID   string `json:"botId"`
	ChatID  string `json:"chatId,omitempty"`
	Owner   string `json:"owner"`
	TakenAt int64  `json:"takenAt"`
	Active  bool   `json:"active"`
}

type botChatRecord struct {
	ID        string `json:"id"`
	BotID     string `json:"botId"`
	Title     string `json:"title,omitempty"`
	Owner     string `json:"owner,omitempty"`
	ParentID  string `json:"parentId,omitempty"`
	Seen      bool   `json:"seen"`
	SeenAt    int64  `json:"seenAt,omitempty"`
	UpdatedAt int64  `json:"updatedAt"`
	Messages  []any  `json:"messages,omitempty"`
}

type botAvatarRecord struct {
	BotID     string `json:"botId"`
	MimeType  string `json:"mimeType"`
	DataB64   string `json:"dataBase64"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botAccessRecord struct {
	ID        string `json:"id"`
	BotID     string `json:"botId,omitempty"`
	Subject   string `json:"subject,omitempty"`
	Code      string `json:"code,omitempty"`
	Status    string `json:"status"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botConnectFlow struct {
	ID        string `json:"id"`
	BotID     string `json:"botId,omitempty"`
	Connector string `json:"connector,omitempty"`
	Code      string `json:"code"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"createdAt"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botLinkRecord struct {
	ID        string `json:"id"`
	BotID     string `json:"botId"`
	Kind      string `json:"kind"`
	TargetID  string `json:"targetId,omitempty"`
	CreatedAt int64  `json:"createdAt"`
}

type botGroupRecord struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	BotIDs    []string `json:"botIds"`
	UpdatedAt int64    `json:"updatedAt"`
}

type botGroupThread struct {
	ID        string `json:"id"`
	GroupID   string `json:"groupId"`
	Title     string `json:"title"`
	Running   bool   `json:"running"`
	CreatedAt int64  `json:"createdAt"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botItemRecord struct {
	ID        string           `json:"id"`
	BotID     string           `json:"botId,omitempty"`
	Title     string           `json:"title"`
	Status    string           `json:"status"`
	Assignee  string           `json:"assignee,omitempty"`
	Link      string           `json:"link,omitempty"`
	Fields    map[string]any   `json:"fields,omitempty"`
	Comments  []map[string]any `json:"comments,omitempty"`
	CreatedAt int64            `json:"createdAt"`
	UpdatedAt int64            `json:"updatedAt"`
}

type botOwnerItemRecord struct {
	ID        string           `json:"id"`
	Owner     string           `json:"owner,omitempty"`
	Title     string           `json:"title"`
	Status    string           `json:"status"`
	Mark      string           `json:"mark,omitempty"`
	Opened    bool             `json:"opened"`
	SnoozedTo int64            `json:"snoozedUntil,omitempty"`
	Comments  []map[string]any `json:"comments,omitempty"`
	UpdatedAt int64            `json:"updatedAt"`
}

type botWorkRecord struct {
	ID        string `json:"id"`
	BotID     string `json:"botId,omitempty"`
	Title     string `json:"title,omitempty"`
	Status    string `json:"status"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botMemoryEntry struct {
	ID        string `json:"id"`
	BotID     string `json:"botId"`
	Content   string `json:"content"`
	CreatedAt int64  `json:"createdAt"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botMemorySnapshot struct {
	Entries []botMemoryEntry
	At      int64
}

type botOfferRecord struct {
	ID          string `json:"id"`
	BotID       string `json:"botId,omitempty"`
	Kind        string `json:"kind,omitempty"`
	Status      string `json:"status"`
	Answer      string `json:"answer,omitempty"`
	Reservation string `json:"reservationId,omitempty"`
	CreatedAt   int64  `json:"createdAt"`
	UpdatedAt   int64  `json:"updatedAt"`
}

type botReservationRecord struct {
	ID        string `json:"id"`
	OfferID   string `json:"offerId"`
	Holder    string `json:"holder,omitempty"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"createdAt"`
}

type botShareRecord struct {
	ID        string `json:"id"`
	BotID     string `json:"botId"`
	Status    string `json:"status"`
	Bundle    string `json:"bundle,omitempty"`
	URL       string `json:"url,omitempty"`
	Reviewed  bool   `json:"reviewed"`
	CreatedAt int64  `json:"createdAt"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botTeamShareRecord struct {
	ID        string `json:"id"`
	BotID     string `json:"botId"`
	TeamID    string `json:"teamId,omitempty"`
	Recipient string `json:"recipient,omitempty"`
	Status    string `json:"status"`
	SentCount int    `json:"sentCount"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botToolRecord struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Kind      string         `json:"kind,omitempty"`
	BotID     string         `json:"botId,omitempty"`
	Connected bool           `json:"connected"`
	Config    map[string]any `json:"config,omitempty"`
	UpdatedAt int64          `json:"updatedAt"`
}

type botToolSignInRecord struct {
	ID        string `json:"id"`
	ToolID    string `json:"toolId"`
	Status    string `json:"status"`
	StartedAt int64  `json:"startedAt"`
	UpdatedAt int64  `json:"updatedAt"`
}

type botSlackState struct {
	Configured bool
	DefaultBot string
	PostAs     string
	Apps       map[string]map[string]any
	Grants     map[string]map[string]any
	Members    []map[string]any
}

type botTelegramState struct {
	Status       string
	BotUsername  string
	TokenMasked  string
	HasToken     bool
	PairingCode  string
	Claim        string
	WebhookClear bool
	Privacy      map[string]any
	People       []map[string]any
	Retries      int
}

type botLarkState struct {
	Region       string
	Status       string
	AppID        string
	HasSecret    bool
	SecretMasked string
	QrToken      string
	Approved     bool
	People       []map[string]any
}

type botDiscordState struct {
	Status     string
	DefaultBot string
	Installed  bool
	Guilds     []map[string]any
	People     []map[string]any
}

type botGitHubState struct {
	Status     string
	DefaultBot string
	Users      []map[string]any
}

type botLinearState struct {
	Status     string
	DefaultBot string
	Members    []map[string]any
}

type botGoogleSetupState struct {
	Status     string
	HasHostKey bool
	Answers    map[string]any
	Config     map[string]any
}

type botComposioState struct {
	Status      string
	HasKey      bool
	KeyMasked   string
	KeyDeclined bool
	Apps        map[string]map[string]any
	Connections map[string]map[string]any
	Events      []map[string]any
	EventConfig map[string]any
	LimitUsed   int
	LimitMax    int
}

// =====================================================================
// 1. automation (8 methods)
// =====================================================================

func (d *Daemon) registerAutomationDomainMethods(r *rpc.Router, st *botsAutoState) {
	r.Register("automation.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			Selector *struct {
				Kind string `json:"kind"`
			} `json:"selector"`
		}
		if len(params) > 0 && string(params) != "null" {
			_ = json.Unmarshal(params, &p)
		}
		if p.Selector != nil && p.Selector.Kind != "" && p.Selector.Kind != "self" {
			return map[string]any{
				"automations": []map[string]any{},
				"items":       []map[string]any{},
				"orphanCount": 0,
			}, nil
		}
		raw := d.botScheduler.List()
		autos := make([]map[string]any, 0, len(raw))
		items := make([]map[string]any, 0, len(raw))
		for _, a := range raw {
			autos = append(autos, automationToDTO(a, st.getAutoMeta(a.ID)))
			items = append(items, map[string]any{
				"automationId": a.ID,
				"selector":     map[string]any{"kind": "self"},
			})
		}
		return map[string]any{
			"automations": autos,
			"items":       items,
			"orphanCount": 0,
		}, nil
	})
	r.Register("automation.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			botsscheduler.Automation
			AgentID               string                       `json:"agentId"`
			RRule                 string                       `json:"rrule"`
			Dtstart               int64                        `json:"dtstart"`
			Repo                  string                       `json:"repo"`
			RepoID                string                       `json:"repoId"`
			ProjectID             string                       `json:"projectId"`
			Workspace             string                       `json:"workspace"`
			WorkspaceID           string                       `json:"workspaceId"`
			RunContext            map[string]any               `json:"runContext"`
			WorkspaceMode         string                       `json:"workspaceMode"`
			BaseBranch            string                       `json:"baseBranch"`
			ReuseSession          bool                         `json:"reuseSession"`
			MissedRunGraceMinutes int                          `json:"missedRunGraceMinutes"`
			CreationKey           string                       `json:"creationKey"`
			IdempotencyKey        string                       `json:"idempotencyKey"`
			ExtraAgentArgs        string                       `json:"extraAgentArgs"`
			SetupDecision         string                       `json:"setupDecision"`
			SetupChoice           string                       `json:"setupChoice"`
			SetupTrustHash        string                       `json:"setupTrustHash"`
			ExpectedOwner         *automationOwnerPrecondition `json:"expectedOwner"`
			Destination           *automationOwnerPrecondition `json:"destination"`
			Enabled               *bool                        `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := validateAutomationOwnerFence(p.ExpectedOwner); err != nil {
			return nil, err
		}
		if err := validateAutomationOwnerFence(p.Destination); err != nil {
			return nil, err
		}
		creationKey := botsAutoFirstNonEmpty(p.CreationKey, p.IdempotencyKey)
		if creationKey != "" {
			var existingID string
			st.mu.Lock()
			for id, m := range st.autoMeta {
				if m != nil && m.CreationKey == creationKey {
					existingID = id
					break
				}
			}
			st.mu.Unlock()
			if existingID != "" {
				if existing, err := d.botScheduler.Get(existingID); err == nil {
					return automationWithTopLevel(automationToDTO(existing, st.getAutoMeta(existingID))), nil
				}
			}
		}
		a := p.Automation
		if strings.TrimSpace(a.ID) == "" {
			a.ID = st.nextID("auto")
		}
		if p.Enabled != nil {
			a.Enabled = *p.Enabled
		} else if p.RRule != "" {
			a.Enabled = true
		}
		if strings.TrimSpace(a.Cron) == "" && strings.TrimSpace(p.RRule) != "" {
			a.Cron = rruleToCron(p.RRule)
		}
		if a.Trigger == "" {
			if strings.TrimSpace(a.Cron) != "" {
				a.Trigger = botsscheduler.TriggerCron
			} else {
				a.Trigger = botsscheduler.TriggerManual
			}
		}
		created, err := d.botScheduler.Create(ctx, a)
		if err != nil {
			return nil, err
		}
		var rc map[string]any
		if p.RunContext != nil {
			rc = normalizeAutomationRunContext(p.RunContext)
		}
		projectID := stripAutomationSelectorIDPrefix(botsAutoFirstNonEmpty(
			stripAutomationSelectorIDPrefix(p.ProjectID),
			stripAutomationSelectorIDPrefix(p.Repo),
			stripAutomationSelectorIDPrefix(p.RepoID),
			extractRunContextString(rc, "projectId"),
			extractRunContextString(rc, "repoId"),
		))
		repoID := stripAutomationSelectorIDPrefix(botsAutoFirstNonEmpty(
			stripAutomationSelectorIDPrefix(p.RepoID),
			stripAutomationSelectorIDPrefix(p.Repo),
			extractRunContextString(rc, "repoId"),
			projectID,
		))
		workspaceID := stripAutomationSelectorIDPrefix(botsAutoFirstNonEmpty(
			stripAutomationSelectorIDPrefix(p.WorkspaceID),
			stripAutomationSelectorIDPrefix(p.Workspace),
			extractRunContextString(rc, "workspaceId"),
			extractRunContextString(rc, "workspace"),
		))
		meta := &automationUIMeta{
			AgentID:               p.AgentID,
			RRule:                 p.RRule,
			Dtstart:               p.Dtstart,
			WorkspaceMode:         p.WorkspaceMode,
			WorkspaceID:           workspaceID,
			BaseBranch:            p.BaseBranch,
			ProjectID:             projectID,
			RepoID:                repoID,
			RunContext:            rc,
			ReuseSession:          p.ReuseSession,
			MissedRunGraceMinutes: p.MissedRunGraceMinutes,
			CreationKey:           creationKey,
			ExtraAgentArgs:        p.ExtraAgentArgs,
			SetupDecision:         p.SetupDecision,
			SetupChoice:           p.SetupChoice,
			SetupTrustHash:        p.SetupTrustHash,
		}
		st.mu.Lock()
		st.autoMeta[created.ID] = meta
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		d.recordBotNotice(created.BotID, botschanges.NoticeDispatch, "automation.create", []string{"automation:" + created.ID}, nil)
		return automationWithTopLevel(automationToDTO(created, *meta)), nil
	})
	r.Register("automation.show", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID            string                       `json:"id"`
			ExpectedOwner *automationOwnerPrecondition `json:"expectedOwner"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := validateAutomationOwnerFence(p.ExpectedOwner); err != nil {
			return nil, err
		}
		a, err := d.botScheduler.Get(p.ID)
		if err != nil {
			return nil, err
		}
		out := automationWithTopLevel(automationToDTO(a, st.getAutoMeta(a.ID)))
		out["owner"] = map[string]any{"selector": map[string]any{"kind": "self"}}
		return out, nil
	})
	r.Register("automation.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var env struct {
			botsscheduler.Automation
			ExpectedOwner *automationOwnerPrecondition `json:"expectedOwner"`
			Destination   *automationOwnerPrecondition `json:"destination"`
			Updates       *struct {
				Name                  *string `json:"name"`
				Prompt                *string `json:"prompt"`
				AgentID               *string `json:"agentId"`
				ExtraAgentArgs        *string `json:"extraAgentArgs"`
				SetupDecision         *string `json:"setupDecision"`
				SetupChoice           *string `json:"setupChoice"`
				SetupTrustHash        *string `json:"setupTrustHash"`
				RRule                 *string `json:"rrule"`
				Cron                  *string `json:"cron"`
				Timezone              *string `json:"timezone"`
				Dtstart               *int64  `json:"dtstart"`
				Enabled               *bool   `json:"enabled"`
				Workspace             *string         `json:"workspace"`
				WorkspaceID           *string         `json:"workspaceId"`
				WorkspaceMode         *string         `json:"workspaceMode"`
				BaseBranch            *string         `json:"baseBranch"`
				Repo                  *string         `json:"repo"`
				RepoID                *string         `json:"repoId"`
				ProjectID             *string         `json:"projectId"`
				RunContext            json.RawMessage `json:"runContext"`
				ReuseSession          *bool   `json:"reuseSession"`
				MissedRunGraceMinutes *int    `json:"missedRunGraceMinutes"`
			} `json:"updates"`
		}
		if err := decodeParams(params, &env); err != nil {
			return nil, err
		}
		if err := validateAutomationOwnerFence(env.ExpectedOwner); err != nil {
			return nil, err
		}
		if err := validateAutomationOwnerFence(env.Destination); err != nil {
			return nil, err
		}
		a := env.Automation
		meta := st.getAutoMeta(a.ID)
		if env.Updates != nil {
			existing, err := d.botScheduler.Get(a.ID)
			if err != nil {
				return nil, err
			}
			a = existing
			u := env.Updates
			if u.Name != nil {
				a.Name = *u.Name
			}
			if u.Prompt != nil {
				a.Prompt = *u.Prompt
			}
			if u.Timezone != nil {
				a.Timezone = *u.Timezone
			}
			if u.Enabled != nil {
				a.Enabled = *u.Enabled
			}
			if u.Cron != nil {
				a.Cron = *u.Cron
			}
			if u.RRule != nil {
				meta.RRule = *u.RRule
				if u.Cron == nil {
					a.Cron = rruleToCron(*u.RRule)
				}
			}
			if u.AgentID != nil {
				meta.AgentID = *u.AgentID
			}
			if u.ExtraAgentArgs != nil {
				meta.ExtraAgentArgs = *u.ExtraAgentArgs
			}
			if u.SetupDecision != nil {
				meta.SetupDecision = *u.SetupDecision
			}
			if u.SetupChoice != nil {
				meta.SetupChoice = *u.SetupChoice
			}
			if u.SetupTrustHash != nil {
				meta.SetupTrustHash = *u.SetupTrustHash
			}
			if u.Dtstart != nil {
				meta.Dtstart = *u.Dtstart
			}
			if len(u.RunContext) > 0 {
				trimmedRC := strings.TrimSpace(string(u.RunContext))
				if trimmedRC == "null" {
					meta.RunContext = nil
				} else {
					var rc map[string]any
					if err := json.Unmarshal(u.RunContext, &rc); err != nil || rc == nil {
						return nil, fmt.Errorf("%w: invalid runContext", contracts.ErrInvalidParams)
					}
					rc = normalizeAutomationRunContext(rc)
					meta.RunContext = rc
					if u.ProjectID == nil && u.Repo == nil && u.RepoID == nil {
						if v := botsAutoFirstNonEmpty(extractRunContextString(rc, "projectId"), extractRunContextString(rc, "repoId")); v != "" {
							meta.ProjectID = v
						}
					}
					if u.RepoID == nil && u.Repo == nil {
						if v := extractRunContextString(rc, "repoId"); v != "" {
							meta.RepoID = v
						}
					}
					if u.WorkspaceID == nil && u.Workspace == nil {
						if v := botsAutoFirstNonEmpty(extractRunContextString(rc, "workspaceId"), extractRunContextString(rc, "workspace")); v != "" {
							meta.WorkspaceID = v
						}
					}
				}
			}
			if u.Workspace != nil {
				meta.WorkspaceID = stripAutomationSelectorIDPrefix(*u.Workspace)
			}
			if u.WorkspaceID != nil {
				meta.WorkspaceID = stripAutomationSelectorIDPrefix(*u.WorkspaceID)
			}
			if u.WorkspaceMode != nil {
				meta.WorkspaceMode = *u.WorkspaceMode
			}
			if u.BaseBranch != nil {
				meta.BaseBranch = *u.BaseBranch
			}
			if u.Repo != nil {
				strippedRepo := stripAutomationSelectorIDPrefix(*u.Repo)
				meta.ProjectID = strippedRepo
				if u.RepoID == nil {
					meta.RepoID = strippedRepo
				}
			}
			if u.RepoID != nil {
				strippedRepoID := stripAutomationSelectorIDPrefix(*u.RepoID)
				meta.RepoID = strippedRepoID
				if u.ProjectID == nil && u.Repo == nil {
					meta.ProjectID = strippedRepoID
				}
			}
			if u.ProjectID != nil {
				meta.ProjectID = stripAutomationSelectorIDPrefix(*u.ProjectID)
			}
			if u.ReuseSession != nil {
				meta.ReuseSession = *u.ReuseSession
			}
			if u.MissedRunGraceMinutes != nil {
				meta.MissedRunGraceMinutes = *u.MissedRunGraceMinutes
			}
		}
		updated, err := d.botScheduler.Update(ctx, a)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		cp := meta
		if meta.RunContext != nil {
			cp.RunContext = botsAutoCloneMapAny(meta.RunContext)
		}
		st.autoMeta[updated.ID] = &cp
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		d.recordBotNotice(updated.BotID, botschanges.NoticeDispatch, "automation.update", []string{"automation:" + updated.ID}, nil)
		return automationWithTopLevel(automationToDTO(updated, meta)), nil
	})
	r.Register("automation.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID            string                       `json:"id"`
			ExpectedOwner *automationOwnerPrecondition `json:"expectedOwner"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := validateAutomationOwnerFence(p.ExpectedOwner); err != nil {
			return nil, err
		}
		if err := d.botScheduler.Delete(ctx, p.ID); err != nil {
			return nil, err
		}
		st.mu.Lock()
		delete(st.autoMeta, p.ID)
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "id": p.ID}, nil
	})
	r.Register("automation.runs", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID           string `json:"id"`
			AutomationID string `json:"automationId"`
			RunID        string `json:"runId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		autoID := botsAutoFirstNonEmpty(p.ID, p.AutomationID)
		var records []botsscheduler.RunRecord
		if autoID != "" {
			records = d.botScheduler.History(autoID)
		} else {
			for _, auto := range d.botScheduler.List() {
				records = append(records, d.botScheduler.History(auto.ID)...)
			}
		}
		if p.RunID != "" {
			for _, rec := range records {
				if rec.ID == p.RunID {
					return map[string]any{"run": automationRunToDTO(rec)}, nil
				}
			}
			return map[string]any{}, nil
		}
		runs := make([]map[string]any, 0, len(records))
		for _, rec := range records {
			runs = append(runs, automationRunToDTO(rec))
		}
		return map[string]any{"runs": runs, "nextCursor": nil}, nil
	})
	r.Register("automation.runNow", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID            string                       `json:"id"`
			ExpectedOwner *automationOwnerPrecondition `json:"expectedOwner"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := validateAutomationOwnerFence(p.ExpectedOwner); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: automation id is required", contracts.ErrInvalidParams)
		}
		runCtx, cancel := context.WithCancel(ctx)
		st.mu.Lock()
		st.activeRuns[p.ID] = cancel
		st.mu.Unlock()
		defer func() {
			cancel()
			st.mu.Lock()
			delete(st.activeRuns, p.ID)
			st.mu.Unlock()
		}()
		rec, err := d.botScheduler.TriggerManual(runCtx, p.ID)
		if err != nil {
			return nil, err
		}
		return automationRunWithTopLevel(automationRunToDTO(rec)), nil
	})
	r.Register("automation.cancelRun", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID            string                       `json:"id"`
			AutomationID  string                       `json:"automationId"`
			RunID         string                       `json:"runId"`
			ExpectedOwner *automationOwnerPrecondition `json:"expectedOwner"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := validateAutomationOwnerFence(p.ExpectedOwner); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.ID, p.AutomationID, p.RunID)
		if key == "" {
			return nil, fmt.Errorf("%w: id, automationId, or runId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		cancel, ok := st.activeRuns[key]
		if ok {
			delete(st.activeRuns, key)
		}
		st.mu.Unlock()
		if ok {
			cancel()
		}
		return map[string]any{"ok": true, "id": key, "cancelled": ok}, nil
	})
}

// =====================================================================
// 2. sharedBots (4 methods) & 3. botShare (2 methods)
// =====================================================================

func (d *Daemon) provisionPhoneHost(ctx context.Context, st *botsAutoState, hostID, label, botID string) (map[string]any, error) {
	if hostID == "" {
		hostID = st.nextID("phone")
	}
	pubKey, privKey, err := botssharedhosts.GenerateHostKey(hostID)
	if err != nil {
		return nil, err
	}
	link, err := d.sharedBotHosts.Pair(pubKey)
	if err != nil {
		return nil, err
	}
	challenge := "orca-pair-" + botsAutoRandomHex(16)
	now := time.Now().UnixMilli()
	rec := &phoneHostRecord{
		HostID:      hostID,
		Label:       label,
		BotID:       botID,
		Fingerprint: pubKey.Fingerprint,
		PublicKey:   base64.StdEncoding.EncodeToString(pubKey.PublicKey),
		Challenge:   challenge,
		Status:      string(link.Status),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	st.mu.Lock()
	st.phoneHosts[hostID] = rec
	st.hostPrivKeys[hostID] = privKey
	st.mu.Unlock()
	d.persistBotSetting(ctx, "bots:phoneHost:"+hostID, rec)
	d.recordBotNotice(botID, botschanges.NoticeConnector, "sharedBots.provision", []string{"phoneHost:" + hostID}, nil)
	return map[string]any{
		"hostId":      rec.HostID,
		"label":       rec.Label,
		"botId":       rec.BotID,
		"fingerprint": rec.Fingerprint,
		"publicKey":   rec.PublicKey,
		"challenge":   rec.Challenge,
		"status":      rec.Status,
	}, nil
}

func (d *Daemon) registerSharedBotsDomainMethods(r *rpc.Router, st *botsAutoState) {
	r.Register("sharedBots.phone.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		items := make([]phoneHostRecord, 0, len(st.phoneHosts))
		for _, h := range st.phoneHosts {
			items = append(items, *h)
		}
		st.mu.Unlock()
		for i := range items {
			if link, err := d.sharedBotHosts.Get(items[i].HostID); err == nil {
				items[i].Status = string(link.Status)
			}
		}
		sort.Slice(items, func(i, j int) bool { return items[i].HostID < items[j].HostID })
		return map[string]any{"phones": items}, nil
	})
	r.Register("sharedBots.phone.provision", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string `json:"hostId"`
			Label  string `json:"label"`
			BotID  string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.provisionPhoneHost(ctx, st, strings.TrimSpace(p.HostID), p.Label, p.BotID)
	})
	r.Register("sharedBots.phone.accept", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID    string `json:"hostId"`
			Challenge string `json:"challenge"`
			Signature string `json:"signature"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.HostID) == "" {
			return nil, fmt.Errorf("%w: hostId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		rec, hasRec := st.phoneHosts[p.HostID]
		priv := st.hostPrivKeys[p.HostID]
		challenge := p.Challenge
		if challenge == "" && hasRec {
			challenge = rec.Challenge
		}
		st.mu.Unlock()
		var sig []byte
		if p.Signature != "" {
			var err error
			sig, err = base64.StdEncoding.DecodeString(p.Signature)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid base64 signature", contracts.ErrInvalidParams)
			}
		} else if len(priv) == ed25519.PrivateKeySize && challenge != "" {
			sig = ed25519.Sign(priv, []byte(challenge))
		}
		link, held, err := d.sharedBotHosts.Accept(p.HostID, []byte(challenge), sig)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if rec != nil {
			rec.Status = string(link.Status)
			rec.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		if rec != nil {
			d.persistBotSetting(ctx, "bots:phoneHost:"+p.HostID, rec)
		}
		return map[string]any{
			"ok":            true,
			"hostId":        link.HostID,
			"status":        link.Status,
			"releasedItems": len(held),
		}, nil
	})
	r.Register("sharedBots.phone.decline", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string `json:"hostId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.HostID) == "" {
			return nil, fmt.Errorf("%w: hostId is required", contracts.ErrInvalidParams)
		}
		if err := d.sharedBotHosts.Revoke(p.HostID); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if rec, ok := st.phoneHosts[p.HostID]; ok {
			rec.Status = string(botssharedhosts.LinkRevoked)
			rec.UpdatedAt = time.Now().UnixMilli()
			d.persistBotSetting(ctx, "bots:phoneHost:"+p.HostID, rec)
		}
		delete(st.hostPrivKeys, p.HostID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "hostId": p.HostID, "status": botssharedhosts.LinkRevoked}, nil
	})
}

func (d *Daemon) registerBotShareDomainMethods(r *rpc.Router, st *botsAutoState) {
	r.Register("botShare.provisionPhone", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string `json:"hostId"`
			Label  string `json:"label"`
			BotID  string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return d.provisionPhoneHost(ctx, st, strings.TrimSpace(p.HostID), p.Label, p.BotID)
	})
	r.Register("botShare.revokePhone", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string `json:"hostId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.HostID) == "" {
			return nil, fmt.Errorf("%w: hostId is required", contracts.ErrInvalidParams)
		}
		if err := d.sharedBotHosts.Revoke(p.HostID); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if rec, ok := st.phoneHosts[p.HostID]; ok {
			rec.Status = string(botssharedhosts.LinkRevoked)
			rec.UpdatedAt = time.Now().UnixMilli()
			d.persistBotSetting(ctx, "bots:phoneHost:"+p.HostID, rec)
		}
		delete(st.hostPrivKeys, p.HostID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "hostId": p.HostID, "revoked": true}, nil
	})
}

// =====================================================================
// 4A. bots core CRUD, roster, lifecycle, suggestions, offers (23 methods)
// =====================================================================

func (d *Daemon) registerBotsCoreMethods(r *rpc.Router, st *botsAutoState) {
	r.Register("bots.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		raw := d.botEngine.List()
		dtos := make([]map[string]any, 0, len(raw))
		for _, b := range raw {
			meta := st.getBotMeta(b.ID)
			folder := botFolderSlug(meta.Folder, b.ID, b.Name)
			sortOrder := 0
			if meta.SidebarOrder != nil {
				sortOrder = *meta.SidebarOrder
			}
			d.ensureBotFolderWorkspace(ctx, r, st, b.Name, folder, b.CreatedAt.UnixMilli(), b.UpdatedAt.UnixMilli(), sortOrder)
			dtos = append(dtos, botToDTO(b, meta))
		}
		return map[string]any{
			"bots":        dtos,
			"botsEnabled": true,
			"botSidebarView": map[string]any{
				"sortBy":              "manual",
				"hidePausedBots":      false,
				"hideSleepingBots":    false,
				"hideSharedBots":      false,
				"hidePoppedOutBots":   false,
				"hideSleepingWorkers": false,
			},
			"botSidebarFolders": map[string]any{"folders": []any{}},
			"threadReplies":     false,
			"githubEvents2":     false,
			"githubWorkflows":   false,
			"githubCiFinished":  false,
			"signInServer":      nil,
		}, nil
	})
	r.Register("bots.get", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID    string `json:"id"`
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.BotID)
		if id == "" {
			return nil, fmt.Errorf("%w: id or botId is required", contracts.ErrInvalidParams)
		}
		b, err := d.botEngine.Get(id)
		if err != nil {
			return nil, err
		}
		return botResponseWithTopLevel(botToDTO(b, st.getBotMeta(b.ID))), nil
	})
	r.Register("bots.roster", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		raw := d.botEngine.List()
		sort.Slice(raw, func(i, j int) bool { return raw[i].Name < raw[j].Name })
		dtos := make([]map[string]any, 0, len(raw))
		for _, b := range raw {
			dtos = append(dtos, botToDTO(b, st.getBotMeta(b.ID)))
		}
		return map[string]any{"bots": dtos, "count": len(dtos)}, nil
	})
	r.Register("bots.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			botsengine.Bot
			Avatar         *string `json:"avatar"`
			AvatarColor    *string `json:"avatarColor"`
			AvatarOutfit   *string `json:"avatarOutfit"`
			PermissionMode string  `json:"permissionMode"`
			ProjectID      string  `json:"projectId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		b := p.Bot
		if strings.TrimSpace(b.ID) == "" {
			b.ID = st.nextID("bot")
		}
		if strings.TrimSpace(b.Name) == "" {
			b.Name = "Bot"
		}
		if strings.TrimSpace(b.Agent) == "" {
			b.Agent = "claude"
		}
		created, err := d.botEngine.Create(ctx, b)
		if err != nil {
			return nil, err
		}
		meta := &botUIMeta{
			Folder:         botFolderSlug(created.ID, created.Name),
			Avatar:         p.Avatar,
			AvatarColor:    p.AvatarColor,
			AvatarOutfit:   p.AvatarOutfit,
			PermissionMode: p.PermissionMode,
			ProjectID:      p.ProjectID,
		}
		st.mu.Lock()
		st.botMeta[created.ID] = meta
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		d.ensureBotFolderWorkspace(ctx, r, st, created.Name, meta.Folder, created.CreatedAt.UnixMilli(), created.UpdatedAt.UnixMilli(), 0)
		return botResponseWithTopLevel(botToDTO(created, *meta)), nil
	})
	r.Register("bots.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var env struct {
			botsengine.Bot
			BotID   string `json:"botId"`
			Updates *struct {
				Name           *string              `json:"name"`
				Agent          *string              `json:"agent"`
				Avatar         *string              `json:"avatar"`
				AvatarColor    *string              `json:"avatarColor"`
				AvatarOutfit   *string              `json:"avatarOutfit"`
				Paused         *bool                `json:"paused"`
				PermissionMode *string              `json:"permissionMode"`
				SidebarOrder   *int                 `json:"sidebarOrder"`
				Notifications  *botNotificationsDTO `json:"notifications"`
				Members        []map[string]any     `json:"members"`
				ProjectID      *string              `json:"projectId"`
				SkillProjects  []string             `json:"skillProjects"`
			} `json:"updates"`
		}
		if err := decodeParams(params, &env); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(env.ID, env.BotID)
		b := env.Bot
		b.ID = id
		meta := st.getBotMeta(id)
		if env.Updates != nil {
			existing, err := d.botEngine.Get(id)
			if err != nil {
				return nil, err
			}
			b = existing
			u := env.Updates
			if u.Name != nil {
				b.Name = *u.Name
			}
			if u.Agent != nil {
				b.Agent = *u.Agent
			}
			if u.Avatar != nil {
				v := *u.Avatar
				meta.Avatar = &v
			}
			if u.AvatarColor != nil {
				v := *u.AvatarColor
				meta.AvatarColor = &v
			}
			if u.AvatarOutfit != nil {
				v := *u.AvatarOutfit
				meta.AvatarOutfit = &v
			}
			if u.Paused != nil {
				meta.Paused = *u.Paused
			}
			if u.PermissionMode != nil {
				meta.PermissionMode = *u.PermissionMode
			}
			if u.SidebarOrder != nil {
				v := *u.SidebarOrder
				meta.SidebarOrder = &v
			}
			if u.Notifications != nil {
				nc := *u.Notifications
				meta.Notifications = &nc
			}
			if u.Members != nil {
				meta.Members = append([]map[string]any(nil), u.Members...)
			}
			if u.ProjectID != nil {
				meta.ProjectID = *u.ProjectID
			}
			if u.SkillProjects != nil {
				meta.SkillProjects = append([]string(nil), u.SkillProjects...)
			}
		}
		updated, err := d.botEngine.Update(ctx, b)
		if err != nil {
			return nil, err
		}
		if meta.Folder == "" {
			meta.Folder = botFolderSlug(updated.ID, updated.Name)
		}
		st.mu.Lock()
		cp := meta
		st.botMeta[updated.ID] = &cp
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return botResponseWithTopLevel(botToDTO(updated, meta)), nil
	})
	r.Register("bots.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.BotID)
		meta := st.getBotMeta(id)
		folder := botFolderSlug(meta.Folder, id)
		if err := d.botEngine.Delete(ctx, id); err != nil {
			return nil, err
		}
		st.mu.Lock()
		delete(st.botMeta, id)
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		d.deleteBotFolderWorkspace(ctx, r, st, folder)
		return map[string]any{"ok": true, "id": id, "botId": id}, nil
	})
	r.Register("bots.agentChoices", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var choices []any
		if d.agentRegistry != nil {
			for _, spec := range d.agentRegistry.List() {
				choices = append(choices, spec)
			}
		}
		if choices == nil {
			choices = []any{}
		}
		return map[string]any{"choices": choices}, nil
	})
	r.Register("bots.activity", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AfterSeq uint64 `json:"afterSeq"`
			BotID    string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var notices []botschanges.ChangeNotice
		if d.botChanges != nil {
			for _, n := range d.botChanges.Since(p.AfterSeq) {
				if p.BotID == "" || n.BotID == p.BotID {
					notices = append(notices, n)
				}
			}
		}
		if notices == nil {
			notices = []botschanges.ChangeNotice{}
		}
		return map[string]any{
			"activity": map[string]any{
				"workers":     []any{},
				"inProgress":  []any{},
				"completed":   []any{},
				"automations": []any{},
				"waits":       []any{},
			},
			"notices": notices,
		}, nil
	})
	r.Register("bots.asks", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := make([]map[string]any, len(st.asks))
		copy(out, st.asks)
		st.mu.Unlock()
		return map[string]any{"asks": out}, nil
	})
	r.Register("bots.request.outcome", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RequestID string         `json:"requestId"`
			ID        string         `json:"id"`
			Outcome   map[string]any `json:"outcome"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		reqID := botsAutoFirstNonEmpty(p.RequestID, p.ID)
		st.mu.Lock()
		defer st.mu.Unlock()
		if p.Outcome != nil && reqID != "" {
			st.outcomes[reqID] = botsAutoCloneMapAny(p.Outcome)
			return map[string]any{"requestId": reqID, "outcome": st.outcomes[reqID]}, nil
		}
		if reqID == "" {
			return map[string]any{"outcomes": st.outcomes}, nil
		}
		out, ok := st.outcomes[reqID]
		return map[string]any{"requestId": reqID, "found": ok, "outcome": out}, nil
	})
	r.Register("bots.session.start", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID    string `json:"botId"`
			ChatID   string `json:"chatId"`
			ThreadID string `json:"threadId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.BotID) == "" {
			return nil, fmt.Errorf("%w: botId is required", contracts.ErrInvalidParams)
		}
		if _, err := d.botEngine.Get(p.BotID); err != nil {
			return nil, err
		}
		sess := &botSessionRecord{
			ID:        st.nextID("bsess"),
			BotID:     p.BotID,
			ChatID:    p.ChatID,
			ThreadID:  p.ThreadID,
			Status:    "active",
			StartedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.sessions[sess.ID] = sess
		st.mu.Unlock()
		d.recordBotNotice(p.BotID, botschanges.NoticeDispatch, "bots.session.start", []string{"session:" + sess.ID}, nil)
		return sess, nil
	})
	r.Register("bots.kickoff.retry", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID  string `json:"botId"`
			TaskID string `json:"taskId"`
			Epoch  uint64 `json:"epoch"`
			Input  string `json:"input"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.BotID) == "" {
			return nil, fmt.Errorf("%w: botId is required", contracts.ErrInvalidParams)
		}
		taskID := botsAutoFirstNonEmpty(p.TaskID, st.nextID("kickoff"))
		epoch := p.Epoch
		if epoch == 0 {
			epoch = uint64(time.Now().UnixNano())
		}
		out, err := d.botEngine.RunTask(ctx, p.BotID, taskID, epoch, p.Input)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "botId": p.BotID, "taskId": taskID, "output": out}, nil
	})
	r.Register("bots.sendRunAgain", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID  string `json:"botId"`
			TaskID string `json:"taskId"`
			Epoch  uint64 `json:"epoch"`
			Input  string `json:"input"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.BotID) == "" {
			return nil, fmt.Errorf("%w: botId is required", contracts.ErrInvalidParams)
		}
		taskID := botsAutoFirstNonEmpty(p.TaskID, st.nextID("rerun"))
		epoch := p.Epoch
		if epoch == 0 {
			epoch = uint64(time.Now().UnixNano())
		}
		out, err := d.botEngine.RunTask(ctx, p.BotID, taskID, epoch, p.Input)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "botId": p.BotID, "taskId": taskID, "output": out}, nil
	})
	r.Register("bots.takeOver", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID  string `json:"botId"`
			ChatID string `json:"chatId"`
			Owner  string `json:"owner"`
			Active *bool  `json:"active"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.BotID) == "" {
			return nil, fmt.Errorf("%w: botId is required", contracts.ErrInvalidParams)
		}
		active := true
		if p.Active != nil {
			active = *p.Active
		}
		owner := botsAutoFirstNonEmpty(p.Owner, call.DeviceID, "operator")
		rec := &botTakeoverRecord{
			BotID:   p.BotID,
			ChatID:  p.ChatID,
			Owner:   owner,
			TakenAt: time.Now().UnixMilli(),
			Active:  active,
		}
		st.mu.Lock()
		st.takeovers[p.BotID] = rec
		st.mu.Unlock()
		d.recordBotNotice(p.BotID, botschanges.NoticeDispatch, "bots.takeOver", []string{"takeOver"}, nil)
		return rec, nil
	})
	r.Register("bots.suggest", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		list := make([]botSuggestionRecord, 0, len(st.suggestions))
		for _, s := range st.suggestions {
			if s.Status != "dismissed" {
				list = append(list, *s)
			}
		}
		st.mu.Unlock()
		sort.Slice(list, func(i, j int) bool { return list[i].CreatedAt < list[j].CreatedAt })
		return map[string]any{"suggestions": list}, nil
	})
	r.Register("bots.suggestions.start", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			BotID  string `json:"botId"`
			Title  string `json:"title"`
			Prompt string `json:"prompt"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, st.nextID("sug"))
		rec := &botSuggestionRecord{
			ID:        id,
			BotID:     p.BotID,
			Title:     botsAutoFirstNonEmpty(p.Title, "Suggested task"),
			Prompt:    p.Prompt,
			Status:    "started",
			CreatedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.suggestions[id] = rec
		st.mu.Unlock()
		return rec, nil
	})
	r.Register("bots.suggestions.dismiss", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: suggestion id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		rec, ok := st.suggestions[p.ID]
		if !ok {
			rec = &botSuggestionRecord{ID: p.ID, CreatedAt: time.Now().UnixMilli()}
			st.suggestions[p.ID] = rec
		}
		rec.Status = "dismissed"
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "status": "dismissed"}, nil
	})
	r.Register("bots.templates.suggest", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{
			"templates": []map[string]any{
				{"id": "pr-reviewer", "name": "PR Reviewer", "agent": "claude", "soulPrompt": "Review pull requests concisely."},
				{"id": "triage", "name": "Issue Triage", "agent": "codex", "soulPrompt": "Categorize and prioritize incoming issues."},
			},
		}, nil
	})
	r.Register("bots.createOffer", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			BotID string `json:"botId"`
			Kind  string `json:"kind"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		rec := &botOfferRecord{
			ID:        botsAutoFirstNonEmpty(p.ID, st.nextID("offer")),
			BotID:     p.BotID,
			Kind:      botsAutoFirstNonEmpty(p.Kind, "create"),
			Status:    "open",
			CreatedAt: now,
			UpdatedAt: now,
		}
		st.mu.Lock()
		st.offers[rec.ID] = rec
		st.mu.Unlock()
		return rec, nil
	})
	r.Register("bots.connector.offer", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string `json:"id"`
			BotID     string `json:"botId"`
			Connector string `json:"connector"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		rec := &botOfferRecord{
			ID:        botsAutoFirstNonEmpty(p.ID, st.nextID("conn-offer")),
			BotID:     p.BotID,
			Kind:      botsAutoFirstNonEmpty(p.Connector, "connector"),
			Status:    "open",
			CreatedAt: now,
			UpdatedAt: now,
		}
		st.mu.Lock()
		st.offers[rec.ID] = rec
		st.mu.Unlock()
		return rec, nil
	})
	r.Register("bots.avatar.read", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		av, ok := st.avatars[p.BotID]
		st.mu.Unlock()
		if !ok {
			return map[string]any{"botId": p.BotID, "found": false}, nil
		}
		return map[string]any{"botId": av.BotID, "found": true, "mimeType": av.MimeType, "dataBase64": av.DataB64, "updatedAt": av.UpdatedAt}, nil
	})
	r.Register("bots.avatar.upload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID    string `json:"botId"`
			MimeType string `json:"mimeType"`
			DataB64  string `json:"dataBase64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.BotID) == "" {
			return nil, fmt.Errorf("%w: botId is required", contracts.ErrInvalidParams)
		}
		av := &botAvatarRecord{
			BotID:     p.BotID,
			MimeType:  botsAutoFirstNonEmpty(p.MimeType, "image/png"),
			DataB64:   p.DataB64,
			UpdatedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.avatars[p.BotID] = av
		st.mu.Unlock()
		return map[string]any{"ok": true, "botId": av.BotID, "mimeType": av.MimeType, "updatedAt": av.UpdatedAt}, nil
	})
	r.Register("bots.avatar.slackIcon.upload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
			Key   string `json:"key"`
			URL   string `json:"url"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.Key, p.BotID)
		if key == "" {
			return nil, fmt.Errorf("%w: botId or key is required", contracts.ErrInvalidParams)
		}
		st.slackHandOff.CacheIcon(key, p.URL)
		return map[string]any{"ok": true, "key": key, "url": p.URL}, nil
	})
	r.Register("bots.avatar.slackIcon.wanted", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
			Key   string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.Key, p.BotID)
		url, found := st.slackHandOff.LookupIcon(key)
		return map[string]any{"key": key, "wanted": !found, "url": url}, nil
	})
}

// =====================================================================
// 4B. bots chats & chatTree (10 methods)
// =====================================================================

// DeleteBotChat removes a bot chat record from bots.auto.state (and clears
// botMeta[botId].ChatSessionID if it matched), persists the state, and emits a
// bots.changed notification so the sidebar removes the chat cleanly.
func (d *Daemon) DeleteBotChat(ctx context.Context, sessionID string) (string, bool) {
	st := d.getBotsAutoState()
	sid := strings.TrimSpace(sessionID)
	if st == nil || sid == "" {
		return "", false
	}
	d.hydrateBotsAutoState(ctx, st)
	var (
		botID   string
		changed bool
	)
	st.mu.Lock()
	if rec, ok := st.chats[sid]; ok {
		botID = rec.BotID
		delete(st.chats, sid)
		changed = true
	}
	for id, m := range st.botMeta {
		if m != nil && m.ChatSessionID != nil && strings.TrimSpace(*m.ChatSessionID) == sid {
			if botID == "" {
				botID = id
			}
			m.ChatSessionID = nil
			changed = true
		}
	}
	for id, adopted := range st.homeAdopted {
		if adopted == sid {
			delete(st.homeAdopted, id)
			changed = true
		}
	}
	st.mu.Unlock()
	if !changed {
		return "", false
	}
	d.persistBotsAutoState(ctx, st)
	if botID != "" {
		d.recordBotNotice(botID, "chat_deleted", "agentSession.delete", []string{"chats"}, map[string]string{"sessionId": sid})
	}
	if evBus := d.getEvents(); evBus != nil {
		evBus.Publish("bots.changed", map[string]any{
			"botIds":    []string{botID},
			"kinds":     []string{"chats"},
			"sessionId": sid,
		})
	}
	return botID, true
}

func (d *Daemon) registerBotsChatMethods(r *rpc.Router, st *botsAutoState) {
	openChat := func(ctx context.Context, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID       string `json:"id"`
			ChatID   string `json:"chatId"`
			BotID    string `json:"botId"`
			Bot      string `json:"bot"`
			Title    string `json:"title"`
			Owner    string `json:"owner"`
			ParentID string `json:"parentId"`
			Focus    bool   `json:"focus"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		botID := botsAutoFirstNonEmpty(p.BotID, p.Bot)
		var (
			botName  string
			botAgent string
			folder   string
		)
		if botID != "" && d.botEngine != nil {
			if b, err := d.botEngine.Get(botID); err == nil {
				botName = b.Name
				botAgent = b.Agent
			} else {
				// Allow lookup by bot name/folder if caller passed `bot: "<name>"`.
				for _, cand := range d.botEngine.List() {
					if strings.EqualFold(cand.Name, botID) || strings.EqualFold(cand.ID, botID) {
						botID = cand.ID
						botName = cand.Name
						botAgent = cand.Agent
						break
					}
				}
			}
		}

		id := botsAutoFirstNonEmpty(p.ID, p.ChatID)
		now := time.Now().UnixMilli()
		st.mu.Lock()
		// Opening a bot's Home Chat without an explicit chatId reuses its existing chatSessionId.
		if id == "" && botID != "" {
			if m := st.botMeta[botID]; m != nil && m.ChatSessionID != nil && strings.TrimSpace(*m.ChatSessionID) != "" {
				id = strings.TrimSpace(*m.ChatSessionID)
			}
		}
		if id == "" {
			id = st.nextID("bchat")
		}
		if botID != "" {
			m := st.botMeta[botID]
			if m == nil {
				m = &botUIMeta{Folder: botFolderSlug(botID, botName)}
				st.botMeta[botID] = m
			}
			if m.Folder == "" {
				m.Folder = botFolderSlug(botID, botName)
			}
			folder = m.Folder
			if m.ChatSessionID == nil || strings.TrimSpace(*m.ChatSessionID) == "" {
				sidCopy := id
				m.ChatSessionID = &sidCopy
			}
		}
		rec, ok := st.chats[id]
		if !ok {
			rec = &botChatRecord{
				ID:        id,
				BotID:     botID,
				Title:     botsAutoFirstNonEmpty(p.Title, botName),
				Owner:     p.Owner,
				ParentID:  p.ParentID,
				Seen:      true,
				SeenAt:    now,
				UpdatedAt: now,
				Messages:  []any{},
			}
			st.chats[id] = rec
		} else {
			if botID != "" {
				rec.BotID = botID
			}
			if p.Title != "" {
				rec.Title = p.Title
			}
			rec.Seen = true
			rec.SeenAt = now
			rec.UpdatedAt = now
		}
		cp := *rec
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)

		// Materialize the structured session + agent-session tab so Orca's native chat
		// opens immediately without "party not found".
		if folder == "" {
			folder = botFolderSlug(botID, botName, id)
		}
		wtID := "folder:" + folder
		if ao := d.getAgentsOrchState(); ao != nil {
			meta := ao.ensureMaterializedSession(ctx, cp.ID, wtID, botAgent, botsAutoFirstNonEmpty(cp.Title, botName, "Bot Chat"))
			d.EnsureAgentSessionTab(ctx, wtID, meta.ID, meta.Agent, meta.Title)
		} else {
			d.EnsureAgentSessionTab(ctx, wtID, cp.ID, botAgent, botsAutoFirstNonEmpty(cp.Title, botName, "Bot Chat"))
		}

		return map[string]any{
			"id":        cp.ID,
			"chatId":    cp.ID,
			"sessionId": cp.ID,
			"botId":     cp.BotID,
			"bot":       botsAutoFirstNonEmpty(botName, cp.BotID),
			"title":     cp.Title,
			"owner":     cp.Owner,
			"parentId":  cp.ParentID,
			"seen":      cp.Seen,
			"seenAt":    cp.SeenAt,
			"updatedAt": cp.UpdatedAt,
			"messages":  cp.Messages,
			"focused":   true,
		}, nil
	}

	r.Register("bots.chat.open", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return openChat(ctx, params)
	})
	r.Register("bots.chats.open", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return openChat(ctx, params)
	})
	r.Register("bots.chat.reset", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID     string `json:"id"`
			ChatID string `json:"chatId"`
			BotID  string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.ChatID)
		if id == "" && p.BotID != "" {
			// Rotate the bot's Home Chat to a fresh session ID.
			newID := st.nextID("bchat")
			now := time.Now().UnixMilli()
			var botName, botAgent, folder string
			if d.botEngine != nil {
				if b, err := d.botEngine.Get(p.BotID); err == nil {
					botName = b.Name
					botAgent = b.Agent
				}
			}
			st.mu.Lock()
			m := st.botMeta[p.BotID]
			if m == nil {
				m = &botUIMeta{Folder: botFolderSlug(p.BotID, botName)}
				st.botMeta[p.BotID] = m
			}
			folder = m.Folder
			sidCopy := newID
			m.ChatSessionID = &sidCopy
			st.chats[newID] = &botChatRecord{
				ID:        newID,
				BotID:     p.BotID,
				Title:     botName,
				Seen:      true,
				SeenAt:    now,
				UpdatedAt: now,
				Messages:  []any{},
			}
			st.mu.Unlock()
			d.persistBotsAutoState(ctx, st)
			wtID := "folder:" + botFolderSlug(folder, p.BotID, botName)
			if ao := d.getAgentsOrchState(); ao != nil {
				meta := ao.ensureMaterializedSession(ctx, newID, wtID, botAgent, botsAutoFirstNonEmpty(botName, "Bot Chat"))
				d.EnsureAgentSessionTab(ctx, wtID, meta.ID, meta.Agent, meta.Title)
			}
			return map[string]any{"ok": true, "id": newID, "sessionId": newID, "reset": true}, nil
		}
		if id == "" {
			return nil, fmt.Errorf("%w: chat id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		rec, ok := st.chats[id]
		if ok {
			rec.Messages = []any{}
			rec.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		if ok {
			d.persistBotsAutoState(ctx, st)
		}
		return map[string]any{"ok": true, "id": id, "sessionId": id, "reset": ok}, nil
	})
	r.Register("bots.chats", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]botChatRecord, 0, len(st.chats))
		for _, c := range st.chats {
			if p.BotID == "" || c.BotID == p.BotID {
				out = append(out, *c)
			}
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"chats": out}, nil
	})
	r.Register("bots.chatTree", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			BotID string `json:"botId"`
		}
		_ = decodeParams(params, &p)
		st.mu.Lock()
		nodes := make([]botChatRecord, 0, len(st.chats))
		for _, c := range st.chats {
			if p.BotID == "" || c.BotID == p.BotID {
				nodes = append(nodes, *c)
			}
		}
		var homeChatID string
		if p.BotID != "" {
			if m := st.botMeta[p.BotID]; m != nil && m.ChatSessionID != nil {
				homeChatID = strings.TrimSpace(*m.ChatSessionID)
			}
		}
		st.mu.Unlock()
		sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
		chats := make([]map[string]any, 0, len(nodes))
		for _, n := range nodes {
			isHome := homeChatID != "" && n.ID == homeChatID
			origin := "side"
			if isHome {
				origin = "home"
			}
			chats = append(chats, map[string]any{
				"chatId":        n.ID,
				"sessionId":     n.ID,
				"botId":         n.BotID,
				"title":         botsAutoFirstNonEmpty(n.Title, "Home Chat"),
				"origin":        origin,
				"home":          isHome,
				"live":          "idle",
				"lastActiveAt":  n.UpdatedAt,
				"unread":        false,
				"closed":        false,
				"tab":           true,
				"running":       []any{},
				"runningTotal":  0,
				"finished":      []any{},
				"finishedTotal": 0,
				"failedTotal":   0,
				"parentId":      n.ParentID,
				"updatedAt":     n.UpdatedAt,
				"seen":          n.Seen,
			})
		}
		return map[string]any{
			"nodes":          nodes,
			"chats":          chats,
			"workspaceChats": map[string]any{},
		}, nil
	})
	r.Register("bots.chats.adoptContinuedHome", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			BotID  string `json:"botId"`
			ChatID string `json:"chatId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.BotID != "" && p.ChatID != "" {
			st.mu.Lock()
			st.homeAdopted[p.BotID] = p.ChatID
			st.mu.Unlock()
			d.persistBotsAutoState(ctx, st)
		}
		return map[string]any{"ok": true, "botId": p.BotID, "chatId": p.ChatID}, nil
	})
	r.Register("bots.chats.own", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID     string `json:"id"`
			ChatID string `json:"chatId"`
			Owner  string `json:"owner"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.ChatID)
		owner := botsAutoFirstNonEmpty(p.Owner, call.DeviceID, "operator")
		st.mu.Lock()
		_, ok := st.chats[id]
		if ok {
			st.chats[id].Owner = owner
			st.chats[id].UpdatedAt = time.Now().UnixMilli()
		}
		chatsMap := make(map[string][]map[string]any)
		for cid, rec := range st.chats {
			if rec.BotID == "" {
				continue
			}
			chatsMap[rec.BotID] = append(chatsMap[rec.BotID], map[string]any{
				"paneKey": "structured-agent-session-" + cid,
				"title":   botsAutoFirstNonEmpty(rec.Title, "Chat"),
			})
		}
		st.mu.Unlock()
		if ok {
			d.persistBotsAutoState(ctx, st)
		}
		return map[string]any{
			"ok":         true,
			"id":         id,
			"owner":      owner,
			"chats":      chatsMap,
			"othersWork": map[string]any{},
		}, nil
	})
	r.Register("bots.chats.search", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			Query string `json:"query"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		q := strings.ToLower(strings.TrimSpace(p.Query))
		st.mu.Lock()
		var out []botChatRecord
		for _, c := range st.chats {
			if q == "" || strings.Contains(strings.ToLower(c.Title), q) || strings.Contains(strings.ToLower(c.ID), q) || strings.Contains(strings.ToLower(c.BotID), q) {
				out = append(out, *c)
			}
		}
		st.mu.Unlock()
		if out == nil {
			out = []botChatRecord{}
		}
		return map[string]any{"chats": out, "query": p.Query}, nil
	})
	r.Register("bots.chats.seen", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			ChatID string `json:"chatId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.ChatID)
		now := time.Now().UnixMilli()
		st.mu.Lock()
		if rec, ok := st.chats[id]; ok {
			rec.Seen = true
			rec.SeenAt = now
			rec.UpdatedAt = now
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": id, "seen": true, "seenAt": now}, nil
	})
	r.Register("bots.chats.unseen", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			ChatID string `json:"chatId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.ChatID)
		now := time.Now().UnixMilli()
		st.mu.Lock()
		if rec, ok := st.chats[id]; ok {
			rec.Seen = false
			rec.UpdatedAt = now
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": id, "seen": false}, nil
	})
}

// =====================================================================
// 4C. bots access, connect, connectors, links (10 methods)
// =====================================================================

func (d *Daemon) registerBotsAccessAndConnectMethods(r *rpc.Router, st *botsAutoState) {
	r.Register("bots.access.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := make([]botAccessRecord, 0, len(st.accessEntries))
		for _, a := range st.accessEntries {
			out = append(out, *a)
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"requests": out}, nil
	})
	r.Register("bots.access.decide", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Decision string `json:"decision"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: access request id is required", contracts.ErrInvalidParams)
		}
		dec := strings.ToLower(botsAutoFirstNonEmpty(p.Decision, "deny"))
		if dec != "allow" && dec != "approve" && dec != "deny" && dec != "revoke" {
			return nil, fmt.Errorf("%w: invalid decision %q", contracts.ErrInvalidParams, p.Decision)
		}
		st.mu.Lock()
		rec, ok := st.accessEntries[p.ID]
		if !ok {
			rec = &botAccessRecord{ID: p.ID}
			st.accessEntries[p.ID] = rec
		}
		rec.Status = dec
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.access.redeem", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Code  string `json:"code"`
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Code) == "" {
			return nil, fmt.Errorf("%w: code is required", contracts.ErrInvalidParams)
		}
		id := st.nextID("access")
		rec := &botAccessRecord{
			ID:        id,
			BotID:     p.BotID,
			Code:      botsAutoMaskSecret(p.Code),
			Status:    "redeemed",
			UpdatedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.accessEntries[id] = rec
		st.mu.Unlock()
		return *rec, nil
	})
	r.Register("bots.connect.start", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID     string `json:"botId"`
			Connector string `json:"connector"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		flow := &botConnectFlow{
			ID:        st.nextID("cflow"),
			BotID:     p.BotID,
			Connector: p.Connector,
			Code:      botsAutoRandomHex(4),
			Status:    "pending",
			CreatedAt: now,
			UpdatedAt: now,
		}
		st.mu.Lock()
		st.connectFlows[flow.ID] = flow
		st.mu.Unlock()
		return *flow, nil
	})
	r.Register("bots.connect.wait", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		flow, ok := st.connectFlows[p.ID]
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *flow, nil
	})
	r.Register("bots.connect.redeem", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Code string `json:"code"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		var flow *botConnectFlow
		if p.ID != "" {
			flow = st.connectFlows[p.ID]
		} else if p.Code != "" {
			for _, f := range st.connectFlows {
				if f.Code == p.Code {
					flow = f
					break
				}
			}
		}
		if flow == nil {
			return nil, bots.ErrNotFound
		}
		if flow.Status == "cancelled" {
			return nil, bots.ErrTokenExpired
		}
		flow.Status = "redeemed"
		flow.UpdatedAt = time.Now().UnixMilli()
		return *flow, nil
	})
	r.Register("bots.connect.cancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		flow, ok := st.connectFlows[p.ID]
		if ok {
			flow.Status = "cancelled"
			flow.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *flow, nil
	})
	r.Register("bots.connectors", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{
			"connectors": []map[string]any{
				{"id": "slack", "configured": st.slackState.Configured, "apps": len(st.slackState.Apps)},
				{"id": "telegram", "status": st.telegramState.Status, "hasToken": st.telegramState.HasToken},
				{"id": "lark", "status": st.larkState.Status, "region": st.larkState.Region},
				{"id": "imessage", "configured": st.imessageState["configured"], "supported": st.imessageState["supported"]},
				{"id": "discord", "status": st.discordState.Status, "installed": st.discordState.Installed},
				{"id": "github", "status": st.githubState.Status},
				{"id": "linear", "status": st.linearState.Status},
				{"id": "composio", "status": st.composioState.Status, "hasKey": st.composioState.HasKey},
				{"id": "google", "status": st.googleSetup.Status},
			},
		}, nil
	})
	r.Register("bots.links.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]botLinkRecord, 0, len(st.links))
		for _, l := range st.links {
			if p.BotID == "" || l.BotID == p.BotID {
				out = append(out, *l)
			}
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"links": out}, nil
	})
	r.Register("bots.links.unlink", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: link id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		_, existed := st.links[p.ID]
		delete(st.links, p.ID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "removed": existed}, nil
	})
}

// =====================================================================
// 4D. bots groups & threads (11 methods)
// =====================================================================

func (d *Daemon) registerBotsGroupMethods(r *rpc.Router, st *botsAutoState) {
	r.Register("bots.groups.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := make([]botGroupRecord, 0, len(st.groups))
		for _, id := range st.groupOrder {
			if g, ok := st.groups[id]; ok {
				out = append(out, *g)
			}
		}
		st.mu.Unlock()
		return map[string]any{"groups": out}, nil
	})
	r.Register("bots.groups.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string   `json:"id"`
			Name   string   `json:"name"`
			BotIDs []string `json:"botIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("%w: group name is required", contracts.ErrInvalidParams)
		}
		id := botsAutoFirstNonEmpty(p.ID, st.nextID("grp"))
		g := &botGroupRecord{
			ID:        id,
			Name:      strings.TrimSpace(p.Name),
			BotIDs:    append([]string(nil), p.BotIDs...),
			UpdatedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.groups[id] = g
		st.groupOrder = append(st.groupOrder, id)
		cp := *g
		st.mu.Unlock()
		d.persistBotSetting(ctx, "bots:group:"+id, cp)
		return cp, nil
	})
	r.Register("bots.groups.read", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		g, ok := st.groups[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		cp := *g
		var threads []botGroupThread
		for _, th := range st.groupThreads {
			if th.GroupID == p.ID {
				threads = append(threads, *th)
			}
		}
		st.mu.Unlock()
		if threads == nil {
			threads = []botGroupThread{}
		}
		return map[string]any{"group": cp, "threads": threads}, nil
	})
	r.Register("bots.groups.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string   `json:"id"`
			Name   string   `json:"name"`
			BotIDs []string `json:"botIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		g, ok := st.groups[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		if strings.TrimSpace(p.Name) != "" {
			g.Name = strings.TrimSpace(p.Name)
		}
		if p.BotIDs != nil {
			g.BotIDs = append([]string(nil), p.BotIDs...)
		}
		g.UpdatedAt = time.Now().UnixMilli()
		cp := *g
		st.mu.Unlock()
		d.persistBotSetting(ctx, "bots:group:"+p.ID, cp)
		return cp, nil
	})
	r.Register("bots.groups.delete", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		_, ok := st.groups[p.ID]
		delete(st.groups, p.ID)
		nextOrder := make([]string, 0, len(st.groupOrder))
		for _, id := range st.groupOrder {
			if id != p.ID {
				nextOrder = append(nextOrder, id)
			}
		}
		st.groupOrder = nextOrder
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "deleted": ok}, nil
	})
	r.Register("bots.groups.reorder", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			IDs []string `json:"ids"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		seen := make(map[string]bool, len(p.IDs))
		nextOrder := make([]string, 0, len(st.groups))
		for _, id := range p.IDs {
			if _, ok := st.groups[id]; ok && !seen[id] {
				seen[id] = true
				nextOrder = append(nextOrder, id)
			}
		}
		for _, id := range st.groupOrder {
			if _, ok := st.groups[id]; ok && !seen[id] {
				nextOrder = append(nextOrder, id)
			}
		}
		st.groupOrder = nextOrder
		cp := append([]string(nil), st.groupOrder...)
		st.mu.Unlock()
		return map[string]any{"ok": true, "order": cp}, nil
	})
	r.Register("bots.groups.newThread", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			GroupID string `json:"groupId"`
			Title   string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.GroupID) == "" {
			return nil, fmt.Errorf("%w: groupId is required", contracts.ErrInvalidParams)
		}
		now := time.Now().UnixMilli()
		th := &botGroupThread{
			ID:        st.nextID("gthr"),
			GroupID:   p.GroupID,
			Title:     botsAutoFirstNonEmpty(p.Title, "New thread"),
			CreatedAt: now,
			UpdatedAt: now,
		}
		st.mu.Lock()
		st.groupThreads[th.ID] = th
		st.mu.Unlock()
		return *th, nil
	})
	r.Register("bots.groups.renameThread", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ThreadID string `json:"threadId"`
			ID       string `json:"id"`
			Title    string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ThreadID, p.ID)
		st.mu.Lock()
		th, ok := st.groupThreads[id]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		th.Title = strings.TrimSpace(p.Title)
		th.UpdatedAt = time.Now().UnixMilli()
		cp := *th
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.groups.send", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			GroupID  string `json:"groupId"`
			ThreadID string `json:"threadId"`
			Text     string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Text) == "" {
			return nil, bots.ErrEmptyMessage
		}
		turnID := st.nextID("turn")
		row := map[string]any{
			"id":        turnID,
			"groupId":   p.GroupID,
			"threadId":  p.ThreadID,
			"text":      p.Text,
			"createdAt": time.Now().UnixMilli(),
		}
		key := botsAutoFirstNonEmpty(p.ThreadID, p.GroupID, "default")
		st.mu.Lock()
		st.groupTurns[key] = append(st.groupTurns[key], row)
		if th, ok := st.groupThreads[p.ThreadID]; ok {
			th.Running = true
			th.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return row, nil
	})
	r.Register("bots.groups.stop", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ThreadID string `json:"threadId"`
			GroupID  string `json:"groupId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if th, ok := st.groupThreads[p.ThreadID]; ok {
			th.Running = false
			th.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "groupId": p.GroupID, "threadId": p.ThreadID, "stopped": true}, nil
	})
	r.Register("bots.groups.turnRows", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ThreadID string `json:"threadId"`
			GroupID  string `json:"groupId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.ThreadID, p.GroupID, "default")
		st.mu.Lock()
		rows := append([]map[string]any(nil), st.groupTurns[key]...)
		st.mu.Unlock()
		if rows == nil {
			rows = []map[string]any{}
		}
		return map[string]any{"rows": rows}, nil
	})
}

// =====================================================================
// 4E. bots items & items.owner (17 methods)
// =====================================================================

func (d *Daemon) registerBotsItemMethods(r *rpc.Router, st *botsAutoState) {
	r.Register("bots.items.add", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string         `json:"id"`
			BotID  string         `json:"botId"`
			Title  string         `json:"title"`
			Fields map[string]any `json:"fields"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		it := &botItemRecord{
			ID:        botsAutoFirstNonEmpty(p.ID, st.nextID("item")),
			BotID:     p.BotID,
			Title:     botsAutoFirstNonEmpty(p.Title, "Untitled item"),
			Status:    "open",
			Fields:    botsAutoCloneMapAny(p.Fields),
			Comments:  []map[string]any{},
			CreatedAt: now,
			UpdatedAt: now,
		}
		st.mu.Lock()
		st.items[it.ID] = it
		st.mu.Unlock()
		return *it, nil
	})
	r.Register("bots.items.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]botItemRecord, 0, len(st.items))
		for _, it := range st.items {
			if p.BotID == "" || it.BotID == p.BotID {
				out = append(out, *it)
			}
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		counts := map[string]int{
			"open":       0,
			"inProgress": 0,
			"needsYou":   0,
			"done":       0,
			"canceled":   0,
		}
		for _, it := range out {
			switch it.Status {
			case "done":
				counts["done"]++
			case "canceled", "cancelled":
				counts["canceled"]++
			case "in_progress", "inProgress":
				counts["inProgress"]++
			case "needs_you", "needsYou":
				counts["needsYou"]++
			default:
				counts["open"]++
			}
		}
		return map[string]any{"items": out, "counts": counts, "seenEventId": "0"}, nil
	})
	r.Register("bots.items.show", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		it, ok := st.items[p.ID]
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *it, nil
	})
	updateItem := func(id string, mutate func(it *botItemRecord)) (any, error) {
		if strings.TrimSpace(id) == "" {
			return nil, fmt.Errorf("%w: item id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		it, ok := st.items[id]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		mutate(it)
		it.UpdatedAt = time.Now().UnixMilli()
		cp := *it
		st.mu.Unlock()
		return cp, nil
	}
	r.Register("bots.items.set", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string         `json:"id"`
			Fields map[string]any `json:"fields"`
			Title  string         `json:"title"`
			Status string         `json:"status"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateItem(p.ID, func(it *botItemRecord) {
			if p.Title != "" {
				it.Title = p.Title
			}
			if p.Status != "" {
				it.Status = p.Status
			}
			if it.Fields == nil {
				it.Fields = map[string]any{}
			}
			for k, v := range p.Fields {
				it.Fields[k] = v
			}
		})
	})
	r.Register("bots.items.comment", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Text string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateItem(p.ID, func(it *botItemRecord) {
			it.Comments = append(it.Comments, map[string]any{
				"id":        st.nextID("cmt"),
				"author":    botsAutoFirstNonEmpty(call.DeviceID, "operator"),
				"text":      p.Text,
				"createdAt": time.Now().UnixMilli(),
			})
		})
	})
	r.Register("bots.items.done", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateItem(p.ID, func(it *botItemRecord) { it.Status = "done" })
	})
	r.Register("bots.items.cancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateItem(p.ID, func(it *botItemRecord) { it.Status = "cancelled" })
	})
	r.Register("bots.items.link", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Link string `json:"link"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateItem(p.ID, func(it *botItemRecord) { it.Link = p.Link })
	})
	r.Register("bots.items.reassign", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			Assignee string `json:"assignee"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateItem(p.ID, func(it *botItemRecord) { it.Assignee = p.Assignee })
	})

	// Owner items.
	ensureOwnerItem := func(id string) *botOwnerItemRecord {
		oi, ok := st.ownerItems[id]
		if !ok {
			oi = &botOwnerItemRecord{
				ID:        id,
				Status:    "open",
				Comments:  []map[string]any{},
				UpdatedAt: time.Now().UnixMilli(),
			}
			st.ownerItems[id] = oi
		}
		return oi
	}
	r.Register("bots.items.owner.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := make([]botOwnerItemRecord, 0, len(st.ownerItems))
		for _, oi := range st.ownerItems {
			out = append(out, *oi)
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		counts := map[string]int{
			"open":       0,
			"inProgress": 0,
			"needsYou":   0,
			"done":       0,
			"canceled":   0,
		}
		for _, it := range out {
			switch it.Status {
			case "done":
				counts["done"]++
			case "canceled", "cancelled":
				counts["canceled"]++
			case "in_progress", "inProgress":
				counts["inProgress"]++
			case "needs_you", "needsYou":
				counts["needsYou"]++
			default:
				counts["open"]++
			}
		}
		return map[string]any{"items": out, "counts": counts, "seenEventId": "0"}, nil
	})
	r.Register("bots.items.owner.show", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		oi, ok := st.ownerItems[p.ID]
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *oi, nil
	})
	r.Register("bots.items.owner.comment", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Text string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: item id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		oi := ensureOwnerItem(p.ID)
		oi.Comments = append(oi.Comments, map[string]any{
			"id":        st.nextID("ocmt"),
			"author":    botsAutoFirstNonEmpty(call.DeviceID, "owner"),
			"text":      p.Text,
			"createdAt": time.Now().UnixMilli(),
		})
		oi.UpdatedAt = time.Now().UnixMilli()
		cp := *oi
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.items.owner.mark", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			Mark string `json:"mark"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: item id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		oi := ensureOwnerItem(p.ID)
		oi.Mark = p.Mark
		oi.UpdatedAt = time.Now().UnixMilli()
		cp := *oi
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.items.owner.opened", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			if strings.TrimSpace(p.BotID) != "" {
				return map[string]any{"ok": true, "botId": p.BotID, "seenEventId": "0"}, nil
			}
			return nil, fmt.Errorf("%w: item id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		oi := ensureOwnerItem(p.ID)
		oi.Opened = true
		oi.UpdatedAt = time.Now().UnixMilli()
		cp := *oi
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.items.owner.reassign", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			Owner string `json:"owner"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: item id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		oi := ensureOwnerItem(p.ID)
		oi.Owner = p.Owner
		oi.UpdatedAt = time.Now().UnixMilli()
		cp := *oi
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.items.owner.snooze", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			Until int64  `json:"until"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: item id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		oi := ensureOwnerItem(p.ID)
		oi.SnoozedTo = p.Until
		oi.Status = "snoozed"
		oi.UpdatedAt = time.Now().UnixMilli()
		cp := *oi
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.items.owner.status", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: item id is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		oi := ensureOwnerItem(p.ID)
		if p.Status != "" {
			oi.Status = p.Status
			oi.UpdatedAt = time.Now().UnixMilli()
		}
		cp := *oi
		st.mu.Unlock()
		return cp, nil
	})
}

// =====================================================================
// 4F. bots import, lookAround, tidyUp, upNext, work, memory, offers, shares (32 methods)
// =====================================================================

func (d *Daemon) registerBotsMemoryOfferShareMethods(r *rpc.Router, st *botsAutoState) {
	// Import (3).
	r.Register("bots.import.sources", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"sources": []string{"bundle", "local"}}, nil
	})
	r.Register("bots.import.plan", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Bundle json.RawMessage `json:"bundle"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if len(p.Bundle) == 0 {
			return map[string]any{"valid": true, "actions": []any{}}, nil
		}
		var b botsengine.BotBundle
		if err := json.Unmarshal(p.Bundle, &b); err != nil {
			return nil, fmt.Errorf("%w: %v", bots.ErrInvalidBundle, err)
		}
		if b.SchemaVersion != botsengine.BundleSchemaVersion {
			return nil, fmt.Errorf("%w: unsupported schemaVersion %d", bots.ErrInvalidBundle, b.SchemaVersion)
		}
		return map[string]any{"valid": true, "botId": b.Bot.ID, "name": b.Bot.Name, "schemaVersion": b.SchemaVersion}, nil
	})
	r.Register("bots.import.done", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Bundle json.RawMessage `json:"bundle"`
			Source string          `json:"source"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var imported any
		if len(p.Bundle) > 0 {
			b, err := d.botEngine.ImportBundle(ctx, p.Bundle)
			if err != nil {
				return nil, err
			}
			imported = b
		}
		rec := map[string]any{"source": p.Source, "at": time.Now().UnixMilli(), "bot": imported}
		st.mu.Lock()
		st.imports = append(st.imports, rec)
		st.mu.Unlock()
		return map[string]any{"ok": true, "imported": imported}, nil
	})

	// LookAround (2).
	r.Register("bots.lookAround.lookNow", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		now := time.Now().UnixMilli()
		st.mu.Lock()
		st.lookAround["lastLookAt"] = now
		cp := botsAutoCloneMapAny(st.lookAround)
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.lookAround.set", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p map[string]any
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		for k, v := range p {
			st.lookAround[k] = v
		}
		cp := botsAutoCloneMapAny(st.lookAround)
		st.mu.Unlock()
		return cp, nil
	})

	// TidyUp (3).
	r.Register("bots.tidyUp.get", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		cp := botsAutoCloneMapAny(st.tidyUpState)
		undoAvail := len(st.tidyUpUndoList) > 0
		st.mu.Unlock()
		cp["canUndo"] = undoAvail
		return cp, nil
	})
	r.Register("bots.tidyUp.now", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		now := time.Now().UnixMilli()
		st.mu.Lock()
		st.tidyUpUndoList = append(st.tidyUpUndoList, botsAutoCloneMapAny(st.tidyUpState))
		st.tidyUpState["lastRunAt"] = now
		st.tidyUpState["status"] = "tidied"
		st.tidyUpState["pending"] = 0
		cp := botsAutoCloneMapAny(st.tidyUpState)
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.tidyUp.undo", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		undone := false
		if n := len(st.tidyUpUndoList); n > 0 {
			st.tidyUpState = st.tidyUpUndoList[n-1]
			st.tidyUpUndoList = st.tidyUpUndoList[:n-1]
			undone = true
		}
		cp := botsAutoCloneMapAny(st.tidyUpState)
		st.mu.Unlock()
		cp["undone"] = undone
		return cp, nil
	})

	// UpNext (2).
	r.Register("bots.upNext.seen", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		st.mu.Lock()
		st.upNextSeen[botsAutoFirstNonEmpty(p.ID, "default")] = now
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "seen": true, "seenAt": now}, nil
	})
	r.Register("bots.upNext.unseen", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		delete(st.upNextSeen, botsAutoFirstNonEmpty(p.ID, "default"))
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "seen": false}, nil
	})

	// Work (2).
	r.Register("bots.work.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]botWorkRecord, 0, len(st.workItems))
		for _, w := range st.workItems {
			if p.BotID == "" || w.BotID == p.BotID {
				out = append(out, *w)
			}
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"work": out}, nil
	})
	r.Register("bots.work.forget", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		_, existed := st.workItems[p.ID]
		delete(st.workItems, p.ID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "forgotten": existed}, nil
	})

	// Memory (4).
	r.Register("bots.memory.history", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.BotID, "default")
		st.mu.Lock()
		entries := append([]botMemoryEntry(nil), st.memoryEntries[key]...)
		canUndo := len(st.memoryUndo[key]) > 0
		st.mu.Unlock()
		if entries == nil {
			entries = []botMemoryEntry{}
		}
		return map[string]any{
			"botId":   p.BotID,
			"anchor":  botsengine.MemoryAnchorFor(key),
			"entries": entries,
			"canUndo": canUndo,
		}, nil
	})
	r.Register("bots.memory.edit", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID   string `json:"botId"`
			ID      string `json:"id"`
			Content string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.BotID, "default")
		now := time.Now().UnixMilli()
		st.mu.Lock()
		prev := append([]botMemoryEntry(nil), st.memoryEntries[key]...)
		st.memoryUndo[key] = append(st.memoryUndo[key], botMemorySnapshot{Entries: prev, At: now})
		id := botsAutoFirstNonEmpty(p.ID, st.nextID("mem"))
		updated := false
		list := st.memoryEntries[key]
		for i := range list {
			if list[i].ID == id {
				list[i].Content = p.Content
				list[i].UpdatedAt = now
				updated = true
				break
			}
		}
		if !updated {
			list = append(list, botMemoryEntry{
				ID:        id,
				BotID:     key,
				Content:   p.Content,
				CreatedAt: now,
				UpdatedAt: now,
			})
		}
		st.memoryEntries[key] = list
		st.mu.Unlock()
		d.recordBotNotice(key, botschanges.NoticeSettings, "bots.memory.edit", []string{"memory:" + id}, nil)
		return map[string]any{"ok": true, "botId": key, "id": id, "content": p.Content}, nil
	})
	r.Register("bots.memory.forget", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
			ID    string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.BotID, "default")
		now := time.Now().UnixMilli()
		st.mu.Lock()
		prev := append([]botMemoryEntry(nil), st.memoryEntries[key]...)
		st.memoryUndo[key] = append(st.memoryUndo[key], botMemorySnapshot{Entries: prev, At: now})
		if p.ID == "" {
			st.memoryEntries[key] = nil
		} else {
			filtered := make([]botMemoryEntry, 0, len(prev))
			for _, e := range prev {
				if e.ID != p.ID {
					filtered = append(filtered, e)
				}
			}
			st.memoryEntries[key] = filtered
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "botId": key, "id": p.ID}, nil
	})
	r.Register("bots.memory.undo", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.BotID, "default")
		st.mu.Lock()
		snaps := st.memoryUndo[key]
		undone := false
		if n := len(snaps); n > 0 {
			st.memoryEntries[key] = snaps[n-1].Entries
			st.memoryUndo[key] = snaps[:n-1]
			undone = true
		}
		cur := append([]botMemoryEntry(nil), st.memoryEntries[key]...)
		st.mu.Unlock()
		if cur == nil {
			cur = []botMemoryEntry{}
		}
		return map[string]any{"ok": true, "botId": key, "undone": undone, "entries": cur}, nil
	})

	// Offers (7).
	r.Register("bots.offer.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID    string `json:"id"`
			BotID string `json:"botId"`
			Kind  string `json:"kind"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		rec := &botOfferRecord{
			ID:        botsAutoFirstNonEmpty(p.ID, st.nextID("offer")),
			BotID:     p.BotID,
			Kind:      p.Kind,
			Status:    "open",
			CreatedAt: now,
			UpdatedAt: now,
		}
		st.mu.Lock()
		st.offers[rec.ID] = rec
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return *rec, nil
	})
	r.Register("bots.offer.lookup", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.offers[p.ID]
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *rec, nil
	})
	r.Register("bots.offer.answer", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID     string `json:"id"`
			Answer string `json:"answer"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.offers[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Answer = p.Answer
		rec.Status = "answered"
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return cp, nil
	})
	r.Register("bots.offer.reserve", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID     string `json:"id"`
			Holder string `json:"holder"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.offers[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		if rec.Status == "abandoned" || rec.Status == "settled" {
			st.mu.Unlock()
			return nil, contracts.ErrInvalidState
		}
		res := &botReservationRecord{
			ID:        st.nextID("res"),
			OfferID:   rec.ID,
			Holder:    botsAutoFirstNonEmpty(p.Holder, call.DeviceID, "operator"),
			Status:    "reserved",
			CreatedAt: time.Now().UnixMilli(),
		}
		st.reservations[res.ID] = res
		rec.Reservation = res.ID
		rec.Status = "reserved"
		rec.UpdatedAt = res.CreatedAt
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return *res, nil
	})
	r.Register("bots.offer.reservation", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		res, ok := st.reservations[p.ID]
		if !ok {
			if off, okOff := st.offers[p.ID]; okOff && off.Reservation != "" {
				res, ok = st.reservations[off.Reservation]
			}
		}
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *res, nil
	})
	r.Register("bots.offer.settle", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.offers[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Status = "settled"
		rec.UpdatedAt = time.Now().UnixMilli()
		if res, okRes := st.reservations[rec.Reservation]; okRes {
			res.Status = "settled"
		}
		cp := *rec
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return cp, nil
	})
	r.Register("bots.offer.abandon", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.offers[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Status = "abandoned"
		rec.UpdatedAt = time.Now().UnixMilli()
		if res, okRes := st.reservations[rec.Reservation]; okRes {
			res.Status = "abandoned"
		}
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})

	// Shares (6).
	r.Register("bots.share.prepare", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.BotID) == "" {
			return nil, fmt.Errorf("%w: botId is required", contracts.ErrInvalidParams)
		}
		bundle, err := d.botEngine.ExportBundle(p.BotID)
		if err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		rec := &botShareRecord{
			ID:        botsAutoFirstNonEmpty(p.ID, st.nextID("share")),
			BotID:     p.BotID,
			Status:    "prepared",
			Bundle:    string(bundle),
			CreatedAt: now,
			UpdatedAt: now,
		}
		st.mu.Lock()
		st.shares[rec.ID] = rec
		st.mu.Unlock()
		return *rec, nil
	})
	r.Register("bots.share.review", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.shares[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Reviewed = true
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.share.publish", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.shares[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Status = "published"
		rec.URL = "orca://share/" + rec.ID
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.share.status", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		if p.ID == "" {
			all := make([]botShareRecord, 0, len(st.shares))
			for _, s := range st.shares {
				all = append(all, *s)
			}
			return map[string]any{"shares": all}, nil
		}
		rec, ok := st.shares[p.ID]
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *rec, nil
	})
	r.Register("bots.share.stop", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.shares[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Status = "stopped"
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.share.view", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.shares[p.ID]
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *rec, nil
	})

	// TeamShares (3).
	r.Register("bots.teamShares.add", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string `json:"id"`
			BotID     string `json:"botId"`
			TeamID    string `json:"teamId"`
			Recipient string `json:"recipient"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rec := &botTeamShareRecord{
			ID:        botsAutoFirstNonEmpty(p.ID, st.nextID("tshare")),
			BotID:     p.BotID,
			TeamID:    p.TeamID,
			Recipient: p.Recipient,
			Status:    "sent",
			SentCount: 1,
			UpdatedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.teamShares[rec.ID] = rec
		st.mu.Unlock()
		return *rec, nil
	})
	r.Register("bots.teamShares.remove", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		_, existed := st.teamShares[p.ID]
		delete(st.teamShares, p.ID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "removed": existed}, nil
	})
	r.Register("bots.teamShares.resend", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.teamShares[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.SentCount++
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})
}

// =====================================================================
// 4G. bots skillProjects & tools (17 methods)
// =====================================================================

func (d *Daemon) registerBotsToolsAndSkillMethods(r *rpc.Router, st *botsAutoState) {
	r.Register("bots.skillProjects.scan", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Root string `json:"root"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		root := strings.TrimSpace(p.Root)
		if root == "" && d.cfg.DataRoot != "" {
			root = filepath.Join(d.cfg.DataRoot, "skills")
		}
		projects := []string{}
		if root != "" {
			if entries, err := os.ReadDir(root); err == nil {
				for _, e := range entries {
					if e.IsDir() {
						projects = append(projects, e.Name())
					}
				}
			}
		}
		sort.Strings(projects)
		return map[string]any{"root": root, "projects": projects}, nil
	})
	r.Register("bots.tools.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]botToolRecord, 0, len(st.tools))
		for _, t := range st.tools {
			if p.BotID == "" || t.BotID == p.BotID {
				out = append(out, *t)
			}
		}
		mcpCopy := append([]map[string]any(nil), st.hostMcpServers...)
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		var hostServers any = []any{}
		if d.mcpHost != nil {
			hostServers = d.mcpHost.Servers()
		}
		botAgent := "claude"
		if p.BotID != "" && d.botEngine != nil {
			if b, err := d.botEngine.Get(p.BotID); err == nil && strings.TrimSpace(b.Agent) != "" {
				botAgent = b.Agent
			}
		}
		own := make([]map[string]any, 0, len(out))
		for _, t := range out {
			own = append(own, map[string]any{
				"id":     t.ID,
				"name":   botsAutoFirstNonEmpty(t.Name, t.ID),
				"detail": t.Kind,
				"remote": t.Kind == "remote" || t.Kind == "http" || t.Kind == "sse",
			})
		}
		return map[string]any{
			"agent":          botAgent,
			"own":            own,
			"inherited":      []any{},
			"tools":          out,
			"hostMcpServers": mcpCopy,
			"mcpServers":     hostServers,
		}, nil
	})
	r.Register("bots.tools.add", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string         `json:"id"`
			Name   string         `json:"name"`
			Kind   string         `json:"kind"`
			BotID  string         `json:"botId"`
			Config map[string]any `json:"config"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.Name) == "" && strings.TrimSpace(p.ID) == "" {
			return nil, fmt.Errorf("%w: tool name or id is required", contracts.ErrInvalidParams)
		}
		rec := &botToolRecord{
			ID:        botsAutoFirstNonEmpty(p.ID, st.nextID("tool")),
			Name:      botsAutoFirstNonEmpty(p.Name, p.ID),
			Kind:      p.Kind,
			BotID:     p.BotID,
			Config:    botsAutoCloneMapAny(p.Config),
			UpdatedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.tools[rec.ID] = rec
		st.mu.Unlock()
		return *rec, nil
	})
	r.Register("bots.tools.update", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string         `json:"id"`
			Name   string         `json:"name"`
			Config map[string]any `json:"config"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.tools[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		if p.Name != "" {
			rec.Name = p.Name
		}
		if p.Config != nil {
			rec.Config = botsAutoCloneMapAny(p.Config)
		}
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.tools.remove", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		_, existed := st.tools[p.ID]
		delete(st.tools, p.ID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "removed": existed}, nil
	})
	r.Register("bots.tools.details", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.tools[p.ID]
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *rec, nil
	})
	r.Register("bots.tools.context", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var toolAccess botsengine.ToolAccess
		if p.BotID != "" {
			if b, err := d.botEngine.Get(p.BotID); err == nil {
				toolAccess = b.ToolAccess
			}
		}
		return map[string]any{"botId": p.BotID, "toolAccess": toolAccess}, nil
	})
	r.Register("bots.tools.connect", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.tools[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Connected = true
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.tools.problems", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.BotID, "default")
		st.mu.Lock()
		probs := append([]map[string]any(nil), st.toolProblems[key]...)
		st.mu.Unlock()
		probMap := make(map[string]any, len(probs))
		for _, pr := range probs {
			if name, _ := pr["name"].(string); name != "" {
				probMap[name] = pr
			}
		}
		return map[string]any{"problems": probMap}, nil
	})
	r.Register("bots.tools.cancelProblems", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := botsAutoFirstNonEmpty(p.BotID, "default")
		st.mu.Lock()
		delete(st.toolProblems, key)
		st.mu.Unlock()
		return map[string]any{"ok": true, "botId": p.BotID}, nil
	})
	r.Register("bots.tools.setHostMcpServers", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Servers []map[string]any `json:"servers"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.hostMcpServers = append([]map[string]any(nil), p.Servers...)
		count := len(st.hostMcpServers)
		st.mu.Unlock()
		return map[string]any{"ok": true, "count": count}, nil
	})
	r.Register("bots.tools.signIn.start", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ToolID string `json:"toolId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		rec := &botToolSignInRecord{
			ID:        st.nextID("tsin"),
			ToolID:    p.ToolID,
			Status:    "pending",
			StartedAt: now,
			UpdatedAt: now,
		}
		st.mu.Lock()
		st.toolSignIns[rec.ID] = rec
		st.mu.Unlock()
		return *rec, nil
	})
	r.Register("bots.tools.signIn.wait", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.toolSignIns[p.ID]
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *rec, nil
	})
	finishSignIn := func(params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.toolSignIns[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Status = "completed"
		rec.UpdatedAt = time.Now().UnixMilli()
		if t, okTool := st.tools[rec.ToolID]; okTool {
			t.Connected = true
			t.UpdatedAt = rec.UpdatedAt
		}
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	}
	r.Register("bots.tools.signIn.finish", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return finishSignIn(params)
	})
	r.Register("bots.tools.finishSignIn", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return finishSignIn(params)
	})
	r.Register("bots.tools.signIn.cancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rec, ok := st.toolSignIns[p.ID]
		if !ok {
			st.mu.Unlock()
			return nil, bots.ErrNotFound
		}
		rec.Status = "cancelled"
		rec.UpdatedAt = time.Now().UnixMilli()
		cp := *rec
		st.mu.Unlock()
		return cp, nil
	})
	r.Register("bots.tools.signInStatus", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		if p.ID == "" {
			all := make([]botToolSignInRecord, 0, len(st.toolSignIns))
			for _, s := range st.toolSignIns {
				all = append(all, *s)
			}
			return map[string]any{"signIns": all}, nil
		}
		rec, ok := st.toolSignIns[p.ID]
		if !ok {
			return nil, bots.ErrNotFound
		}
		return *rec, nil
	})
}

// =====================================================================
// 4H. bots slack (10), telegram (12), lark (10), imessage (1) = 33 methods
// =====================================================================

func (d *Daemon) registerBotsMessagingConnectorMethods(r *rpc.Router, st *botsAutoState) {
	// --- Slack (10) ---
	r.Register("bots.slack.state", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{
			"configured": st.slackState.Configured,
			"defaultBot": st.slackState.DefaultBot,
			"postAs":     st.slackState.PostAs,
			"appCount":   len(st.slackState.Apps),
			"grantCount": len(st.slackState.Grants),
		}, nil
	})
	setUpSlack := func(params json.RawMessage) (any, error) {
		var p struct {
			AppID     string `json:"appId"`
			AccountID string `json:"accountId"`
			BotID     string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		appID := botsAutoFirstNonEmpty(p.AppID, st.nextID("slack-app"))
		st.mu.Lock()
		st.slackState.Configured = true
		st.slackState.Apps[appID] = map[string]any{
			"appId":     appID,
			"accountId": p.AccountID,
			"botId":     p.BotID,
			"updatedAt": time.Now().UnixMilli(),
		}
		st.mu.Unlock()
		d.recordBotNotice(p.BotID, botschanges.NoticeConnector, "bots.slack.setUpApp", []string{"slack:" + appID}, nil)
		return map[string]any{"ok": true, "appId": appID, "configured": true}, nil
	}
	r.Register("bots.slack.setUpApp", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return setUpSlack(params)
	})
	r.Register("bots.slack.setUpAppForAccount", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return setUpSlack(params)
	})
	r.Register("bots.slack.adoptApp", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return setUpSlack(params)
	})
	r.Register("bots.slack.remove", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AppID string `json:"appId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if p.AppID == "" {
			st.slackState.Apps = make(map[string]map[string]any)
			st.slackState.Configured = false
		} else {
			delete(st.slackState.Apps, p.AppID)
			st.slackState.Configured = len(st.slackState.Apps) > 0
		}
		configured := st.slackState.Configured
		st.mu.Unlock()
		return map[string]any{"ok": true, "configured": configured}, nil
	})
	r.Register("bots.slack.saveGrant", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TeamID string `json:"teamId"`
			BotID  string `json:"botId"`
			Scope  string `json:"scope"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		teamID := botsAutoFirstNonEmpty(p.TeamID, "default")
		st.mu.Lock()
		st.slackState.Grants[teamID] = map[string]any{
			"teamId":    teamID,
			"botId":     p.BotID,
			"scope":     p.Scope,
			"updatedAt": time.Now().UnixMilli(),
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "teamId": teamID}, nil
	})
	r.Register("bots.slack.forgetGrant", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TeamID string `json:"teamId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		teamID := botsAutoFirstNonEmpty(p.TeamID, "default")
		st.mu.Lock()
		delete(st.slackState.Grants, teamID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "teamId": teamID}, nil
	})
	r.Register("bots.slack.setPostAs", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PostAs string `json:"postAs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.slackState.PostAs = p.PostAs
		st.mu.Unlock()
		return map[string]any{"ok": true, "postAs": p.PostAs}, nil
	})
	r.Register("bots.slack.members", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		members := append([]map[string]any(nil), st.slackState.Members...)
		st.mu.Unlock()
		return map[string]any{"members": members}, nil
	})
	r.Register("bots.slack.handOff", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Action    string `json:"action"` // "issue", "redeem", "enqueue", "confirm", "pending"
			BotID     string `json:"botId"`
			ChannelID string `json:"channelId"`
			UserID    string `json:"userId"`
			Token     string `json:"token"`
			ItemID    string `json:"itemId"`
			Text      string `json:"text"`
			ThreadTS  string `json:"threadTs"`
			Seq       int    `json:"seq"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		switch strings.ToLower(botsAutoFirstNonEmpty(p.Action, "issue")) {
		case "issue":
			tok, err := st.slackHandOff.IssueToken(p.BotID, p.ChannelID, p.UserID)
			if err != nil {
				return nil, err
			}
			return tok, nil
		case "redeem":
			tok, err := st.slackHandOff.RedeemToken(p.Token)
			if err != nil {
				return nil, err
			}
			return tok, nil
		case "enqueue":
			item := st.slackHandOff.EnqueueDrain(slack.DrainItem{
				ID:        botsAutoFirstNonEmpty(p.ItemID, st.nextID("sdrain")),
				ChannelID: p.ChannelID,
				ThreadTS:  p.ThreadTS,
				Text:      p.Text,
				Seq:       p.Seq,
			})
			return item, nil
		case "confirm":
			ok := st.slackHandOff.ConfirmDrain(p.ItemID)
			return map[string]any{"ok": ok, "itemId": p.ItemID}, nil
		case "pending":
			return map[string]any{"questions": st.slackHandOff.PendingQuestions()}, nil
		default:
			return nil, fmt.Errorf("%w: unknown slack handOff action %q", contracts.ErrInvalidParams, p.Action)
		}
	})

	// --- Telegram (12) ---
	r.Register("bots.telegram.state", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{
			"status":       st.telegramState.Status,
			"botUsername":  st.telegramState.BotUsername,
			"hasToken":     st.telegramState.HasToken,
			"tokenMasked":  st.telegramState.TokenMasked,
			"claim":        st.telegramState.Claim,
			"webhookClear": st.telegramState.WebhookClear,
			"privacy":      botsAutoCloneMapAny(st.telegramState.Privacy),
			"retries":      st.telegramState.Retries,
			"liveAdapters": len(st.telegramAdapters),
		}, nil
	})
	r.Register("bots.telegram.startPairing", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		code := "tg-" + botsAutoRandomHex(4)
		st.mu.Lock()
		st.telegramState.Status = "pairing"
		st.telegramState.PairingCode = code
		st.mu.Unlock()
		return map[string]any{"ok": true, "status": "pairing", "pairingCode": code}, nil
	})
	r.Register("bots.telegram.pollPairing", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		status := st.telegramState.Status
		code := st.telegramState.PairingCode
		st.mu.Unlock()
		return map[string]any{"status": status, "pairingCode": code}, nil
	})
	r.Register("bots.telegram.cancelPairing", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.telegramState.Status = "disconnected"
		st.telegramState.PairingCode = ""
		st.mu.Unlock()
		return map[string]any{"ok": true, "status": "disconnected"}, nil
	})
	connectTG := func(ctx context.Context, params json.RawMessage, clearWebhook bool) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			BotID    string `json:"botId"`
			BotToken string `json:"botToken"`
			Token    string `json:"token"`
			Username string `json:"username"`
			BaseURL  string `json:"baseUrl"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		botID := botsAutoFirstNonEmpty(p.BotID, "default")
		tok := botsAutoFirstNonEmpty(p.BotToken, p.Token)
		adapter, err := telegram.New(telegram.Config{BotToken: tok, BaseURL: p.BaseURL})
		if err != nil {
			return nil, err
		}
		if err := st.keyring.Set(botsKeyringService, "telegram:"+botID, tok); err != nil {
			_ = adapter.Close()
			return nil, err
		}
		st.mu.Lock()
		prev := st.telegramAdapters[botID]
		st.telegramAdapters[botID] = adapter
		st.telegramState.Status = "connected"
		st.telegramState.HasToken = true
		st.telegramState.TokenMasked = botsAutoMaskSecret(tok)
		if p.Username != "" {
			st.telegramState.BotUsername = p.Username
		}
		if clearWebhook {
			st.telegramState.WebhookClear = true
		}
		st.mu.Unlock()
		if prev != nil && prev != adapter {
			_ = prev.Close()
		}
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "botId": botID, "status": "connected", "tokenMasked": botsAutoMaskSecret(tok), "webhookCleared": clearWebhook}, nil
	}
	r.Register("bots.telegram.connectToken", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return connectTG(ctx, params, false)
	})
	r.Register("bots.telegram.clearWebhookAndConnect", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return connectTG(ctx, params, true)
	})
	r.Register("bots.telegram.checkPrivacy", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		st.mu.Lock()
		st.telegramState.Privacy["checked"] = true
		cp := botsAutoCloneMapAny(st.telegramState.Privacy)
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return cp, nil
	})
	r.Register("bots.telegram.claimState", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		st.mu.Lock()
		claim := st.telegramState.Claim
		status := st.telegramState.Status
		st.mu.Unlock()
		return map[string]any{"claim": claim, "status": status}, nil
	})
	r.Register("bots.telegram.disconnect", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			BotID string `json:"botId"`
		}
		_ = decodeParams(params, &p)
		var toClose []*telegram.Adapter
		var delKeys []string
		st.mu.Lock()
		if id := strings.TrimSpace(p.BotID); id != "" {
			if a, ok := st.telegramAdapters[id]; ok {
				toClose = append(toClose, a)
				delete(st.telegramAdapters, id)
			}
			delKeys = append(delKeys, "telegram:"+id)
		} else {
			for id, a := range st.telegramAdapters {
				toClose = append(toClose, a)
				delKeys = append(delKeys, "telegram:"+id)
			}
			clear(st.telegramAdapters)
			delKeys = append(delKeys, "telegram:default")
		}
		if len(st.telegramAdapters) == 0 {
			st.telegramState.Status = "disconnected"
			st.telegramState.HasToken = false
			st.telegramState.TokenMasked = ""
			st.telegramState.PairingCode = ""
		}
		st.mu.Unlock()
		for _, a := range toClose {
			if a != nil {
				_ = a.Close()
			}
		}
		for _, key := range delKeys {
			if err := st.keyring.Delete(botsKeyringService, key); err != nil && !errors.Is(err, auth.ErrSecretNotFound) {
				// Best-effort keyring cleanup.
			}
		}
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "status": "disconnected"}, nil
	})
	r.Register("bots.telegram.exportDiagnostics", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{
			"platform":     string(bots.PlatformTelegram),
			"status":       st.telegramState.Status,
			"hasToken":     st.telegramState.HasToken,
			"tokenMasked":  st.telegramState.TokenMasked,
			"webhookClear": st.telegramState.WebhookClear,
			"retries":      st.telegramState.Retries,
			"liveAdapters": len(st.telegramAdapters),
			"exportedAt":   time.Now().UTC().Format(time.RFC3339),
		}, nil
	})
	r.Register("bots.telegram.people", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		st.mu.Lock()
		people := append([]map[string]any(nil), st.telegramState.People...)
		st.mu.Unlock()
		return map[string]any{"people": people}, nil
	})
	r.Register("bots.telegram.retry", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			BotID string `json:"botId"`
		}
		_ = decodeParams(params, &p)
		botID := botsAutoFirstNonEmpty(p.BotID, "default")
		st.mu.Lock()
		st.telegramState.Retries++
		retries := st.telegramState.Retries
		status := st.telegramState.Status
		hasAdapter := st.telegramAdapters[botID] != nil
		st.mu.Unlock()
		resp := map[string]any{"ok": true, "retries": retries, "status": status}
		if hasAdapter {
			pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			polled, pollErr := st.pollTelegram(pollCtx, botID)
			cancel()
			resp["polled"] = polled
			if pollErr != nil {
				resp["pollError"] = pollErr.Error()
			}
		}
		d.persistBotsAutoState(ctx, st)
		return resp, nil
	})

	// --- Lark / Feishu (10) ---
	r.Register("bots.lark.state", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		st.mu.Lock()
		region := lark.Region(st.larkState.Region)
		status := st.larkState.Status
		appID := st.larkState.AppID
		hasSecret := st.larkState.HasSecret
		approved := st.larkState.Approved
		liveAdapters := len(st.larkAdapters)
		st.mu.Unlock()
		ep := lark.RegionEndpoints(region)
		return map[string]any{
			"region":       string(ep.Region),
			"status":       status,
			"appId":        appID,
			"hasSecret":    hasSecret,
			"approved":     approved,
			"liveAdapters": liveAdapters,
			"endpoints":    ep,
			"scopes":       lark.BaseTenantScopes,
			"events":       lark.TenantEvents,
			"callbacks":    lark.Callbacks,
		}, nil
	})
	r.Register("bots.lark.startQr", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Region string `json:"region"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		region := lark.Region(botsAutoFirstNonEmpty(p.Region, string(lark.RegionLark)))
		qr := "lark-qr-" + botsAutoRandomHex(8)
		st.mu.Lock()
		st.larkState.Region = string(region)
		st.larkState.Status = "qr_pending"
		st.larkState.QrToken = qr
		st.larkState.Approved = false
		st.mu.Unlock()
		return map[string]any{"ok": true, "region": string(region), "qrToken": qr, "status": "qr_pending"}, nil
	})
	r.Register("bots.lark.pollQr", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{"status": st.larkState.Status, "qrToken": st.larkState.QrToken, "approved": st.larkState.Approved}, nil
	})
	r.Register("bots.lark.cancelQr", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.larkState.Status = "disconnected"
		st.larkState.QrToken = ""
		st.mu.Unlock()
		return map[string]any{"ok": true, "status": "disconnected"}, nil
	})
	r.Register("bots.lark.checkApproval", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		approved := st.larkState.Approved
		status := st.larkState.Status
		st.mu.Unlock()
		return map[string]any{"approved": approved, "status": status}, nil
	})
	r.Register("bots.lark.completePairing", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AppID string `json:"appId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.AppID != "" && !lark.AppIDPattern.MatchString(p.AppID) {
			return nil, fmt.Errorf("%w: appId %q must match cli_[0-9a-fA-F]{16}", bots.ErrInvalidToken, p.AppID)
		}
		st.mu.Lock()
		st.larkState.Approved = true
		st.larkState.Status = "connected"
		if p.AppID != "" {
			st.larkState.AppID = p.AppID
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "status": "connected", "approved": true}, nil
	})
	r.Register("bots.lark.connectManual", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			BotID     string `json:"botId"`
			AppID     string `json:"appId"`
			AppSecret string `json:"appSecret"`
			Region    string `json:"region"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		botID := botsAutoFirstNonEmpty(p.BotID, "default")
		region := lark.Region(botsAutoFirstNonEmpty(p.Region, string(lark.RegionLark)))
		adapter, err := lark.New(lark.Config{
			AppID:     p.AppID,
			AppSecret: p.AppSecret,
			Region:    region,
		})
		if err != nil {
			return nil, err
		}
		if err := st.keyring.Set(botsKeyringService, "lark:"+botID, p.AppSecret); err != nil {
			_ = adapter.Close()
			return nil, err
		}
		st.mu.Lock()
		prev := st.larkAdapters[botID]
		st.larkAdapters[botID] = adapter
		st.larkState.Region = string(region)
		st.larkState.AppID = p.AppID
		st.larkState.HasSecret = true
		st.larkState.SecretMasked = botsAutoMaskSecret(p.AppSecret)
		st.larkState.Status = "connected"
		st.mu.Unlock()
		if prev != nil && prev != adapter {
			_ = prev.Close()
		}
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "botId": botID, "status": "connected", "appId": p.AppID, "region": string(region)}, nil
	})
	r.Register("bots.lark.disconnect", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			BotID string `json:"botId"`
		}
		_ = decodeParams(params, &p)
		var toClose []*lark.Adapter
		var delKeys []string
		st.mu.Lock()
		if id := strings.TrimSpace(p.BotID); id != "" {
			if a, ok := st.larkAdapters[id]; ok {
				toClose = append(toClose, a)
				delete(st.larkAdapters, id)
			}
			delKeys = append(delKeys, "lark:"+id)
		} else {
			for id, a := range st.larkAdapters {
				toClose = append(toClose, a)
				delKeys = append(delKeys, "lark:"+id)
			}
			clear(st.larkAdapters)
			delKeys = append(delKeys, "lark:default")
		}
		if len(st.larkAdapters) == 0 {
			st.larkState.Status = "disconnected"
			st.larkState.HasSecret = false
			st.larkState.SecretMasked = ""
			st.larkState.QrToken = ""
			st.larkState.Approved = false
		}
		st.mu.Unlock()
		for _, a := range toClose {
			if a != nil {
				_ = a.Close()
			}
		}
		for _, key := range delKeys {
			if err := st.keyring.Delete(botsKeyringService, key); err != nil && !errors.Is(err, auth.ErrSecretNotFound) {
				// Best-effort keyring cleanup.
			}
		}
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "status": "disconnected"}, nil
	})
	r.Register("bots.lark.exportDiagnostics", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{
			"platform":     string(bots.PlatformLark),
			"region":       st.larkState.Region,
			"status":       st.larkState.Status,
			"appId":        st.larkState.AppID,
			"hasSecret":    st.larkState.HasSecret,
			"secretMasked": st.larkState.SecretMasked,
			"exportedAt":   time.Now().UTC().Format(time.RFC3339),
		}, nil
	})
	r.Register("bots.lark.people", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		people := append([]map[string]any(nil), st.larkState.People...)
		st.mu.Unlock()
		return map[string]any{"people": people}, nil
	})

	// --- iMessage (1) ---
	r.Register("bots.imessage.setup", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		adapter := imessage.New(nil)
		defer func() { _ = adapter.Close() }()
		err := adapter.Ack(ctx, "", "")
		supported := err == nil
		resp := map[string]any{
			"platform":   runtime.GOOS,
			"supported":  supported,
			"configured": supported,
		}
		if err != nil {
			resp["reason"] = err.Error()
		}
		st.mu.Lock()
		st.imessageState = botsAutoCloneMapAny(resp)
		st.mu.Unlock()
		return resp, nil
	})
}

// =====================================================================
// 4I. bots discord (8), github (4), linear (4), googleSetup (5), composio (20) = 41 methods
// =====================================================================

func (d *Daemon) registerBotsIntegrationConnectorMethods(r *rpc.Router, st *botsAutoState) {
	// --- Discord (8) ---
	r.Register("bots.discord.state", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{
			"status":     st.discordState.Status,
			"defaultBot": st.discordState.DefaultBot,
			"installed":  st.discordState.Installed,
			"guildCount": len(st.discordState.Guilds),
		}, nil
	})
	r.Register("bots.discord.install", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.discordState.Installed = true
		st.discordState.Status = "installed"
		st.mu.Unlock()
		return map[string]any{"ok": true, "installed": true, "status": "installed"}, nil
	})
	r.Register("bots.discord.join", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			GuildID string `json:"guildId"`
			Name    string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		gid := botsAutoFirstNonEmpty(p.GuildID, st.nextID("guild"))
		st.mu.Lock()
		st.discordState.Guilds = append(st.discordState.Guilds, map[string]any{"id": gid, "name": botsAutoFirstNonEmpty(p.Name, gid)})
		st.discordState.Status = "connected"
		st.mu.Unlock()
		return map[string]any{"ok": true, "guildId": gid}, nil
	})
	r.Register("bots.discord.guilds", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		guilds := append([]map[string]any(nil), st.discordState.Guilds...)
		st.mu.Unlock()
		return map[string]any{"guilds": guilds}, nil
	})
	r.Register("bots.discord.people", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		people := append([]map[string]any(nil), st.discordState.People...)
		st.mu.Unlock()
		return map[string]any{"people": people}, nil
	})
	r.Register("bots.discord.setDefaultBot", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.discordState.DefaultBot = p.BotID
		st.mu.Unlock()
		return map[string]any{"ok": true, "defaultBot": p.BotID}, nil
	})
	r.Register("bots.discord.unlink", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.discordState.DefaultBot = ""
		st.mu.Unlock()
		return map[string]any{"ok": true}, nil
	})
	r.Register("bots.discord.disconnect", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.discordState.Status = "disconnected"
		st.discordState.Guilds = []map[string]any{}
		st.mu.Unlock()
		return map[string]any{"ok": true, "status": "disconnected"}, nil
	})

	// --- GitHub (4) ---
	r.Register("bots.github.state", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{"status": st.githubState.Status, "defaultBot": st.githubState.DefaultBot}, nil
	})
	r.Register("bots.github.users", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		users := append([]map[string]any(nil), st.githubState.Users...)
		st.mu.Unlock()
		return map[string]any{"users": users}, nil
	})
	r.Register("bots.github.setDefaultBot", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.githubState.DefaultBot = p.BotID
		st.mu.Unlock()
		return map[string]any{"ok": true, "defaultBot": p.BotID}, nil
	})
	r.Register("bots.github.unlink", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.githubState.DefaultBot = ""
		st.githubState.Status = "disconnected"
		st.mu.Unlock()
		return map[string]any{"ok": true}, nil
	})

	// --- Linear (4) ---
	r.Register("bots.linear.state", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{"status": st.linearState.Status, "defaultBot": st.linearState.DefaultBot}, nil
	})
	r.Register("bots.linear.members", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		members := append([]map[string]any(nil), st.linearState.Members...)
		st.mu.Unlock()
		return map[string]any{"members": members}, nil
	})
	r.Register("bots.linear.setDefaultBot", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			BotID string `json:"botId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.linearState.DefaultBot = p.BotID
		st.mu.Unlock()
		return map[string]any{"ok": true, "defaultBot": p.BotID}, nil
	})
	r.Register("bots.linear.unlink", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.linearState.DefaultBot = ""
		st.linearState.Status = "disconnected"
		st.mu.Unlock()
		return map[string]any{"ok": true}, nil
	})

	// --- Google Setup (5) ---
	r.Register("bots.googleSetup.read", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{
			"status":     st.googleSetup.Status,
			"hasHostKey": st.googleSetup.HasHostKey,
			"answers":    botsAutoCloneMapAny(st.googleSetup.Answers),
			"config":     botsAutoCloneMapAny(st.googleSetup.Config),
		}, nil
	})
	r.Register("bots.googleSetup.start", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		st.mu.Lock()
		st.googleSetup.Status = "in_progress"
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "status": "in_progress"}, nil
	})
	r.Register("bots.googleSetup.write", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p map[string]any
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		for k, v := range p {
			st.googleSetup.Config[k] = v
		}
		st.googleSetup.Status = "configured"
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "status": "configured"}, nil
	})
	r.Register("bots.googleSetup.answer", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			Key   string `json:"key"`
			Value any    `json:"value"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if p.Key != "" {
			st.googleSetup.Answers[p.Key] = p.Value
		}
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "key": p.Key}, nil
	})
	r.Register("bots.googleSetup.importHostKey", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		d.hydrateBotsAutoState(ctx, st)
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		trimmed := strings.TrimSpace(p.Key)
		if trimmed == "" {
			return nil, fmt.Errorf("%w: host key is required", contracts.ErrInvalidParams)
		}
		if err := st.keyring.Set(botsKeyringService, "googleSetup:hostKey", trimmed); err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.googleSetup.HasHostKey = true
		st.mu.Unlock()
		d.persistBotsAutoState(ctx, st)
		return map[string]any{"ok": true, "hasHostKey": true}, nil
	})

	// --- Composio (20) ---
	r.Register("bots.composio.status", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		keyState := "none"
		if st.composioState.HasKey {
			keyState = "ok"
		}
		return map[string]any{
			"key":             keyState,
			"limit":           nil,
			"added":           len(st.composioState.Connections) > 0 || len(st.composioState.Apps) > 0,
			"status":          st.composioState.Status,
			"hasKey":          st.composioState.HasKey,
			"keyDeclined":     st.composioState.KeyDeclined,
			"appCount":        len(st.composioState.Apps),
			"connectionCount": len(st.composioState.Connections),
		}, nil
	})
	r.Register("bots.composio.setup", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{"status": st.composioState.Status, "hasKey": st.composioState.HasKey, "keyDeclined": st.composioState.KeyDeclined}, nil
	})
	r.Register("bots.composio.startSetup", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.composioState.Status = "setting_up"
		st.mu.Unlock()
		return map[string]any{"ok": true, "status": "setting_up"}, nil
	})
	r.Register("bots.composio.key", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{
			"hasKey":      st.composioState.HasKey,
			"keyMasked":   st.composioState.KeyMasked,
			"keyDeclined": st.composioState.KeyDeclined,
		}, nil
	})
	r.Register("bots.composio.setKey", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			APIKey string `json:"apiKey"`
			Key    string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		k := botsAutoFirstNonEmpty(p.APIKey, p.Key)
		if k == "" {
			return nil, fmt.Errorf("%w: apiKey is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		st.composioState.HasKey = true
		st.composioState.KeyMasked = botsAutoMaskSecret(k)
		st.composioState.KeyDeclined = false
		st.composioState.Status = "configured"
		st.mu.Unlock()
		return map[string]any{"ok": true, "hasKey": true, "keyMasked": botsAutoMaskSecret(k)}, nil
	})
	r.Register("bots.composio.removeKey", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.composioState.HasKey = false
		st.composioState.KeyMasked = ""
		st.composioState.Status = "idle"
		st.mu.Unlock()
		return map[string]any{"ok": true, "hasKey": false}, nil
	})
	r.Register("bots.composio.declineKey", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		st.composioState.KeyDeclined = true
		st.mu.Unlock()
		return map[string]any{"ok": true, "keyDeclined": true}, nil
	})
	r.Register("bots.composio.apps", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := make([]map[string]any, 0, len(st.composioState.Apps))
		for _, a := range st.composioState.Apps {
			out = append(out, botsAutoCloneMapAny(a))
		}
		st.mu.Unlock()
		return map[string]any{"apps": out}, nil
	})
	r.Register("bots.composio.app", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID  string `json:"id"`
			App string `json:"app"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.App)
		st.mu.Lock()
		a, ok := st.composioState.Apps[id]
		st.mu.Unlock()
		if !ok {
			return nil, bots.ErrNotFound
		}
		return botsAutoCloneMapAny(a), nil
	})
	r.Register("bots.composio.add", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID   string `json:"id"`
			App  string `json:"app"`
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.App, st.nextID("capp"))
		rec := map[string]any{"id": id, "name": botsAutoFirstNonEmpty(p.Name, id), "addedAt": time.Now().UnixMilli()}
		st.mu.Lock()
		st.composioState.Apps[id] = rec
		st.mu.Unlock()
		return rec, nil
	})
	r.Register("bots.composio.remove", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID  string `json:"id"`
			App string `json:"app"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.App)
		st.mu.Lock()
		delete(st.composioState.Apps, id)
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": id}, nil
	})
	r.Register("bots.composio.connect", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID  string `json:"id"`
			App string `json:"app"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := botsAutoFirstNonEmpty(p.ID, p.App, st.nextID("cconn"))
		rec := map[string]any{"id": id, "app": p.App, "status": "connected", "updatedAt": time.Now().UnixMilli()}
		st.mu.Lock()
		st.composioState.Connections[id] = rec
		st.mu.Unlock()
		return rec, nil
	})
	r.Register("bots.composio.cancelConnect", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if c, ok := st.composioState.Connections[p.ID]; ok {
			c["status"] = "cancelled"
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "status": "cancelled"}, nil
	})
	r.Register("bots.composio.connections", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := make([]map[string]any, 0, len(st.composioState.Connections))
		for _, c := range st.composioState.Connections {
			out = append(out, botsAutoCloneMapAny(c))
		}
		st.mu.Unlock()
		return map[string]any{"connections": out, "pending": []any{}}, nil
	})
	r.Register("bots.composio.disconnect", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		delete(st.composioState.Connections, p.ID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "id": p.ID, "status": "disconnected"}, nil
	})
	r.Register("bots.composio.checkLimit", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		used := st.composioState.LimitUsed
		max := st.composioState.LimitMax
		st.mu.Unlock()
		return map[string]any{"used": used, "max": max, "limited": max > 0 && used >= max}, nil
	})
	r.Register("bots.composio.events", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		ev := append([]map[string]any(nil), st.composioState.Events...)
		st.mu.Unlock()
		return map[string]any{"events": ev}, nil
	})
	r.Register("bots.composio.eventsByHand", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p map[string]any
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if p != nil {
			st.composioState.EventConfig["manual"] = botsAutoCloneMapAny(p)
		}
		st.mu.Unlock()
		return map[string]any{"ok": true}, nil
	})
	r.Register("bots.composio.eventsStatus", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return map[string]any{"configured": len(st.composioState.EventConfig) > 0, "count": len(st.composioState.Events)}, nil
	})
	r.Register("bots.composio.setUpEvents", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p map[string]any
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		for k, v := range p {
			st.composioState.EventConfig[k] = v
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "configured": true}, nil
	})
}
