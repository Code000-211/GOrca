package rpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Staged-reply and capability constants matching upstream runtime-rpc-staged-reply.ts
// and protocol-version.ts.
const (
	StagedReplyCapability            = "rpc.staged-reply.v1"
	E2EEV2AES256GCMCapability        = "e2ee.v2.aes-256-gcm.v1"
	E2EEV2TokenCapsCapability        = "e2ee.v2.token-capabilities.v1"
	DeviceKeyCapability              = "device-key.v1"
	PairingDeviceKeyCapability       = "pairing.device-key.v1"
	PairingDeviceKeyEphemeralCap     = "pairing.device-key-ephemeral.v1"
	PairingDeviceLabelRefreshCap     = "pairing.device-label-refresh.v1"
	PairingE2EEV2TokenCapsCapability = "pairing.e2ee-v2-token-capabilities.v1"
	PairingE2EEV2AES256GCMCapability = "pairing.e2ee-v2-aes256gcm.v1"
	PairedDesktopMobileOffersCap     = "pairing.paired-desktop-mobile-offers.v1"
	MobileWebBundleCapability        = "mobileWeb.bundle.v1"
	MobileTasksCapability            = "mobile.tasks.v1"
	MobileTaskFoldersCapability      = "mobile.task-folders.v1"
	MobileProjectAdmissionCapability = "mobile.project-admission.v1"
	MobileCloneCancelCapability      = "mobile.clone-cancel.v1"
	NotificationsRemotePushCap       = "notifications.remote-push.v1"
	NotificationsPushCoverageCap     = "notifications.push-coverage.v1"
	RuntimeClientRelayCap            = "runtime.client-relay.v1"

	// Core host/runtime capabilities matching upstream host-runtime-capabilities.ts,
	// worktree-runtime-capabilities.ts, task-source-runtime-capabilities.ts, and remote-server-update.ts.
	RuntimeStatusCompatCapability  = "runtime.status.compat.v1"
	RuntimeEnvironmentsCapability  = "runtime.environments.v1"
	RuntimeAutomaticWorkCapability = "runtime.automatic-work.v1"
	RuntimeSourceFenceCapability   = "runtime-source-fence.v1"
	ProjectHostSetupCapability     = "project-host-setup.v1"
	TaskSourceContextCapability    = "task-source-context.v1"
	WorkspaceRunContextCapability  = "workspace-run-context.v1"
	ManagedServerCapability        = "managedServer.v1"
	RemoteServerUpdateCapability   = "updater.remote-control.v1"
	SSHTargetManagementCapability  = "ssh.target-management.v1"

	// Skill capabilities matching upstream skill-install-capability.ts.
	SkillInstallCapability               = "skills.install.v1"
	SkillBundleInstallCapability         = "skills.install.bundle.v1"
	SkillInstallCancelCapability         = "skills.install-cancel.v1"
	SkillInstallProgressCapability       = "skills.install-progress.v1"
	SkillInstallResultV2Capability       = "skills.install-result.v2"
	SkillUploadCapability                = "skills.upload.v1"
	SkillManagementCapability            = "skills.manage.v1"
	SkillInstallProvidersCapability      = "skills.install-providers.v1"
	SkillDeleteCapability                = "skills.delete.v1"
	BundledOrcaSkillCapability           = "skills.bundled-orca.v1"
	BundledOrcaSkillRenamesCapability    = "skills.bundled-orca-renames.v1"
	BundledOrcaSkillAutoUpdateCapability = "skills.bundled-orca-auto-update.v1"

	// MCP servers capability matching upstream mcp-servers-capability.ts.
	MCPServersRuntimeCapability = "mcp-servers.v1"

	// Bot capabilities matching upstream bot-runtime-capabilities.ts
	// (only those backed by handlers in internal/app/daemon/facade_bots_auto.go).
	BotsMobileCapability           = "bots.mobile.v1"
	BotsCreateCapability           = "bots.create.v1"
	BotsGroupsCapability           = "bots.groups.v1"
	BotsToolsOwnedSignInCapability = "bots.tools.owned-sign-in.v1"
	BotsConnectorsCapability       = "bots.connectors.v1"
	BotsItemsCapability            = "bots.items.v1"
	BotsItemReassignCapability     = "bots.item-reassign.v1"
	BotsAvatarColorCapability      = "bots.avatar-color.v1"
	BotsAvatarOutfitCapability     = "bots.avatar-outfit.v1"
	BotsProjectBindingCapability   = "bots.project-binding.v1"

	// Automations capabilities matching upstream automation-runtime-capabilities.ts.
	AutomationListHostScopeCapability     = "automation.list-host-scope.v1"
	AutomationOwnerFencingCapability      = "automation.owner-fencing.v1"
	AutomationCreateIdempotencyCapability = "automation.create-idempotency.v1"
	AutomationExtraAgentArgsCapability    = "automations.extra-agent-args.v1"
	AutomationSetupChoiceCapability       = "automations.setup-choice.v1"
	AutomationSurfaceCapability           = "automations.surface.v1"
	AutomationLaunchSetupCapability       = "automations.launch-setup.v1"

	// Verified file runtime capabilities matching upstream files-runtime-capabilities.ts
	// (only those backed by matching wire handlers in internal/app/daemon/facade_workspace.go).
	// Intentionally omitting files.resolve-terminal-path.*, files.upload.staged.v1,
	// and files.replace-with-upload.v1 pending full daemon wire compatibility.
	FilePathsExistCapability              = "files.pathsExist"
	FileHostPathsExistCapability          = "files.hostPathsExist"
	FileDocPreviewCapability              = "files.readDocPreview"
	FileReadDirPagedCapability            = "files.readDir.paged.v1"
	FileWriteDiskPreconditionCapability   = "files.write.disk-precondition.v1"
	FileWriteIdenticalCapability          = "files.write.identical-noop.v1"
	FileMutationOwnershipCapability       = "files.mutation-ownership.v1"
	StagedFileSaveCapability              = "files.write.staged.v1"
	TerminalArtifactChunkCapability       = "files.readTerminalArtifactChunk.v1"
	MobileFileWriteCapability             = "files.mobile-write-if-unchanged.v1"
	MobileFileContentSearchCapability     = "files.mobile-content-search.v1"
	FileMobileExplorerMutationsCapability = "files.mobile-explorer-mutations.v1"

	// Verified browser capabilities matching upstream browser-runtime-capabilities.ts
	// backed by handlers in internal/app/daemon/facade_browser_computer.go.
	BrowserScreencastCapability         = "browser.screencast.v1"
	BrowserHeadlessCapability           = "browser.headless.v1"
	BrowserTabCreateKnownIDCapability   = "browser.tab-create-known-id.v1"
	BrowserTabHistoryStateCapability    = "browser.tab-history-state.v1"
	BrowserGoogleCookieClearCapability  = "browser.google-cookie-clear.v1"
	BrowserProfileCookieClearCapability = "browser.profile-cookie-clear.v1"
	BrowserStopHardReloadCapability     = "browser.stop-hard-reload.v1"
	BrowserMobileStopCapability         = "browser.mobile-stop.v1"
	BrowserPageZoomCapability           = "browser.page-zoom.v1"
	BrowserSiteDisplayCapability        = "browser.site-display.v1"
	BrowserSiteFitWidthCapability       = "browser.site-fit-width.v1"
	BrowserFindInPageCapability         = "browser.find-in-page.v1"
	BrowserAudioMuteCapability          = "browser.audio-mute.v1"
	BrowserPagePromptsCapability        = "browser.page-prompts.v1"

	AgentSessionStructuredCapability       = "agent-session.structured.v1"
	AgentSessionStructuredClaudeCapability = "agent-session.structured.claude.v1"
	AgentSessionClientLaunchModeCapability = "agent-session.structured.client-launch-mode.v1"
	AgentSessionRegisteredAgentsCapability = "agent-session.structured.registered-agents.v1"
	AgentSessionAvailabilityCapability     = "agent-session.structured.availability.v1"
	AgentSessionPiDialogsCapability        = "agent-session.structured.pi-dialogs.v1"
	AgentSessionHoldCapability             = "agent-session.structured.hold.v1"
	AgentSessionRevealCapability           = "agent-session.structured.reveal.v1"
	AgentSessionRenameCapability           = "agent-session.structured.rename.v1"
	AgentSessionRegenerateNameCapability   = "agent-session.structured.regenerate-name.v1"
	AgentSessionResumeHistoryCapability    = "agent-session.structured.resume-history.v1"
	AgentSessionDeleteCapability           = "agentSession.delete.v1"
	AgentSessionAttachmentsCapability      = "agent-session.attachments.v1"
	AgentSessionPhoneAttachmentsCapability = "agent-session.attachments.phone.v1"
	AgentSessionCreateOptionsCapability    = "agent-session.create-options.v1"
	AgentSessionCreateTabIDCapability      = "agentSession.create.tab-id.v1"
	AgentSessionCreateMessageCapability    = "agentSession.create.message.v1"
	AgentSessionCreateOptionsModeCap       = "agentSession.create.options-mode.v1"
	AgentSessionCommandsOnRequestCap       = "agent-session.commands-on-request.v1"
	AgentSessionCoherentModelCatalogCap    = "agent-session.coherent-model-catalog.v1"
	AgentSessionModelEffortDiscoveryCap    = "agent-session.model-catalog.model-efforts.v1"
	AgentSessionAcceptedSendCapability     = "agent-session.accepted-send.v1"
	AgentSessionPendingSendResultCap       = "agent-session.pending-send-result.v1"
	AgentSessionItemDetailCapability       = "agent-session.item-detail.v1"
	AgentSessionConversationOutlineCap     = "agent-session.conversation-outline.v1"
	AgentSessionContinuationContextCap     = "agent-session.continuation-context.v1"
	AgentSessionSessionBoundaryCap         = "agent-session.session-boundary.v1"
	AgentSessionHostAuthorityCap           = "agent-session.host-authority.v1"
	AgentSessionTurnItemCapability         = "agent-session.turn-item.v1"
	PlacesThingsRolesCapability            = "places.things.roles.v1"

	MethodCallInParts     = "rpc.callInParts"
	MethodReadStagedReply = "rpc.readStagedReply"

	CodeReplyStaged   = "reply_staged"
	CodeReplyInParts  = "reply_in_parts"
	CodeReplyTooLarge = "reply_too_large"

	DefaultMaxOutboundJSONBytes   = 4 * 1024 * 1024
	DefaultMaxStagedReplyBytes    = 64 * 1024 * 1024
	DefaultMaxTotalStagedBytes    = 2 * DefaultMaxStagedReplyBytes
	DefaultStagedReplyPartBytes   = 1024 * 1024
	MaxCallerReadRepliesPerDevice = 4
	DefaultStagedReplyIdleTTL     = 60 * time.Second
	DefaultCallTimeout            = 30 * time.Second
)

// DefaultServerCapabilities lists Protocol v3 capabilities advertised by orcad.
var DefaultServerCapabilities = []string{
	CompressedFramesCapability,
	BinaryChannelsCapability,
	StagedReplyCapability,
	E2EEV2AES256GCMCapability,
	E2EEV2TokenCapsCapability,
	DeviceKeyCapability,
	PairingDeviceKeyCapability,
	PairingDeviceKeyEphemeralCap,
	PairingDeviceLabelRefreshCap,
	PairingE2EEV2TokenCapsCapability,
	PairingE2EEV2AES256GCMCapability,
	PairedDesktopMobileOffersCap,
	MobileTasksCapability,
	MobileTaskFoldersCapability,
	MobileProjectAdmissionCapability,
	MobileCloneCancelCapability,
	NotificationsRemotePushCap,
	NotificationsPushCoverageCap,
	RuntimeClientRelayCap,
	RuntimeStatusCompatCapability,
	RuntimeEnvironmentsCapability,
	RuntimeAutomaticWorkCapability,
	RuntimeSourceFenceCapability,
	ProjectHostSetupCapability,
	TaskSourceContextCapability,
	WorkspaceRunContextCapability,
	ManagedServerCapability,
	RemoteServerUpdateCapability,
	SSHTargetManagementCapability,
	SkillInstallCapability,
	SkillBundleInstallCapability,
	SkillInstallCancelCapability,
	SkillInstallProgressCapability,
	SkillInstallResultV2Capability,
	SkillUploadCapability,
	SkillManagementCapability,
	SkillInstallProvidersCapability,
	SkillDeleteCapability,
	BundledOrcaSkillCapability,
	BundledOrcaSkillRenamesCapability,
	BundledOrcaSkillAutoUpdateCapability,
	MCPServersRuntimeCapability,
	BotsMobileCapability,
	BotsCreateCapability,
	BotsGroupsCapability,
	BotsToolsOwnedSignInCapability,
	BotsConnectorsCapability,
	BotsItemsCapability,
	BotsItemReassignCapability,
	BotsAvatarColorCapability,
	BotsAvatarOutfitCapability,
	BotsProjectBindingCapability,
	AgentSessionStructuredCapability,
	AgentSessionStructuredClaudeCapability,
	AgentSessionClientLaunchModeCapability,
	AgentSessionRegisteredAgentsCapability,
	AgentSessionAvailabilityCapability,
	AgentSessionPiDialogsCapability,
	AgentSessionHoldCapability,
	AgentSessionRevealCapability,
	AgentSessionRenameCapability,
	AgentSessionRegenerateNameCapability,
	AgentSessionResumeHistoryCapability,
	AgentSessionDeleteCapability,
	AgentSessionAttachmentsCapability,
	AgentSessionPhoneAttachmentsCapability,
	AgentSessionCreateOptionsCapability,
	AgentSessionCreateTabIDCapability,
	AgentSessionCreateMessageCapability,
	AgentSessionCreateOptionsModeCap,
	AgentSessionCommandsOnRequestCap,
	AgentSessionCoherentModelCatalogCap,
	AgentSessionModelEffortDiscoveryCap,
	AgentSessionAcceptedSendCapability,
	AgentSessionPendingSendResultCap,
	AgentSessionItemDetailCapability,
	AgentSessionConversationOutlineCap,
	AgentSessionContinuationContextCap,
	AgentSessionSessionBoundaryCap,
	AgentSessionHostAuthorityCap,
	AgentSessionTurnItemCapability,
	AutomationListHostScopeCapability,
	AutomationOwnerFencingCapability,
	AutomationCreateIdempotencyCapability,
	AutomationExtraAgentArgsCapability,
	AutomationSetupChoiceCapability,
	AutomationSurfaceCapability,
	AutomationLaunchSetupCapability,
	FilePathsExistCapability,
	FileHostPathsExistCapability,
	FileDocPreviewCapability,
	FileReadDirPagedCapability,
	FileWriteDiskPreconditionCapability,
	FileWriteIdenticalCapability,
	FileMutationOwnershipCapability,
	StagedFileSaveCapability,
	TerminalArtifactChunkCapability,
	MobileFileWriteCapability,
	MobileFileContentSearchCapability,
	FileMobileExplorerMutationsCapability,
	BrowserScreencastCapability,
	BrowserHeadlessCapability,
	BrowserTabCreateKnownIDCapability,
	BrowserTabHistoryStateCapability,
	BrowserGoogleCookieClearCapability,
	BrowserProfileCookieClearCapability,
	BrowserStopHardReloadCapability,
	BrowserMobileStopCapability,
	BrowserPageZoomCapability,
	BrowserSiteDisplayCapability,
	BrowserSiteFitWidthCapability,
	BrowserFindInPageCapability,
	BrowserAudioMuteCapability,
	BrowserPagePromptsCapability,
	PlacesThingsRolesCapability,
}

// NegotiateCapabilities returns client capabilities supported by server (sorted/preserved order, deduplicated).
func NegotiateCapabilities(server, client []string) []string {
	if len(server) == 0 || len(client) == 0 {
		return nil
	}
	allowed := make(map[string]struct{}, len(server))
	for _, c := range server {
		allowed[c] = struct{}{}
	}
	seen := make(map[string]struct{})
	var out []string
	for _, c := range client {
		if _, ok := allowed[c]; !ok {
			continue
		}
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	return out
}

// ScreencastChannelBinding binds a streaming browser.screencast RPC to either
// an explicit 0x6d binary channel or the raw connection's 0x62 screencast lane.
type ScreencastChannelBinding struct {
	SendBinary         func(payload []byte) bool
	RegisterScreencast func(fn func(ScreencastFrame)) (func(), error)
	Release            func()
}

// CallContext carries authenticated transport metadata into RPC handlers.
type CallContext struct {
	RequestID             string
	Scope                 CallerScope
	DeviceID              string
	SocketID              string
	Capabilities          []string
	DelegatedMobile       bool
	BinaryChannel         uint32
	ClientEndpoint        string
	SendBinary            func(payload []byte) bool
	Emit                  func(result any) bool
	OpenScreencastChannel func(onClose func()) (ScreencastChannelBinding, error)
}

// MethodHandler handles one decoded RPC request.
type MethodHandler func(ctx context.Context, call CallContext, params json.RawMessage) (any, error)

// StatusGetParams decodes optional parameters for status.get.
type StatusGetParams struct {
	Probe                 bool     `json:"probe,omitempty"`
	ClientProtocolVersion int      `json:"clientProtocolVersion,omitempty"`
	ClientCapabilities    []string `json:"clientCapabilities,omitempty"`
}

// RemoteServerUpdateSupport mirrors upstream RemoteServerUpdateSupport in
// shared/remote-runtime/host-catalog/remote-server-update.ts.
type RemoteServerUpdateSupport struct {
	InstallMode string `json:"installMode"`
	Automatic   bool   `json:"automatic"`
	Reason      string `json:"reason"`
	ManualOnly  bool   `json:"manualOnly,omitempty"`
}

// StatusResponse is returned by the built-in status.get handler.
type StatusResponse struct {
	RuntimeID                         string                     `json:"runtimeId"`
	GraphStatus                       string                     `json:"graphStatus"`
	ProtocolVersion                   int                        `json:"protocolVersion,omitempty"`
	RuntimeProtocolVersion            int                        `json:"runtimeProtocolVersion,omitempty"`
	MinProtocolVersion                int                        `json:"minProtocolVersion,omitempty"`
	MinClientVersion                  int                        `json:"minClientVersion,omitempty"`
	MinCompatibleRuntimeClientVersion int                        `json:"minCompatibleRuntimeClientVersion,omitempty"`
	MinCompatibleMobileVersion        int                        `json:"minCompatibleMobileVersion,omitempty"`
	MinServerVersion                  int                        `json:"minServerVersion,omitempty"`
	Capabilities                      []string                   `json:"capabilities,omitempty"`
	NegotiatedCapabilities            []string                   `json:"negotiatedCapabilities,omitempty"`
	AppVersion                        string                     `json:"appVersion,omitempty"`
	PairedDeviceID                    string                     `json:"pairedDeviceId,omitempty"`
	HostPlatform                      string                     `json:"hostPlatform,omitempty"`
	MachineName                       string                     `json:"machineName,omitempty"`
	RemoteUpdateSupport               *RemoteServerUpdateSupport `json:"remoteUpdateSupport,omitempty"`
}

func currentHostPlatform() string {
	if runtime.GOOS == "windows" {
		return "win32"
	}
	return runtime.GOOS
}

// StagedReplyHandle is returned inside reply_staged / reply_in_parts error data.
type StagedReplyHandle struct {
	ReplyID     string `json:"replyId"`
	Length      int    `json:"length"`
	PartOffsets []int  `json:"partOffsets,omitempty"`
}

type stagedReplyEntry struct {
	deviceID   string
	socketID   string
	callerRead bool
	text       string
	bytes      int
	timer      *time.Timer
}

// StagedReplyStore holds oversized serialized RPC responses so capable clients
// can retrieve them in bounded parts via rpc.readStagedReply.
type StagedReplyStore struct {
	mu          sync.Mutex
	maxPerReply int
	maxTotal    int
	partBytes   int
	idleTTL     time.Duration
	entries     map[string]*stagedReplyEntry
	order       []string // LRU ordering (oldest first)
	totalBytes  int
}

// NewStagedReplyStore constructs a StagedReplyStore.
func NewStagedReplyStore(maxPerReply, maxTotal, partBytes int, idleTTL time.Duration) *StagedReplyStore {
	if maxPerReply <= 0 {
		maxPerReply = DefaultMaxStagedReplyBytes
	}
	if maxTotal <= 0 {
		maxTotal = DefaultMaxTotalStagedBytes
	}
	if partBytes <= 0 {
		partBytes = DefaultStagedReplyPartBytes
	}
	if idleTTL <= 0 {
		idleTTL = DefaultStagedReplyIdleTTL
	}
	return &StagedReplyStore{
		maxPerReply: maxPerReply,
		maxTotal:    maxTotal,
		partBytes:   partBytes,
		idleTTL:     idleTTL,
		entries:     make(map[string]*stagedReplyEntry),
	}
}

// Stage stores text for deviceID and returns its handle, or nil if it exceeds limits.
func (st *StagedReplyStore) Stage(deviceID, socketID string, callerRead bool, text string) *StagedReplyHandle {
	n := len(text)
	if n == 0 || n > st.maxPerReply {
		return nil
	}
	id := randomReplyID()
	st.mu.Lock()
	defer st.mu.Unlock()

	var displaced []string
	freed := 0
	if callerRead {
		var held []string
		for _, k := range st.order {
			if e := st.entries[k]; e != nil && e.callerRead && e.deviceID == deviceID {
				held = append(held, k)
			}
		}
		excess := len(held) - (MaxCallerReadRepliesPerDevice - 1)
		if excess > 0 {
			for _, k := range held[:excess] {
				displaced = append(displaced, k)
				freed += st.entries[k].bytes
			}
		}
	}
	if st.totalBytes-freed+n > st.maxTotal {
		return nil
	}
	for _, k := range displaced {
		st.dropLocked(k)
	}

	entry := &stagedReplyEntry{
		deviceID:   deviceID,
		socketID:   socketID,
		callerRead: callerRead,
		text:       text,
		bytes:      n,
	}
	entry.timer = time.AfterFunc(st.idleTTL, func() {
		st.mu.Lock()
		defer st.mu.Unlock()
		if st.entries[id] == entry {
			st.dropLocked(id)
		}
	})
	st.entries[id] = entry
	st.order = append(st.order, id)
	st.totalBytes += n

	offsets := computePartOffsets(text, st.partBytes)
	handle := &StagedReplyHandle{
		ReplyID: id,
		Length:  len(text),
	}
	if len(offsets) > 1 {
		handle.PartOffsets = offsets
	}
	return handle
}

// Read returns the part starting at offset for deviceID, dropping the entry when the final part is read.
func (st *StagedReplyStore) Read(deviceID, replyID string, offset int) (string, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	entry := st.entries[replyID]
	if entry == nil || entry.deviceID != deviceID || offset < 0 || offset >= len(entry.text) {
		return "", false
	}
	end := min(offset+st.partBytes, len(entry.text))
	// Avoid splitting a multi-byte UTF-8 rune across chunks.
	for end < len(entry.text) && end > offset && !utf8.RuneStart(entry.text[end]) {
		end--
	}
	if end == offset {
		end = min(offset+st.partBytes, len(entry.text))
	}
	part := entry.text[offset:end]
	if end == len(entry.text) {
		st.dropLocked(replyID)
	} else {
		entry.timer.Reset(st.idleTTL)
		st.touchLocked(replyID)
	}
	return part, true
}

// DropSocket frees any caller-read staged replies associated with socketID.
func (st *StagedReplyStore) DropSocket(socketID string) {
	if socketID == "" {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	var drop []string
	for k, e := range st.entries {
		if e.callerRead && e.socketID == socketID {
			drop = append(drop, k)
		}
	}
	for _, k := range drop {
		st.dropLocked(k)
	}
}

func (st *StagedReplyStore) dropLocked(id string) {
	entry := st.entries[id]
	if entry == nil {
		return
	}
	entry.timer.Stop()
	delete(st.entries, id)
	st.totalBytes -= entry.bytes
	for i, k := range st.order {
		if k == id {
			st.order = append(st.order[:i], st.order[i+1:]...)
			break
		}
	}
}

func (st *StagedReplyStore) touchLocked(id string) {
	for i, k := range st.order {
		if k == id {
			st.order = append(st.order[:i], st.order[i+1:]...)
			st.order = append(st.order, id)
			return
		}
	}
}

func computePartOffsets(text string, partBytes int) []int {
	var offsets []int
	offset := 0
	for offset < len(text) {
		offsets = append(offsets, offset)
		end := min(offset+partBytes, len(text))
		for end < len(text) && end > offset && !utf8.RuneStart(text[end]) {
			end--
		}
		if end <= offset {
			end = min(offset+partBytes, len(text))
		}
		offset = end
	}
	return offsets
}

func randomReplyID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// RouterOptions configures Router.
type RouterOptions struct {
	RuntimeID            string
	SourceID             string
	AppVersion           string
	MachineName          string
	Capabilities         []string
	DynamicCapabilities  func() []string
	GraphStatus          func() string
	CallTimeout          time.Duration
	MaxOutboundJSONBytes int
	MaxStagedReplyBytes  int
	MaxTotalStagedBytes  int
	StagedReplyPartBytes int
	StagedReplyIdleTTL   time.Duration
}

// Router dispatches Protocol v3 RPC requests with scope/allowlist enforcement,
// status.get capability negotiation, staged oversized replies, timeouts, and
// panic recovery.
type Router struct {
	opts   RouterOptions
	caps   []string
	staged *StagedReplyStore

	mu         sync.RWMutex
	handlers   map[string]MethodHandler
	namespaces map[string]MethodHandler
}

var _ contracts.RPCHandler = (*Router)(nil)

// NewRouter constructs a Router with built-in status.get support.
func NewRouter(opts RouterOptions) *Router {
	if opts.CallTimeout <= 0 {
		opts.CallTimeout = DefaultCallTimeout
	}
	if opts.MaxOutboundJSONBytes <= 0 {
		opts.MaxOutboundJSONBytes = DefaultMaxOutboundJSONBytes
	}
	caps := opts.Capabilities
	if len(caps) == 0 {
		caps = DefaultServerCapabilities
	}
	r := &Router{
		opts:       opts,
		caps:       slices.Clone(caps),
		staged:     NewStagedReplyStore(opts.MaxStagedReplyBytes, opts.MaxTotalStagedBytes, opts.StagedReplyPartBytes, opts.StagedReplyIdleTTL),
		handlers:   make(map[string]MethodHandler),
		namespaces: make(map[string]MethodHandler),
	}
	r.handlers["status.get"] = r.handleStatusGet
	return r
}

// RuntimeID returns the router's runtimeId.
func (r *Router) RuntimeID() string {
	return r.opts.RuntimeID
}

// StagedReplies returns the router's StagedReplyStore.
func (r *Router) StagedReplies() *StagedReplyStore {
	return r.staged
}

// Register binds handler to an exact RPC method name.
func (r *Router) Register(method string, handler MethodHandler) {
	r.mu.Lock()
	r.handlers[method] = handler
	r.mu.Unlock()
}

// RegisterNamespace binds a fallback handler for any method starting with "ns.".
func (r *Router) RegisterNamespace(namespace string, handler MethodHandler) {
	r.mu.Lock()
	r.namespaces[namespace] = handler
	r.mu.Unlock()
}

// HandleRPC implements contracts.RPCHandler using CallerScopeLocal.
func (r *Router) HandleRPC(ctx context.Context, req contracts.RPCRequest) contracts.RPCResponse {
	return r.Dispatch(ctx, CallContext{Scope: CallerScopeLocal}, req)
}

// Dispatch executes one RPC request under the supplied CallContext.
func (r *Router) Dispatch(ctx context.Context, call CallContext, req contracts.RPCRequest) (resp contracts.RPCResponse) {
	if dbg := os.Getenv("ORCA_DEBUG_RPC"); dbg != "" {
		origMethod := req.Method
		origParams := string(req.Params)
		if len(origParams) > 300 {
			origParams = origParams[:300] + "..."
		}
		defer func() {
			ok := resp.OK != nil && *resp.OK
			if !ok {
				code, msg := "", ""
				if resp.Error != nil {
					code, msg = resp.Error.Code, resp.Error.Message
				}
				slog.Warn("rpc_trace", "method", origMethod, "ok", false, "code", code, "message", msg, "params", origParams)
			} else if dbg == "2" || dbg == "all" {
				resStr := string(resp.Result)
				if len(resStr) > 300 {
					resStr = resStr[:300] + "..."
				}
				slog.Info("rpc_trace", "method", origMethod, "ok", true, "params", origParams, "result", resStr)
			}
		}()
	}
	if req.ID == "" {
		return contracts.NewRPCFailure("unknown", r.opts.RuntimeID,
			contracts.NewCodedError("bad_request", "Missing request id", nil, contracts.ErrInvalidParams))
	}
	if req.Method == "" {
		return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID,
			contracts.NewCodedError("bad_request", "Missing RPC method", nil, contracts.ErrInvalidParams))
	}
	if err := checkExpectedRuntimeSource(req.ExpectedRuntimeSource, r.opts.SourceID, r.opts.RuntimeID); err != nil {
		return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID, err)
	}

	// Built-in staged reply read is answered directly for the requesting device.
	if req.Method == MethodReadStagedReply {
		var p struct {
			ReplyID string `json:"replyId"`
			Offset  int    `json:"offset"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil || p.ReplyID == "" || p.Offset < 0 {
			return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID,
				contracts.NewCodedError("not_found", "That staged reply is gone. Run the command again.", nil, contracts.ErrInvalidParams))
		}
		part, ok := r.staged.Read(call.DeviceID, p.ReplyID, p.Offset)
		if !ok {
			return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID,
				contracts.NewCodedError("not_found", "That staged reply is gone. Run the command again.", nil, contracts.ErrUnavailable))
		}
		resp, err := contracts.NewRPCSuccess(req.ID, r.opts.RuntimeID, map[string]string{"text": part})
		if err != nil {
			return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID, err)
		}
		return resp
	}

	// Unwrap rpc.callInParts so scope/allowlist checks run on the wrapped method.
	wrappedInParts := false
	if req.Method == MethodCallInParts {
		var wrap struct {
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(req.Params, &wrap); err != nil ||
			wrap.Method == "" ||
			wrap.Method == MethodCallInParts ||
			wrap.Method == MethodReadStagedReply {
			return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID,
				contracts.NewCodedError(contracts.ErrInvalidParams.Error(), "Invalid request to run in parts", nil, contracts.ErrInvalidParams))
		}
		req.Method = wrap.Method
		req.Params = wrap.Params
		wrappedInParts = true
	}

	if _, err := AuthorizeMethod(call.Scope, req.Method); err != nil {
		return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID, err)
	}

	handler := r.lookupHandler(req.Method)
	if handler == nil {
		return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID, contracts.ErrMethodNotFound)
	}

	callCtx := ctx
	if callCtx == nil {
		callCtx = context.Background()
	}
	var cancel context.CancelFunc
	if r.opts.CallTimeout > 0 {
		if _, hasDeadline := callCtx.Deadline(); !hasDeadline {
			callCtx, cancel = context.WithTimeout(callCtx, r.opts.CallTimeout)
			defer cancel()
		}
	}

	result, err := invokeSafe(callCtx, handler, call, req.Params)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			err = contracts.NewCodedError("deadline_exceeded", "RPC call timed out", nil, err)
		} else if errors.Is(err, context.Canceled) {
			err = contracts.NewCodedError("canceled", "RPC call canceled", nil, err)
		}
		return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID, err)
	}

	outResp, err := contracts.NewRPCSuccess(req.ID, r.opts.RuntimeID, result)
	if err != nil {
		return contracts.NewRPCFailure(req.ID, r.opts.RuntimeID, err)
	}
	return r.maybeStageOversized(req.ID, call, wrappedInParts, outResp)
}

func (r *Router) maybeStageOversized(reqID string, call CallContext, wrappedInParts bool, resp contracts.RPCResponse) contracts.RPCResponse {
	raw, err := json.Marshal(resp)
	if err != nil {
		return contracts.NewRPCFailure(reqID, r.opts.RuntimeID, err)
	}
	if len(raw) <= r.opts.MaxOutboundJSONBytes {
		return resp
	}
	text := string(raw)
	// Delegated mobile phones cannot fetch staged replies from upstream hosts.
	if wrappedInParts && !call.DelegatedMobile {
		if handle := r.staged.Stage(call.DeviceID, call.SocketID, true, text); handle != nil {
			return contracts.NewRPCFailure(reqID, r.opts.RuntimeID,
				contracts.NewCodedError(CodeReplyInParts,
					"The result is too large for one reply; read it with "+MethodReadStagedReply+".",
					handle, contracts.ErrMessageTooLarge))
		}
	}
	if !call.DelegatedMobile && slices.Contains(call.Capabilities, StagedReplyCapability) {
		if handle := r.staged.Stage(call.DeviceID, call.SocketID, false, text); handle != nil {
			return contracts.NewRPCFailure(reqID, r.opts.RuntimeID,
				contracts.NewCodedError(CodeReplyStaged,
					"The result is too large for one reply; read it with "+MethodReadStagedReply+".",
					handle, contracts.ErrMessageTooLarge))
		}
	}
	return contracts.NewRPCFailure(reqID, r.opts.RuntimeID,
		contracts.NewCodedError(CodeReplyTooLarge, "The result exceeds the maximum reply frame size.", nil, contracts.ErrMessageTooLarge))
}

func (r *Router) lookupHandler(method string) MethodHandler {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if h, ok := r.handlers[method]; ok {
		return h
	}
	if ns, _, ok := strings.Cut(method, "."); ok {
		if h, ok := r.namespaces[ns]; ok {
			return h
		}
	}
	return nil
}

func (r *Router) handleStatusGet(_ context.Context, call CallContext, params json.RawMessage) (any, error) {
	var p StatusGetParams
	if len(params) > 0 {
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, fmt.Errorf("%w: invalid status.get params: %v", contracts.ErrInvalidParams, err)
		}
	}
	if p.ClientProtocolVersion != 0 && p.ClientProtocolVersion < MinCompatibleRuntimeClientVersion {
		return nil, contracts.NewCodedError(
			"incompatible_protocol_version",
			fmt.Sprintf("client protocol version %d < minimum %d", p.ClientProtocolVersion, MinCompatibleRuntimeClientVersion),
			map[string]int{
				"protocolVersion":    RuntimeProtocolVersion,
				"minProtocolVersion": MinCompatibleRuntimeClientVersion,
			},
			contracts.ErrInvalidState,
		)
	}
	graphStatus := "ready"
	if r.opts.GraphStatus != nil {
		graphStatus = r.opts.GraphStatus()
	}
	if p.Probe {
		return map[string]string{
			"runtimeId":   r.opts.RuntimeID,
			"graphStatus": graphStatus,
		}, nil
	}
	caps := slices.Clone(r.caps)
	if r.opts.DynamicCapabilities != nil {
		for _, c := range r.opts.DynamicCapabilities() {
			if c != "" && !slices.Contains(caps, c) {
				caps = append(caps, c)
			}
		}
	}
	machineName := strings.TrimSpace(r.opts.MachineName)
	if machineName == "" {
		if h, err := os.Hostname(); err == nil {
			machineName = strings.TrimSpace(h)
		}
	}
	resp := StatusResponse{
		RuntimeID:                         r.opts.RuntimeID,
		GraphStatus:                       graphStatus,
		ProtocolVersion:                   RuntimeProtocolVersion,
		RuntimeProtocolVersion:            RuntimeProtocolVersion,
		MinProtocolVersion:                MinCompatibleRuntimeClientVersion,
		MinClientVersion:                  MinCompatibleRuntimeClientVersion,
		MinCompatibleRuntimeClientVersion: MinCompatibleRuntimeClientVersion,
		MinCompatibleMobileVersion:        MinCompatibleRuntimeClientVersion,
		MinServerVersion:                  MinCompatibleRuntimeServerVersion,
		Capabilities:                      caps,
		AppVersion:                        r.opts.AppVersion,
		PairedDeviceID:                    call.DeviceID,
		HostPlatform:                      currentHostPlatform(),
		MachineName:                       machineName,
		RemoteUpdateSupport: &RemoteServerUpdateSupport{
			InstallMode: "unsupported-headless-serve",
			Automatic:   false,
			Reason:      "updater-unavailable",
		},
	}
	if len(p.ClientCapabilities) > 0 {
		resp.NegotiatedCapabilities = NegotiateCapabilities(caps, p.ClientCapabilities)
	}
	return resp, nil
}

func invokeSafe(ctx context.Context, handler MethodHandler, call CallContext, params json.RawMessage) (res any, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			res = nil
			err = contracts.NewCodedError("runtime_error", fmt.Sprintf("handler panic: %v", rec), nil, nil)
		}
	}()
	return handler(ctx, call, params)
}

// MapErrorCode returns the canonical Protocol v3 machine error code for err.
func MapErrorCode(err error) string {
	return contracts.ErrorCode(err)
}

// HasRPCErrorCode reports whether resp is a failure carrying expectedCode.
func HasRPCErrorCode(resp contracts.RPCResponse, expectedCode string) bool {
	return resp.OK != nil && !*resp.OK && resp.Error != nil && resp.Error.Code == expectedCode
}
