// Package acp implements a unified Agent Client Protocol (ACP) JSON-RPC 2.0
// client over stdio, a declarative dialect and launch table covering all 22
// ACP agents, optional OpenCode one-shot HTTP text tasks, and Antigravity
// multi-account/home routing.
//
// All structured permission holds delegate exclusively to
// github.com/Code000-211/GORCA/internal/agent/approvals (formal/ApprovalHolds.lean).
package acp

import (
	"context"
	"encoding/json"
	"time"
)

// AgentID identifies one of the 22 canonical ACP agent integrations.
type AgentID string

const (
	AgentAntigravity AgentID = "antigravity"
	AgentOpenCode    AgentID = "opencode"
	AgentOpenCode2   AgentID = "opencode2"
	AgentHermes      AgentID = "hermes"
	AgentGrok        AgentID = "grok"
	AgentGemini      AgentID = "gemini"
	AgentCursor      AgentID = "cursor"
	AgentCopilot     AgentID = "copilot"
	AgentKiro        AgentID = "kiro"
	AgentKimi        AgentID = "kimi"
	AgentDevin       AgentID = "devin"
	AgentDroid       AgentID = "droid"
	AgentDSH         AgentID = "dsh"
	AgentCline       AgentID = "cline"
	AgentGoose       AgentID = "goose"
	AgentQwenCode    AgentID = "qwen-code"
	AgentAuggie      AgentID = "auggie"
	AgentKilo        AgentID = "kilo"
	AgentMiMo        AgentID = "mimo"
	AgentOMP         AgentID = "omp"
	AgentCodeBuddy   AgentID = "codebuddy"
	AgentQoderCN     AgentID = "qoder-cn"
)

// SteeringMode describes how an agent accepts mid-turn steering input.
type SteeringMode string

const (
	SteeringNone      SteeringMode = "none"
	SteeringExtension SteeringMode = "extension" // _session/steering gated on initialize._meta.steering.supported
	SteeringSession   SteeringMode = "session"   // session/steer RPC method (e.g. codebuddy)
	SteeringCommand   SteeringMode = "command"   // /steer slash command (e.g. hermes)
	SteeringPrompt    SteeringMode = "prompt"    // second session/prompt steers in place
)

// ModelCommandMode describes how an agent discovers and selects models.
type ModelCommandMode string

const (
	ModelCommandOption      ModelCommandMode = "option"      // via session config option
	ModelCommandInitialize  ModelCommandMode = "initialize"  // catalog returned by initialize
	ModelCommandSession     ModelCommandMode = "session"     // disposable session discovery
	ModelCommandCommand     ModelCommandMode = "command"     // CLI subcommand listing
	ModelCommandUnavailable ModelCommandMode = "unavailable" // no out-of-session listing
)

// BackgroundTaskKillStrategy describes how background tasks are stopped.
type BackgroundTaskKillStrategy string

const (
	TaskKillNone             BackgroundTaskKillStrategy = "none"
	TaskKillProbeRequest     BackgroundTaskKillStrategy = "probe_request"
	TaskKillAgentCall        BackgroundTaskKillStrategy = "agent_call"
	TaskKillChildSessionStop BackgroundTaskKillStrategy = "child_session_stop"
)

// RateLimitKind classifies a provider failure.
type RateLimitKind string

const (
	RateLimitNone           RateLimitKind = ""
	RateLimitResettable     RateLimitKind = "rate_limit"
	RateLimitBillingRefusal RateLimitKind = "billing_refusal"
	RateLimitAuthRequired   RateLimitKind = "auth_required"
)

// FailureClassification is the dialect-parsed classification of an error or notice.
type FailureClassification struct {
	Kind            RateLimitKind
	StopReason      string
	Weekly          bool
	ResetsAtMs      int64
	HasResetAt      bool
	Detail          string
	NotSignedIn     bool
	ProviderFailure bool
}

// LaunchOptions supplies per-launch inputs to a Dialect's LaunchArgs builder.
type LaunchOptions struct {
	FullAccess     bool
	Model          string
	AdditionalDirs []string
	PluginDirs     []string
	SessionDir     string
	Env            map[string]string
	HomePath       string
	StateDir       string
	UseOrcaHome    bool
	OrcaHomePath   string
	AppDataDir     string
}

// AuthProbe describes how to detect credentials and choose an ACP auth method.
type AuthProbe struct {
	AccountHomeEnvVar string
	DefaultHomeSubdir string
	EnvKeys           []string
	LoginCommand      []string
	SelectAuthMethod  func(advertised []string, env map[string]string) string
	ConfigFiles       func(env map[string]string, homePath string) []string
}

// PermissionModeConfig maps Orca permission modes to agent ACP config values.
type PermissionModeConfig struct {
	Category                  string
	DefaultID                 string
	MinimumVersion            string
	Values                    map[string]string
	FullAccessAtLaunch        bool
	FullAccessAnswersRequests bool
	ReopenReportsEnforcedMode bool
	CheckAutoOffered          bool
}

// SharedServerConfig enables socket/transport pooling for compatible dialects.
type SharedServerConfig struct {
	Enabled   bool
	SocketKey func(agent AgentID, env map[string]string) string
	MaxIdle   time.Duration
}

// Capabilities captures client/agent protocol capability flags declared by a dialect.
type Capabilities struct {
	ElicitationForm          bool
	ParameterizedModelPicker bool
	KiroHooks                bool
	Compaction               bool
	CompactionInstructions   bool
	ReactiveWakeups          bool
	DropsPromptImages        bool
	LinksFileMentions        bool
	AbsoluteMcpCommands      bool
	KeepsEverySession        bool
	RequiresModelWrite       bool
	ResumePreference         string // "load" or "resume"
	HistoryCatchUp           string // e.g. "prompt-id" or "user-message-id"
}

// ClientCapabilitiesMap renders the ACP initialize.clientCapabilities payload.
func (c Capabilities) ClientCapabilitiesMap() map[string]any {
	caps := make(map[string]any)
	if c.ElicitationForm {
		caps["elicitation"] = map[string]any{"form": map[string]any{}}
	}
	meta := make(map[string]any)
	if c.ParameterizedModelPicker {
		meta["parameterizedModelPicker"] = true
	}
	if c.KiroHooks {
		meta["kiro"] = map[string]any{
			"hooks": map[string]any{"enabled": true, "v2": true},
		}
	}
	if len(meta) > 0 {
		caps["_meta"] = meta
	}
	return caps
}

// ContextReport holds token usage extracted by a dialect's context-report parser.
type ContextReport struct {
	UsedTokens   int64
	WindowTokens int64
	Percentage   int
	HasPercent   bool
	Categories   map[string]int64
}

// BackgroundTaskUpdate represents an update to an agent-managed background task.
type BackgroundTaskUpdate struct {
	TaskID string
	State  string
	Label  string
	Kind   string
	PID    int
}

// SubagentUpdate represents an update to a spawned subagent.
type SubagentUpdate struct {
	ID      string
	State   string
	Label   string
	Tokens  int64
	Turn    string
	Result  string
	Error   string
	OwnerID string
}

// ChildSessionReport represents a child session event relayed on the root session.
type ChildSessionReport struct {
	RootSessionID string
	AgentID       string
	ParentAgentID string
	Label         string
	State         string
	Tokens        int64
	Error         string
}

// QuestionOption is one choice in a dialect-claimed question request.
type QuestionOption struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

// QuestionRequest is a normalized agent question routed to a person (never auto-approved).
type QuestionRequest struct {
	Method     string
	SessionID  string
	ToolCallID string
	Question   string
	Options    []QuestionOption
	Multi      bool
	WriteIns   bool
}

// RequestSettlement is an automatic reply produced by a dialect for informational requests.
type RequestSettlement struct {
	Reply any
	Plan  string
}

// Dialect defines the declarative protocol, launch, and parsing behavior of one ACP agent.
type Dialect struct {
	ID                   AgentID
	UpstreamAlias        string
	Binary               string
	MinimumVersions      []string
	IgnoreCommandSetting bool
	DefaultEnv           map[string]string
	LaunchArgs           func(opts LaunchOptions) []string
	ScrubEnv             func(env map[string]string, isWindows bool) []string
	Auth                 AuthProbe
	Capabilities         Capabilities
	PermissionMode       PermissionModeConfig
	SteeringMode         SteeringMode
	ModelCommandMode     ModelCommandMode
	ModelListingArgs     []string
	BackgroundTaskKill   BackgroundTaskKillStrategy
	SharedServer         SharedServerConfig
	CompactCommand       string
	WithheldCommands     []string
	InteractionModes     map[string]string
	PluginStatusSource   string // populated for opencode2
	SessionlessRequests  []string
	DetachedReplies      map[string]any

	// Optional dialect hooks.
	ParseContextReport func(reply string) *ContextReport
	ClassifyFailure    func(code int, message string, data json.RawMessage, now time.Time) FailureClassification
	ParseNotification  func(method string, params json.RawMessage, now time.Time) []SessionEvent
	NormalizeTool      func(raw json.RawMessage) json.RawMessage
	ParseQuestion      func(method string, params json.RawMessage) (*QuestionRequest, bool)
	SettleRequest      func(method string, params json.RawMessage) (*RequestSettlement, bool)
	IsPersonOnlyPerm   func(req PermissionRequest) bool
	IsPromptBusy       func(code int, message string, data json.RawMessage) bool
	IsSessionLost      func(code int, message string, data json.RawMessage) bool
	SteerReceipt       func(text string) string
}

// BuildArgs constructs the CLI argument vector for launching this dialect's binary.
func (d *Dialect) BuildArgs(opts LaunchOptions) []string {
	if d == nil || d.LaunchArgs == nil {
		return nil
	}
	return d.LaunchArgs(opts)
}

// TurnStatus enumerates the lifecycle states of an ACP prompt turn.
type TurnStatus string

const (
	TurnIdle      TurnStatus = "idle"
	TurnRunning   TurnStatus = "running"
	TurnCompleted TurnStatus = "completed"
	TurnCancelled TurnStatus = "cancelled"
	TurnFailed    TurnStatus = "failed"
)

// TurnState tracks the current or most recent turn for a Session.
type TurnState struct {
	SessionID     string
	PromptID      string
	Status        TurnStatus
	StopReason    string
	Text          string
	StartedAt     time.Time
	EndedAt       time.Time
	Usage         *ContextReport
	Failure       *FailureClassification
	FailureDetail string
}

// SessionEventKind identifies events emitted by Client into its EventSink / journal.
type SessionEventKind string

const (
	EventInitialized    SessionEventKind = "initialized"
	EventSessionOpened  SessionEventKind = "session_opened"
	EventTurnStarted    SessionEventKind = "turn_started"
	EventTextDelta      SessionEventKind = "text_delta"
	EventThoughtDelta   SessionEventKind = "thought_delta"
	EventToolCall       SessionEventKind = "tool_call"
	EventUsage          SessionEventKind = "usage"
	EventBackgroundTask SessionEventKind = "background_task"
	EventSubagent       SessionEventKind = "subagent"
	EventChildSession   SessionEventKind = "child_session"
	EventPermission     SessionEventKind = "permission"
	EventQuestion       SessionEventKind = "question"
	EventTurnEnded      SessionEventKind = "turn_ended"
	EventError          SessionEventKind = "error"
	EventRaw            SessionEventKind = "raw"
)

// SessionEvent is one normalized event projected from an ACP session stream.
type SessionEvent struct {
	Kind           SessionEventKind
	SessionID      string
	TurnID         string
	Timestamp      time.Time
	Text           string
	ToolCallID     string
	ToolStatus     string
	ToolPayload    json.RawMessage
	Usage          *ContextReport
	BackgroundTask *BackgroundTaskUpdate
	Subagent       *SubagentUpdate
	ChildSession   *ChildSessionReport
	Question       *QuestionRequest
	Failure        *FailureClassification
	StopReason     string
	Method         string
	Raw            json.RawMessage
}

// --- JSON-RPC 2.0 Wire Types ---

// RPCError represents a JSON-RPC 2.0 error object.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// Error implements error.
func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// RPCMessage is a unified JSON-RPC 2.0 envelope (request, response, or notification).
type RPCMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// IsResponse reports whether msg carries an ID and no method.
func (m *RPCMessage) IsResponse() bool {
	return len(m.ID) > 0 && m.Method == ""
}

// IsRequest reports whether msg carries both an ID and a method.
func (m *RPCMessage) IsRequest() bool {
	return len(m.ID) > 0 && m.Method != ""
}

// IsNotification reports whether msg carries a method and no ID.
func (m *RPCMessage) IsNotification() bool {
	return len(m.ID) == 0 && m.Method != ""
}

// InitializeRequest is the ACP initialize RPC payload.
type InitializeRequest struct {
	ProtocolVersion    int            `json:"protocolVersion"`
	ClientInfo         ClientInfo     `json:"clientInfo"`
	ClientCapabilities map[string]any `json:"clientCapabilities,omitempty"`
}

// ClientInfo identifies the ACP client implementation.
type ClientInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// InitializeResponse captures the agent's negotiated protocol version and capabilities.
type InitializeResponse struct {
	ProtocolVersion   int             `json:"protocolVersion"`
	AgentInfo         AgentInfo       `json:"agentInfo,omitempty"`
	AgentCapabilities json.RawMessage `json:"agentCapabilities,omitempty"`
	AuthMethods       []AuthMethod    `json:"authMethods,omitempty"`
	Meta              json.RawMessage `json:"_meta,omitempty"`
}

// AgentInfo describes the remote ACP agent binary.
type AgentInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// AuthMethod describes an authentication method advertised during initialize.
type AuthMethod struct {
	ID   string `json:"id"`
	Name string `json:"name,omitempty"`
}

// SessionNewRequest opens a new ACP session.
type SessionNewRequest struct {
	CWD        string          `json:"cwd"`
	MCPServers []any           `json:"mcpServers"`
	Meta       json.RawMessage `json:"_meta,omitempty"`
}

// SessionResponse is returned by session/new, session/resume, session/fork, and session/load.
type SessionResponse struct {
	SessionID     string          `json:"sessionId"`
	Models        json.RawMessage `json:"models,omitempty"`
	ConfigOptions json.RawMessage `json:"configOptions,omitempty"`
	Meta          json.RawMessage `json:"_meta,omitempty"`
}

// ContentBlock represents an ACP prompt/update content block.
type ContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

// SessionPromptRequest sends a user prompt to an active session.
type SessionPromptRequest struct {
	SessionID string          `json:"sessionId"`
	Prompt    []ContentBlock  `json:"prompt"`
	Meta      json.RawMessage `json:"_meta,omitempty"`
}

// SessionPromptResponse returns the stop reason for a finished prompt.
type SessionPromptResponse struct {
	StopReason string          `json:"stopReason"`
	Meta       json.RawMessage `json:"_meta,omitempty"`
}

// PermissionOption is one choice offered by session/request_permission.
type PermissionOption struct {
	OptionID string          `json:"optionId"`
	Name     string          `json:"name,omitempty"`
	Kind     string          `json:"kind"` // allow_once | allow_always | reject_once | reject_always
	Meta     json.RawMessage `json:"_meta,omitempty"`
}

// PermissionToolCall summarizes the tool call requesting permission.
type PermissionToolCall struct {
	ToolCallID string          `json:"toolCallId"`
	Title      string          `json:"title,omitempty"`
	Kind       string          `json:"kind,omitempty"`
	RawInput   json.RawMessage `json:"rawInput,omitempty"`
	Content    json.RawMessage `json:"content,omitempty"`
}

// PermissionRequest is the decoded payload of session/request_permission.
type PermissionRequest struct {
	SessionID string             `json:"sessionId"`
	ToolCall  PermissionToolCall `json:"toolCall"`
	Options   []PermissionOption `json:"options"`
}

// PermissionOutcome is the wire reply inside PermissionResponse.
type PermissionOutcome struct {
	Outcome  string `json:"outcome"`            // "selected" | "cancelled"
	OptionID string `json:"optionId,omitempty"` // present when Outcome == "selected"
}

// PermissionResponse replies to session/request_permission.
type PermissionResponse struct {
	Outcome PermissionOutcome `json:"outcome"`
}

// CancelledPermissionResponse returns the canonical fail-closed ACP reply.
func CancelledPermissionResponse() PermissionResponse {
	return PermissionResponse{Outcome: PermissionOutcome{Outcome: "cancelled"}}
}

// PermissionHandler handles an incoming session/request_permission call.
type PermissionHandler func(ctx context.Context, req PermissionRequest) PermissionResponse
