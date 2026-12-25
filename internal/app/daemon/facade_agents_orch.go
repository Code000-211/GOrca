package daemon

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Code000-211/GORCA/internal/agent/acp"
	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/agent/claude"
	"github.com/Code000-211/GORCA/internal/agent/codex"
	"github.com/Code000-211/GORCA/internal/agent/orchestration"
	"github.com/Code000-211/GORCA/internal/agent/pi"
	"github.com/Code000-211/GORCA/internal/agent/registry"
	"github.com/Code000-211/GORCA/internal/chat"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/pty"
	"github.com/Code000-211/GORCA/internal/rpc"
)

const (
	aoMaxUploadBytes      = 64 * 1024 * 1024
	aoMaxReceiptHistory   = 100
	aoMaxOperationsPerSes = 512
	aoDefaultWaitMs       = 5000
	aoMaxWaitMs           = 30000
	aoDefaultCols         = uint16(80)
	aoDefaultRows         = uint16(24)

	aoKVConsent     = "ao.cliUpdate.consent"
	aoKVReceipts    = "ao.cliUpdate.receipts"
	aoKVLastResult  = "ao.cliUpdate.lastResult"
	aoKVSideload    = "ao.hooks.claudeSideloadPolicy"
	aoKVActivity    = "ao.activity.marks"
	aoKVOrchState   = "ao.orch.state"
	aoKVSessionPref = "ao.session.meta."
)

// registerAgentsOrchDomainFacades binds 100% of the 174 catalog RPC methods
// across the 9 agent, session, attachment, activity, hooks, teams, cli-update,
// orchestration, and preflight namespaces.
//
// Lock discipline: agentsOrchState.mu is a leaf mutex and is NEVER held while
// invoking d.store, d.journal, d.approvalBook, d.orchestrator, d.ptyMux,
// d.agentRegistry, d.agentStatus, d.mcpHost, d.usage, d.rateLimits, or d.events.
func (d *Daemon) registerAgentsOrchDomainFacades(r *rpc.Router) {
	st := newAgentsOrchState(d)
	d.setAgentsOrchState(st)
	st.hydrate(context.Background())
	d.AddCleanup(st.cleanup)

	d.registerAgentNamespace(r, st)
	d.registerAgentActivityNamespace(r, st)
	d.registerAgentHooksNamespace(r, st)
	d.registerAgentTeamsNamespace(r, st)
	d.registerAgentCliUpdateNamespace(r, st)
	d.registerPreflightNamespace(r, st)
	d.registerAgentSessionNamespace(r, st)
	d.registerAgentSessionAttachmentNamespace(r, st)
	d.registerOrchestrationNamespace(r, st)
}

// --- Per-router domain state (zero globals, GC'd with Daemon/Router) ---

type agentsOrchState struct {
	d  *Daemon
	mu sync.Mutex

	seq atomic.Uint64

	closing  atomic.Bool
	driverWG sync.WaitGroup

	// agent.* launch replay history
	launches map[string]*aoLaunchRecord

	// agentActivity.* read/attention marks keyed by paneKey
	activityMarks map[string]*aoActivityMark

	// agentHooks.* persisted Claude sideload policy
	sideloadPolicy aoSideloadPolicy

	// agentTeams.* prepared team launch plans
	teamPlans map[string]*aoTeamPlan

	// agentCliUpdate.* consent, receipts, last run, subscriptions
	cliConsent    aoCliUpdateConsent
	cliReceipts   []aoCliUpdateReceipt
	cliLastResult *aoCliUpdateRunResult

	// preflight.* cached detection timestamp & snapshot
	lastDetectAt  string
	lastDetections []aoAgentDetection

	// agentSession.* metadata keyed by sessionId
	sessions map[string]*aoSessionMeta

	// agentSession.* live OS agent drivers keyed by sessionId
	drivers map[string]*aoLiveDriver

	// agentSessionAttachment.* in-flight staged uploads keyed by uploadId
	uploads map[string]*aoUploadBuffer

	// orchestration.* durable coordination state
	orch aoOrchSnapshot

	// Shared event subscriptions keyed by subscriptionId
	subs map[string]*aoSubscription

	// Upstream-compatible structured chat journal & live streaming engine (NativeChatView).
	structured *structuredChatEngine
}

type aoLiveDriver struct {
	sessionID string
	agent     string
	kind      string // claude | codex | pi | acp
	binary    string
	cwd       string
	model     string
	driver    contracts.AgentDriver
	ctx       context.Context
	cancel    context.CancelFunc

	turnMu  sync.Mutex
	stateMu sync.Mutex
	started bool
	stopped bool
	acpSess string
	codexID string
}

type aoLaunchRecord struct {
	LaunchID        string            `json:"launchId"`
	ProviderID      string            `json:"providerId"`
	Kind            string            `json:"kind"` // registry | acp | structured | command
	SessionID       string            `json:"sessionId"`
	PaneKey         string            `json:"paneKey,omitempty"`
	WorktreeID      string            `json:"worktreeId,omitempty"`
	Name            string            `json:"name,omitempty"`
	RunID           string            `json:"runId,omitempty"`
	From            string            `json:"from,omitempty"`
	On              string            `json:"on,omitempty"`
	CWD             string            `json:"cwd,omitempty"`
	Shell           string            `json:"shell,omitempty"`
	Command         string            `json:"command,omitempty"`
	IncarnationID   uint64            `json:"incarnationId"`
	Binary          string            `json:"binary"`
	Args            []string          `json:"args,omitempty"`
	Env             map[string]string `json:"-"`
	EnvKeys         []string          `json:"envKeys,omitempty"`
	Cols            uint16            `json:"cols"`
	Rows            uint16            `json:"rows"`
	UseRealPTY      bool              `json:"-"`
	UsedRealPTY     bool              `json:"usedRealPTY,omitempty"`
	HookEnvInjected bool              `json:"hookEnvInjected,omitempty"`
	Spawned         bool              `json:"spawned"`
	LaunchedAt      string            `json:"launchedAt"`
	ReplayCount     int               `json:"replayCount"`
	Meta            map[string]string `json:"meta,omitempty"`
}

type aoActivityMark struct {
	PaneKey   string `json:"paneKey"`
	Read      bool   `json:"read"`
	Attention bool   `json:"attention,omitempty"`
	Label     string `json:"label,omitempty"`
	UpdatedAt string `json:"updatedAt"`
}

type aoSideloadPolicy struct {
	Mode              string   `json:"mode"` // allow | warn | deny
	AllowedSources    []string `json:"allowedSources,omitempty"`
	RefuseDefaultHome bool     `json:"refuseDefaultHome"`
	UpdatedAt         string   `json:"updatedAt,omitempty"`
}

type aoTeamPlan struct {
	TeamID    string           `json:"teamId"`
	Worktree  string           `json:"worktreeId,omitempty"`
	Members   []aoLaunchRecord `json:"members"`
	CreatedAt string           `json:"createdAt"`
}

type aoCliUpdateConsent struct {
	Mode      string            `json:"mode"` // ask | allow | deny
	Agents    map[string]string `json:"agents,omitempty"`
	UpdatedAt string            `json:"updatedAt,omitempty"`
}

type aoCliUpdateReceipt struct {
	ReceiptID string `json:"receiptId"`
	Agent     string `json:"agent"`
	Status    string `json:"status"` // up_to_date | skipped_offline | denied_consent | not_installed
	Detail    string `json:"detail,omitempty"`
	CreatedAt string `json:"createdAt"`
}

type aoCliUpdateRunResult struct {
	RunID      string               `json:"runId"`
	Status     string               `json:"status"`
	Receipts   []aoCliUpdateReceipt `json:"receipts"`
	StartedAt  string               `json:"startedAt"`
	FinishedAt string               `json:"finishedAt"`
}

type aoAgentDetection struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"` // structured | acp | registry | tui
	Binary   string `json:"binary"`
	Path     string `json:"path,omitempty"`
	Found    bool   `json:"found"`
	ModelCmd string `json:"modelCommandMode,omitempty"`
	Steering string `json:"steeringMode,omitempty"`
}

type aoOptionChoice struct {
	Value string `json:"value"`
	Label string `json:"label"`
}

type aoModelSpec struct {
	ID               string             `json:"id"`
	Agent            string             `json:"agent"`
	Label            string             `json:"label,omitempty"`
	Provider         string             `json:"provider,omitempty"`
	ContextWindow    int64              `json:"contextWindow,omitempty"`
	Reasoning        bool               `json:"reasoning,omitempty"`
	Efforts          []aoOptionChoice   `json:"efforts"`
	DefaultEffort    string             `json:"defaultEffort,omitempty"`
	ThinkingLevelMap map[string]*string `json:"thinkingLevelMap,omitempty"`
	QuotaGroup       string             `json:"quotaGroup,omitempty"`
	Source           string             `json:"source"`
}

type aoQueuedMessage struct {
	ID        string            `json:"id"`
	Content   string            `json:"content"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	EditHeld  bool              `json:"editHeld,omitempty"`
	CreatedAt string            `json:"createdAt"`
	UpdatedAt string            `json:"updatedAt"`
}

type aoPendingQuestion struct {
	ID         string         `json:"id"`
	Prompt     string         `json:"prompt"`
	Options    []any          `json:"options,omitempty"`
	Async      bool           `json:"async,omitempty"`
	Status     string         `json:"status"` // pending | answered | skipped
	Answer     any            `json:"answer,omitempty"`
	CreatedAt  string         `json:"createdAt"`
	ResolvedAt string         `json:"resolvedAt,omitempty"`
}

type aoAutoReviewDenial struct {
	ID         string `json:"id"`
	ToolName   string `json:"toolName,omitempty"`
	Reason     string `json:"reason,omitempty"`
	Status     string `json:"status"` // pending | approved | rejected
	ResolvedAt string `json:"resolvedAt,omitempty"`
}

type aoBgCommand struct {
	ID        string `json:"id"`
	Command   string `json:"command"`
	Status    string `json:"status"` // running | stopped | completed
	StartedAt string `json:"startedAt"`
	StoppedAt string `json:"stoppedAt,omitempty"`
}

type aoOperationRecord struct {
	ID        string `json:"id"`
	Seq       uint64 `json:"seq"`
	Kind      string `json:"kind"`
	Summary   string `json:"summary"`
	CreatedAt string `json:"createdAt"`
}

type aoSessionMeta struct {
	ID                  string                        `json:"id"`
	Agent               string                        `json:"agent"`
	Binary              string                        `json:"binary,omitempty"`
	Title               string                        `json:"title"`
	WorktreeID          string                        `json:"worktreeId,omitempty"`
	CWD                 string                        `json:"cwd,omitempty"`
	Status              string                        `json:"status"` // idle | running | closed | held | interrupted | sleeping
	Model               string                        `json:"model,omitempty"`
	LastNotice          string                        `json:"lastNotice,omitempty"`
	Options             map[string]any                `json:"options,omitempty"`
	TargetSelection     map[string]any                `json:"targetSelection,omitempty"`
	ThreadGoal          string                        `json:"threadGoal,omitempty"`
	ToolCaller          map[string]any                `json:"toolCaller,omitempty"`
	Holds               map[string]string             `json:"holds,omitempty"`
	QueuedMessages      []aoQueuedMessage             `json:"queuedMessages,omitempty"`
	QueuePaused         bool                          `json:"queuePaused,omitempty"`
	PendingQuestions    []aoPendingQuestion           `json:"pendingQuestions,omitempty"`
	ApprovalHoldIDs     []string                      `json:"approvalHoldIds,omitempty"`
	AutoReviewDenials   []aoAutoReviewDenial          `json:"autoReviewDenials,omitempty"`
	BackgroundCommands  []aoBgCommand                 `json:"backgroundCommands,omitempty"`
	EarlierOperations   []aoOperationRecord           `json:"earlierOperations,omitempty"`
	RecordedKeys        map[string]uint64             `json:"recordedKeys,omitempty"`
	LiveText            string                        `json:"liveText,omitempty"`
	LiveTextShown       bool                          `json:"liveTextShown,omitempty"`
	LiveTextSeq         uint64                        `json:"liveTextSeq,omitempty"`
	AttentionAckedAt    string                        `json:"attentionAckedAt,omitempty"`
	UsageLimitPaused    bool                          `json:"usageLimitPaused,omitempty"`
	RestartResumable    bool                          `json:"restartResumable,omitempty"`
	RestartSettled      bool                          `json:"restartSettled,omitempty"`
	RewindCheckpointID  string                        `json:"rewindCheckpointId,omitempty"`
	RewindSeq           uint64                        `json:"rewindSeq,omitempty"`
	HandoffStatus       map[string]any                `json:"handoffStatus,omitempty"`
	MCPAppModelContext  map[string]any                `json:"mcpAppModelContext,omitempty"`
	MCPAppDocuments     map[string]any                `json:"mcpAppDocuments,omitempty"`
	TurnSeq             uint64                        `json:"turnSeq"`
	CreatedAt           string                        `json:"createdAt"`
	UpdatedAt           string                        `json:"updatedAt"`
}

func (m *aoSessionMeta) clone() *aoSessionMeta {
	raw, _ := json.Marshal(m)
	var cp aoSessionMeta
	_ = json.Unmarshal(raw, &cp)
	return &cp
}

type aoUploadBuffer struct {
	UploadID     string `json:"uploadId"`
	SessionID    string `json:"sessionId"`
	AttachmentID string `json:"attachmentId"`
	Name         string `json:"name"`
	MimeType     string `json:"mimeType"`
	TotalBytes   int64  `json:"totalBytes,omitempty"`
	Data         []byte
	CreatedAt    string `json:"createdAt"`
}

type aoOrchRun struct {
	ID         string `json:"id"`
	Title      string `json:"title"`
	Goal       string `json:"goal,omitempty"`
	WorktreeID string `json:"worktreeId,omitempty"`
	Status     string `json:"status"` // active | stopped | cancelled | completed
	Epoch      uint64 `json:"epoch,omitempty"`
	CreatedAt  string `json:"createdAt"`
	UpdatedAt  string `json:"updatedAt"`
}

type aoOrchTask struct {
	ID        string            `json:"id"`
	RunID     string            `json:"runId,omitempty"`
	Title     string            `json:"title"`
	Assignee  string            `json:"assignee,omitempty"`
	DependsOn []string          `json:"dependsOn,omitempty"`
	Status    string            `json:"status"`
	Meta      map[string]string `json:"meta,omitempty"`
	CreatedAt string            `json:"createdAt"`
	UpdatedAt string            `json:"updatedAt"`
}

type aoOrchGate struct {
	ID         string `json:"id"`
	RunID      string `json:"runId,omitempty"`
	TaskID     string `json:"taskId,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Title      string `json:"title"`
	Status     string `json:"status"` // open | approved | rejected | cancelled
	Resolution string `json:"resolution,omitempty"`
	CreatedAt  string `json:"createdAt"`
	ResolvedAt string `json:"resolvedAt,omitempty"`
}

type aoOrchMessage struct {
	ID        string `json:"id"`
	RunID     string `json:"runId,omitempty"`
	From      string `json:"from,omitempty"`
	To        string `json:"to"`
	Subject   string `json:"subject,omitempty"`
	Body      string `json:"body"`
	Kind      string `json:"kind"` // send | ask | reply
	RequestID string `json:"requestId,omitempty"`
	Read      bool   `json:"read,omitempty"`
	CreatedAt string `json:"createdAt"`
}

type aoOrchRequest struct {
	ID         string `json:"id"`
	From       string `json:"from,omitempty"`
	To         string `json:"to"`
	Prompt     string `json:"prompt"`
	Status     string `json:"status"` // open | replied
	Reply      string `json:"reply,omitempty"`
	CreatedAt  string `json:"createdAt"`
	RepliedAt  string `json:"repliedAt,omitempty"`
}

type aoPeerMail struct {
	ID        string `json:"id"`
	From      string `json:"from,omitempty"`
	To        string `json:"to"`
	Payload   any    `json:"payload,omitempty"`
	Status    string `json:"status"` // pending | acked | returned
	Reason    string `json:"reason,omitempty"`
	CreatedAt string `json:"createdAt"`
	UpdatedAt string `json:"updatedAt"`
}

type aoDispatchRecord struct {
	Token     string `json:"token"`
	TaskID    string `json:"taskId"`
	Epoch     uint64 `json:"epoch"`
	Consumed  bool   `json:"consumed"`
	CreatedAt string `json:"createdAt"`
}

type aoOrchWorker struct {
	ID              string         `json:"id"`
	Name            string         `json:"name,omitempty"`
	RunID           string         `json:"runId,omitempty"`
	TaskID          string         `json:"taskId,omitempty"`
	DispatchToken   string         `json:"dispatchToken,omitempty"`
	SessionID       string         `json:"sessionId,omitempty"`
	WorktreeID      string         `json:"worktreeId,omitempty"`
	From            string         `json:"from,omitempty"`
	On              string         `json:"on,omitempty"`
	CWD             string         `json:"cwd,omitempty"`
	Shell           string         `json:"shell,omitempty"`
	Command         string         `json:"command,omitempty"`
	Agent           string         `json:"agent"`
	Model           string         `json:"model,omitempty"`
	PTYID           string         `json:"ptyId,omitempty"`
	IncarnationID   uint64         `json:"incarnationId,omitempty"`
	UsedRealPTY     bool           `json:"usedRealPTY,omitempty"`
	HookEnvInjected bool           `json:"hookEnvInjected,omitempty"`
	Status          string         `json:"status"` // running | stopped | abandoned
	Retained        bool           `json:"retained,omitempty"`
	KeepOpen        bool           `json:"keepOpen,omitempty"`
	DockResult      any            `json:"dockResult,omitempty"`
	DockAcked       bool           `json:"dockAcked,omitempty"`
	LastChatTouchAt string         `json:"lastChatTouchAt,omitempty"`
	Transcript      []string       `json:"transcript,omitempty"`
	Meta            map[string]any `json:"meta,omitempty"`
	CreatedAt       string         `json:"createdAt"`
	UpdatedAt       string         `json:"updatedAt"`
}

type aoFederatedEntry struct {
	ID         string           `json:"id"`
	HostID     string           `json:"hostId,omitempty"`
	RunID      string           `json:"runId,omitempty"`
	Status     string           `json:"status"` // imported | attaching | attached | stopped
	Retained   bool             `json:"retained,omitempty"`
	AttachID   string           `json:"attachId,omitempty"`
	Cursor     uint64           `json:"cursor"`
	Output     []aoFedOutputRow `json:"output,omitempty"`
	Meta       map[string]any   `json:"meta,omitempty"`
	CreatedAt  string           `json:"createdAt"`
	UpdatedAt  string           `json:"updatedAt"`
}

type aoFedOutputRow struct {
	Seq  uint64 `json:"seq"`
	Data string `json:"data"`
}

type aoParty struct {
	Address    string `json:"address"`
	SessionID  string `json:"sessionId,omitempty"`
	WorktreeID string `json:"worktreeId,omitempty"`
	HostID     string `json:"hostId,omitempty"`
	OpenedAt   string `json:"openedAt"`
}

type aoOrchSnapshot struct {
	CurrentRunID     string                       `json:"currentRunId,omitempty"`
	Runs             map[string]*aoOrchRun        `json:"runs"`
	Tasks            map[string]*aoOrchTask       `json:"tasks"`
	Gates            map[string]*aoOrchGate       `json:"gates"`
	Messages         []aoOrchMessage              `json:"messages,omitempty"`
	Requests         map[string]*aoOrchRequest    `json:"requests"`
	PeerMail         map[string]*aoPeerMail       `json:"peerMail"`
	Dispatches       map[string]*aoDispatchRecord `json:"dispatches"`
	Workers          map[string]*aoOrchWorker     `json:"workers"`
	Federated        map[string]*aoFederatedEntry `json:"federated"`
	Parties          map[string]*aoParty          `json:"parties"`
	SessionAddresses map[string]string            `json:"sessionAddresses"`
}

type aoSubscription struct {
	ID        string `json:"subscriptionId"`
	Topic     string `json:"topic"`
	TargetID  string `json:"targetId,omitempty"`
	CreatedAt string `json:"createdAt"`
}

func newAgentsOrchState(d *Daemon) *agentsOrchState {
	return &agentsOrchState{
		d:             d,
		launches:      make(map[string]*aoLaunchRecord),
		activityMarks: make(map[string]*aoActivityMark),
		sideloadPolicy: aoSideloadPolicy{
			Mode:              "warn",
			RefuseDefaultHome: true,
		},
		teamPlans: make(map[string]*aoTeamPlan),
		cliConsent: aoCliUpdateConsent{
			Mode:   "ask",
			Agents: make(map[string]string),
		},
		sessions: make(map[string]*aoSessionMeta),
		drivers:  make(map[string]*aoLiveDriver),
		uploads:  make(map[string]*aoUploadBuffer),
		orch: aoOrchSnapshot{
			Runs:             make(map[string]*aoOrchRun),
			Tasks:            make(map[string]*aoOrchTask),
			Gates:            make(map[string]*aoOrchGate),
			Requests:         make(map[string]*aoOrchRequest),
			PeerMail:         make(map[string]*aoPeerMail),
			Dispatches:       make(map[string]*aoDispatchRecord),
			Workers:          make(map[string]*aoOrchWorker),
			Federated:        make(map[string]*aoFederatedEntry),
			Parties:          make(map[string]*aoParty),
			SessionAddresses: make(map[string]string),
		},
		subs:       make(map[string]*aoSubscription),
		structured: newStructuredChatEngine(),
	}
}

func (s *agentsOrchState) nextID(prefix string) string {
	n := s.seq.Add(1)
	var nonce [4]byte
	_, _ = rand.Read(nonce[:])
	return fmt.Sprintf("%s-%d-%s", prefix, n, hex.EncodeToString(nonce[:]))
}

func nowISO() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func (s *agentsOrchState) persistKV(ctx context.Context, key string, val any) error {
	if s.d.store == nil {
		return nil
	}
	payload, err := json.Marshal(val)
	if err != nil {
		return err
	}
	_, err = s.d.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     key,
		Payload: payload,
	})
	return err
}

func (s *agentsOrchState) loadKV(ctx context.Context, key string, dst any) (bool, error) {
	if s.d.store == nil {
		return false, nil
	}
	payload, _, ok, err := s.d.store.GetMutationValue(ctx, key)
	if err != nil || !ok || len(payload) == 0 {
		return false, err
	}
	if err := json.Unmarshal(payload, dst); err != nil {
		return false, err
	}
	return true, nil
}

func (s *agentsOrchState) hydrate(ctx context.Context) {
	if s.d.store == nil {
		return
	}
	var consent aoCliUpdateConsent
	if ok, err := s.loadKV(ctx, aoKVConsent, &consent); err == nil && ok && consent.Mode != "" {
		if consent.Agents == nil {
			consent.Agents = make(map[string]string)
		}
		s.mu.Lock()
		s.cliConsent = consent
		s.mu.Unlock()
	}
	var receipts []aoCliUpdateReceipt
	if ok, err := s.loadKV(ctx, aoKVReceipts, &receipts); err == nil && ok {
		s.mu.Lock()
		s.cliReceipts = receipts
		s.mu.Unlock()
	}
	var last aoCliUpdateRunResult
	if ok, err := s.loadKV(ctx, aoKVLastResult, &last); err == nil && ok && last.RunID != "" {
		s.mu.Lock()
		s.cliLastResult = &last
		s.mu.Unlock()
	}
	var policy aoSideloadPolicy
	if ok, err := s.loadKV(ctx, aoKVSideload, &policy); err == nil && ok && policy.Mode != "" {
		s.mu.Lock()
		s.sideloadPolicy = policy
		s.mu.Unlock()
	}
	var marks map[string]*aoActivityMark
	if ok, err := s.loadKV(ctx, aoKVActivity, &marks); err == nil && ok && marks != nil {
		s.mu.Lock()
		s.activityMarks = marks
		s.mu.Unlock()
	}
	var orchSnap aoOrchSnapshot
	if ok, err := s.loadKV(ctx, aoKVOrchState, &orchSnap); err == nil && ok {
		ensureOrchMaps(&orchSnap)
		s.mu.Lock()
		s.orch = orchSnap
		s.mu.Unlock()
		s.replayOrchIntoCoordinator(ctx, &orchSnap)
	}
	if settings, err := s.d.store.ListSettings(ctx); err == nil {
		for _, rec := range settings {
			if !strings.HasPrefix(rec.Key, aoKVSessionPref) {
				continue
			}
			raw := []byte(rec.ValueJSON)
			var probe struct {
				Deleted bool `json:"deleted"`
			}
			if err := json.Unmarshal(raw, &probe); err == nil && probe.Deleted {
				continue
			}
			var meta aoSessionMeta
			if err := json.Unmarshal(raw, &meta); err != nil {
				continue
			}
			if meta.ID == "" {
				meta.ID = strings.TrimPrefix(rec.Key, aoKVSessionPref)
			}
			if meta.ID == "" {
				continue
			}
			if meta.Options == nil {
				meta.Options = make(map[string]any)
			}
			if meta.Holds == nil {
				meta.Holds = make(map[string]string)
			}
			s.mu.Lock()
			s.sessions[meta.ID] = &meta
			s.mu.Unlock()
		}
	}
}

func (s *agentsOrchState) replayOrchIntoCoordinator(ctx context.Context, snap *aoOrchSnapshot) {
	if s.d.orchestrator == nil || snap == nil {
		return
	}
	var maxEpoch uint64
	for _, run := range snap.Runs {
		if run != nil && run.Epoch > maxEpoch {
			maxEpoch = run.Epoch
		}
	}
	for _, disp := range snap.Dispatches {
		if disp != nil && disp.Epoch > maxEpoch {
			maxEpoch = disp.Epoch
		}
	}
	if maxEpoch > 0 && s.d.orchestrator.LastDispatchedEpoch() < maxEpoch {
		_ = s.d.orchestrator.CatchUpRun(ctx, maxEpoch)
	}
	taskIDs := make([]string, 0, len(snap.Tasks))
	for id := range snap.Tasks {
		taskIDs = append(taskIDs, id)
	}
	sort.Strings(taskIDs)
	// Replay non-failing tasks before failed ones so historic failures cannot
	// trip the circuit breaker and block replaying dispatched/completed tasks.
	var failedIDs []string
	for _, id := range taskIDs {
		t := snap.Tasks[id]
		if t == nil {
			continue
		}
		target, err := aoParseTaskStatus(t.Status)
		if err != nil || target == contracts.TaskPending {
			continue
		}
		if target == contracts.TaskFailed {
			failedIDs = append(failedIDs, id)
			continue
		}
		s.replayTaskStatus(id, target)
	}
	for _, id := range failedIDs {
		s.replayTaskStatus(id, contracts.TaskFailed)
	}
}

func (s *agentsOrchState) replayTaskStatus(taskID string, target contracts.TaskStatus) {
	if s.d.orchestrator == nil {
		return
	}
	cur := orchestration.TaskPending
	if live, ok := s.d.orchestrator.TaskState(taskID); ok {
		cur = live
	}
	if cur.String() == string(target) {
		return
	}
	step := func(st contracts.TaskStatus) bool {
		if err := s.d.orchestrator.MarkTaskStatus(taskID, st); err != nil {
			return false
		}
		cur, _ = s.d.orchestrator.TaskState(taskID)
		return true
	}
	switch target {
	case contracts.TaskReady:
		if cur == orchestration.TaskPending || cur == orchestration.TaskBlocked {
			_ = step(contracts.TaskReady)
		}
	case contracts.TaskBlocked:
		if cur == orchestration.TaskPending || cur == orchestration.TaskReady {
			_ = step(contracts.TaskBlocked)
		}
	case contracts.TaskDispatched:
		if cur == orchestration.TaskPending || cur == orchestration.TaskBlocked {
			if !step(contracts.TaskReady) {
				return
			}
		}
		if cur == orchestration.TaskReady {
			_ = step(contracts.TaskDispatched)
		}
	case contracts.TaskCompleted, contracts.TaskFailed:
		if cur == orchestration.TaskPending || cur == orchestration.TaskBlocked {
			if !step(contracts.TaskReady) {
				return
			}
		}
		if cur == orchestration.TaskReady {
			if !step(contracts.TaskDispatched) {
				return
			}
		}
		if cur == orchestration.TaskDispatched {
			_ = step(target)
		}
	}
}

func (s *agentsOrchState) cleanup() {
	s.closing.Store(true)
	s.mu.Lock()
	drivers := make([]*aoLiveDriver, 0, len(s.drivers))
	for id, ld := range s.drivers {
		drivers = append(drivers, ld)
		delete(s.drivers, id)
	}
	s.mu.Unlock()
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, ld := range drivers {
		ld.stateMu.Lock()
		ld.stopped = true
		ld.stateMu.Unlock()
		if ld.cancel != nil {
			ld.cancel()
		}
		if ld.driver != nil {
			_ = ld.driver.Stop(stopCtx)
		}
	}
	s.driverWG.Wait()
}

func (s *agentsOrchState) stopSessionDriver(sessionID string) {
	s.mu.Lock()
	ld := s.drivers[sessionID]
	delete(s.drivers, sessionID)
	s.mu.Unlock()
	if ld == nil {
		return
	}
	ld.stateMu.Lock()
	ld.stopped = true
	ld.stateMu.Unlock()
	if ld.cancel != nil {
		ld.cancel()
	}
	if ld.driver != nil {
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = ld.driver.Stop(stopCtx)
	}
}

func (s *agentsOrchState) hookEnv() map[string]string {
	env := make(map[string]string, 2)
	if u := s.d.HookBaseURL(); u != "" {
		env["ORCA_HOOK_URL"] = u
	}
	if tok := s.d.HookToken(); tok != "" {
		env["ORCA_HOOK_TOKEN"] = tok
	}
	return env
}

func (s *agentsOrchState) indexSessionVault(ctx context.Context, meta *aoSessionMeta) {
	if s.d.vault == nil || meta == nil || meta.ID == "" {
		return
	}
	_ = s.d.vault.UpsertSession(ctx, chat.VaultSessionDoc{
		SessionID:  meta.ID,
		Title:      meta.Title,
		WorktreeID: meta.WorktreeID,
		Agent:      meta.Agent,
		UpdatedAt:  time.Now().UTC(),
	})
}

func (s *agentsOrchState) indexMessageVault(ctx context.Context, meta *aoSessionMeta, seq uint64, role, content string) {
	if s.d.vault == nil || meta == nil || meta.ID == "" || strings.TrimSpace(content) == "" {
		return
	}
	_, _ = s.d.vault.IndexMessage(ctx, chat.VaultMessageDoc{
		SessionID:  meta.ID,
		Seq:        seq,
		Role:       role,
		Content:    content,
		WorktreeID: meta.WorktreeID,
		Agent:      meta.Agent,
		Timestamp:  time.Now().UTC(),
	})
}

func (s *agentsOrchState) resolveDriverBinary(agent, explicitBin string) (kind, binPath string, dialect *acp.Dialect, found bool) {
	aid := strings.ToLower(strings.TrimSpace(agent))
	lookup := func(bin string) (string, bool) {
		p, err := registry.LookPathUser(bin)
		if err != nil || p == "" {
			return "", false
		}
		return p, true
	}
	lookupAny := func(bins ...string) (string, bool) {
		_, p, err := registry.LookPathUserAny(bins...)
		if err != nil || p == "" {
			return "", false
		}
		return p, true
	}
	if explicitBin == "" {
		if ov := s.loadAgentCmdOverrides()[aid]; ov != "" {
			explicitBin = firstCommandToken(ov)
		}
	}
	if explicitBin != "" {
		p, ok := lookup(explicitBin)
		if !ok {
			return "", "", nil, false
		}
		switch aid {
		case "claude", "codex", "pi", pi.MicroPiAgentID:
			return aid, p, nil, true
		default:
			if dl, isACP := acp.LookupDialect(acp.AgentID(aid)); isACP {
				cp := *dl
				cp.Binary = p
				return "acp", p, &cp, true
			}
			return "claude", p, nil, true
		}
	}
	switch aid {
	case "claude":
		p, ok := lookup("claude")
		return "claude", p, nil, ok
	case "codex":
		p, ok := lookup("codex")
		return "codex", p, nil, ok
	case "pi":
		p, ok := lookupAny(pi.DefaultExecutable, "pi-bolt")
		return "pi", p, nil, ok
	case pi.MicroPiAgentID:
		p, ok := lookupAny(pi.MicroPiExecutable, pi.MicroPiAgentID)
		return pi.MicroPiAgentID, p, nil, ok
	}
	if dl, isACP := acp.LookupDialect(acp.AgentID(aid)); isACP {
		p, ok := lookup(dl.Binary)
		if !ok {
			if cfg, hasTUI := lookupTUIAgentConfig(aid); hasTUI {
				p, ok = lookupAny(cfg.DetectCmds...)
			}
		}
		if !ok {
			return "acp", "", dl, false
		}
		cp := *dl
		cp.Binary = p
		return "acp", p, &cp, true
	}
	if s.d.agentRegistry != nil {
		for _, det := range s.d.agentRegistry.DetectAllCLI() {
			if strings.EqualFold(det.ProviderID, aid) {
				if det.Found {
					return "", det.Path, nil, true
				}
				if p, ok := lookup(det.Binary); ok {
					return "", p, nil, true
				}
			}
		}
	}
	return "", "", nil, false
}

func (s *agentsOrchState) recordDriverOutput(sessionID string, role chat.ChatRole, kind chat.JournalEventKind, content, toolName string, raw any) {
	if s.closing.Load() {
		return
	}
	liveCtx := s.d.LiveContext()
	if liveCtx.Err() != nil {
		return
	}
	if content == "" && toolName == "" {
		return
	}
	var seq uint64
	if s.d.journal != nil {
		var metaMap map[string]string
		if toolName != "" {
			metaMap = map[string]string{"toolName": toolName}
		}
		ev, err := s.d.journal.AppendEvent(liveCtx, chat.JournalEvent{
			SessionID: sessionID,
			Role:      role,
			Kind:      kind,
			Content:   content,
			Metadata:  metaMap,
		})
		if err == nil {
			seq = ev.Seq
		}
	}
	s.mu.Lock()
	meta := s.sessions[sessionID]
	var metaCP *aoSessionMeta
	if meta != nil {
		metaCP = meta.clone()
	}
	s.mu.Unlock()
	if metaCP != nil && content != "" {
		s.indexMessageVault(liveCtx, metaCP, seq, string(role), content)
	}
	s.publish("agentSession.event", map[string]any{
		"sessionId": sessionID,
		"seq":       seq,
		"role":      string(role),
		"kind":      string(kind),
		"content":   content,
		"toolName":  toolName,
		"raw":       raw,
	})
}

func (s *agentsOrchState) finishDriverTurn(sessionID, status, detail string) {
	if s.closing.Load() {
		return
	}
	liveCtx := s.d.LiveContext()
	s.mu.Lock()
	meta := s.sessions[sessionID]
	if meta == nil || meta.Status == "closed" || meta.Status != "running" {
		s.mu.Unlock()
		return
	}
	meta.Status = status
	if detail != "" {
		meta.LastNotice = detail
	}
	meta.UpdatedAt = nowISO()
	aoAppendOp(meta, "turn:"+status, truncateStr(firstNonEmpty(detail, status), 80))
	cp := meta.clone()
	s.mu.Unlock()
	if liveCtx.Err() == nil {
		_ = s.persistSessionMeta(liveCtx, cp)
	}
	if s.structured != nil {
		s.structured.FinishTurn(sessionID, "completed", detail)
	}
	s.publish("agentSession.event", map[string]any{
		"sessionId": sessionID,
		"kind":      "turn_completed",
		"status":    status,
		"detail":    detail,
	})
	s.publish("agentSession.turn", map[string]any{
		"sessionId": sessionID,
		"status":    status,
	})
}

func (s *agentsOrchState) removeLiveDriverIfSame(sessionID string, ld *aoLiveDriver) {
	s.mu.Lock()
	if s.drivers[sessionID] == ld {
		delete(s.drivers, sessionID)
	}
	s.mu.Unlock()
}

func (s *agentsOrchState) getOrCreateLiveDriver(meta *aoSessionMeta, kind, binPath string, dialect *acp.Dialect) (*aoLiveDriver, *aoLiveDriver, error) {
	s.mu.Lock()
	if existing := s.drivers[meta.ID]; existing != nil {
		existing.stateMu.Lock()
		alive := !existing.stopped
		existing.stateMu.Unlock()
		if alive && existing.kind == kind && existing.binary == binPath && existing.model == meta.Model && existing.cwd == meta.CWD {
			s.mu.Unlock()
			return existing, nil, nil
		}
	}
	s.mu.Unlock()

	drvCtx, cancel := context.WithCancel(s.d.LiveContext())
	ld := &aoLiveDriver{
		sessionID: meta.ID,
		agent:     meta.Agent,
		kind:      kind,
		binary:    binPath,
		cwd:       meta.CWD,
		model:     meta.Model,
		ctx:       drvCtx,
		cancel:    cancel,
	}

	switch kind {
	case "claude":
		ld.driver = claude.NewDriver(claude.DriverOptions{
			Launch: claude.LaunchConfig{
				Executable: binPath,
				Model:      meta.Model,
				SessionID:  meta.ID,
				Cwd:        meta.CWD,
			},
			OnRow: func(row claude.TimelineRow) {
				switch row.Kind {
				case claude.RowKindMessage:
					if row.Role != "user" && row.Text != "" {
						s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventMessage, row.Text, "", row)
						if s.structured != nil {
							s.structured.AppendAssistantText(meta.ID, row.Text, false)
						}
					}
				case claude.RowKindToolUse:
					s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventToolCall, firstNonEmpty(row.Text, row.ToolName), row.ToolName, row)
				case claude.RowKindToolResult:
					s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventToolResult, row.Text, row.ToolName, row)
				case claude.RowKindError:
					s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventMessage, row.Text, "", row)
				}
			},
			OnEvent: func(ev claude.RawEvent) {
				if ev.Type == "result" {
					s.finishDriverTurn(meta.ID, "idle", ev.Subtype)
				}
			},
			OnExit: func(err error, _ bool) {
				ld.stateMu.Lock()
				ld.stopped = true
				ld.stateMu.Unlock()
				ld.cancel()
				s.removeLiveDriverIfSame(meta.ID, ld)
				detail := ""
				if err != nil {
					detail = err.Error()
				}
				s.finishDriverTurn(meta.ID, "idle", detail)
			},
		})
	case "codex":
		cfg := codex.DefaultConnectionConfig()
		cfg.Handlers = codex.ConnectionHandlers{
			OnNotification: func(method string, params json.RawMessage) {
				switch method {
				case codex.AgentMessageDeltaMethod:
					var d struct {
						Delta string `json:"delta"`
					}
					if err := json.Unmarshal(params, &d); err == nil && d.Delta != "" {
						s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventMessage, d.Delta, "", d)
						if s.structured != nil {
							s.structured.AppendAssistantText(meta.ID, d.Delta, true)
						}
					}
				case "item/completed":
					text, toolName := extractCodexItemSummary(params)
					if text != "" || toolName != "" {
						evKind := chat.EventMessage
						if toolName != "" {
							evKind = chat.EventToolCall
						}
						s.recordDriverOutput(meta.ID, chat.RoleAssistant, evKind, text, toolName, json.RawMessage(params))
					}
				case "turn/completed":
					s.finishDriverTurn(meta.ID, "idle", method)
				}
			},
			OnClose: func(err error) {
				ld.stateMu.Lock()
				ld.stopped = true
				ld.stateMu.Unlock()
				ld.cancel()
				s.removeLiveDriverIfSame(meta.ID, ld)
				detail := ""
				if err != nil {
					detail = err.Error()
				}
				s.finishDriverTurn(meta.ID, "idle", detail)
			},
		}
		readOnly, _ := meta.Options["readOnly"].(bool)
		ld.driver = codex.NewClient(codex.ClientOptions{
			Command:          binPath,
			ReadOnly:         readOnly,
			ConnectionConfig: cfg,
		})
	case "pi", pi.MicroPiAgentID:
		launchProv, launchModel := s.resolvePiModelAndProvider(kind, meta.Model)
		ld.driver = pi.NewDriver(pi.DriverConfig{
			AgentID: kind,
			Launch: pi.LaunchConfig{
				AgentID:      kind,
				Executable:   binPath,
				WorktreePath: meta.CWD,
				Provider:     launchProv,
				Model:        launchModel,
				Effort:       optionString(meta.Options, "effort"),
				SessionID:    meta.ID,
			},
			Approvals:     s.d.approvalBook,
			WorkerKey:     meta.ID,
			IncarnationID: 1,
			OnEvent: func(ev pi.Event) {
				switch ev.Kind {
				case pi.EventRecord:
					if s.structured != nil {
						s.structured.HandlePiRecord(meta.ID, ev.Record)
					}
					switch ev.Record.Type() {
					case "message_update", "message_end":
						if txt := extractPiRecordText(ev.Record); txt != "" {
							s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventMessage, txt, "", ev.Record)
						}
					case "tool_execution_start":
						tool, _ := ev.Record["toolName"].(string)
						s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventToolCall, firstNonEmpty(extractPiRecordText(ev.Record), tool), tool, ev.Record)
					case "tool_execution_end":
						tool, _ := ev.Record["toolName"].(string)
						s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventToolResult, extractPiRecordText(ev.Record), tool, ev.Record)
					case "agent_end", "agent_settled":
						s.finishDriverTurn(meta.ID, "idle", "")
					}
				case pi.EventDiagnostic:
					if !s.closing.Load() {
						s.publish("agentSession.event", map[string]any{
							"sessionId": meta.ID,
							"kind":      "diagnostic",
							"message":   ev.Message,
						})
					}
				case pi.EventExit:
					ld.stateMu.Lock()
					ld.stopped = true
					ld.stateMu.Unlock()
					ld.cancel()
					s.removeLiveDriverIfSame(meta.ID, ld)
					s.finishDriverTurn(meta.ID, "idle", ev.Message)
				}
			},
		})
	case "acp":
		if dialect == nil {
			cancel()
			return nil, nil, fmt.Errorf("%w: missing ACP dialect for %q", contracts.ErrInvalidParams, meta.Agent)
		}
		client, err := acp.NewClient(acp.ClientConfig{
			AgentID:      dialect.ID,
			Dialect:      dialect,
			ApprovalBook: s.d.approvalBook,
			WorkerKey:    meta.ID,
			LaunchOpts:   acp.LaunchOptions{Model: meta.Model},
			EventSink: contracts.EventSinkFunc[acp.SessionEvent](func(ev acp.SessionEvent) bool {
				switch ev.Kind {
				case acp.EventTextDelta:
					if ev.Text != "" {
						s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventMessage, ev.Text, "", ev)
					}
				case acp.EventToolCall:
					s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventToolCall, firstNonEmpty(ev.Text, ev.ToolCallID), ev.ToolCallID, ev)
				case acp.EventError:
					s.recordDriverOutput(meta.ID, chat.RoleAssistant, chat.EventMessage, ev.Text, "", ev)
				case acp.EventTurnEnded:
					s.finishDriverTurn(meta.ID, "idle", ev.StopReason)
				}
				return true
			}),
		})
		if err != nil {
			cancel()
			return nil, nil, err
		}
		ld.driver = client
	default:
		cancel()
		return nil, nil, fmt.Errorf("%w: unsupported driver kind %q", contracts.ErrInvalidParams, kind)
	}

	s.mu.Lock()
	replaced := s.drivers[meta.ID]
	s.drivers[meta.ID] = ld
	s.mu.Unlock()
	return ld, replaced, nil
}

func (s *agentsOrchState) dispatchDriverPromptAsync(meta *aoSessionMeta, kind, binPath string, dialect *acp.Dialect, text string) {
	if s.closing.Load() {
		s.finishDriverTurn(meta.ID, "idle", "daemon stopping")
		return
	}
	metaCP := meta.clone()
	s.driverWG.Add(1)
	go func() {
		defer s.driverWG.Done()
		if s.closing.Load() {
			return
		}
		ld, replaced, err := s.getOrCreateLiveDriver(metaCP, kind, binPath, dialect)
		if replaced != nil {
			replaced.stateMu.Lock()
			replaced.stopped = true
			replaced.stateMu.Unlock()
			if replaced.cancel != nil {
				replaced.cancel()
			}
			stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = replaced.driver.Stop(stopCtx)
			cancel()
		}
		if err != nil {
			s.publish("agentSession.event", map[string]any{
				"sessionId": metaCP.ID,
				"kind":      "driver_error",
				"error":     err.Error(),
			})
			s.finishDriverTurn(metaCP.ID, "idle", err.Error())
			return
		}

		// Use driver-lifetime context ld.ctx so subprocesses stay alive across async turns
		// until stopSessionDriver, OnExit/OnClose, or Daemon.Stop cleanup cancels ld.ctx.
		drvCtx := ld.ctx

		ld.turnMu.Lock()
		defer ld.turnMu.Unlock()

		ld.stateMu.Lock()
		if ld.stopped || s.closing.Load() || drvCtx.Err() != nil {
			ld.stateMu.Unlock()
			s.finishDriverTurn(metaCP.ID, "idle", "cancelled")
			return
		}
		needStart := !ld.started
		ld.stateMu.Unlock()

		if needStart {
			if err := ld.driver.Start(drvCtx, metaCP.CWD, s.hookEnv()); err != nil {
				ld.stateMu.Lock()
				ld.stopped = true
				ld.stateMu.Unlock()
				ld.cancel()
				s.removeLiveDriverIfSame(metaCP.ID, ld)
				if !s.closing.Load() {
					s.publish("agentSession.event", map[string]any{
						"sessionId": metaCP.ID,
						"kind":      "driver_error",
						"error":     err.Error(),
					})
				}
				s.finishDriverTurn(metaCP.ID, "idle", err.Error())
				return
			}
			ld.stateMu.Lock()
			ld.started = true
			ld.stateMu.Unlock()
		}

		switch kind {
		case "claude":
			payload, _ := json.Marshal(map[string]any{
				"type": "user",
				"message": map[string]any{
					"role":    "user",
					"content": []map[string]any{{"type": "text", "text": text}},
				},
			})
			if err := ld.driver.Send(drvCtx, payload); err != nil {
				s.publish("agentSession.event", map[string]any{"sessionId": metaCP.ID, "kind": "driver_error", "error": err.Error()})
				s.finishDriverTurn(metaCP.ID, "idle", err.Error())
			}
		case "codex":
			cc := ld.driver.(*codex.Client)
			ld.stateMu.Lock()
			tid := ld.codexID
			ld.stateMu.Unlock()
			if tid == "" {
				ti, err := cc.StartThread(drvCtx, map[string]any{"cwd": metaCP.CWD})
				if err != nil {
					s.publish("agentSession.event", map[string]any{"sessionId": metaCP.ID, "kind": "driver_error", "error": err.Error()})
					s.finishDriverTurn(metaCP.ID, "idle", err.Error())
					return
				}
				tid = ti.ID
				ld.stateMu.Lock()
				ld.codexID = tid
				ld.stateMu.Unlock()
			}
			if _, err := cc.StartTurn(drvCtx, tid, []map[string]any{{"type": "text", "text": text}}, nil); err != nil {
				s.publish("agentSession.event", map[string]any{"sessionId": metaCP.ID, "kind": "driver_error", "error": err.Error()})
				s.finishDriverTurn(metaCP.ID, "idle", err.Error())
			}
		case "pi", pi.MicroPiAgentID:
			payload, _ := json.Marshal(map[string]any{
				"type":    "prompt",
				"message": text,
			})
			if err := ld.driver.Send(drvCtx, payload); err != nil {
				s.publish("agentSession.event", map[string]any{"sessionId": metaCP.ID, "kind": "driver_error", "error": err.Error()})
				s.finishDriverTurn(metaCP.ID, "idle", err.Error())
			}
		case "acp":
			ac := ld.driver.(*acp.Client)
			ld.stateMu.Lock()
			asid := ld.acpSess
			ld.stateMu.Unlock()
			if asid == "" {
				sess, err := ac.NewSession(drvCtx, metaCP.CWD, nil)
				if err != nil {
					s.publish("agentSession.event", map[string]any{"sessionId": metaCP.ID, "kind": "driver_error", "error": err.Error()})
					s.finishDriverTurn(metaCP.ID, "idle", err.Error())
					return
				}
				asid = sess.ID
				ld.stateMu.Lock()
				ld.acpSess = asid
				ld.stateMu.Unlock()
			}
			ts, err := ac.Prompt(drvCtx, asid, text)
			if err != nil {
				s.publish("agentSession.event", map[string]any{"sessionId": metaCP.ID, "kind": "driver_error", "error": err.Error()})
				s.finishDriverTurn(metaCP.ID, "idle", err.Error())
				return
			}
			s.finishDriverTurn(metaCP.ID, "idle", ts.StopReason)
		}
	}()
}

func extractCodexItemSummary(params json.RawMessage) (text, toolName string) {
	var env struct {
		Item struct {
			Type    string `json:"type"`
			Text    string `json:"text"`
			Command string `json:"command"`
			Name    string `json:"name"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"item"`
	}
	if err := json.Unmarshal(params, &env); err != nil {
		return "", ""
	}
	if env.Item.Text != "" {
		return env.Item.Text, env.Item.Name
	}
	if len(env.Item.Content) > 0 {
		var parts []string
		for _, c := range env.Item.Content {
			if c.Text != "" {
				parts = append(parts, c.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, ""), env.Item.Name
		}
	}
	if env.Item.Command != "" {
		return env.Item.Command, firstNonEmpty(env.Item.Name, env.Item.Type)
	}
	return "", ""
}

func extractPiRecordText(rec map[string]any) string {
	if s, ok := rec["text"].(string); ok && s != "" {
		return s
	}
	if s, ok := rec["delta"].(string); ok && s != "" {
		return s
	}
	if ame, ok := rec["assistantMessageEvent"].(map[string]any); ok {
		if d, ok := ame["delta"].(string); ok && d != "" {
			return d
		}
	}
	if msg, ok := rec["message"].(map[string]any); ok {
		if s, ok := msg["content"].(string); ok && s != "" {
			return s
		}
		if arr, ok := msg["content"].([]any); ok {
			var parts []string
			for _, item := range arr {
				if m, ok := item.(map[string]any); ok {
					if t, ok := m["text"].(string); ok && t != "" {
						parts = append(parts, t)
					}
				}
			}
			return strings.Join(parts, "")
		}
	}
	return ""
}

func optionString(opts map[string]any, key string) string {
	if opts == nil {
		return ""
	}
	s, _ := opts[key].(string)
	return strings.TrimSpace(s)
}

func ensureOrchMaps(o *aoOrchSnapshot) {
	if o.Runs == nil {
		o.Runs = make(map[string]*aoOrchRun)
	}
	if o.Tasks == nil {
		o.Tasks = make(map[string]*aoOrchTask)
	}
	if o.Gates == nil {
		o.Gates = make(map[string]*aoOrchGate)
	}
	if o.Requests == nil {
		o.Requests = make(map[string]*aoOrchRequest)
	}
	if o.PeerMail == nil {
		o.PeerMail = make(map[string]*aoPeerMail)
	}
	if o.Dispatches == nil {
		o.Dispatches = make(map[string]*aoDispatchRecord)
	}
	if o.Workers == nil {
		o.Workers = make(map[string]*aoOrchWorker)
	}
	if o.Federated == nil {
		o.Federated = make(map[string]*aoFederatedEntry)
	}
	if o.Parties == nil {
		o.Parties = make(map[string]*aoParty)
	}
	if o.SessionAddresses == nil {
		o.SessionAddresses = make(map[string]string)
	}
}

func (s *agentsOrchState) persistOrch(ctx context.Context) error {
	s.mu.Lock()
	raw, err := json.Marshal(s.orch)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if s.d.store == nil {
		return nil
	}
	_, err = s.d.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     aoKVOrchState,
		Payload: raw,
	})
	return err
}

func (s *agentsOrchState) persistSessionMeta(ctx context.Context, meta *aoSessionMeta) error {
	if s.d.store != nil {
		raw, err := json.Marshal(meta)
		if err != nil {
			return err
		}
		if err := s.d.store.SetSetting(ctx, aoKVSessionPref+meta.ID, string(raw)); err != nil {
			return err
		}
	}
	return s.persistKV(ctx, aoKVSessionPref+meta.ID, meta)
}

func (s *agentsOrchState) getOrLoadSession(ctx context.Context, sessionID string) (*aoSessionMeta, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
	}
	s.mu.Lock()
	existing := s.sessions[sessionID]
	s.mu.Unlock()
	if existing != nil {
		return existing, nil
	}
	if s.d.store != nil {
		if rec, ok, err := s.d.store.GetSetting(ctx, aoKVSessionPref+sessionID); err == nil && ok && rec.ValueJSON != "" {
			var probe struct {
				Deleted bool `json:"deleted"`
			}
			if json.Unmarshal([]byte(rec.ValueJSON), &probe) == nil && !probe.Deleted {
				var loaded aoSessionMeta
				if err := json.Unmarshal([]byte(rec.ValueJSON), &loaded); err == nil && loaded.ID != "" {
					if loaded.Options == nil {
						loaded.Options = make(map[string]any)
					}
					if loaded.Holds == nil {
						loaded.Holds = make(map[string]string)
					}
					s.mu.Lock()
					if s.sessions[sessionID] == nil {
						s.sessions[sessionID] = &loaded
					}
					res := s.sessions[sessionID]
					s.mu.Unlock()
					return res, nil
				}
			}
		}
	}
	var loaded aoSessionMeta
	if ok, err := s.loadKV(ctx, aoKVSessionPref+sessionID, &loaded); err == nil && ok && loaded.ID != "" {
		if loaded.Options == nil {
			loaded.Options = make(map[string]any)
		}
		if loaded.Holds == nil {
			loaded.Holds = make(map[string]string)
		}
		s.mu.Lock()
		if s.sessions[sessionID] == nil {
			s.sessions[sessionID] = &loaded
		}
		res := s.sessions[sessionID]
		s.mu.Unlock()
		return res, nil
	}
	if s.d.journal != nil {
		if jSess, err := s.d.journal.GetSession(sessionID); err == nil {
			meta := &aoSessionMeta{
				ID:         jSess.ID,
				Agent:      jSess.Agent,
				Title:      jSess.Title,
				WorktreeID: jSess.WorktreeID,
				Status:     "idle",
				Options:    make(map[string]any),
				Holds:      make(map[string]string),
				TurnSeq:    jSess.NextSeq,
				CreatedAt:  jSess.CreatedAt.UTC().Format(time.RFC3339Nano),
				UpdatedAt:  jSess.UpdatedAt.UTC().Format(time.RFC3339Nano),
			}
			s.mu.Lock()
			if s.sessions[sessionID] == nil {
				s.sessions[sessionID] = meta
			}
			res := s.sessions[sessionID]
			s.mu.Unlock()
			return res, nil
		}
	}
	return nil, fmt.Errorf("%w: agent session %q not found", contracts.ErrInvalidState, sessionID)
}

// resolveBotChatSession checks whether sid belongs to a Bot chat (either a record in
// bots.auto.state.chats or a bot's home chatSessionId) and returns the canonical
// sessionId, folder worktreeId ("folder:<slug>"), agent, and title.
func (s *agentsOrchState) resolveBotChatSession(ctx context.Context, sid string) (sessionID, worktreeID, agent, title string, ok bool) {
	sid = strings.TrimSpace(sid)
	if sid == "" {
		return "", "", "", "", false
	}
	var snap botsAutoPersistedState
	if s.d.store != nil {
		if rec, found, err := s.d.store.GetSetting(ctx, botsAutoStateKey); err == nil && found && strings.TrimSpace(rec.ValueJSON) != "" {
			_ = json.Unmarshal([]byte(rec.ValueJSON), &snap)
		}
	}

	var (
		botID     string
		chatTitle string
	)
	if snap.Chats != nil {
		if rec := snap.Chats[sid]; rec != nil {
			botID = strings.TrimSpace(rec.BotID)
			chatTitle = strings.TrimSpace(rec.Title)
			ok = true
		}
	}
	if botID == "" && snap.BotMeta != nil {
		for id, m := range snap.BotMeta {
			if m != nil && m.ChatSessionID != nil && strings.TrimSpace(*m.ChatSessionID) == sid {
				botID = id
				ok = true
				break
			}
		}
	}
	if !ok {
		return "", "", "", "", false
	}

	var (
		botName  string
		botAgent string
		folder   string
	)
	if botID != "" && s.d.botEngine != nil {
		if b, err := s.d.botEngine.Get(botID); err == nil {
			botName = strings.TrimSpace(b.Name)
			botAgent = strings.TrimSpace(b.Agent)
		}
	}
	if botID != "" && snap.BotMeta != nil {
		if m := snap.BotMeta[botID]; m != nil {
			folder = strings.TrimSpace(m.Folder)
		}
	}
	folder = botFolderSlug(folder, botID, botName, sid)
	worktreeID = "folder:" + folder
	agent = firstNonEmpty(botAgent, pi.MicroPiAgentID)
	title = firstNonEmpty(chatTitle, botName, "Bot Chat")
	return sid, worktreeID, agent, title, true
}

// ensureMaterializedSession returns an existing aoSessionMeta or materializes a
// persistent structured chat session (e.g. for a Bot home/thread chat) so
// agentSession.reveal / history / send / hold all operate on it seamlessly.
func (s *agentsOrchState) ensureMaterializedSession(ctx context.Context, sid, worktreeID, agent, title string) *aoSessionMeta {
	ensureJournal := func(m *aoSessionMeta) {
		if s.d.journal != nil && m != nil {
			if _, err := s.d.journal.GetSession(m.ID); err != nil {
				_, _ = s.d.journal.CreateSession(ctx, chat.ChatSession{
					ID:         m.ID,
					Title:      m.Title,
					WorktreeID: m.WorktreeID,
					Agent:      m.Agent,
				})
			}
		}
	}
	if existing, err := s.getOrLoadSession(ctx, sid); err == nil && existing != nil {
		if existing.WorktreeID == "" && worktreeID != "" {
			s.mu.Lock()
			existing.WorktreeID = worktreeID
			s.mu.Unlock()
			_ = s.persistSessionMeta(ctx, existing)
		}
		ensureJournal(existing)
		if s.structured != nil {
			s.structured.EnsureSession(existing.ID, existing.WorktreeID, existing.Agent, "", existing.Model, "")
		}
		return existing
	}
	wtID := strings.TrimSpace(worktreeID)
	folder := strings.TrimPrefix(wtID, "folder:")
	if folder == "" {
		folder = botFolderSlug(sid)
	}
	cwd := s.d.botHomeFolderPath(folder)
	agent = firstNonEmpty(strings.TrimSpace(agent), pi.MicroPiAgentID)
	title = firstNonEmpty(strings.TrimSpace(title), "Bot Chat")
	now := nowISO()
	meta := &aoSessionMeta{
		ID:         sid,
		Agent:      agent,
		Title:      title,
		WorktreeID: wtID,
		CWD:        cwd,
		Status:     "idle",
		Options:    make(map[string]any),
		Holds:      make(map[string]string),
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	s.mu.Lock()
	if cur := s.sessions[sid]; cur != nil {
		meta = cur
	} else {
		s.sessions[sid] = meta
	}
	s.mu.Unlock()
	ensureJournal(meta)
	_ = s.persistSessionMeta(ctx, meta)
	if s.structured != nil {
		s.structured.EnsureSession(meta.ID, meta.WorktreeID, meta.Agent, "", meta.Model, "")
	}
	return meta
}

func (s *agentsOrchState) recordSubscription(topic, targetID string) aoSubscription {
	sub := aoSubscription{
		ID:        s.nextID("sub"),
		Topic:     topic,
		TargetID:  targetID,
		CreatedAt: nowISO(),
	}
	s.mu.Lock()
	s.subs[sub.ID] = &sub
	s.mu.Unlock()
	return sub
}

func (s *agentsOrchState) removeSubscription(subID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.subs[subID]; !ok {
		return false
	}
	delete(s.subs, subID)
	return true
}

func (s *agentsOrchState) publish(topic string, payload any) {
	if s.d.events != nil {
		s.d.events.Publish(topic, payload)
	}
}

// tuiAgentEntry mirrors upstream/src/shared/agent-launch/catalog/tui-agent-config.ts
// plus first-class µPi (`micropi` -> `upi`/`micropi`) and `pi-bolt` fallback.
type tuiAgentEntry struct {
	ID                     string
	DetectCmds             []string
	DetectRequiredCommands []string
	LaunchCmd              string
	SkipWindows            bool
}

var tuiAgentCatalog = []tuiAgentEntry{
	{ID: "claude", DetectCmds: []string{"claude"}, LaunchCmd: "claude"},
	{ID: "claude-agent-teams", DetectCmds: []string{"orca", "orca-dev", "orca-ide"}, DetectRequiredCommands: []string{"claude"}, LaunchCmd: "orca claude-teams", SkipWindows: true},
	{ID: "codebuddy", DetectCmds: []string{"codebuddy", "cbc"}, LaunchCmd: "codebuddy"},
	{ID: "openclaude", DetectCmds: []string{"openclaude"}, LaunchCmd: "openclaude"},
	{ID: "codex", DetectCmds: []string{"codex"}, LaunchCmd: "codex"},
	{ID: "autohand", DetectCmds: []string{"autohand"}, LaunchCmd: "autohand"},
	{ID: "ante", DetectCmds: []string{"ante"}, LaunchCmd: "ante"},
	{ID: "trae", DetectCmds: []string{"traecli"}, LaunchCmd: "traecli"},
	{ID: "opencode", DetectCmds: []string{"opencode"}, LaunchCmd: "opencode"},
	{ID: "opencode2", DetectCmds: []string{"opencode2"}, LaunchCmd: "opencode2 --standalone"},
	{ID: "mimo-code", DetectCmds: []string{"mimo"}, LaunchCmd: "mimo"},
	{ID: "minimax-code", DetectCmds: []string{"mcode"}, LaunchCmd: "mcode"},
	{ID: "pi", DetectCmds: []string{"pi", "pi-bolt"}, LaunchCmd: "pi"},
	{ID: pi.MicroPiAgentID, DetectCmds: []string{pi.MicroPiExecutable, pi.MicroPiAgentID}, LaunchCmd: pi.MicroPiExecutable},
	{ID: "omp", DetectCmds: []string{"omp"}, LaunchCmd: "omp"},
	{ID: "prime-agent", DetectCmds: []string{"prime-agent"}, LaunchCmd: "prime-agent"},
	{ID: "qoder", DetectCmds: []string{"qodercli", "qoder"}, LaunchCmd: "qodercli"},
	{ID: "qoder-cn", DetectCmds: []string{"qoderclicn", "qodercn"}, LaunchCmd: "qoderclicn"},
	{ID: "gemini", DetectCmds: []string{"gemini"}, LaunchCmd: "gemini"},
	{ID: "antigravity", DetectCmds: []string{"agy"}, LaunchCmd: "agy"},
	{ID: "aider", DetectCmds: []string{"aider"}, LaunchCmd: "aider"},
	{ID: "goose", DetectCmds: []string{"goose"}, LaunchCmd: "goose"},
	{ID: "amp", DetectCmds: []string{"amp"}, LaunchCmd: "amp"},
	{ID: "kilo", DetectCmds: []string{"kilo"}, LaunchCmd: "kilo"},
	{ID: "kiro", DetectCmds: []string{"kiro-cli"}, LaunchCmd: "kiro-cli chat --tui"},
	{ID: "crush", DetectCmds: []string{"crush"}, LaunchCmd: "crush"},
	{ID: "aug", DetectCmds: []string{"auggie"}, LaunchCmd: "auggie"},
	{ID: "cline", DetectCmds: []string{"cline"}, LaunchCmd: "cline"},
	{ID: "freebuff", DetectCmds: []string{"freebuff"}, LaunchCmd: "freebuff"},
	{ID: "codebuff", DetectCmds: []string{"codebuff"}, LaunchCmd: "codebuff"},
	{ID: "command-code", DetectCmds: []string{"command-code"}, LaunchCmd: "command-code --trust"},
	{ID: "continue", DetectCmds: []string{"cn"}, LaunchCmd: "cn"},
	{ID: "cursor", DetectCmds: []string{"cursor-agent"}, LaunchCmd: "cursor-agent"},
	{ID: "droid", DetectCmds: []string{"droid"}, LaunchCmd: "droid"},
	{ID: "kimi", DetectCmds: []string{"kimi", "kimi-code"}, LaunchCmd: "kimi"},
	{ID: "mistral-vibe", DetectCmds: []string{"vibe", "mistral-vibe"}, LaunchCmd: "vibe"},
	{ID: "qwen-code", DetectCmds: []string{"qwen"}, LaunchCmd: "qwen"},
	{ID: "rovo", DetectCmds: []string{"acli"}, LaunchCmd: "acli rovodev run"},
	{ID: "hermes", DetectCmds: []string{"hermes"}, LaunchCmd: "hermes --tui"},
	{ID: "openclaw", DetectCmds: []string{"openclaw"}, LaunchCmd: "openclaw"},
	{ID: "copilot", DetectCmds: []string{"copilot"}, LaunchCmd: "copilot"},
	{ID: "grok", DetectCmds: []string{"grok"}, LaunchCmd: "grok"},
	{ID: "muse", DetectCmds: []string{"muse"}, LaunchCmd: "muse --trust-workspace"},
	{ID: "dsh", DetectCmds: []string{"dsh-tui", "dst"}, DetectRequiredCommands: []string{"dsh"}, LaunchCmd: "dsh-tui ."},
	{ID: "zcode", DetectCmds: []string{"zcode"}, LaunchCmd: "zcode"},
	{ID: "devin", DetectCmds: []string{"devin"}, LaunchCmd: "devin"},
	{ID: "jcode", DetectCmds: []string{"jcode"}, LaunchCmd: "jcode"},
	{ID: "reasonix", DetectCmds: []string{"reasonix"}, LaunchCmd: "reasonix"},
}

var tuiAgentCatalogByID = func() map[string]tuiAgentEntry {
	m := make(map[string]tuiAgentEntry, len(tuiAgentCatalog))
	for _, entry := range tuiAgentCatalog {
		m[strings.ToLower(entry.ID)] = entry
	}
	return m
}()

func lookupTUIAgentConfig(id string) (tuiAgentEntry, bool) {
	entry, ok := tuiAgentCatalogByID[strings.ToLower(strings.TrimSpace(id))]
	return entry, ok
}

func firstCommandToken(raw string) string {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func (s *agentsOrchState) loadAgentCmdOverrides() map[string]string {
	if s.d.store == nil {
		return nil
	}
	out := make(map[string]string)
	merge := func(m map[string]string) {
		for k, v := range m {
			nk := strings.ToLower(strings.TrimSpace(k))
			nv := strings.TrimSpace(v)
			if nk != "" && nv != "" {
				out[nk] = nv
			}
		}
	}
	if rec, ok, err := s.d.store.GetSetting(context.Background(), settingKeyFlat); err == nil && ok && strings.TrimSpace(rec.ValueJSON) != "" {
		var flat struct {
			AgentCmdOverrides map[string]string `json:"agentCmdOverrides"`
		}
		if json.Unmarshal([]byte(rec.ValueJSON), &flat) == nil {
			merge(flat.AgentCmdOverrides)
		}
	}
	if rec, ok, err := s.d.store.GetSetting(context.Background(), "agentCmdOverrides"); err == nil && ok && strings.TrimSpace(rec.ValueJSON) != "" {
		var direct map[string]string
		if json.Unmarshal([]byte(rec.ValueJSON), &direct) == nil {
			merge(direct)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func aoDetectionPrecedence(kind string) int {
	switch kind {
	case "structured":
		return 4
	case "acp":
		return 3
	case "registry":
		return 2
	case "tui":
		return 1
	default:
		return 0
	}
}

func probeAgentBinary(id string, primary []string, required []string, overrides map[string]string) (bin string, path string, found bool) {
	key := strings.ToLower(strings.TrimSpace(id))
	if ov := overrides[key]; ov != "" {
		cmd := firstCommandToken(ov)
		if p, err := registry.LookPathUser(cmd); err == nil && p != "" {
			return cmd, p, true
		}
		if p, err := registry.LookPathUser(ov); err == nil && p != "" {
			return ov, p, true
		}
	}
	for _, req := range required {
		if p, err := registry.LookPathUser(req); err != nil || p == "" {
			if len(primary) > 0 {
				return primary[0], "", false
			}
			return "", "", false
		}
	}
	if len(primary) > 0 {
		if matched, p, err := registry.LookPathUserAny(primary...); err == nil && p != "" {
			return matched, p, true
		}
		return primary[0], "", false
	}
	return "", "", false
}

func (s *agentsOrchState) detectAllAgents() []aoAgentDetection {
	overrides := s.loadAgentCmdOverrides()
	byID := make(map[string]aoAgentDetection, len(tuiAgentCatalog)+8)
	order := make([]string, 0, len(tuiAgentCatalog)+8)

	put := func(det aoAgentDetection) {
		key := strings.ToLower(strings.TrimSpace(det.ID))
		if key == "" {
			return
		}
		prev, exists := byID[key]
		if !exists {
			order = append(order, key)
			byID[key] = det
			return
		}
		if aoDetectionPrecedence(det.Kind) > aoDetectionPrecedence(prev.Kind) {
			if !det.Found && prev.Found {
				det.Found = prev.Found
				det.Path = prev.Path
				det.Binary = prev.Binary
			}
			byID[key] = det
		} else if aoDetectionPrecedence(det.Kind) == aoDetectionPrecedence(prev.Kind) && !prev.Found && det.Found {
			byID[key] = det
		}
	}

	// 1. Structured drivers (highest precedence).
	for _, drv := range []struct {
		id   string
		bins []string
	}{
		{"claude", []string{"claude"}},
		{"codex", []string{"codex"}},
		{"pi", []string{pi.DefaultExecutable, "pi-bolt"}},
		{pi.MicroPiAgentID, []string{pi.MicroPiExecutable, pi.MicroPiAgentID}},
	} {
		bin, binPath, found := probeAgentBinary(drv.id, drv.bins, nil, overrides)
		put(aoAgentDetection{
			ID:     drv.id,
			Kind:   "structured",
			Binary: bin,
			Path:   binPath,
			Found:  found,
		})
	}

	// 2. ACP dialects (also honor TUI catalog aliases & required commands).
	for _, dialect := range acp.Dialects() {
		id := string(dialect.ID)
		candidates := []string{dialect.Binary}
		var required []string
		if cfg, ok := lookupTUIAgentConfig(id); ok {
			for _, cmd := range cfg.DetectCmds {
				if !slices.Contains(candidates, cmd) {
					candidates = append(candidates, cmd)
				}
			}
			required = cfg.DetectRequiredCommands
		}
		bin, binPath, found := probeAgentBinary(id, candidates, required, overrides)
		put(aoAgentDetection{
			ID:       id,
			Kind:     "acp",
			Binary:   bin,
			Path:     binPath,
			Found:    found,
			ModelCmd: string(dialect.ModelCommandMode),
			Steering: string(dialect.SteeringMode),
		})
	}

	// 3. Registry CLI providers (re-probed with LookPathUser + overrides).
	if s.d.agentRegistry != nil {
		for _, det := range s.d.agentRegistry.DetectAllCLI() {
			candidates := []string{det.Binary}
			var required []string
			if cfg, ok := lookupTUIAgentConfig(det.ProviderID); ok {
				for _, cmd := range cfg.DetectCmds {
					if !slices.Contains(candidates, cmd) {
						candidates = append(candidates, cmd)
					}
				}
				required = cfg.DetectRequiredCommands
			}
			bin, binPath, found := probeAgentBinary(det.ProviderID, candidates, required, overrides)
			if !found && det.Found && overrides[strings.ToLower(strings.TrimSpace(det.ProviderID))] == "" {
				bin = det.Binary
				binPath = det.Path
				found = true
			}
			put(aoAgentDetection{
				ID:     det.ProviderID,
				Kind:   "registry",
				Binary: bin,
				Path:   binPath,
				Found:  found,
			})
		}
	}

	// 4. All remaining upstream TUI_AGENT_CONFIG agents.
	for _, entry := range tuiAgentCatalog {
		if entry.SkipWindows && runtime.GOOS == "windows" {
			continue
		}
		key := strings.ToLower(entry.ID)
		if _, exists := byID[key]; exists {
			continue
		}
		bin, binPath, found := probeAgentBinary(entry.ID, entry.DetectCmds, entry.DetectRequiredCommands, overrides)
		put(aoAgentDetection{
			ID:     entry.ID,
			Kind:   "tui",
			Binary: bin,
			Path:   binPath,
			Found:  found,
		})
	}

	out := make([]aoAgentDetection, 0, len(order))
	for _, key := range order {
		out = append(out, byID[key])
	}
	s.mu.Lock()
	s.lastDetectAt = nowISO()
	s.lastDetections = slices.Clone(out)
	s.mu.Unlock()
	return out
}

func aoDetectedAgentIDs(dets []aoAgentDetection) []string {
	out := make([]string, 0, len(dets))
	seen := make(map[string]struct{}, len(dets))
	for _, det := range dets {
		if !det.Found {
			continue
		}
		id := strings.TrimSpace(det.ID)
		if id == "" {
			continue
		}
		key := strings.ToLower(id)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, id)
	}
	return out
}

func aoACPDialectSummary(d *acp.Dialect) map[string]any {
	return map[string]any{
		"id":                 string(d.ID),
		"upstreamAlias":      d.UpstreamAlias,
		"binary":             d.Binary,
		"minimumVersions":    d.MinimumVersions,
		"steeringMode":       string(d.SteeringMode),
		"modelCommandMode":   string(d.ModelCommandMode),
		"modelListingArgs":   d.ModelListingArgs,
		"backgroundTaskKill": string(d.BackgroundTaskKill),
		"compactCommand":     d.CompactCommand,
		"withheldCommands":   d.WithheldCommands,
		"capabilities":       d.Capabilities.ClientCapabilitiesMap(),
		"permissionMode":     d.PermissionMode.Category,
		"authEnvKeys":        d.Auth.EnvKeys,
		"accountHomeEnvVar":  d.Auth.AccountHomeEnvVar,
	}
}

func aoStructuredDrivers() []map[string]any {
	return []map[string]any{
		{
			"id":                  "claude",
			"binary":              "claude",
			"handleTransport":     "stream-json",
			"permissionHoldMs":    claude.PermissionHoldBudgetMs,
			"managedHookEvents":   len(claude.AllManagedEvents()),
			"lookAroundDenyTools": claude.LookAroundDisallowedTools,
		},
		{
			"id":              "codex",
			"binary":          "codex",
			"handleTransport": "app-server-jsonl",
			"readOnlyArgs":    codex.BuildReadOnlyAppServerArgs(),
			"probeArgs":       codex.BuildShortLivedProbeAppServerArgs(),
		},
		piRuntimeSummary(),
		microPiRuntimeSummary(),
	}
}

func piRuntimeSummary() map[string]any {
	meta := pi.DefaultRuntimeMetadata()
	return runtimeSummaryMap(meta, pi.DefaultExecutable)
}

func microPiRuntimeSummary() map[string]any {
	meta := pi.MicroPiRuntimeMetadata()
	return runtimeSummaryMap(meta, pi.MicroPiExecutable)
}

func runtimeSummaryMap(meta pi.RuntimeMetadata, binary string) map[string]any {
	return map[string]any{
		"id":                    meta.Agent,
		"binary":                binary,
		"handleTransport":       meta.HandleTransport,
		"accountHomeVariable":   meta.AccountHomeVariable,
		"instructionsEachStart": meta.InstructionsEachStart,
		"rewind":                meta.Rewind,
		"portableRewind":        meta.PortableRewind,
		"fork":                  meta.Fork,
		"compact":               meta.Compact,
		"contextUsage":          meta.ContextUsage,
		"imagePrompts":          meta.ImagePrompts,
		"steering":              meta.Steering,
		"approvalEnforcement":   meta.ApprovalEnforcement,
	}
}

func (s *agentsOrchState) resolveLaunch(providerID, sessionID, paneKey, worktreeID, model string, extraArgs []string, cols, rows uint16) (aoLaunchRecord, error) {
	if cols == 0 {
		cols = aoDefaultCols
	}
	if rows == 0 {
		rows = aoDefaultRows
	}
	pid := strings.TrimSpace(strings.ToLower(providerID))
	if pid == "" {
		return aoLaunchRecord{}, fmt.Errorf("%w: agent/providerId is required", contracts.ErrInvalidParams)
	}
	overrides := s.loadAgentCmdOverrides()
	rec := aoLaunchRecord{
		LaunchID:   s.nextID("launch"),
		ProviderID: pid,
		SessionID:  sessionID,
		PaneKey:    paneKey,
		WorktreeID: worktreeID,
		Cols:       cols,
		Rows:       rows,
		LaunchedAt: nowISO(),
	}
	switch pid {
	case "claude":
		args, err := claude.BuildArgs(claude.LaunchConfig{
			Model:     model,
			SessionID: sessionID,
			ExtraArgs: extraArgs,
		})
		if err != nil {
			return aoLaunchRecord{}, err
		}
		bin := "claude"
		if ov := overrides[pid]; ov != "" {
			bin = firstCommandToken(ov)
		}
		rec.Kind = "structured"
		rec.Binary = bin
		rec.Args = args
		return rec, nil
	case "codex":
		args := append(codex.BuildReadOnlyAppServerArgs(), extraArgs...)
		bin := "codex"
		if ov := overrides[pid]; ov != "" {
			bin = firstCommandToken(ov)
		}
		rec.Kind = "structured"
		rec.Binary = bin
		rec.Args = args
		return rec, nil
	case "pi":
		bin := pi.DefaultExecutable
		if ov := overrides[pid]; ov != "" {
			bin = firstCommandToken(ov)
		} else if matched, _, err := registry.LookPathUserAny(pi.DefaultExecutable, "pi-bolt"); err == nil && matched != "" {
			bin = matched
		}
		rec.Kind = "structured"
		rec.Binary = bin
		rec.Args = pi.BuildArgs(pi.LaunchConfig{
			AgentID:   "pi",
			Model:     model,
			SessionID: sessionID,
			ExtraArgs: extraArgs,
		})
		return rec, nil
	case pi.MicroPiAgentID:
		bin := pi.MicroPiExecutable
		if ov := overrides[pid]; ov != "" {
			bin = firstCommandToken(ov)
		} else if _, p, err := registry.LookPathUserAny(pi.MicroPiExecutable, pi.MicroPiAgentID); err == nil && p != "" {
			bin = p
		}
		rec.Kind = "structured"
		rec.Binary = bin
		rec.Args = pi.BuildArgs(pi.LaunchConfig{
			AgentID:   pi.MicroPiAgentID,
			Model:     model,
			SessionID: sessionID,
			ExtraArgs: extraArgs,
		})
		return rec, nil
	}
	if s.d.agentRegistry != nil {
		if spec, err := s.d.agentRegistry.ResolveLaunchSpec(registry.LaunchRequest{
			ProviderID: pid,
			SessionID:  sessionID,
			PaneKey:    paneKey,
			WorktreeID: worktreeID,
			Cols:       cols,
			Rows:       rows,
			ExtraArgs:  extraArgs,
		}); err == nil {
			rec.ProviderID = spec.ProviderID
			rec.Kind = "registry"
			rec.Binary = spec.Binary
			if ov := overrides[pid]; ov != "" {
				rec.Binary = firstCommandToken(ov)
			}
			rec.Args = spec.Args
			rec.EnvKeys = sortedMapKeys(spec.Env)
			return rec, nil
		}
	}
	if dialect, ok := acp.LookupDialect(acp.AgentID(pid)); ok {
		args := dialect.BuildArgs(acp.LaunchOptions{Model: model})
		args = append(args, extraArgs...)
		bin := dialect.Binary
		if ov := overrides[pid]; ov != "" {
			bin = firstCommandToken(ov)
		} else if p, err := registry.LookPathUser(bin); err == nil && p != "" {
			bin = p
		}
		rec.ProviderID = string(dialect.ID)
		rec.Kind = "acp"
		rec.Binary = bin
		rec.Args = args
		rec.EnvKeys = sortedMapKeys(dialect.DefaultEnv)
		return rec, nil
	}
	if cfg, ok := lookupTUIAgentConfig(pid); ok {
		fields := strings.Fields(cfg.LaunchCmd)
		bin := ""
		var args []string
		if len(fields) > 0 {
			bin = fields[0]
			args = append(args, fields[1:]...)
		}
		if ov := overrides[pid]; ov != "" {
			ovFields := strings.Fields(ov)
			if len(ovFields) > 0 {
				bin = ovFields[0]
				args = append([]string(nil), ovFields[1:]...)
			}
		} else if p, err := registry.LookPathUser(bin); err == nil && p != "" {
			bin = p
		} else if _, p, err := registry.LookPathUserAny(cfg.DetectCmds...); err == nil && p != "" {
			bin = p
		}
		args = append(args, extraArgs...)
		rec.ProviderID = cfg.ID
		rec.Kind = "tui"
		rec.Binary = bin
		rec.Args = args
		return rec, nil
	}
	return aoLaunchRecord{}, fmt.Errorf("%w: unknown agent/provider %q", contracts.ErrInvalidParams, providerID)
}

func (s *agentsOrchState) spawnPTYForLaunch(ctx context.Context, rec *aoLaunchRecord) error {
	if s.d.ptyMux == nil || rec.SessionID == "" {
		return nil
	}
	cols := rec.Cols
	if cols == 0 {
		cols = aoDefaultCols
	}
	rows := rec.Rows
	if rows == 0 {
		rows = aoDefaultRows
	}
	rec.Cols = cols
	rec.Rows = rows

	cmdPath := ""
	useOpts := rec.UseRealPTY || rec.Command != "" || rec.Shell != "" || rec.CWD != ""
	switch {
	case rec.Command != "":
		cmdPath = rec.Command
		useOpts = true
	case rec.Shell != "":
		cmdPath = rec.Shell
		useOpts = true
	case rec.Binary != "":
		if p, err := registry.LookPathUser(rec.Binary); err == nil && p != "" {
			cmdPath = p
			useOpts = true
		}
	}

	var (
		inc uint64
		err error
	)
	if useOpts {
		extraEnv := make(map[string]string, len(rec.Env)+2)
		for k, v := range rec.Env {
			extraEnv[k] = v
		}
		hookEnv := s.hookEnv()
		for k, v := range hookEnv {
			extraEnv[k] = v
		}
		opts := pty.SpawnOptions{
			Cwd:      rec.CWD,
			Command:  cmdPath,
			Args:     rec.Args,
			Cols:     cols,
			Rows:     rows,
			ExtraEnv: extraEnv,
		}
		if rec.Command == "" && rec.Shell != "" {
			opts.Command = ""
			opts.Shell = rec.Shell
		}
		inc, err = s.d.ptyMux.SpawnWithOptions(s.d.LiveContext(), rec.SessionID, opts)
		if err == nil {
			rec.UsedRealPTY = true
			rec.HookEnvInjected = len(hookEnv) > 0
		}
	} else {
		inc, err = s.d.ptyMux.Spawn(ctx, rec.SessionID, cols, rows)
	}
	if err != nil {
		return err
	}
	rec.IncarnationID = inc
	rec.Spawned = true
	s.d.ptyIDsMu.Lock()
	s.d.ptyIDs[rec.SessionID] = inc
	s.d.ptyIDsMu.Unlock()
	if s.d.agentStatus != nil {
		pk := rec.PaneKey
		if pk == "" {
			pk = rec.SessionID
		}
		_, _, _ = s.d.agentStatus.Apply(registry.StatusUpdate{
			PaneKey:       pk,
			ProviderID:    rec.ProviderID,
			State:         registry.AgentStateWorking,
			IncarnationID: inc,
			PTYID:         rec.SessionID,
			WorktreeID:    rec.WorktreeID,
		})
	}
	return nil
}

func (s *agentsOrchState) lookupIncarnation(sessionID string, explicit uint64) uint64 {
	if explicit > 0 {
		return explicit
	}
	s.d.ptyIDsMu.Lock()
	inc := s.d.ptyIDs[sessionID]
	s.d.ptyIDsMu.Unlock()
	if inc > 0 {
		return inc
	}
	s.mu.Lock()
	if rec := s.launches[sessionID]; rec != nil && rec.IncarnationID > 0 {
		inc = rec.IncarnationID
	}
	s.mu.Unlock()
	return inc
}

func (s *agentsOrchState) buildModelCatalog(agentFilter string) []aoModelSpec {
	filter := strings.ToLower(strings.TrimSpace(agentFilter))
	want := func(id string) bool {
		return filter == "" || strings.ToLower(id) == filter
	}
	var models []aoModelSpec
	if want("claude") {
		cat := claude.ParseModelCatalog(map[string]any{
			"models": []any{
				map[string]any{"value": "claude-sonnet-4-5", "displayName": "Claude Sonnet 4.5"},
				map[string]any{"value": "claude-opus-4-1", "displayName": "Claude Opus 4.1"},
				map[string]any{"value": "claude-haiku-4-5", "displayName": "Claude Haiku 4.5"},
			},
		}, nil)
		for _, m := range cat.Models {
			models = append(models, aoModelSpec{
				ID:     m.ID,
				Agent:  "claude",
				Label:  m.Label,
				Source: "structured-catalog",
			})
		}
	}
	if want("codex") {
		for _, id := range []string{"gpt-5-codex", "gpt-5", "o3"} {
			models = append(models, aoModelSpec{ID: id, Agent: "codex", Label: id, Source: "structured-catalog"})
		}
	}
	if want("pi") {
		models = append(models, aoModelSpec{ID: "default", Agent: "pi", Label: "Pi Default", Source: "structured-catalog"})
	}
	if want(pi.MicroPiAgentID) {
		var discovered []pi.ModelSpec
		exe := ""
		if ov := s.loadAgentCmdOverrides()[pi.MicroPiAgentID]; ov != "" {
			cmd := firstCommandToken(ov)
			if p, err := registry.LookPathUser(cmd); err == nil && p != "" {
				exe = p
			}
		}
		if exe == "" {
			if _, p, err := registry.LookPathUserAny(pi.MicroPiExecutable, pi.MicroPiAgentID); err == nil && p != "" {
				exe = p
			}
		}
		if exe != "" {
			probeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if ms, err := pi.DiscoverModels(probeCtx, exe, ""); err == nil && len(ms) > 0 {
				discovered = ms
			}
			cancel()
		}
		if len(discovered) > 0 {
			defProv, defModel, defThinking := loadMicroPiDefaults()
			// Count how many providers expose each bare model ID so ambiguous IDs
			// (e.g. gemini-4-neon across google-ai-ultra / github-copilot / radius)
			// carry an explicit provider/model ID that `upi --mode rpc` accepts unambiguously.
			idCounts := make(map[string]int, len(discovered))
			for _, m := range discovered {
				idCounts[m.ID]++
			}
			var piModels []aoModelSpec
			defaultIdx := -1
			for _, m := range discovered {
				mid := m.ID
				label := firstNonEmpty(m.Name, m.ID)
				if idCounts[m.ID] > 1 && m.Provider != "" {
					mid = m.Provider + "/" + m.ID
					label = fmt.Sprintf("%s (%s)", label, m.Provider)
				}
				spec := aoModelSpec{
					ID:               mid,
					Agent:            pi.MicroPiAgentID,
					Label:            label,
					Provider:         m.Provider,
					ContextWindow:    m.ContextWindow,
					Reasoning:        m.Reasoning,
					ThinkingLevelMap: m.ThinkingLevelMap,
					Source:           "micropi-rpc",
				}
				if defModel != "" && strings.EqualFold(m.ID, defModel) && (defProv == "" || strings.EqualFold(m.Provider, defProv)) {
					if defThinking != "" {
						spec.DefaultEffort = defThinking
					}
					defaultIdx = len(piModels)
				}
				piModels = append(piModels, spec)
			}
			// Promote the user's configured µPi default model to index 0 so Orca picks it by default.
			if defaultIdx > 0 {
				defSpec := piModels[defaultIdx]
				copy(piModels[1:defaultIdx+1], piModels[0:defaultIdx])
				piModels[0] = defSpec
			}
			models = append(models, piModels...)
		} else {
			models = append(models, aoModelSpec{ID: "default", Agent: pi.MicroPiAgentID, Label: "µPi Default", Source: "structured-catalog"})
		}
	}
	for _, dialect := range acp.Dialects() {
		id := string(dialect.ID)
		if !want(id) && !(dialect.UpstreamAlias != "" && strings.ToLower(dialect.UpstreamAlias) == filter) {
			continue
		}
		quotaGroup := ""
		if dialect.ID == acp.AgentAntigravity {
			quotaGroup = string(acp.ClassifyAntigravityQuotaGroup("gemini-2.5-pro"))
		}
		models = append(models, aoModelSpec{
			ID:         id + ":default",
			Agent:      id,
			Label:      id + " (" + string(dialect.ModelCommandMode) + ")",
			QuotaGroup: quotaGroup,
			Source:     "acp-dialect",
		})
	}
	if s.d.agentRegistry != nil {
		for _, spec := range s.d.agentRegistry.List() {
			if !want(spec.ID) {
				continue
			}
			models = append(models, aoModelSpec{
				ID:     spec.ID + ":default",
				Agent:  spec.ID,
				Label:  spec.DisplayName,
				Source: "registry",
			})
		}
	}
	if len(models) == 0 {
		models = make([]aoModelSpec, 0)
	}
	for i := range models {
		if models[i].Efforts == nil {
			models[i].Efforts = aoModelEffortsFromThinkingMap(models[i].ThinkingLevelMap, models[i].Reasoning)
		}
	}
	return models
}

// loadMicroPiDefaults reads defaultProvider/defaultModel/defaultThinkingLevel
// from ~/.micropi/agent/settings.json (falling back to ~/.pi/agent/settings.json).
func loadMicroPiDefaults() (provider, model, thinking string) {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return "", "", ""
	}
	for _, rel := range []string{
		filepath.Join(".micropi", "agent", "settings.json"),
		filepath.Join(".pi", "agent", "settings.json"),
	} {
		raw, err := os.ReadFile(filepath.Join(home, rel))
		if err != nil {
			continue
		}
		var cfg struct {
			DefaultProvider      string `json:"defaultProvider"`
			DefaultModel         string `json:"defaultModel"`
			DefaultThinkingLevel string `json:"defaultThinkingLevel"`
		}
		if json.Unmarshal(raw, &cfg) == nil && (cfg.DefaultModel != "" || cfg.DefaultProvider != "") {
			return strings.TrimSpace(cfg.DefaultProvider), strings.TrimSpace(cfg.DefaultModel), strings.TrimSpace(cfg.DefaultThinkingLevel)
		}
	}
	return "", "", ""
}

// resolvePiModelAndProvider splits "provider/model" or resolves an unambiguous provider
// from the live µPi/Pi model catalog so `upi --mode rpc --provider <p> --model <m>`
// never exits with "Model X is ambiguous across providers".
func (s *agentsOrchState) resolvePiModelAndProvider(agent, rawModel string) (string, string) {
	m := strings.TrimSpace(rawModel)
	if m == "" || m == "default" {
		return "", ""
	}
	if prov, id, ok := strings.Cut(m, "/"); ok {
		return strings.TrimSpace(prov), strings.TrimSpace(id)
	}
	catalog := s.buildModelCatalog(agent)
	preferred := []string{"google-ai-ultra", "google", "openai", "anthropic", "github-copilot"}
	var matchedProviders []string
	for _, entry := range catalog {
		if entry.Provider == "" {
			continue
		}
		if entry.ID == m || strings.HasSuffix(entry.ID, "/"+m) {
			matchedProviders = append(matchedProviders, entry.Provider)
		}
	}
	if len(matchedProviders) == 1 {
		return matchedProviders[0], m
	}
	if len(matchedProviders) > 1 {
		for _, pref := range preferred {
			for _, got := range matchedProviders {
				if got == pref {
					return got, m
				}
			}
		}
		return matchedProviders[0], m
	}
	return "", m
}

func aoModelEffortsFromThinkingMap(tmap map[string]*string, reasoning bool) []aoOptionChoice {
	order := []struct {
		key   string
		label string
	}{
		{"minimal", "Minimal"},
		{"low", "Low"},
		{"medium", "Medium"},
		{"high", "High"},
		{"xhigh", "Extra High"},
		{"max", "Max"},
	}
	out := make([]aoOptionChoice, 0, len(order))
	if len(tmap) > 0 {
		for _, item := range order {
			if ptr, ok := tmap[item.key]; ok && ptr != nil && strings.TrimSpace(*ptr) != "" {
				out = append(out, aoOptionChoice{Value: item.key, Label: item.label})
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	if reasoning {
		return []aoOptionChoice{
			{Value: "low", Label: "Low"},
			{Value: "medium", Label: "Medium"},
			{Value: "high", Label: "High"},
		}
	}
	return out
}

func (s *agentsOrchState) commandsForAgent(agentID string) []map[string]any {
	cmds := []map[string]any{
		{"name": "compact", "description": "Compact conversation context"},
		{"name": "clear", "description": "Clear conversation view"},
		{"name": "status", "description": "Show session status"},
		{"name": "goal", "description": "Show or update thread goal"},
		{"name": "checkpoint", "description": "Create rewind checkpoint"},
		{"name": "rename", "description": "Rename conversation"},
	}
	aid := strings.ToLower(strings.TrimSpace(agentID))
	if aid == "pi" || aid == pi.MicroPiAgentID {
		cmds = append(cmds,
			map[string]any{"name": "model", "description": "Switch active model"},
			map[string]any{"name": "thinking", "description": "Set thinking/reasoning level"},
			map[string]any{"name": "session", "description": "Show or manage session"},
			map[string]any{"name": "fork", "description": "Fork current conversation"},
			map[string]any{"name": "rewind", "description": "Rewind conversation to a previous message"},
			map[string]any{"name": "tree", "description": "Navigate conversation branch tree"},
			map[string]any{"name": "reload", "description": "Reload extensions, skills, and prompts"},
		)
		return cmds
	}
	if d, ok := acp.LookupDialect(acp.AgentID(aid)); ok && len(d.WithheldCommands) > 0 {
		withheld := make(map[string]bool, len(d.WithheldCommands))
		for _, w := range d.WithheldCommands {
			withheld[strings.ToLower(w)] = true
		}
		filtered := make([]map[string]any, 0, len(cmds))
		for _, c := range cmds {
			if !withheld[c["name"].(string)] {
				filtered = append(filtered, c)
			}
		}
		if d.CompactCommand != "" {
			filtered = append(filtered, map[string]any{"name": strings.TrimPrefix(d.CompactCommand, "/"), "description": "Dialect compact command"})
		}
		return filtered
	}
	return cmds
}

func sortedMapKeys[V any](m map[string]V) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func aoAppendOp(meta *aoSessionMeta, kind, summary string) {
	meta.TurnSeq++
	meta.EarlierOperations = append(meta.EarlierOperations, aoOperationRecord{
		ID:        fmt.Sprintf("op-%d", meta.TurnSeq),
		Seq:       meta.TurnSeq,
		Kind:      kind,
		Summary:   summary,
		CreatedAt: nowISO(),
	})
	if len(meta.EarlierOperations) > aoMaxOperationsPerSes {
		meta.EarlierOperations = meta.EarlierOperations[len(meta.EarlierOperations)-aoMaxOperationsPerSes:]
	}
}

func aoExtractApprovalDecision(raw string) (contracts.ApprovalDecision, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "allow", "approve", "approved":
		return contracts.ApprovalAllow, nil
	case "", "deny", "denied", "reject", "rejected":
		return contracts.ApprovalDeny, nil
	default:
		return "", fmt.Errorf("%w: invalid approval decision %q", contracts.ErrInvalidParams, raw)
	}
}

func aoParseTaskStatus(raw string) (contracts.TaskStatus, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "pending":
		return contracts.TaskPending, nil
	case "ready":
		return contracts.TaskReady, nil
	case "dispatched":
		return contracts.TaskDispatched, nil
	case "completed", "done":
		return contracts.TaskCompleted, nil
	case "failed":
		return contracts.TaskFailed, nil
	case "blocked":
		return contracts.TaskBlocked, nil
	default:
		return "", fmt.Errorf("%w: unknown task status %q", contracts.ErrInvalidParams, raw)
	}
}

func aoReadChunkUTF8(data []byte, offset, limit int) (string, int, bool) {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(data) {
		return "", len(data), true
	}
	if limit <= 0 {
		limit = 64 * 1024
	}
	end := min(offset+limit, len(data))
	for end > offset && end < len(data) && !utf8.RuneStart(data[end]) {
		end--
	}
	if end == offset {
		end = min(offset+limit, len(data))
	}
	return string(data[offset:end]), end, end >= len(data)
}

func aoDecodeBytes(dataBase64, text string) ([]byte, error) {
	if dataBase64 != "" {
		b, err := base64.StdEncoding.DecodeString(dataBase64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid base64 payload: %v", contracts.ErrInvalidParams, err)
		}
		return b, nil
	}
	return []byte(text), nil
}

// ============================================================================
// 1. agent (7 methods)
// ============================================================================

func (d *Daemon) registerAgentNamespace(r *rpc.Router, st *agentsOrchState) {
	r.Register("agent.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var providers []registry.ProviderSpec
		if d.agentRegistry != nil {
			providers = d.agentRegistry.List()
		}
		dialects := make([]map[string]any, 0, len(acp.AllAgentIDs()))
		for _, dl := range acp.Dialects() {
			dialects = append(dialects, aoACPDialectSummary(dl))
		}
		return map[string]any{
			"providers":         providers,
			"count":             len(providers),
			"acpDialects":       dialects,
			"acpDialectCount":   len(dialects),
			"structuredDrivers": aoStructuredDrivers(),
		}, nil
	})

	r.Register("agent.show", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string `json:"id"`
			Agent      string `json:"agent"`
			ProviderID string `json:"providerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := firstNonEmpty(p.ID, p.Agent, p.ProviderID)
		if id == "" {
			return nil, fmt.Errorf("%w: id is required", contracts.ErrInvalidParams)
		}
		if d.agentRegistry != nil {
			if spec, ok := d.agentRegistry.Get(id); ok {
				return spec, nil
			}
		}
		if dl, ok := acp.LookupDialect(acp.AgentID(strings.ToLower(id))); ok {
			return aoACPDialectSummary(dl), nil
		}
		for _, drv := range aoStructuredDrivers() {
			if drv["id"] == strings.ToLower(id) {
				return drv, nil
			}
		}
		return nil, fmt.Errorf("%w: unknown provider %q", contracts.ErrInvalidParams, id)
	})

	r.Register("agent.launch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ProviderID string            `json:"providerId"`
			Agent      string            `json:"agent"`
			SessionID  string            `json:"sessionId"`
			PaneKey    string            `json:"paneKey"`
			WorktreeID string            `json:"worktreeId"`
			Worktree   string            `json:"worktree"`
			On         string            `json:"on"`
			Name       string            `json:"name"`
			Run        string            `json:"run"`
			RunID      string            `json:"runId"`
			From       string            `json:"from"`
			CWD        string            `json:"cwd"`
			Shell      string            `json:"shell"`
			Command    string            `json:"command"`
			Args       []string          `json:"args"`
			Env        map[string]string `json:"env"`
			Model      string            `json:"model"`
			ExtraArgs  []string          `json:"extraArgs"`
			Cols       uint16            `json:"cols"`
			Rows       uint16            `json:"rows"`
			UseRealPTY bool              `json:"useRealPTY"`
			DryRun     bool              `json:"dryRun"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		provider := firstNonEmpty(p.ProviderID, p.Agent)
		sid := p.SessionID
		if sid == "" {
			sid = st.nextID("agent")
		}
		wtID := firstNonEmpty(p.WorktreeID, p.Worktree)
		runID := firstNonEmpty(p.RunID, p.Run)
		mergedArgs := append([]string(nil), p.Args...)
		mergedArgs = append(mergedArgs, p.ExtraArgs...)

		var (
			rec aoLaunchRecord
			err error
		)
		if p.Command != "" || p.Shell != "" {
			cols, rows := p.Cols, p.Rows
			if cols == 0 {
				cols = aoDefaultCols
			}
			if rows == 0 {
				rows = aoDefaultRows
			}
			rec = aoLaunchRecord{
				LaunchID:   st.nextID("launch"),
				ProviderID: firstNonEmpty(strings.ToLower(provider), "custom"),
				Kind:       "command",
				SessionID:  sid,
				PaneKey:    p.PaneKey,
				WorktreeID: wtID,
				Binary:     firstNonEmpty(p.Command, p.Shell),
				Args:       mergedArgs,
				Cols:       cols,
				Rows:       rows,
				LaunchedAt: nowISO(),
			}
		} else {
			rec, err = st.resolveLaunch(provider, sid, p.PaneKey, wtID, p.Model, mergedArgs, p.Cols, p.Rows)
			if err != nil {
				return nil, err
			}
		}
		rec.Name = p.Name
		rec.RunID = runID
		rec.From = p.From
		rec.On = p.On
		rec.CWD = p.CWD
		rec.Shell = p.Shell
		rec.Command = p.Command
		rec.UseRealPTY = p.UseRealPTY
		if len(p.Env) > 0 {
			rec.Env = p.Env
			rec.EnvKeys = sortedMapKeys(p.Env)
		}
		if !p.DryRun {
			if err := st.spawnPTYForLaunch(ctx, &rec); err != nil {
				return nil, err
			}
		}
		cp := rec
		st.mu.Lock()
		st.launches[rec.LaunchID] = &cp
		st.launches[rec.SessionID] = &cp
		st.mu.Unlock()
		st.publish("agent.launched", cp)
		return cp, nil
	})

	r.Register("agent.launchReplay", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			LaunchID   string `json:"launchId"`
			SessionID  string `json:"sessionId"`
			ReplayLast bool   `json:"replayLast"`
			Spawn      bool   `json:"spawn"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		var orig *aoLaunchRecord
		switch {
		case p.LaunchID != "":
			orig = st.launches[p.LaunchID]
		case p.SessionID != "":
			orig = st.launches[p.SessionID]
		case p.ReplayLast:
			for _, rec := range st.launches {
				if orig == nil || rec.LaunchedAt > orig.LaunchedAt {
					orig = rec
				}
			}
		}
		if orig == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: launch record not found", contracts.ErrInvalidState)
		}
		orig.ReplayCount++
		cp := *orig
		st.mu.Unlock()
		if p.Spawn {
			if err := st.spawnPTYForLaunch(ctx, &cp); err != nil {
				return nil, err
			}
		}
		return map[string]any{"replayed": true, "launch": cp}, nil
	})

	r.Register("agent.send", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID            string `json:"id"`
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			Data          string `json:"data"`
			Text          string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		if sid == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		payload := p.Data
		if payload == "" {
			payload = p.Text
		}
		if d.ptyMux == nil {
			return nil, contracts.ErrUnavailable
		}
		inc := st.lookupIncarnation(sid, p.IncarnationID)
		if err := d.ptyMux.Write(sid, inc, []byte(payload)); err != nil {
			return nil, err
		}
		if d.journal != nil {
			_, _ = d.journal.AppendEvent(ctx, chat.JournalEvent{
				SessionID: sid,
				Role:      chat.RoleUser,
				Kind:      chat.EventMessage,
				Content:   payload,
			})
		}
		return map[string]any{"ok": true, "sessionId": sid, "incarnationId": inc, "bytes": len(payload)}, nil
	})

	r.Register("agent.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID            string `json:"id"`
			SessionID     string `json:"sessionId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
			AfterSeq      uint64 `json:"afterSeq"`
			TimeoutMs     int    `json:"timeoutMs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		if sid == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		var status any
		if d.agentStatus != nil {
			pk := firstNonEmpty(p.PaneKey, sid)
			if e, ok := d.agentStatus.Get(pk); ok {
				status = e
			}
		}
		if d.ptyMux == nil {
			return nil, contracts.ErrUnavailable
		}
		inc := st.lookupIncarnation(sid, p.IncarnationID)
		readCtx := ctx
		var cancel context.CancelFunc
		if p.TimeoutMs > 0 {
			readCtx, cancel = context.WithTimeout(ctx, time.Duration(min(p.TimeoutMs, aoMaxWaitMs))*time.Millisecond)
		} else {
			readCtx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
		}
		defer cancel()
		frame, err := d.ptyMux.NextFrame(readCtx, sid, inc, p.AfterSeq)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				return map[string]any{
					"sessionId":     sid,
					"incarnationId": inc,
					"seq":           p.AfterSeq,
					"data":          "",
					"timedOut":      true,
					"status":        status,
				}, nil
			}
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
			"status":        status,
		}, nil
	})

	r.Register("agent.wait", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RequestID string   `json:"requestId"`
			SessionID string   `json:"sessionId"`
			PaneKey   string   `json:"paneKey"`
			States    []string `json:"states"`
			TimeoutMs int      `json:"timeoutMs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		pk := firstNonEmpty(p.PaneKey, p.SessionID, p.RequestID)
		if pk == "" {
			return nil, fmt.Errorf("%w: paneKey or sessionId is required", contracts.ErrInvalidParams)
		}
		targets := map[registry.AgentState]bool{
			registry.AgentStateIdle:       true,
			registry.AgentStateWaiting:    true,
			registry.AgentStatePermission: true,
			registry.AgentStateExited:     true,
		}
		if len(p.States) > 0 {
			targets = make(map[registry.AgentState]bool, len(p.States))
			for _, s := range p.States {
				targets[registry.AgentState(strings.ToLower(strings.TrimSpace(s)))] = true
			}
		}
		if d.agentStatus == nil {
			return nil, contracts.ErrUnavailable
		}
		if e, ok := d.agentStatus.Get(pk); ok && targets[e.State] {
			return map[string]any{"matched": true, "entry": e}, nil
		}
		waitMs := p.TimeoutMs
		if waitMs <= 0 {
			waitMs = aoDefaultWaitMs
		}
		if waitMs > aoMaxWaitMs {
			waitMs = aoMaxWaitMs
		}
		ch, unsub := d.agentStatus.Subscribe(16)
		defer unsub()
		timer := time.NewTimer(time.Duration(waitMs) * time.Millisecond)
		defer timer.Stop()
		for {
			select {
			case ev := <-ch:
				if ev.PaneKey != pk {
					continue
				}
				if ev.Kind == registry.StatusEventTombstoned && targets[registry.AgentStateExited] {
					return map[string]any{"matched": true, "tombstone": ev.Tombstone}, nil
				}
				if ev.Entry != nil && targets[ev.Entry.State] {
					return map[string]any{"matched": true, "entry": ev.Entry}, nil
				}
			case <-timer.C:
				var cur any
				if e, ok := d.agentStatus.Get(pk); ok {
					cur = e
				}
				return map[string]any{"matched": false, "timedOut": true, "entry": cur}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	})
}

// ============================================================================
// 2. agentActivity (5 methods)
// ============================================================================

func (d *Daemon) registerAgentActivityNamespace(r *rpc.Router, st *agentsOrchState) {
	r.Register("agentActivity.marks", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var entries []registry.StatusEntry
		if d.agentStatus != nil {
			entries = d.agentStatus.ListAll()
		}
		st.mu.Lock()
		marks := make([]aoActivityMark, 0, len(st.activityMarks))
		for _, m := range st.activityMarks {
			marks = append(marks, *m)
		}
		st.mu.Unlock()
		sort.Slice(marks, func(i, j int) bool { return marks[i].PaneKey < marks[j].PaneKey })
		return map[string]any{"entries": entries, "marks": marks}, nil
	})

	r.Register("agentActivity.mark", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PaneKey       string            `json:"paneKey"`
			ProviderID    string            `json:"providerId"`
			State         string            `json:"state"`
			Revision      uint64            `json:"revision"`
			IncarnationID uint64            `json:"incarnationId"`
			WorktreeID    string            `json:"worktreeId"`
			PTYID         string            `json:"ptyId"`
			Attention     bool              `json:"attention"`
			Label         string            `json:"label"`
			Facts         map[string]string `json:"facts"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PaneKey) == "" {
			return nil, fmt.Errorf("%w: paneKey is required", contracts.ErrInvalidParams)
		}
		var entry registry.StatusEntry
		var applied bool
		if d.agentStatus != nil {
			var err error
			entry, applied, err = d.agentStatus.Apply(registry.StatusUpdate{
				PaneKey:       p.PaneKey,
				ProviderID:    p.ProviderID,
				State:         registry.AgentState(p.State),
				Revision:      p.Revision,
				IncarnationID: p.IncarnationID,
				PTYID:         p.PTYID,
				WorktreeID:    p.WorktreeID,
				Facts:         p.Facts,
			})
			if err != nil {
				return nil, err
			}
		}
		mark := aoActivityMark{
			PaneKey:   p.PaneKey,
			Read:      false,
			Attention: p.Attention,
			Label:     p.Label,
			UpdatedAt: nowISO(),
		}
		st.mu.Lock()
		cp := mark
		st.activityMarks[p.PaneKey] = &cp
		snapshot := cloneActivityMarksLocked(st.activityMarks)
		st.mu.Unlock()
		if err := st.persistKV(ctx, aoKVActivity, snapshot); err != nil {
			return nil, err
		}
		st.publish("agentActivity.updated", mark)
		return map[string]any{"applied": applied, "entry": entry, "mark": mark}, nil
	})

	r.Register("agentActivity.clear", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PaneKey        string `json:"paneKey"`
			IncarnationID  uint64 `json:"incarnationId"`
			Reason         string `json:"reason"`
			PreserveResume bool   `json:"preserveResume"`
			EndedByUser    bool   `json:"endedByUser"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PaneKey) == "" {
			return nil, fmt.Errorf("%w: paneKey is required", contracts.ErrInvalidParams)
		}
		reason := registry.TombstoneExplicitClear
		if p.Reason == string(registry.TombstonePaneExit) {
			reason = registry.TombstonePaneExit
		} else if p.Reason == string(registry.TombstoneDeadTerminalSweep) {
			reason = registry.TombstoneDeadTerminalSweep
		}
		var tomb registry.Tombstone
		if d.agentStatus != nil {
			var err error
			tomb, err = d.agentStatus.Clear(p.PaneKey, p.IncarnationID, reason, p.PreserveResume, p.EndedByUser)
			if err != nil {
				return nil, err
			}
		}
		st.mu.Lock()
		delete(st.activityMarks, p.PaneKey)
		snapshot := cloneActivityMarksLocked(st.activityMarks)
		st.mu.Unlock()
		if err := st.persistKV(ctx, aoKVActivity, snapshot); err != nil {
			return nil, err
		}
		st.publish("agentActivity.cleared", map[string]any{"paneKey": p.PaneKey, "tombstone": tomb})
		return map[string]any{"ok": true, "paneKey": p.PaneKey, "tombstone": tomb}, nil
	})

	r.Register("agentActivity.setRead", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PaneKey  string   `json:"paneKey"`
			PaneKeys []string `json:"paneKeys"`
			Read     bool     `json:"read"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		keys := append([]string(nil), p.PaneKeys...)
		if p.PaneKey != "" {
			keys = append(keys, p.PaneKey)
		}
		if len(keys) == 0 {
			return nil, fmt.Errorf("%w: paneKey or paneKeys is required", contracts.ErrInvalidParams)
		}
		ts := nowISO()
		st.mu.Lock()
		for _, k := range keys {
			m := st.activityMarks[k]
			if m == nil {
				m = &aoActivityMark{PaneKey: k}
				st.activityMarks[k] = m
			}
			m.Read = p.Read
			if p.Read {
				m.Attention = false
			}
			m.UpdatedAt = ts
		}
		snapshot := cloneActivityMarksLocked(st.activityMarks)
		st.mu.Unlock()
		if err := st.persistKV(ctx, aoKVActivity, snapshot); err != nil {
			return nil, err
		}
		st.publish("agentActivity.read", map[string]any{"paneKeys": keys, "read": p.Read})
		return map[string]any{"ok": true, "paneKeys": keys, "read": p.Read}, nil
	})

	r.Register("agentActivity.orchestration", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var conv string
		var epoch uint64
		if d.orchestrator != nil {
			conv = d.orchestrator.Convergence().String()
			epoch = d.orchestrator.LastDispatchedEpoch()
		}
		openApprovals := 0
		if d.approvalBook != nil {
			openApprovals = d.approvalBook.OpenCount()
		}
		var statuses []registry.StatusEntry
		if d.agentStatus != nil {
			statuses = d.agentStatus.ListAll()
		}
		st.mu.Lock()
		activeRuns := 0
		for _, run := range st.orch.Runs {
			if run.Status == "active" {
				activeRuns++
			}
		}
		activeWorkers := 0
		for _, w := range st.orch.Workers {
			if w.Status == "running" {
				activeWorkers++
			}
		}
		taskCount := len(st.orch.Tasks)
		st.mu.Unlock()
		return map[string]any{
			"convergence":         conv,
			"lastDispatchedEpoch": epoch,
			"openApprovals":       openApprovals,
			"activeRuns":          activeRuns,
			"activeWorkers":       activeWorkers,
			"taskCount":           taskCount,
			"agentEntries":        statuses,
		}, nil
	})
}

func cloneActivityMarksLocked(in map[string]*aoActivityMark) map[string]aoActivityMark {
	out := make(map[string]aoActivityMark, len(in))
	for k, v := range in {
		if v != nil {
			out[k] = *v
		}
	}
	return out
}

func cloneConsent(c aoCliUpdateConsent) aoCliUpdateConsent {
	cp := c
	if c.Agents != nil {
		cp.Agents = make(map[string]string, len(c.Agents))
		for k, v := range c.Agents {
			cp.Agents[k] = v
		}
	}
	return cp
}

// ============================================================================
// 3. agentHooks (3 methods)
// ============================================================================

func (d *Daemon) registerAgentHooksNamespace(r *rpc.Router, st *agentsOrchState) {
	r.Register("agentHooks.status", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ClaudeVersion     string `json:"claudeVersion"`
			HomeDir           string `json:"homeDir"`
			ConfigDir         string `json:"configDir"`
			DefaultHome       string `json:"defaultHome"`
			ScriptDir         string `json:"scriptDir"`
			EndpointURL       string `json:"endpointUrl"`
			Install           bool   `json:"install"`
			Uninstall         bool   `json:"uninstall"`
			RefuseDefaultHome *bool  `json:"refuseDefaultHome"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		hookBaseURL := d.HookBaseURL()
		enabled := d.HookServer() != nil
		endpoint := firstNonEmpty(p.EndpointURL, hookBaseURL)
		cfgDir := firstNonEmpty(p.ConfigDir, p.HomeDir)

		claudePlan := claude.BuildManagedHookPlan(p.ClaudeVersion)
		claudePlan.EndpointURL = endpoint
		claudePlan.DefaultHomeDir = p.DefaultHome
		claudePlan.RefuseDefaultHome = true
		if p.RefuseDefaultHome != nil {
			claudePlan.RefuseDefaultHome = *p.RefuseDefaultHome
		}

		var (
			installed     bool
			uninstalled   bool
			installResult *claude.InstalledHookResult
		)
		if p.Install {
			if cfgDir == "" {
				return nil, fmt.Errorf("%w: configDir or homeDir is required when install=true", contracts.ErrInvalidParams)
			}
			res, err := claude.InstallManagedHooks(cfgDir, claudePlan)
			if err != nil {
				return nil, err
			}
			installed = true
			installResult = &res
		}
		if p.Uninstall {
			if cfgDir == "" {
				return nil, fmt.Errorf("%w: configDir or homeDir is required when uninstall=true", contracts.ErrInvalidParams)
			}
			if err := claude.UninstallManagedHooks(cfgDir); err != nil {
				return nil, err
			}
			uninstalled = true
		}

		providerHooks := make([]map[string]any, 0)
		if d.agentRegistry != nil {
			for _, spec := range d.agentRegistry.List() {
				entry := map[string]any{
					"providerId":   spec.ID,
					"hookProtocol": string(spec.HookProtocol),
					"events":       spec.Hook.Events,
				}
				if cfgDir != "" && spec.HookProtocol != registry.HookProtocolNone {
					if plan, err := d.agentRegistry.PlanHookInstall(spec.ID, cfgDir, p.ScriptDir, endpoint); err == nil {
						entry["configPath"] = plan.ConfigPath
						entry["scriptPath"] = plan.ScriptPath
					}
				}
				providerHooks = append(providerHooks, entry)
			}
		}
		openApprovals := 0
		if d.approvalBook != nil {
			openApprovals = d.approvalBook.OpenCount()
		}
		statuses := make([]registry.StatusEntry, 0)
		if d.agentStatus != nil {
			statuses = d.agentStatus.ListAll()
		}
		resp := map[string]any{
			"enabled":       enabled,
			"hookBaseUrl":   hookBaseURL,
			"statuses":      statuses,
			"providers":     providerHooks,
			"openApprovals": openApprovals,
			"claude": map[string]any{
				"version":               claude.ParseCLIVersion(p.ClaudeVersion),
				"installCount":          len(claudePlan.Install),
				"retireCount":           len(claudePlan.Retire),
				"statusLine":            claudePlan.StatusLine,
				"permissionHoldMs":      claude.PermissionHoldBudgetMs,
				"permissionTimeoutSec":  claude.PermissionHookTimeoutSeconds,
				"preToolUseTimeoutSec":  claude.PreToolUseHookTimeoutSeconds,
				"managedHookTimeoutSec": claude.ManagedHookTimeoutSeconds,
			},
		}
		if installed {
			resp["installed"] = true
			resp["installResult"] = installResult
		}
		if uninstalled {
			resp["uninstalled"] = true
		}
		return resp, nil
	})

	r.Register("agentHooks.getClaudeSideloadPolicy", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ConfigDir     string `json:"configDir"`
			DefaultHome   string `json:"defaultHome"`
			ClaudeVersion string `json:"claudeVersion"`
			Mode          string `json:"mode"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		pol := st.sideloadPolicy
		st.mu.Unlock()
		if p.Mode != "" {
			switch strings.ToLower(p.Mode) {
			case "allow", "warn", "deny":
				pol.Mode = strings.ToLower(p.Mode)
				pol.UpdatedAt = nowISO()
				st.mu.Lock()
				st.sideloadPolicy = pol
				st.mu.Unlock()
				if err := st.persistKV(ctx, aoKVSideload, pol); err != nil {
					return nil, err
				}
			default:
				return nil, fmt.Errorf("%w: invalid sideload mode %q", contracts.ErrInvalidParams, p.Mode)
			}
		}
		defaultHomeRefused := false
		defaultHomeReason := ""
		if p.ConfigDir != "" && p.DefaultHome != "" {
			if err := claude.RefuseProfileAtDefaultHome(p.ConfigDir, p.DefaultHome); err != nil {
				defaultHomeRefused = true
				defaultHomeReason = err.Error()
			}
		}
		plan := claude.BuildManagedHookPlan(p.ClaudeVersion)
		return map[string]any{
			"policy":                 pol,
			"defaultHomeRefused":     defaultHomeRefused,
			"defaultHomeRefusalNote": defaultHomeReason,
			"knowsStatusLine":        claude.KnowsStatusLine(p.ClaudeVersion),
			"installEvents":          len(plan.Install),
			"disallowedReadOnly":     claude.LookAroundDisallowedTools,
			"holdBudgetMs":           claude.PermissionHoldBudgetMs,
		}, nil
	})

	r.Register("agentHooks.prepareCodexForWslPane", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PaneKey     string `json:"paneKey"`
			WSLDistro   string `json:"wslDistro"`
			CodexHome   string `json:"codexHome"`
			ProjectPath string `json:"projectPath"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.PaneKey) == "" {
			return nil, fmt.Errorf("%w: paneKey is required", contracts.ErrInvalidParams)
		}
		resp := map[string]any{
			"prepared":            true,
			"paneKey":             p.PaneKey,
			"wslDistro":           p.WSLDistro,
			"readOnlyArgs":        codex.BuildReadOnlyAppServerArgs(),
			"disablePluginsArgs":  codex.BuildDisablePluginsArgs(),
			"probeArgs":           codex.BuildShortLivedProbeAppServerArgs(),
			"trustVerified":       false,
		}
		if p.CodexHome != "" {
			resp["configPath"] = codex.ConfigPath(p.CodexHome)
			if p.ProjectPath != "" {
				lvl, found, err := codex.NewTrustStore(nil).GetProjectTrust(p.CodexHome, p.ProjectPath)
				if err != nil {
					return nil, err
				}
				resp["trustVerified"] = found
				if found {
					resp["trustLevel"] = string(lvl)
				}
			}
		}
		return resp, nil
	})
}

// ============================================================================
// 4. agentTeams (2 methods)
// ============================================================================

func (d *Daemon) registerAgentTeamsNamespace(r *rpc.Router, st *agentsOrchState) {
	r.Register("agentTeams.prepareLaunch", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TeamID     string `json:"teamId"`
			WorktreeID string `json:"worktreeId"`
			Members    []struct {
				ProviderID string   `json:"providerId"`
				Agent      string   `json:"agent"`
				SessionID  string   `json:"sessionId"`
				PaneKey    string   `json:"paneKey"`
				Model      string   `json:"model"`
				ExtraArgs  []string `json:"extraArgs"`
				Cols       uint16   `json:"cols"`
				Rows       uint16   `json:"rows"`
			} `json:"members"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if len(p.Members) == 0 {
			return nil, fmt.Errorf("%w: members must be non-empty", contracts.ErrInvalidParams)
		}
		teamID := p.TeamID
		if teamID == "" {
			teamID = st.nextID("team")
		}
		records := make([]aoLaunchRecord, 0, len(p.Members))
		for i, m := range p.Members {
			provider := firstNonEmpty(m.ProviderID, m.Agent)
			sid := m.SessionID
			if sid == "" {
				sid = fmt.Sprintf("%s-m%d", teamID, i+1)
			}
			pk := m.PaneKey
			if pk == "" {
				pk = sid
			}
			rec, err := st.resolveLaunch(provider, sid, pk, p.WorktreeID, m.Model, m.ExtraArgs, m.Cols, m.Rows)
			if err != nil {
				return nil, fmt.Errorf("team member %d (%s): %w", i, provider, err)
			}
			rec.Meta = map[string]string{"teamId": teamID}
			records = append(records, rec)
		}
		plan := aoTeamPlan{
			TeamID:    teamID,
			Worktree:  p.WorktreeID,
			Members:   records,
			CreatedAt: nowISO(),
		}
		st.mu.Lock()
		cp := plan
		st.teamPlans[teamID] = &cp
		st.mu.Unlock()
		st.publish("agentTeams.prepared", cp)
		return cp, nil
	})

	r.Register("agentTeams.tmuxCompat", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		tmuxPath, err := registry.LookPathUser("tmux")
		available := err == nil && tmuxPath != ""
		version := ""
		if available {
			probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			out, cmdErr := exec.CommandContext(probeCtx, tmuxPath, "-V").Output()
			if cmdErr == nil {
				version = strings.TrimSpace(string(out))
			}
		}
		return map[string]any{
			"available":        available,
			"path":             tmuxPath,
			"version":          version,
			"fallbackStrategy": "pane-multiplexer",
			"supportsSplit":    available,
		}, nil
	})
}

// ============================================================================
// 5. agentCliUpdate (9 methods)
// ============================================================================

func (d *Daemon) registerAgentCliUpdateNamespace(r *rpc.Router, st *agentsOrchState) {
	r.Register("agentCliUpdate.consentGet", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		consent := cloneConsent(st.cliConsent)
		st.mu.Unlock()
		return consent, nil
	})

	r.Register("agentCliUpdate.consentSet", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Mode   string            `json:"mode"`
			Agents map[string]string `json:"agents"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		mode := strings.ToLower(strings.TrimSpace(p.Mode))
		switch mode {
		case "ask", "allow", "deny":
		default:
			return nil, fmt.Errorf("%w: consent mode must be ask, allow, or deny", contracts.ErrInvalidParams)
		}
		agents := make(map[string]string, len(p.Agents))
		for k, v := range p.Agents {
			norm := strings.ToLower(strings.TrimSpace(v))
			if norm != "ask" && norm != "allow" && norm != "deny" {
				return nil, fmt.Errorf("%w: invalid per-agent consent %q for %q", contracts.ErrInvalidParams, v, k)
			}
			agents[strings.ToLower(strings.TrimSpace(k))] = norm
		}
		consent := aoCliUpdateConsent{
			Mode:      mode,
			Agents:    agents,
			UpdatedAt: nowISO(),
		}
		st.mu.Lock()
		st.cliConsent = consent
		st.mu.Unlock()
		if err := st.persistKV(ctx, aoKVConsent, consent); err != nil {
			return nil, err
		}
		st.publish("agentCliUpdate.consent", consent)
		return consent, nil
	})

	r.Register("agentCliUpdate.check", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agents []string `json:"agents"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		all := st.detectAllAgents()
		if len(p.Agents) > 0 {
			want := make(map[string]bool, len(p.Agents))
			for _, a := range p.Agents {
				want[strings.ToLower(strings.TrimSpace(a))] = true
			}
			filtered := make([]aoAgentDetection, 0)
			for _, det := range all {
				if want[strings.ToLower(det.ID)] {
					filtered = append(filtered, det)
				}
			}
			all = filtered
		}
		updates := make([]map[string]any, 0)
		channelLags := make([]map[string]any, 0)
		current := aoDetectedAgentIDs(all)
		return map[string]any{
			"checkedAt":   nowISO(),
			"updates":     updates,
			"current":     current,
			"channelLags": channelLags,
		}, nil
	})

	buildPlan := func(requested []string) map[string]any {
		dets := st.detectAllAgents()
		st.mu.Lock()
		consent := st.cliConsent
		st.mu.Unlock()
		want := map[string]bool{}
		for _, a := range requested {
			want[strings.ToLower(strings.TrimSpace(a))] = true
		}
		var allowed, blocked, missing []string
		for _, det := range dets {
			if len(want) > 0 && !want[strings.ToLower(det.ID)] {
				continue
			}
			if !det.Found {
				missing = append(missing, det.ID)
				continue
			}
			eff := consent.Mode
			if override, ok := consent.Agents[strings.ToLower(det.ID)]; ok {
				eff = override
			}
			if eff == "allow" {
				allowed = append(allowed, det.ID)
			} else {
				blocked = append(blocked, det.ID)
			}
		}
		return map[string]any{
			"consentMode":      consent.Mode,
			"allowed":          allowed,
			"blockedByConsent": blocked,
			"missing":          missing,
			"generatedAt":      nowISO(),
		}
	}

	executeReceipts := func(ctx context.Context, requested []string, enforceConsent bool) (aoCliUpdateRunResult, error) {
		started := nowISO()
		dets := st.detectAllAgents()
		st.mu.Lock()
		consent := st.cliConsent
		st.mu.Unlock()
		if enforceConsent && consent.Mode == "deny" && len(requested) == 0 {
			return aoCliUpdateRunResult{}, fmt.Errorf("%w: agent CLI updates denied by consent policy", contracts.ErrUnauthorized)
		}
		want := map[string]bool{}
		for _, a := range requested {
			want[strings.ToLower(strings.TrimSpace(a))] = true
		}
		receipts := make([]aoCliUpdateReceipt, 0)
		for _, det := range dets {
			if len(want) > 0 && !want[strings.ToLower(det.ID)] {
				continue
			}
			eff := consent.Mode
			if override, ok := consent.Agents[strings.ToLower(det.ID)]; ok {
				eff = override
			}
			rc := aoCliUpdateReceipt{
				ReceiptID: st.nextID("cliupd"),
				Agent:     det.ID,
				CreatedAt: nowISO(),
			}
			switch {
			case !det.Found:
				rc.Status = "not_installed"
				rc.Detail = "binary not found on PATH"
			case enforceConsent && eff == "deny":
				rc.Status = "denied_consent"
				rc.Detail = "blocked by consent policy"
			default:
				rc.Status = "skipped_offline"
				rc.Detail = "offline daemon does not execute external package updates"
			}
			receipts = append(receipts, rc)
		}
		res := aoCliUpdateRunResult{
			RunID:      st.nextID("cliupdrun"),
			Status:     "completed",
			Receipts:   receipts,
			StartedAt:  started,
			FinishedAt: nowISO(),
		}
		st.mu.Lock()
		cp := res
		st.cliLastResult = &cp
		st.cliReceipts = append(st.cliReceipts, receipts...)
		if len(st.cliReceipts) > aoMaxReceiptHistory {
			st.cliReceipts = st.cliReceipts[len(st.cliReceipts)-aoMaxReceiptHistory:]
		}
		savedReceipts := slices.Clone(st.cliReceipts)
		st.mu.Unlock()
		if err := st.persistKV(ctx, aoKVReceipts, savedReceipts); err != nil {
			return res, err
		}
		if err := st.persistKV(ctx, aoKVLastResult, res); err != nil {
			return res, err
		}
		st.publish("agentCliUpdate.completed", res)
		return res, nil
	}

	r.Register("agentCliUpdate.run", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agent  string   `json:"agent"`
			Agents []string `json:"agents"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		req := append([]string(nil), p.Agents...)
		if p.Agent != "" {
			req = append(req, p.Agent)
		}
		st.mu.Lock()
		mode := st.cliConsent.Mode
		if len(req) == 1 {
			if ov, ok := st.cliConsent.Agents[strings.ToLower(strings.TrimSpace(req[0]))]; ok {
				mode = ov
			}
		}
		st.mu.Unlock()
		if mode == "deny" {
			return nil, fmt.Errorf("%w: agent CLI update denied by consent policy", contracts.ErrUnauthorized)
		}
		return executeReceipts(ctx, req, true)
	})

	r.Register("agentCliUpdate.autoPlan", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agents []string `json:"agents"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return buildPlan(p.Agents), nil
	})

	r.Register("agentCliUpdate.autoRun", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agents []string `json:"agents"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return executeReceipts(ctx, p.Agents, true)
	})

	r.Register("agentCliUpdate.autoResult", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		res := st.cliLastResult
		st.mu.Unlock()
		if res == nil {
			return map[string]any{"result": nil}, nil
		}
		return map[string]any{"result": *res}, nil
	})

	r.Register("agentCliUpdate.autoReceipts", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := slices.Clone(st.cliReceipts)
		st.mu.Unlock()
		if out == nil {
			out = []aoCliUpdateReceipt{}
		}
		return map[string]any{"receipts": out, "count": len(out)}, nil
	})

	r.Register("agentCliUpdate.subscribe", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		sub := st.recordSubscription("agentCliUpdate", "")
		st.mu.Lock()
		consent := cloneConsent(st.cliConsent)
		st.mu.Unlock()
		return map[string]any{"subscriptionId": sub.ID, "consent": consent}, nil
	})
}

// ============================================================================
// 6. preflight (7 methods)
// ============================================================================

func (d *Daemon) registerPreflightNamespace(r *rpc.Router, st *agentsOrchState) {
	r.Register("preflight.check", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Force bool `json:"force"`
		}
		if len(params) > 0 {
			_ = decodeParams(params, &p)
		}
		allAgents := st.detectAllAgents()
		_, gitErr := registry.LookPathUser("git")

		var ghStatus map[string]any
		var glabStatus map[string]any
		if d.cfg.DisableCLITokenFallback {
			_, ghErr := registry.LookPathUser("gh")
			_, glabErr := registry.LookPathUser("glab")
			ghStatus = map[string]any{"installed": ghErr == nil, "authenticated": false}
			glabStatus = map[string]any{"installed": glabErr == nil, "authenticated": false}
		} else {
			ghRes := probeGHCLIAuth(ctx, p.Force)
			glabRes := probeGlabCLIAuth(ctx, p.Force)
			ghStatus = map[string]any{"installed": ghRes.Installed, "authenticated": ghRes.Authenticated}
			glabStatus = map[string]any{"installed": glabRes.Installed, "authenticated": glabRes.Authenticated}
		}

		return map[string]any{
			"git":                  map[string]any{"installed": gitErr == nil},
			"gh":                   ghStatus,
			"glab":                 glabStatus,
			"bitbucket":            map[string]any{"configured": false, "authenticated": false, "account": nil},
			"azureDevOps":          map[string]any{"configured": false, "authenticated": false, "account": nil, "baseUrl": nil, "tokenConfigured": false},
			"gitea":                map[string]any{"configured": false, "authenticated": false, "account": nil, "baseUrl": nil, "tokenConfigured": false},
			"health":               d.Health(),
			"agents":               allAgents,
			"acpDialectCount":      len(acp.AllAgentIDs()),
			"structuredDrivers":    []string{"claude", "codex", "pi", pi.MicroPiAgentID},
			"approvalHoldBudgetMs": approvals.HoldBudgetMs,
		}, nil
	})

	r.Register("preflight.detectAgents", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return aoDetectedAgentIDs(st.detectAllAgents()), nil
	})

	r.Register("preflight.installedAgents", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		all := st.detectAllAgents()
		allFound := make([]aoAgentDetection, 0)
		for _, det := range all {
			if det.Found {
				allFound = append(allFound, det)
			}
		}
		return map[string]any{
			"agents": aoDetectedAgentIDs(all),
			"settings": map[string]any{
				"disabledTuiAgents": []string{},
				"defaultTuiAgent":   nil,
			},
			"allInstalled": allFound,
		}, nil
	})

	r.Register("preflight.refreshAgents", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return aoDetectedAgentIDs(st.detectAllAgents()), nil
	})

	r.Register("preflight.agentModels", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agent      string `json:"agent"`
			ProviderID string `json:"providerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		models := st.buildModelCatalog(firstNonEmpty(p.Agent, p.ProviderID))
		return map[string]any{"models": models, "count": len(models)}, nil
	})

	r.Register("preflight.detectRemoteAgents", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string `json:"hostId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.HostID == "" || p.HostID == d.cfg.HostID || p.HostID == "local" {
			all := st.detectAllAgents()
			return map[string]any{
				"hostId":          firstNonEmpty(p.HostID, d.cfg.HostID),
				"remoteConnected": true,
				"agents":          all,
			}, nil
		}
		return map[string]any{
			"hostId":          p.HostID,
			"remoteConnected": false,
			"agents":          []aoAgentDetection{},
			"reason":          "remote host is not currently connected",
		}, nil
	})

	r.Register("preflight.detectRemoteWindowsTerminalCapabilities", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HostID string `json:"hostId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		isWin := runtime.GOOS == "windows"
		local := p.HostID == "" || p.HostID == d.cfg.HostID || p.HostID == "local"
		return map[string]any{
			"hostId":          firstNonEmpty(p.HostID, d.cfg.HostID),
			"remoteConnected": local,
			"windows":         local && isWin,
			"conpty":          local && isWin,
			"pwsh":            local && isWin,
			"gitBash":         local && isWin,
			"wsl":             false,
		}, nil
	})
}

// ============================================================================
// 7. agentSession (69 methods)
// ============================================================================

func (d *Daemon) registerAgentSessionNamespace(r *rpc.Router, st *agentsOrchState) {
	createSession := func(ctx context.Context, id, agent, binary, title, worktreeID, cwd, model string) (*aoSessionMeta, error) {
		if id == "" {
			id = st.nextID("sess")
		}
		if agent == "" {
			agent = "claude"
		}
		if title == "" {
			title = id
		}
		if strings.TrimSpace(cwd) == "" && strings.TrimSpace(worktreeID) != "" && d.store != nil {
			if rows, err := d.store.ListWorktrees(ctx, ""); err == nil {
				for _, wt := range rows {
					if wt.ID == worktreeID || wt.Path == worktreeID {
						cwd = wt.Path
						break
					}
				}
			}
			if strings.TrimSpace(cwd) == "" {
				if repos, err := d.store.ListRepos(ctx); err == nil {
					for _, repo := range repos {
						if repo.ID == worktreeID || repo.Path == worktreeID {
							cwd = repo.Path
							break
						}
					}
				}
			}
		}
		ts := nowISO()
		meta := &aoSessionMeta{
			ID:         id,
			Agent:      agent,
			Binary:     strings.TrimSpace(binary),
			Title:      title,
			WorktreeID: worktreeID,
			CWD:        cwd,
			Status:     "idle",
			Model:      model,
			Options:    make(map[string]any),
			Holds:      make(map[string]string),
			CreatedAt:  ts,
			UpdatedAt:  ts,
		}
		if d.journal != nil {
			if _, err := d.journal.GetSession(id); err != nil {
				if _, err := d.journal.CreateSession(ctx, chat.ChatSession{
					ID:         id,
					Title:      title,
					WorktreeID: worktreeID,
					Agent:      agent,
				}); err != nil {
					return nil, err
				}
			}
		}
		aoAppendOp(meta, "create", "session created")
		st.mu.Lock()
		st.sessions[id] = meta
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		if st.structured != nil {
			st.structured.EnsureSession(id, worktreeID, agent, "", model, "")
		}
		st.indexSessionVault(ctx, cp)
		st.publish("agentSession.created", cp.clone())
		return cp, nil
	}

	appendSessionMsg := func(ctx context.Context, sessionID, text, recordKey, explicitBinary string, dryRun bool) (map[string]any, error) {
		meta, err := st.getOrLoadSession(ctx, sessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if meta.Status == "closed" {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: session %q is closed", contracts.ErrInvalidState, sessionID)
		}
		if recordKey != "" && meta.RecordedKeys != nil {
			if prevSeq, ok := meta.RecordedKeys[recordKey]; ok {
				st.mu.Unlock()
				return map[string]any{"sessionId": sessionID, "seq": prevSeq, "duplicate": true, "recordedKey": recordKey}, nil
			}
		}
		if len(meta.Holds) > 0 || meta.QueuePaused {
			qm := aoQueuedMessage{
				ID:        st.nextID("qmsg"),
				Content:   text,
				CreatedAt: nowISO(),
				UpdatedAt: nowISO(),
			}
			meta.QueuedMessages = append(meta.QueuedMessages, qm)
			meta.UpdatedAt = nowISO()
			cp := meta.clone()
			st.mu.Unlock()
			if err := st.persistSessionMeta(ctx, cp); err != nil {
				return nil, err
			}
			return map[string]any{"sessionId": sessionID, "queued": true, "message": qm}, nil
		}
		agentName := meta.Agent
		binOverride := firstNonEmpty(explicitBinary, meta.Binary, optionString(meta.Options, "binary"))
		st.mu.Unlock()

		var seq uint64
		if d.journal != nil {
			ev, err := d.journal.AppendEvent(ctx, chat.JournalEvent{
				SessionID: sessionID,
				Role:      chat.RoleUser,
				Kind:      chat.EventMessage,
				Content:   text,
			})
			if err != nil {
				return nil, err
			}
			seq = ev.Seq
		}

		drvKind, binPath, dialect, cliFound := st.resolveDriverBinary(agentName, binOverride)
		launchDriver := cliFound && !dryRun && drvKind != ""
		nextStatus := "idle"
		if launchDriver {
			nextStatus = "running"
		}

		st.mu.Lock()
		meta.Status = nextStatus
		if explicitBinary != "" {
			meta.Binary = strings.TrimSpace(explicitBinary)
		}
		if !cliFound && !dryRun {
			meta.LastNotice = fmt.Sprintf("agent CLI %q is not installed on host", agentName)
		} else {
			meta.LastNotice = ""
		}
		if seq > 0 && recordKey != "" {
			if meta.RecordedKeys == nil {
				meta.RecordedKeys = make(map[string]uint64)
			}
			meta.RecordedKeys[recordKey] = seq
		}
		aoAppendOp(meta, "send", truncateStr(text, 80))
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		st.mu.Unlock()

		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		st.indexSessionVault(ctx, cp)
		st.indexMessageVault(ctx, cp, seq, string(chat.RoleUser), text)
		st.publish("agentSession.message", map[string]any{
			"sessionId":   sessionID,
			"seq":         seq,
			"role":        string(chat.RoleUser),
			"content":     text,
			"recordedKey": recordKey,
		})
		st.publish("agentSession.turn", map[string]any{"sessionId": sessionID, "seq": seq, "status": nextStatus})

		resp := map[string]any{
			"sessionId":    sessionID,
			"seq":          seq,
			"status":       nextStatus,
			"cliAvailable": cliFound,
			"recordedKey":  recordKey,
		}
		if dryRun {
			resp["dryRun"] = true
		}
		if launchDriver {
			resp["driver"] = drvKind
			resp["binary"] = binPath
			st.dispatchDriverPromptAsync(cp, drvKind, binPath, dialect, text)
		} else if !cliFound && !dryRun {
			resp["notice"] = cp.LastNotice
			st.publish("agentSession.event", map[string]any{
				"sessionId":    sessionID,
				"kind":         "cli_unavailable",
				"agent":        agentName,
				"cliAvailable": false,
				"status":       "idle",
				"notice":       cp.LastNotice,
			})
		}
		return resp, nil
	}

	cancelSessionHolds := func(sessionID string) int {
		st.mu.Lock()
		meta := st.sessions[sessionID]
		var ids []string
		if meta != nil {
			ids = slices.Clone(meta.ApprovalHoldIDs)
		}
		st.mu.Unlock()
		cancelled := 0
		if d.approvalBook != nil {
			for _, hid := range ids {
				if err := d.approvalBook.HookGone(hid); err == nil {
					cancelled++
				}
			}
		}
		return cancelled
	}

	type structuredEnvelopeParam struct {
		SessionID            string `json:"sessionId"`
		ClientOperationID    string `json:"clientOperationId"`
		ExpectedRuntimeFence *int   `json:"expectedRuntimeFence"`
		PayloadFingerprint   string `json:"payloadFingerprint"`
	}
	type structuredSendBlockParam struct {
		Type string `json:"type"`
		Text string `json:"text,omitempty"`
		Path string `json:"path,omitempty"`
		URL  string `json:"url,omitempty"`
		Alt  string `json:"alt,omitempty"`
	}
	type structuredSendBodyParam struct {
		Kind   string                     `json:"kind"`
		Role   string                     `json:"role"`
		Blocks []structuredSendBlockParam `json:"blocks"`
	}
	extractBlocksText := func(blocks []structuredSendBlockParam) (string, []map[string]any) {
		var parts []string
		rawBlocks := make([]map[string]any, 0, len(blocks))
		for _, b := range blocks {
			switch b.Type {
			case "text":
				if b.Text != "" {
					parts = append(parts, b.Text)
				}
				rawBlocks = append(rawBlocks, map[string]any{"type": "text", "text": b.Text})
			case "image-ref":
				m := map[string]any{"type": "image-ref"}
				if b.Path != "" {
					m["path"] = b.Path
					parts = append(parts, fmt.Sprintf("[Attached image: %s]", b.Path))
				}
				if b.URL != "" {
					m["url"] = b.URL
				}
				if b.Alt != "" {
					m["alt"] = b.Alt
				}
				rawBlocks = append(rawBlocks, m)
			}
		}
		return strings.Join(parts, "\n"), rawBlocks
	}

	r.Register("agentSession.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Envelope     *structuredEnvelopeParam `json:"envelope,omitempty"`
			ID           string                   `json:"id"`
			SessionID    string                   `json:"sessionId"`
			Agent        string                   `json:"agent"`
			Binary       string                   `json:"binary"`
			Title        string                   `json:"title"`
			Worktree     string                   `json:"worktree"`
			WorktreeID   string                   `json:"worktreeId"`
			CWD          string                   `json:"cwd"`
			Model        string                   `json:"model"`
			TabID        string                   `json:"tabId"`
			Options      map[string]string        `json:"options"`
			FirstMessage *struct {
				ClientMessageID string                  `json:"clientMessageId"`
				Body            structuredSendBodyParam `json:"body"`
			} `json:"firstMessage"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		if p.Envelope != nil && strings.TrimSpace(p.Envelope.SessionID) != "" {
			sid = strings.TrimSpace(p.Envelope.SessionID)
		}
		wtID := firstNonEmpty(p.WorktreeID, p.Worktree)
		model := p.Model
		effort := ""
		if p.Options != nil {
			if m := strings.TrimSpace(p.Options["model"]); m != "" {
				model = m
			}
			effort = strings.TrimSpace(p.Options["effort"])
		}
		cp, err := createSession(ctx, sid, p.Agent, p.Binary, p.Title, wtID, p.CWD, model)
		if err != nil {
			return nil, err
		}
		if p.Options != nil && len(p.Options) > 0 {
			st.mu.Lock()
			if cur := st.sessions[cp.ID]; cur != nil {
				if cur.Options == nil {
					cur.Options = make(map[string]any)
				}
				for k, v := range p.Options {
					cur.Options[k] = v
				}
			}
			st.mu.Unlock()
		}
		fence, cursor, page := st.structured.EnsureSession(cp.ID, cp.WorktreeID, cp.Agent, p.TabID, cp.Model, effort)
		if wtClean := wsStripIDPrefix(cp.WorktreeID); wtClean != "" {
			d.EnsureAgentSessionTab(ctx, wtClean, cp.ID, cp.Agent, cp.Title)
		}
		var firstSub *structuredSubmission
		if p.FirstMessage != nil && len(p.FirstMessage.Body.Blocks) > 0 {
			text, blocks := extractBlocksText(p.FirstMessage.Body.Blocks)
			if strings.TrimSpace(text) != "" {
				fp := ""
				if p.Envelope != nil {
					fp = p.Envelope.PayloadFingerprint
				}
				f, cur, sub := st.structured.RecordUserTurn(cp.ID, cp.WorktreeID, cp.Agent, p.FirstMessage.ClientMessageID, fp, text, blocks)
				fence, cursor = f, cur
				firstSub = &sub
				_, _ = appendSessionMsg(ctx, cp.ID, text, p.FirstMessage.ClientMessageID, p.Binary, false)
				page = st.structured.HistoryPage(cp.ID, "tail")
			}
		}
		if p.Envelope != nil {
			val := map[string]any{
				"sessionId":                   cp.ID,
				"fence":                       fence,
				"page":                        page,
				"unconfirmedClientMessageIds": []string{},
			}
			if p.TabID != "" {
				val["tabId"] = p.TabID
			}
			if firstSub != nil {
				val["firstMessage"] = firstSub
			}
			return map[string]any{
				"ok":       true,
				"replayed": false,
				"fence":    fence,
				"cursor":   cursor,
				"value":    val,
				"id":       cp.ID,
				"session":  cp,
			}, nil
		}
		return cp, nil
	})

	r.Register("agentSession.createSupport", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Worktree string `json:"worktree"`
			Agent    string `json:"agent"`
		}
		_ = decodeParams(params, &p)
		supported := true
		reason := ""
		seedOptions := map[string]string{}
		if ag := strings.ToLower(strings.TrimSpace(p.Agent)); ag != "" {
			kind, _, _, found := st.resolveDriverBinary(ag, "")
			if kind == "" {
				supported = false
				reason = "agent"
			} else if !found {
				supported = false
				reason = "chat-program"
			} else {
				if models := st.buildModelCatalog(ag); len(models) > 0 {
					seedOptions["model"] = models[0].ID
					if models[0].DefaultEffort != "" {
						seedOptions["effort"] = models[0].DefaultEffort
					}
				}
			}
		}
		resp := map[string]any{
			"supported":         supported,
			"seedOptions":       seedOptions,
			"supportedAgents":   st.buildAgentEntries(),
			"acpDialectCount":   len(acp.AllAgentIDs()),
			"structuredDrivers": []string{"claude", "codex", "pi", pi.MicroPiAgentID},
			"attachments":       true,
			"rewind":            true,
			"queuedMessages":    true,
			"approvalHoldMs":    approvals.HoldBudgetMs,
		}
		if reason != "" {
			resp["reason"] = reason
		}
		return resp, nil
	})

	r.Register("agentSession.ensure", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string `json:"id"`
			SessionID  string `json:"sessionId"`
			Agent      string `json:"agent"`
			Binary     string `json:"binary"`
			Title      string `json:"title"`
			WorktreeID string `json:"worktreeId"`
			CWD        string `json:"cwd"`
			Model      string `json:"model"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		if sid != "" {
			if existing, err := st.getOrLoadSession(ctx, sid); err == nil {
				return existing.clone(), nil
			}
		}
		return createSession(ctx, sid, p.Agent, p.Binary, p.Title, p.WorktreeID, p.CWD, p.Model)
	})

	r.Register("agentSession.find", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string `json:"id"`
			SessionID  string `json:"sessionId"`
			WorktreeID string `json:"worktreeId"`
			Agent      string `json:"agent"`
			Status     string `json:"status"`
			Query      string `json:"query"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		targetID := firstNonEmpty(p.SessionID, p.ID)
		q := strings.ToLower(strings.TrimSpace(p.Query))
		st.mu.Lock()
		out := make([]*aoSessionMeta, 0)
		for _, meta := range st.sessions {
			if targetID != "" && meta.ID != targetID {
				continue
			}
			if p.WorktreeID != "" && meta.WorktreeID != p.WorktreeID {
				continue
			}
			if p.Agent != "" && !strings.EqualFold(meta.Agent, p.Agent) {
				continue
			}
			if p.Status != "" && !strings.EqualFold(meta.Status, p.Status) {
				continue
			}
			if q != "" && !strings.Contains(strings.ToLower(meta.Title+" "+meta.ID), q) {
				continue
			}
			out = append(out, meta.clone())
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"sessions": out, "count": len(out)}, nil
	})

	r.Register("agentSession.close", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string `json:"id"`
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		meta, err := st.getOrLoadSession(ctx, sid)
		if err != nil {
			return nil, err
		}
		st.stopSessionDriver(sid)
		cancelled := cancelSessionHolds(sid)
		st.mu.Lock()
		meta.Status = "closed"
		meta.UpdatedAt = nowISO()
		aoAppendOp(meta, "close", "session closed")
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		st.publish("agentSession.closed", map[string]any{"sessionId": sid, "cancelledHolds": cancelled})
		return map[string]any{"ok": true, "sessionId": sid, "cancelledHolds": cancelled}, nil
	})

	r.Register("agentSession.delete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string `json:"id"`
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		if strings.TrimSpace(sid) == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		st.stopSessionDriver(sid)
		_ = cancelSessionHolds(sid)
		if d.journal != nil {
			if err := d.journal.DeleteSession(ctx, sid); err != nil && !errors.Is(err, chat.ErrSessionNotFound) {
				return nil, err
			}
		}
		if d.vault != nil {
			if err := d.vault.DeleteSession(ctx, sid); err != nil {
				return nil, err
			}
		}
		st.mu.Lock()
		delete(st.sessions, sid)
		for uid, up := range st.uploads {
			if up.SessionID == sid {
				delete(st.uploads, uid)
			}
		}
		st.mu.Unlock()
		if d.store != nil {
			if err := d.store.DeleteSetting(ctx, aoKVSessionPref+sid); err != nil {
				return nil, err
			}
		}
		if err := st.persistKV(ctx, aoKVSessionPref+sid, map[string]any{"deleted": true, "deletedAt": nowISO()}); err != nil {
			return nil, err
		}
		if st.structured != nil {
			st.structured.DeleteSession(sid)
		}
		d.DeleteBotChat(ctx, sid)
		d.CloseAgentSessionTab(ctx, sid)
		return map[string]any{
			"ok":        true,
			"outcome":   "deleted",
			"sessionId": sid,
		}, nil
	})

	r.Register("agentSession.rename", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string `json:"id"`
			SessionID string `json:"sessionId"`
			Title     string `json:"title"`
			Name      string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		title := firstNonEmpty(p.Name, p.Title)
		if title == "" {
			return nil, fmt.Errorf("%w: name/title is required", contracts.ErrInvalidParams)
		}
		meta, err := st.getOrLoadSession(ctx, sid)
		if err != nil {
			return nil, err
		}
		if d.journal != nil {
			if _, err := d.journal.RenameSession(ctx, sid, title); err != nil && !errors.Is(err, chat.ErrSessionNotFound) {
				return nil, err
			}
		}
		st.mu.Lock()
		meta.Title = title
		meta.UpdatedAt = nowISO()
		aoAppendOp(meta, "rename", title)
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		st.indexSessionVault(ctx, cp)
		return map[string]any{
			"id":         cp.ID,
			"sessionId":  cp.ID,
			"name":       cp.Title,
			"title":      cp.Title,
			"applied":    true,
			"agent":      cp.Agent,
			"status":     cp.Status,
			"worktreeId": cp.WorktreeID,
			"updatedAt":  cp.UpdatedAt,
		}, nil
	})

	r.Register("agentSession.regenerateName", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		newTitle := meta.Agent + " session " + meta.ID
		if d.journal != nil {
			if evs, err := d.journal.Events(p.SessionID, chat.EventQuery{Limit: 10}); err == nil {
				for _, ev := range evs {
					if ev.Role == chat.RoleUser && strings.TrimSpace(ev.Content) != "" {
						newTitle = truncateStr(strings.TrimSpace(ev.Content), 48)
						break
					}
				}
			}
			_, _ = d.journal.RenameSession(ctx, p.SessionID, newTitle)
		}
		st.mu.Lock()
		meta.Title = newTitle
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		st.indexSessionVault(ctx, cp)
		return map[string]any{"sessionId": p.SessionID, "name": newTitle, "title": newTitle}, nil
	})

	r.Register("agentSession.reveal", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			// Also check Bot chats (`bchat-*`) and materialize a structured session if found.
			if sid, wtID, agent, title, ok := st.resolveBotChatSession(ctx, p.SessionID); ok {
				meta = st.ensureMaterializedSession(ctx, sid, wtID, agent, title)
			} else {
				return map[string]any{
					"ok": false,
					"refusal": map[string]any{
						"code":    "agent_session_identity_required",
						"message": err.Error(),
					},
				}, nil
			}
		}
		wtID := wsStripIDPrefix(meta.WorktreeID)
		if wtID != "" {
			d.EnsureAgentSessionTab(ctx, wtID, meta.ID, meta.Agent, meta.Title)
		}
		return map[string]any{
			"ok":          true,
			"revealed":    true,
			"sessionId":   meta.ID,
			"workspaceId": wtID,
			"worktreeId":  wtID,
			"agent":       firstNonEmpty(meta.Agent, pi.MicroPiAgentID),
			"cwd":         meta.CWD,
		}, nil
	})

	r.Register("agentSession.hold", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			HoldID    string `json:"holdId"`
			HolderID  string `json:"holderId"`
			Reason    string `json:"reason"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		// Upstream NativeChatView calls agentSession.hold with holderId (e.g. "desktop-chat:1")
		// as a keep-alive lease so the daemon does not idle-reap an open chat pane.
		// A keep-alive lease must NEVER block or queue user message delivery.
		if strings.TrimSpace(p.HolderID) != "" {
			return map[string]any{
				"held":      true,
				"holdId":    p.HolderID,
				"holderId":  p.HolderID,
				"sessionId": p.SessionID,
			}, nil
		}
		hid := p.HoldID
		if hid == "" {
			hid = st.nextID("shold")
		}
		st.mu.Lock()
		if meta.Holds == nil {
			meta.Holds = make(map[string]string)
		}
		meta.Holds[hid] = p.Reason
		meta.Status = "held"
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"held": true, "holdId": hid, "sessionId": p.SessionID}, nil
	})

	r.Register("agentSession.release", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			HoldID    string `json:"holdId"`
			HolderID  string `json:"holderId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.HolderID) != "" && strings.TrimSpace(p.HoldID) == "" {
			st.mu.Lock()
			rem := len(meta.Holds)
			st.mu.Unlock()
			return map[string]any{"released": true, "holderId": p.HolderID, "sessionId": p.SessionID, "remainingHolds": rem}, nil
		}
		st.mu.Lock()
		if p.HoldID != "" {
			delete(meta.Holds, p.HoldID)
		} else {
			clear(meta.Holds)
		}
		if len(meta.Holds) == 0 && meta.Status == "held" {
			meta.Status = "idle"
		}
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"released": true, "sessionId": p.SessionID, "remainingHolds": len(cp.Holds)}, nil
	})

	r.Register("agentSession.send", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Envelope        *structuredEnvelopeParam `json:"envelope,omitempty"`
			ID              string                   `json:"id"`
			SessionID       string                   `json:"sessionId"`
			ClientMessageID string                   `json:"clientMessageId"`
			Body            *structuredSendBodyParam `json:"body,omitempty"`
			Text            string                   `json:"text"`
			Content         string                   `json:"content"`
			Prompt          string                   `json:"prompt"`
			Binary          string                   `json:"binary"`
			DryRun          bool                     `json:"dryRun"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		if p.Envelope != nil && strings.TrimSpace(p.Envelope.SessionID) != "" {
			sid = strings.TrimSpace(p.Envelope.SessionID)
		}
		text := firstNonEmpty(p.Text, p.Content, p.Prompt)
		var blocks []map[string]any
		if p.Body != nil && len(p.Body.Blocks) > 0 {
			bText, bRaw := extractBlocksText(p.Body.Blocks)
			if bText != "" {
				text = bText
			}
			blocks = bRaw
		}
		var (
			fence  int
			cursor map[string]any
			sub    structuredSubmission
		)
		if p.Envelope != nil && st.structured != nil {
			meta, err := st.getOrLoadSession(ctx, sid)
			if err != nil {
				return nil, err
			}
			fence, cursor, sub = st.structured.RecordUserTurn(
				sid, meta.WorktreeID, meta.Agent,
				p.ClientMessageID, p.Envelope.PayloadFingerprint, text, blocks,
			)
		}
		resp, err := appendSessionMsg(ctx, sid, text, p.ClientMessageID, p.Binary, p.DryRun)
		if err != nil {
			return nil, err
		}
		if p.Envelope != nil {
			resp["ok"] = true
			resp["replayed"] = false
			resp["fence"] = fence
			resp["cursor"] = cursor
			resp["value"] = map[string]any{
				"clientMessageId": sub.ClientMessageID,
				"submission":      sub,
			}
		}
		return resp, nil
	})

	r.Register("agentSession.sendRecorded", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID          string `json:"id"`
			SessionID   string `json:"sessionId"`
			RecordedKey string `json:"recordedKey"`
			ClientKey   string `json:"clientKey"`
			Text        string `json:"text"`
			Content     string `json:"content"`
			Prompt      string `json:"prompt"`
			Binary      string `json:"binary"`
			DryRun      bool   `json:"dryRun"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := firstNonEmpty(p.RecordedKey, p.ClientKey)
		if key == "" {
			key = st.nextID("rec")
		}
		return appendSessionMsg(ctx, firstNonEmpty(p.SessionID, p.ID), firstNonEmpty(p.Text, p.Content, p.Prompt), key, p.Binary, p.DryRun)
	})

	r.Register("agentSession.cancel", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Envelope  *structuredEnvelopeParam `json:"envelope,omitempty"`
			ID        string                   `json:"id"`
			SessionID string                   `json:"sessionId"`
			TurnID    string                   `json:"turnId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		if p.Envelope != nil && strings.TrimSpace(p.Envelope.SessionID) != "" {
			sid = strings.TrimSpace(p.Envelope.SessionID)
		}
		meta, err := st.getOrLoadSession(ctx, sid)
		if err != nil {
			return nil, err
		}
		abortedGracefully := false
		st.mu.Lock()
		ld := st.drivers[sid]
		st.mu.Unlock()
		if ld != nil && (ld.kind == "pi" || ld.kind == pi.MicroPiAgentID) {
			if err := ld.driver.Send(ctx, []byte(`{"type":"abort"}`)); err == nil {
				abortedGracefully = true
			}
		}
		if !abortedGracefully {
			st.stopSessionDriver(sid)
		}
		cancelled := cancelSessionHolds(sid)
		st.mu.Lock()
		meta.Status = "idle"
		meta.UpdatedAt = nowISO()
		aoAppendOp(meta, "cancel", "turn cancelled")
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		if st.structured != nil {
			st.structured.FinishTurn(sid, "interrupted", "")
		}
		resp := map[string]any{"ok": true, "sessionId": sid, "cancelledHolds": cancelled}
		if p.Envelope != nil && st.structured != nil {
			fence, cursor, _ := st.structured.EnsureSession(sid, cp.WorktreeID, cp.Agent, "", cp.Model, "")
			val := map[string]any{"cancelled": true}
			if p.TurnID != "" {
				val["turnId"] = p.TurnID
			}
			resp["replayed"] = false
			resp["fence"] = fence
			resp["cursor"] = cursor
			resp["value"] = val
		}
		return resp, nil
	})

	r.Register("agentSession.continueInterrupted", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string `json:"id"`
			SessionID string `json:"sessionId"`
			Prompt    string `json:"prompt"`
			Text      string `json:"text"`
			Binary    string `json:"binary"`
			DryRun    bool   `json:"dryRun"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmpty(p.SessionID, p.ID)
		prompt := firstNonEmpty(p.Prompt, p.Text, "continue")
		res, err := appendSessionMsg(ctx, sid, prompt, "", p.Binary, p.DryRun)
		if err != nil {
			return nil, err
		}
		res["continued"] = true
		return res, nil
	})

	r.Register("agentSession.continuationContext", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Limit     int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		var evs []chat.JournalEvent
		var cps []chat.ChatCheckpoint
		if d.journal != nil {
			evs, _ = d.journal.Events(p.SessionID, chat.EventQuery{Limit: p.Limit})
			cps, _ = d.journal.ListCheckpoints(p.SessionID)
		}
		return map[string]any{
			"session":     meta.clone(),
			"events":      evs,
			"checkpoints": cps,
			"threadGoal":  meta.ThreadGoal,
		}, nil
	})

	r.Register("agentSession.history", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID  string `json:"sessionId"`
			Direction  string `json:"direction"`
			AfterSeq   uint64 `json:"afterSeq"`
			Limit      int    `json:"limit"`
			SubagentID string `json:"subagentId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if _, err := st.getOrLoadSession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		var evs []chat.JournalEvent
		if d.journal != nil {
			var err error
			evs, err = d.journal.Events(p.SessionID, chat.EventQuery{
				AfterSeq:   p.AfterSeq,
				Limit:      p.Limit,
				SubagentID: p.SubagentID,
			})
			if err != nil {
				return nil, err
			}
		}
		page := st.structured.HistoryPage(p.SessionID, p.Direction)
		return map[string]any{
			"ok":        true,
			"page":      page,
			"sessionId": p.SessionID,
			"events":    evs,
			"count":     len(evs),
		}, nil
	})

	r.Register("agentSession.item", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Seq       uint64 `json:"seq"`
			EntryID   string `json:"entryId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if _, err := st.getOrLoadSession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		if d.journal != nil {
			evs, err := d.journal.Events(p.SessionID, chat.EventQuery{})
			if err != nil {
				return nil, err
			}
			for _, ev := range evs {
				if (p.Seq > 0 && ev.Seq == p.Seq) || (p.EntryID != "" && ev.EntryID == p.EntryID) {
					return ev, nil
				}
			}
		}
		return nil, fmt.Errorf("%w: session item not found", contracts.ErrInvalidState)
	})

	r.Register("agentSession.earlierOperations", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			BeforeSeq uint64 `json:"beforeSeq"`
			Limit     int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		ops := make([]aoOperationRecord, 0, len(meta.EarlierOperations))
		for _, op := range meta.EarlierOperations {
			if p.BeforeSeq > 0 && op.Seq >= p.BeforeSeq {
				continue
			}
			ops = append(ops, op)
			if p.Limit > 0 && len(ops) >= p.Limit {
				break
			}
		}
		st.mu.Unlock()
		return map[string]any{"sessionId": p.SessionID, "operations": ops}, nil
	})

	r.Register("agentSession.conversationOutline", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if _, err := st.getOrLoadSession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		outline := make([]map[string]any, 0)
		if d.journal != nil {
			evs, _ := d.journal.Events(p.SessionID, chat.EventQuery{})
			for _, ev := range evs {
				outline = append(outline, map[string]any{
					"seq":     ev.Seq,
					"role":    string(ev.Role),
					"kind":    string(ev.Kind),
					"summary": truncateStr(ev.Content, 80),
				})
			}
		}
		return map[string]any{"sessionId": p.SessionID, "outline": outline}, nil
	})

	r.Register("agentSession.conversationCommand", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Command   string `json:"command"`
			Args      string `json:"args"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		cmd := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(p.Command)), "/")
		switch cmd {
		case "goal":
			st.mu.Lock()
			meta.ThreadGoal = strings.TrimSpace(p.Args)
			aoAppendOp(meta, "command:goal", meta.ThreadGoal)
			cp := meta.clone()
			st.mu.Unlock()
			if err := st.persistSessionMeta(ctx, cp); err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "command": cmd, "threadGoal": cp.ThreadGoal}, nil
		case "rename":
			title := strings.TrimSpace(p.Args)
			if title == "" {
				return nil, fmt.Errorf("%w: rename requires title args", contracts.ErrInvalidParams)
			}
			if d.journal != nil {
				_, _ = d.journal.RenameSession(ctx, p.SessionID, title)
			}
			st.mu.Lock()
			meta.Title = title
			cp := meta.clone()
			st.mu.Unlock()
			if err := st.persistSessionMeta(ctx, cp); err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "command": cmd, "title": title}, nil
		case "checkpoint":
			cpID := firstNonEmpty(strings.TrimSpace(p.Args), st.nextID("cp"))
			if d.journal == nil {
				return nil, contracts.ErrUnavailable
			}
			jCP, err := d.journal.CreateCheckpoint(ctx, p.SessionID, cpID, cpID)
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "command": cmd, "checkpoint": jCP}, nil
		case "compact", "clear", "status":
			st.mu.Lock()
			aoAppendOp(meta, "command:"+cmd, cmd)
			cp := meta.clone()
			st.mu.Unlock()
			_ = st.persistSessionMeta(ctx, cp)
			return map[string]any{"ok": true, "command": cmd, "status": cp.Status}, nil
		default:
			return nil, fmt.Errorf("%w: unsupported conversation command %q", contracts.ErrInvalidParams, p.Command)
		}
	})

	r.Register("agentSession.commands", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Agent     string `json:"agent"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		agent := p.Agent
		if p.SessionID != "" {
			if meta, err := st.getOrLoadSession(ctx, p.SessionID); err == nil && meta.Agent != "" {
				agent = meta.Agent
			}
		}
		return map[string]any{"agent": agent, "commands": st.commandsForAgent(agent)}, nil
	})

	r.Register("agentSession.agents", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		entries := st.buildAgentEntries()
		return map[string]any{"agents": entries, "count": len(entries)}, nil
	})

	r.Register("agentSession.modelCatalog", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Agent     string `json:"agent"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		agent := p.Agent
		if agent == "" && p.SessionID != "" {
			if meta, err := st.getOrLoadSession(ctx, p.SessionID); err == nil {
				agent = meta.Agent
			}
		}
		rawModels := st.buildModelCatalog(agent)
		wireModels := make([]map[string]any, 0, len(rawModels))
		defaultPiEfforts := []map[string]string{
			{"value": "off", "label": "Off"},
			{"value": "minimal", "label": "Minimal"},
			{"value": "low", "label": "Low"},
			{"value": "medium", "label": "Medium"},
			{"value": "high", "label": "High"},
			{"value": "xhigh", "label": "XHigh"},
		}
		for i, m := range rawModels {
			efforts := make([]map[string]string, 0, len(m.Efforts))
			for _, ef := range m.Efforts {
				efforts = append(efforts, map[string]string{"value": ef.Value, "label": ef.Label})
			}
			if len(efforts) == 0 && (m.Agent == pi.MicroPiAgentID || m.Agent == "pi") {
				efforts = defaultPiEfforts
			}
			label := firstNonEmpty(m.Label, m.ID)
			entry := map[string]any{
				"id":            m.ID,
				"agent":         m.Agent,
				"label":         label,
				"isDefault":     i == 0,
				"efforts":       efforts,
				"provider":      m.Provider,
				"contextWindow": m.ContextWindow,
				"reasoning":     m.Reasoning,
				"source":        m.Source,
			}
			if m.DefaultEffort != "" {
				entry["defaultEffort"] = m.DefaultEffort
			} else if m.Agent == pi.MicroPiAgentID || m.Agent == "pi" {
				entry["defaultEffort"] = "medium"
			}
			wireModels = append(wireModels, entry)
		}
		return map[string]any{
			"origin":    "probe",
			"fetchedAt": time.Now().UnixMilli(),
			"agent":     agent,
			"models":    wireModels,
			"count":     len(wireModels),
		}, nil
	})

	r.Register("agentSession.options", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"sessionId": meta.ID,
			"options":   meta.clone().Options,
			"supported": []string{"model", "effort", "permissionMode", "maxTurns"},
		}, nil
	})

	r.Register("agentSession.setOption", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Envelope  *structuredEnvelopeParam `json:"envelope,omitempty"`
			SessionID string                   `json:"sessionId"`
			Key       string                   `json:"key"`
			Value     any                      `json:"value"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := p.SessionID
		if p.Envelope != nil && strings.TrimSpace(p.Envelope.SessionID) != "" {
			sid = strings.TrimSpace(p.Envelope.SessionID)
		}
		if strings.TrimSpace(p.Key) == "" {
			return nil, fmt.Errorf("%w: key is required", contracts.ErrInvalidParams)
		}
		meta, err := st.getOrLoadSession(ctx, sid)
		if err != nil {
			return nil, err
		}
		valStr, _ := p.Value.(string)
		st.mu.Lock()
		if meta.Options == nil {
			meta.Options = make(map[string]any)
		}
		meta.Options[p.Key] = p.Value
		if p.Key == "model" && valStr != "" {
			meta.Model = valStr
		} else if p.Key == "binary" && valStr != "" {
			meta.Binary = strings.TrimSpace(valStr)
		}
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		ld := st.drivers[sid]
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		// Forward live model/thinking changes to a running upi/pi RPC subprocess.
		if ld != nil && (ld.kind == "pi" || ld.kind == pi.MicroPiAgentID) && valStr != "" {
			switch p.Key {
			case "effort", "thinkingLevel":
				cmd, _ := json.Marshal(map[string]any{"type": "set_thinking_level", "level": valStr})
				_ = ld.driver.Send(ctx, cmd)
			case "model":
				prov, modelID := st.resolvePiModelAndProvider(ld.kind, valStr)
				cmd, _ := json.Marshal(map[string]any{"type": "set_model", "provider": prov, "modelId": modelID})
				_ = ld.driver.Send(ctx, cmd)
			}
		}
		if st.structured != nil {
			if p.Key == "model" {
				st.structured.SetSessionOptions(sid, valStr, "")
			} else if p.Key == "effort" || p.Key == "thinkingLevel" {
				st.structured.SetSessionOptions(sid, "", valStr)
			}
		}
		resp := map[string]any{"ok": true, "sessionId": sid, "key": p.Key, "value": p.Value}
		if p.Envelope != nil && st.structured != nil {
			fence, cursor, _ := st.structured.EnsureSession(sid, cp.WorktreeID, cp.Agent, "", cp.Model, "")
			strOpts := make(map[string]string)
			for k, v := range cp.Options {
				if sv, ok := v.(string); ok {
					strOpts[k] = sv
				}
			}
			resp["replayed"] = false
			resp["fence"] = fence
			resp["cursor"] = cursor
			resp["value"] = map[string]any{
				"key":     p.Key,
				"value":   valStr,
				"options": strOpts,
			}
		}
		return resp, nil
	})

	r.Register("agentSession.setTargetSelection", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID       string         `json:"sessionId"`
			TargetSelection map[string]any `json:"targetSelection"`
			WorktreeID      string         `json:"worktreeId"`
			CWD             string         `json:"cwd"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if p.TargetSelection != nil {
			meta.TargetSelection = p.TargetSelection
		}
		if p.WorktreeID != "" {
			meta.WorktreeID = p.WorktreeID
		}
		if p.CWD != "" {
			meta.CWD = p.CWD
		}
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID, "targetSelection": cp.TargetSelection}, nil
	})

	r.Register("agentSession.signInEnv", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Agent string `json:"agent"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		agent := strings.ToLower(strings.TrimSpace(p.Agent))
		var envKeys, loginCmd []string
		accountHomeVar := ""
		if dl, ok := acp.LookupDialect(acp.AgentID(agent)); ok {
			envKeys = dl.Auth.EnvKeys
			loginCmd = dl.Auth.LoginCommand
			accountHomeVar = dl.Auth.AccountHomeEnvVar
		} else if agent == "pi" || agent == pi.MicroPiAgentID {
			accountHomeVar = pi.AccountHomeEnvVar
		} else if d.agentRegistry != nil {
			if spec, ok := d.agentRegistry.Get(agent); ok && spec.BYOK != nil {
				envKeys = []string{spec.BYOK.EnvVar}
			}
		}
		return map[string]any{
			"agent":             agent,
			"accountHomeEnvVar": accountHomeVar,
			"envKeys":           envKeys,
			"loginCommand":      loginCmd,
		}, nil
	})

	r.Register("agentSession.accountUsage", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var summary any
		if d.usage != nil {
			sum, err := d.usage.GetSummary(ctx, chat.UsageFilter{})
			if err == nil {
				summary = sum
			}
		}
		var limits any
		if d.rateLimits != nil {
			limits = d.rateLimits.ListSnapshots()
		}
		return map[string]any{"summary": summary, "rateLimits": limits}, nil
	})

	r.Register("agentSession.acknowledgeAttention", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		ts := nowISO()
		st.mu.Lock()
		meta.AttentionAckedAt = ts
		meta.UpdatedAt = ts
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID, "acknowledgedAt": ts}, nil
	})

	r.Register("agentSession.liveTextShown", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Text      string `json:"text"`
			Seq       uint64 `json:"seq"`
			Shown     *bool  `json:"shown"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if p.Shown != nil {
			meta.LiveTextShown = *p.Shown
		} else {
			meta.LiveTextShown = true
		}
		if p.Text != "" {
			meta.LiveText = p.Text
		}
		if p.Seq > 0 {
			meta.LiveTextSeq = p.Seq
		}
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		st.mu.Unlock()
		_ = st.persistSessionMeta(ctx, cp)
		return map[string]any{"ok": true, "sessionId": p.SessionID, "shown": cp.LiveTextShown, "seq": cp.LiveTextSeq}, nil
	})

	r.Register("agentSession.threadGoal", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string  `json:"sessionId"`
			Goal      *string `json:"goal"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		if p.Goal != nil {
			st.mu.Lock()
			meta.ThreadGoal = *p.Goal
			meta.UpdatedAt = nowISO()
			cp := meta.clone()
			st.mu.Unlock()
			if err := st.persistSessionMeta(ctx, cp); err != nil {
				return nil, err
			}
			return map[string]any{"sessionId": p.SessionID, "goal": cp.ThreadGoal}, nil
		}
		st.mu.Lock()
		goal := meta.ThreadGoal
		st.mu.Unlock()
		return map[string]any{"sessionId": p.SessionID, "goal": goal}, nil
	})

	r.Register("agentSession.toolCaller", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID  string         `json:"sessionId"`
			ToolCaller map[string]any `json:"toolCaller"`
			CheckTool  string         `json:"checkTool"`
			CheckInput map[string]any `json:"checkInput"`
			ReadOnly   string         `json:"readOnlyMode"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		if p.ToolCaller != nil {
			st.mu.Lock()
			meta.ToolCaller = p.ToolCaller
			meta.UpdatedAt = nowISO()
			cp := meta.clone()
			st.mu.Unlock()
			if err := st.persistSessionMeta(ctx, cp); err != nil {
				return nil, err
			}
		}
		var check any
		if p.CheckTool != "" {
			mode := claude.ReadOnlySessionMode(p.ReadOnly)
			if mode == "" {
				mode = claude.ReadOnlyLookAround
			}
			check = claude.LookAroundToolDecision(mode, p.CheckTool, p.CheckInput)
		}
		st.mu.Lock()
		tc := meta.clone().ToolCaller
		st.mu.Unlock()
		return map[string]any{"sessionId": p.SessionID, "toolCaller": tc, "decision": check}, nil
	})

	r.Register("agentSession.backgroundCommand", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Op        string `json:"op"` // list | start | stop
			ID        string `json:"id"`
			Command   string `json:"command"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		switch strings.ToLower(p.Op) {
		case "start":
			bg := aoBgCommand{
				ID:        firstNonEmpty(p.ID, st.nextID("bg")),
				Command:   p.Command,
				Status:    "running",
				StartedAt: nowISO(),
			}
			st.mu.Lock()
			meta.BackgroundCommands = append(meta.BackgroundCommands, bg)
			meta.UpdatedAt = nowISO()
			cp := meta.clone()
			st.mu.Unlock()
			if err := st.persistSessionMeta(ctx, cp); err != nil {
				return nil, err
			}
			return bg, nil
		case "stop":
			found := false
			st.mu.Lock()
			for i := range meta.BackgroundCommands {
				if meta.BackgroundCommands[i].ID == p.ID {
					meta.BackgroundCommands[i].Status = "stopped"
					meta.BackgroundCommands[i].StoppedAt = nowISO()
					found = true
				}
			}
			cp := meta.clone()
			st.mu.Unlock()
			if !found {
				return nil, fmt.Errorf("%w: background command %q not found", contracts.ErrInvalidState, p.ID)
			}
			if err := st.persistSessionMeta(ctx, cp); err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "id": p.ID, "status": "stopped"}, nil
		default:
			st.mu.Lock()
			cmds := slices.Clone(meta.BackgroundCommands)
			st.mu.Unlock()
			return map[string]any{"sessionId": p.SessionID, "commands": cmds}, nil
		}
	})

	r.Register("agentSession.currentRequests", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		var questions []aoPendingQuestion
		var approvalIDs []string
		if p.SessionID != "" {
			meta, err := st.getOrLoadSession(ctx, p.SessionID)
			if err != nil {
				return nil, err
			}
			st.mu.Lock()
			for _, q := range meta.PendingQuestions {
				if q.Status == "pending" {
					questions = append(questions, q)
				}
			}
			approvalIDs = slices.Clone(meta.ApprovalHoldIDs)
			st.mu.Unlock()
		}
		openCount := 0
		if d.approvalBook != nil {
			openCount = d.approvalBook.OpenCount()
		}
		return map[string]any{
			"sessionId":          p.SessionID,
			"pendingQuestions":   questions,
			"approvalHoldIds":    approvalIDs,
			"openApprovalsCount": openCount,
		}, nil
	})

	r.Register("agentSession.respondToApproval", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID                 string `json:"id"`
			HoldID             string `json:"holdId"`
			ApprovalID         string `json:"approvalId"`
			Dispatch           string `json:"dispatch"`
			Prompt             string `json:"prompt"`
			CurrentIncarnation uint64 `json:"currentIncarnation"`
			Incarnation        uint64 `json:"incarnation"`
			Decision           string `json:"decision"`
			Reason             string `json:"reason"`
			ByPerson           bool   `json:"byPerson"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		holdID := firstNonEmpty(p.ID, p.HoldID, p.ApprovalID, p.Dispatch, p.Prompt)
		if holdID == "" {
			return nil, fmt.Errorf("%w: approval hold id is required", contracts.ErrInvalidParams)
		}
		dec, err := aoExtractApprovalDecision(p.Decision)
		if err != nil {
			return nil, err
		}
		inc := p.CurrentIncarnation
		if inc == 0 {
			inc = p.Incarnation
		}
		if d.approvalsContract == nil {
			return nil, contracts.ErrUnavailable
		}
		isPerson := !call.DelegatedMobile && (p.ByPerson || call.Scope == rpc.CallerScopeDesktop)
		var eff contracts.ApprovalDecision
		if isPerson {
			eff, err = d.approvalsContract.AnswerAsPerson(holdID, inc, dec)
		} else {
			eff, err = d.approvalsContract.Answer(holdID, inc, dec, false)
		}
		if err != nil {
			return nil, err
		}
		resp := map[string]any{"id": holdID, "decision": eff, "byPerson": isPerson}
		if p.Reason != "" {
			resp["reason"] = p.Reason
		}
		return resp, nil
	})

	r.Register("agentSession.approveAutoReviewDenial", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			DenialID  string `json:"denialId"`
			Approved  *bool  `json:"approved"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.DenialID) == "" {
			return nil, fmt.Errorf("%w: denialId is required", contracts.ErrInvalidParams)
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		approved := true
		if p.Approved != nil {
			approved = *p.Approved
		}
		status := "approved"
		if !approved {
			status = "rejected"
		}
		st.mu.Lock()
		found := false
		for i := range meta.AutoReviewDenials {
			if meta.AutoReviewDenials[i].ID == p.DenialID {
				meta.AutoReviewDenials[i].Status = status
				meta.AutoReviewDenials[i].ResolvedAt = nowISO()
				found = true
			}
		}
		if !found {
			meta.AutoReviewDenials = append(meta.AutoReviewDenials, aoAutoReviewDenial{
				ID:         p.DenialID,
				Status:     status,
				ResolvedAt: nowISO(),
			})
		}
		aoAppendOp(meta, "autoReviewDenial:"+status, p.DenialID)
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID, "denialId": p.DenialID, "status": status}, nil
	})

	r.Register("agentSession.respondToQuestion", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID  string `json:"sessionId"`
			QuestionID string `json:"questionId"`
			Answer     any    `json:"answer"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		found := false
		for i := range meta.PendingQuestions {
			if meta.PendingQuestions[i].ID == p.QuestionID {
				if meta.PendingQuestions[i].Status != "pending" {
					st.mu.Unlock()
					return nil, fmt.Errorf("%w: question %q already resolved", contracts.ErrInvalidState, p.QuestionID)
				}
				meta.PendingQuestions[i].Status = "answered"
				meta.PendingQuestions[i].Answer = p.Answer
				meta.PendingQuestions[i].ResolvedAt = nowISO()
				found = true
			}
		}
		if !found {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: question %q not found", contracts.ErrInvalidState, p.QuestionID)
		}
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID, "questionId": p.QuestionID, "status": "answered"}, nil
	})

	r.Register("agentSession.skipAsyncQuestions", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		skipped := 0
		st.mu.Lock()
		for i := range meta.PendingQuestions {
			if meta.PendingQuestions[i].Async && meta.PendingQuestions[i].Status == "pending" {
				meta.PendingQuestions[i].Status = "skipped"
				meta.PendingQuestions[i].ResolvedAt = nowISO()
				skipped++
			}
		}
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID, "skippedCount": skipped}, nil
	})

	r.Register("agentSession.queuedMessageUpdate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			MessageID string `json:"messageId"`
			Content   string `json:"content"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		var updated *aoQueuedMessage
		for i := range meta.QueuedMessages {
			if meta.QueuedMessages[i].ID == p.MessageID {
				meta.QueuedMessages[i].Content = p.Content
				meta.QueuedMessages[i].UpdatedAt = nowISO()
				cpMsg := meta.QueuedMessages[i]
				updated = &cpMsg
				break
			}
		}
		cp := meta.clone()
		st.mu.Unlock()
		if updated == nil {
			return nil, fmt.Errorf("%w: queued message %q not found", contracts.ErrInvalidState, p.MessageID)
		}
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return updated, nil
	})

	r.Register("agentSession.queuedMessageDelete", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			MessageID string `json:"messageId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		idx := -1
		for i := range meta.QueuedMessages {
			if meta.QueuedMessages[i].ID == p.MessageID {
				idx = i
				break
			}
		}
		if idx < 0 {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: queued message %q not found", contracts.ErrInvalidState, p.MessageID)
		}
		meta.QueuedMessages = append(meta.QueuedMessages[:idx], meta.QueuedMessages[idx+1:]...)
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "messageId": p.MessageID}, nil
	})

	r.Register("agentSession.queuedMessageMove", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			MessageID string `json:"messageId"`
			ToIndex   int    `json:"toIndex"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		idx := -1
		for i := range meta.QueuedMessages {
			if meta.QueuedMessages[i].ID == p.MessageID {
				idx = i
				break
			}
		}
		if idx < 0 {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: queued message %q not found", contracts.ErrInvalidState, p.MessageID)
		}
		item := meta.QueuedMessages[idx]
		meta.QueuedMessages = append(meta.QueuedMessages[:idx], meta.QueuedMessages[idx+1:]...)
		target := p.ToIndex
		if target < 0 {
			target = 0
		}
		if target > len(meta.QueuedMessages) {
			target = len(meta.QueuedMessages)
		}
		meta.QueuedMessages = append(meta.QueuedMessages[:target], append([]aoQueuedMessage{item}, meta.QueuedMessages[target:]...)...)
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "queuedMessages": cp.QueuedMessages}, nil
	})

	r.Register("agentSession.queuedMessageEditHold", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			MessageID string `json:"messageId"`
			Held      *bool  `json:"held"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		held := true
		if p.Held != nil {
			held = *p.Held
		}
		st.mu.Lock()
		found := false
		for i := range meta.QueuedMessages {
			if meta.QueuedMessages[i].ID == p.MessageID {
				meta.QueuedMessages[i].EditHeld = held
				meta.QueuedMessages[i].UpdatedAt = nowISO()
				found = true
				break
			}
		}
		cp := meta.clone()
		st.mu.Unlock()
		if !found {
			return nil, fmt.Errorf("%w: queued message %q not found", contracts.ErrInvalidState, p.MessageID)
		}
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "messageId": p.MessageID, "editHeld": held}, nil
	})

	r.Register("agentSession.queuedMessageSend", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			MessageID string `json:"messageId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		idx := -1
		for i := range meta.QueuedMessages {
			if meta.QueuedMessages[i].ID == p.MessageID {
				idx = i
				break
			}
		}
		if idx < 0 {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: queued message %q not found", contracts.ErrInvalidState, p.MessageID)
		}
		msg := meta.QueuedMessages[idx]
		if msg.EditHeld {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: queued message %q is held for editing", contracts.ErrInvalidState, p.MessageID)
		}
		meta.QueuedMessages = append(meta.QueuedMessages[:idx], meta.QueuedMessages[idx+1:]...)
		cp := meta.clone()
		st.mu.Unlock()
		var seq uint64
		if d.journal != nil {
			ev, err := d.journal.AppendEvent(ctx, chat.JournalEvent{
				SessionID: p.SessionID,
				Role:      chat.RoleUser,
				Kind:      chat.EventMessage,
				Content:   msg.Content,
			})
			if err != nil {
				return nil, err
			}
			seq = ev.Seq
		}
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		st.indexSessionVault(ctx, cp)
		st.indexMessageVault(ctx, cp, seq, string(chat.RoleUser), msg.Content)
		return map[string]any{"sent": true, "messageId": msg.ID, "seq": seq}, nil
	})

	r.Register("agentSession.queuedMessagesSendAll", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		var send, keep []aoQueuedMessage
		for _, msg := range meta.QueuedMessages {
			if msg.EditHeld {
				keep = append(keep, msg)
			} else {
				send = append(send, msg)
			}
		}
		meta.QueuedMessages = keep
		cp := meta.clone()
		st.mu.Unlock()
		sentCount := 0
		if len(send) > 0 {
			st.indexSessionVault(ctx, cp)
		}
		for _, msg := range send {
			var seq uint64
			if d.journal != nil {
				ev, err := d.journal.AppendEvent(ctx, chat.JournalEvent{
					SessionID: p.SessionID,
					Role:      chat.RoleUser,
					Kind:      chat.EventMessage,
					Content:   msg.Content,
				})
				if err != nil {
					return nil, err
				}
				seq = ev.Seq
			}
			st.indexMessageVault(ctx, cp, seq, string(chat.RoleUser), msg.Content)
			sentCount++
		}
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"sentCount": sentCount, "remaining": len(keep)}, nil
	})

	r.Register("agentSession.queuedMessagesResume", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		meta.QueuePaused = false
		rem := len(meta.QueuedMessages)
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"resumed": true, "remaining": rem}, nil
	})

	r.Register("agentSession.rewindCheckpoint", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID    string `json:"sessionId"`
			CheckpointID string `json:"checkpointId"`
			Label        string `json:"label"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if _, err := st.getOrLoadSession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		if d.journal == nil {
			return nil, contracts.ErrUnavailable
		}
		cpID := firstNonEmpty(p.CheckpointID, st.nextID("cp"))
		cp, err := d.journal.CreateCheckpoint(ctx, p.SessionID, cpID, p.Label)
		if err != nil {
			return nil, err
		}
		return cp, nil
	})

	r.Register("agentSession.rewind", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID    string `json:"sessionId"`
			CheckpointID string `json:"checkpointId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		if d.journal == nil {
			return nil, contracts.ErrUnavailable
		}
		cp, events, err := d.journal.RestoreCheckpoint(p.SessionID, p.CheckpointID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		meta.RewindCheckpointID = cp.ID
		meta.RewindSeq = cp.Seq
		aoAppendOp(meta, "rewind", cp.ID)
		metaCP := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, metaCP); err != nil {
			return nil, err
		}
		return map[string]any{"checkpoint": cp, "events": events}, nil
	})

	r.Register("agentSession.handoffStatus", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		hs := meta.clone().HandoffStatus
		st.mu.Unlock()
		if hs == nil {
			hs = map[string]any{
				"status":      "none",
				"sessionId":   p.SessionID,
				"owner":       "native",
				"direction":   nil,
				"phase":       "idle",
				"stage":       nil,
				"operationId": nil,
			}
		} else {
			if _, ok := hs["owner"]; !ok {
				hs["owner"] = "native"
			}
			if _, ok := hs["direction"]; !ok {
				hs["direction"] = nil
			}
			if _, ok := hs["phase"]; !ok {
				hs["phase"] = "idle"
			}
			if _, ok := hs["stage"]; !ok {
				hs["stage"] = nil
			}
			if _, ok := hs["operationId"]; !ok {
				hs["operationId"] = nil
			}
		}
		return hs, nil
	})

	r.Register("agentSession.readVisual", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID    string `json:"sessionId"`
			AttachmentID string `json:"attachmentId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if _, err := st.getOrLoadSession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		if d.journal == nil {
			return nil, contracts.ErrUnavailable
		}
		rec, _, err := d.journal.GetAttachment(p.SessionID, p.AttachmentID)
		if err != nil {
			return nil, err
		}
		return rec, nil
	})

	r.Register("agentSession.readVisualImage", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID    string `json:"sessionId"`
			AttachmentID string `json:"attachmentId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if _, err := st.getOrLoadSession(ctx, p.SessionID); err != nil {
			return nil, err
		}
		if d.journal == nil {
			return nil, contracts.ErrUnavailable
		}
		rec, data, err := d.journal.GetAttachment(p.SessionID, p.AttachmentID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"attachment": rec,
			"dataBase64": base64.StdEncoding.EncodeToString(data),
		}, nil
	})

	r.Register("agentSession.mcp", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if d.mcpHost == nil {
			return map[string]any{"servers": []string{}, "epoch": 0}, nil
		}
		return map[string]any{"servers": d.mcpHost.Servers(), "epoch": d.mcpHost.Epoch()}, nil
	})

	r.Register("agentSession.mcpAppDocument", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			URI       string `json:"uri"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		doc, ok := meta.MCPAppDocuments[p.URI]
		st.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("%w: mcp app document %q not found", contracts.ErrInvalidState, p.URI)
		}
		return map[string]any{"uri": p.URI, "document": doc}, nil
	})

	r.Register("agentSession.mcpAppReadResource", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ServerName string `json:"serverName"`
			URI        string `json:"uri"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if d.mcpHost == nil {
			return nil, contracts.ErrUnavailable
		}
		contents, err := d.mcpHost.ReadResource(ctx, p.ServerName, p.URI)
		if err != nil {
			return nil, err
		}
		return map[string]any{"serverName": p.ServerName, "uri": p.URI, "contents": contents}, nil
	})

	r.Register("agentSession.mcpAppCallTool", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ServerName string `json:"serverName"`
			ToolName   string `json:"toolName"`
			Args       any    `json:"args"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if d.mcpHost == nil {
			return nil, contracts.ErrUnavailable
		}
		res, err := d.mcpHost.CallTool(ctx, p.ServerName, p.ToolName, p.Args)
		if err != nil {
			return nil, err
		}
		return res, nil
	})

	r.Register("agentSession.mcpAppSetModelContext", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string         `json:"sessionId"`
			Context   map[string]any `json:"context"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		meta.MCPAppModelContext = p.Context
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID}, nil
	})

	r.Register("agentSession.cancelUsageLimitContinue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		meta.UsageLimitPaused = false
		meta.UpdatedAt = nowISO()
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID, "paused": false}, nil
	})

	r.Register("agentSession.resumeUsageLimitContinue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		meta.UsageLimitPaused = false
		meta.Status = "running"
		meta.UpdatedAt = nowISO()
		aoAppendOp(meta, "resumeUsageLimit", "resumed")
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID, "status": "running"}, nil
	})

	r.Register("agentSession.restartResumable", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := make([]*aoSessionMeta, 0)
		for _, meta := range st.sessions {
			if meta.RestartResumable {
				out = append(out, meta.clone())
			}
		}
		st.mu.Unlock()
		return map[string]any{"sessions": out, "count": len(out)}, nil
	})

	r.Register("agentSession.restartResumableDismiss", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		meta.RestartResumable = false
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID}, nil
	})

	r.Register("agentSession.restartResume", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		meta.RestartResumable = false
		meta.Status = "idle"
		aoAppendOp(meta, "restartResume", "resumed after restart")
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return cp, nil
	})

	r.Register("agentSession.restartContinue", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Prompt    string `json:"prompt"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Prompt != "" {
			return appendSessionMsg(ctx, p.SessionID, p.Prompt, "", "", false)
		}
		meta, err := st.getOrLoadSession(ctx, p.SessionID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		meta.RestartResumable = false
		meta.Status = "running"
		cp := meta.clone()
		st.mu.Unlock()
		if err := st.persistSessionMeta(ctx, cp); err != nil {
			return nil, err
		}
		return cp, nil
	})

	r.Register("agentSession.restartLaunchSettled", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Until     string `json:"until"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := strings.TrimSpace(p.SessionID)
		if sid != "" {
			meta, err := st.getOrLoadSession(ctx, sid)
			if err != nil {
				return nil, err
			}
			st.mu.Lock()
			meta.RestartSettled = true
			cp := meta.clone()
			st.mu.Unlock()
			if err := st.persistSessionMeta(ctx, cp); err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "sessionId": sid, "settled": true}, nil
		}
		switch p.Until {
		case "taken":
			return map[string]any{"sessions": []*aoSessionMeta{}}, nil
		case "", "settled":
			return map[string]any{
				"continuedSessionIds": []string{},
				"sessions":            []*aoSessionMeta{},
			}, nil
		default:
			return nil, fmt.Errorf("%w: invalid until %q (expected taken or settled)", contracts.ErrInvalidParams, p.Until)
		}
	})

	r.Register("agentSession.sleepWorkspace", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.WorktreeID) == "" {
			return nil, fmt.Errorf("%w: worktreeId is required", contracts.ErrInvalidParams)
		}
		var slept []*aoSessionMeta
		st.mu.Lock()
		for _, meta := range st.sessions {
			if meta.WorktreeID == p.WorktreeID && meta.Status != "closed" {
				meta.Status = "sleeping"
				meta.QueuePaused = true
				meta.UpdatedAt = nowISO()
				slept = append(slept, meta.clone())
			}
		}
		st.mu.Unlock()
		for _, meta := range slept {
			_ = st.persistSessionMeta(ctx, meta)
		}
		return map[string]any{"ok": true, "worktreeId": p.WorktreeID, "sleptCount": len(slept)}, nil
	})

	r.Register("agentSession.subscribe", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wsID, agentName := "", ""
		if meta, err := st.getOrLoadSession(ctx, p.SessionID); err == nil {
			wsID = meta.WorktreeID
			agentName = meta.Agent
		}
		cmds := st.commandsForAgent(agentName)
		wireCmds := make([]map[string]any, 0, len(cmds))
		for _, c := range cmds {
			name, _ := c["name"].(string)
			desc, _ := c["description"].(string)
			wireCmds = append(wireCmds, map[string]any{
				"name":        strings.TrimPrefix(name, "/"),
				"kind":        "command",
				"description": desc,
				"builtin":     true,
			})
		}
		subID, snap := st.structured.SubscribeSession(p.SessionID, wsID, agentName, wireCmds, call.Emit)
		_ = st.recordSubscription("agentSession", p.SessionID)
		return map[string]any{
			"subscriptionId": subID,
			"sessionId":      p.SessionID,
			"type":           snap["type"],
			"page":           snap["page"],
			"fence":          snap["fence"],
		}, nil
	})

	r.Register("agentSession.subscribeAvailability", func(_ context.Context, call rpc.CallContext, _ json.RawMessage) (any, error) {
		sub := st.recordSubscription("agentSession.availability", "")
		frame := st.buildAvailabilityFrame()
		if call.Emit != nil {
			call.Emit(frame)
		}
		return map[string]any{
			"subscriptionId": sub.ID,
			"type":           frame["type"],
			"agents":         frame["agents"],
		}, nil
	})

	r.Register("agentSession.subscribeStatus", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		subID, snap := st.structured.SubscribeStatus(call.Emit)
		_ = st.recordSubscription("agentSession.status", p.SessionID)
		statuses := make(map[string]string)
		st.mu.Lock()
		for id, meta := range st.sessions {
			if p.SessionID == "" || id == p.SessionID {
				statuses[id] = meta.Status
			}
		}
		st.mu.Unlock()
		return map[string]any{
			"subscriptionId": subID,
			"type":           snap["type"],
			"sessions":       snap["sessions"],
			"statuses":       statuses,
		}, nil
	})

	r.Register("agentSession.subscribeTurnCompletions", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sub := st.recordSubscription("agentSession.turnCompletions", p.SessionID)
		return map[string]any{"subscriptionId": sub.ID, "sessionId": p.SessionID}, nil
	})

	r.Register("agentSession.unsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		remA := st.removeSubscription(p.SubscriptionID)
		remB := st.structured.Unsubscribe(p.SubscriptionID)
		return map[string]any{"ok": true, "removed": remA || remB}, nil
	})
}

// buildAgentEntries returns upstream AgentSessionRegisteredAgent rows matching
// upstream/src/shared/agent-session/agent-discovery/agent-session-registered-agents.ts.
func (s *agentsOrchState) buildAgentEntries() []map[string]any {
	out := make([]map[string]any, 0, 4+len(acp.AllAgentIDs()))
	seen := make(map[string]struct{}, 4+len(acp.AllAgentIDs()))
	add := func(agent string, caps map[string]any) {
		key := strings.ToLower(strings.TrimSpace(agent))
		if key == "" {
			return
		}
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, map[string]any{
			"agent":        agent,
			"capabilities": caps,
		})
	}

	// Structured drivers (matching claude/codex/pi-rpc agent definitions upstream).
	add("claude", map[string]any{
		"rewind":              true,
		"fork":                "checkpoint",
		"compact":             true,
		"mcpServers":          true,
		"threadGoal":          false,
		"contextUsage":        true,
		"imagePrompts":        true,
		"steering":            "inject",
		"approvalEnforcement": "provider",
	})
	add("codex", map[string]any{
		"rewind":              true,
		"fork":                "checkpoint",
		"compact":             true,
		"mcpServers":          true,
		"threadGoal":          true,
		"contextUsage":        true,
		"imagePrompts":        true,
		"steering":            "inject",
		"approvalEnforcement": "provider",
	})
	add("pi", map[string]any{
		"rewind":              true,
		"portableRewind":      true,
		"fork":                "portable",
		"compact":             true,
		"threadGoal":          false,
		"contextUsage":        true,
		"imagePrompts":        true,
		"steering":            "inject",
		"approvalEnforcement": "provider",
	})
	add(pi.MicroPiAgentID, map[string]any{
		"rewind":              true,
		"portableRewind":      true,
		"fork":                "portable",
		"compact":             true,
		"threadGoal":          false,
		"contextUsage":        true,
		"imagePrompts":        true,
		"steering":            "inject",
		"approvalEnforcement": "provider",
	})

	// ACP dialect agents.
	for _, dl := range acp.Dialects() {
		steering := "queue"
		if dl.SteeringMode == acp.SteeringSession || dl.SteeringMode == acp.SteeringCommand || dl.SteeringMode == acp.SteeringPrompt {
			steering = "inject"
		}
		add(string(dl.ID), map[string]any{
			"rewind":              false,
			"compact":             dl.CompactCommand != "",
			"threadGoal":          false,
			"contextUsage":        false,
			"imagePrompts":        true,
			"steering":            steering,
			"approvalEnforcement": "orca",
		})
	}
	return out
}

// buildAvailabilityFrame returns an AgentSessionAvailabilityFrame matching
// upstream/src/shared/agent-session/agent-discovery/agent-session-agent-availability.ts.
func (s *agentsOrchState) buildAvailabilityFrame() map[string]any {
	dets := s.detectAllAgents()
	detByID := make(map[string]aoAgentDetection, len(dets))
	for _, det := range dets {
		detByID[strings.ToLower(strings.TrimSpace(det.ID))] = det
	}

	seen := make(map[string]struct{}, len(dets)+4)
	rows := make([]map[string]any, 0, len(dets)+4)
	addRow := func(agent string, found bool) {
		key := strings.ToLower(strings.TrimSpace(agent))
		if key == "" {
			return
		}
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		if found {
			rows = append(rows, map[string]any{
				"agent":       agent,
				"state":       "available",
				"chatProgram": "available",
			})
		} else {
			rows = append(rows, map[string]any{
				"agent":       agent,
				"state":       "unknown",
				"chatProgram": "missing",
			})
		}
	}

	for _, entry := range s.buildAgentEntries() {
		agent, _ := entry["agent"].(string)
		addRow(agent, detByID[strings.ToLower(agent)].Found)
	}
	for _, det := range dets {
		addRow(det.ID, det.Found)
	}
	return map[string]any{
		"type":   "availability",
		"agents": rows,
	}
}

// ============================================================================
// 8. agentSessionAttachment (7 methods)
// ============================================================================

func newAttachmentUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func attachmentImageMimeFromPath(p string) string {
	switch strings.ToLower(filepath.Ext(p)) {
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".gif":
		return "image/gif"
	case ".webp":
		return "image/webp"
	case ".bmp":
		return "image/bmp"
	case ".svg":
		return "image/svg+xml"
	case ".avif":
		return "image/avif"
	default:
		return ""
	}
}

func (d *Daemon) registerAgentSessionAttachmentNamespace(r *rpc.Router, st *agentsOrchState) {
	attachmentsRoot := func() string {
		return filepath.Join(d.cfg.DataRoot, "agent-session-attachments")
	}

	r.Register("agentSessionAttachment.uploadStart", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID    string `json:"sessionId"`
			Item         string `json:"item"`
			AttachmentID string `json:"attachmentId"`
			Name         string `json:"name"`
			MimeType     string `json:"mimeType"`
			ByteLength   int64  `json:"byteLength"`
			TotalBytes   int64  `json:"totalBytes"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.SessionID != "" {
			if _, err := st.getOrLoadSession(ctx, p.SessionID); err != nil {
				return nil, err
			}
		} else if strings.TrimSpace(p.Item) == "" {
			return nil, fmt.Errorf("%w: sessionId or item is required", contracts.ErrInvalidParams)
		}
		expectedBytes := p.ByteLength
		if expectedBytes == 0 {
			expectedBytes = p.TotalBytes
		}
		if expectedBytes < 0 || expectedBytes > aoMaxUploadBytes {
			return nil, fmt.Errorf("%w: upload size %d exceeds limit %d", contracts.ErrInvalidParams, expectedBytes, aoMaxUploadBytes)
		}
		cleanName := filepath.Base(strings.TrimSpace(p.Name))
		if cleanName == "" || cleanName == "." || cleanName == ".." {
			return nil, fmt.Errorf("%w: invalid attachment name", contracts.ErrInvalidParams)
		}
		uid := newAttachmentUUIDv4()
		aid := firstNonEmpty(p.AttachmentID, st.nextID("att"))
		mime := p.MimeType
		if mime == "" {
			mime = attachmentImageMimeFromPath(cleanName)
		}
		buf := &aoUploadBuffer{
			UploadID:     uid,
			SessionID:    p.SessionID,
			AttachmentID: aid,
			Name:         cleanName,
			MimeType:     mime,
			TotalBytes:   expectedBytes,
			CreatedAt:    nowISO(),
		}
		st.mu.Lock()
		st.uploads[uid] = buf
		st.mu.Unlock()
		return map[string]any{"uploadId": uid, "attachmentId": aid, "sessionId": p.SessionID, "name": cleanName}, nil
	})

	r.Register("agentSessionAttachment.uploadAppend", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID      string `json:"uploadId"`
			Offset        int64  `json:"offset"`
			ContentBase64 string `json:"contentBase64"`
			DataBase64    string `json:"dataBase64"`
			Text          string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		b64 := p.ContentBase64
		if b64 == "" {
			b64 = p.DataBase64
		}
		chunk, err := aoDecodeBytes(b64, p.Text)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		buf := st.uploads[p.UploadID]
		if buf == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: upload %q not found", contracts.ErrInvalidState, p.UploadID)
		}
		if p.ContentBase64 != "" && p.Offset > 0 && p.Offset != int64(len(buf.Data)) {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: attachment chunk offset %d does not match received %d", contracts.ErrInvalidParams, p.Offset, len(buf.Data))
		}
		if int64(len(buf.Data)+len(chunk)) > aoMaxUploadBytes {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: upload exceeds max size %d", contracts.ErrMessageTooBig, aoMaxUploadBytes)
		}
		buf.Data = append(buf.Data, chunk...)
		size := len(buf.Data)
		st.mu.Unlock()
		return map[string]any{"uploadId": p.UploadID, "receivedBytes": size}, nil
	})

	r.Register("agentSessionAttachment.uploadCommit", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID string `json:"uploadId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		buf := st.uploads[p.UploadID]
		delete(st.uploads, p.UploadID)
		st.mu.Unlock()
		if buf == nil {
			return nil, fmt.Errorf("%w: upload %q not found", contracts.ErrInvalidState, p.UploadID)
		}
		if buf.TotalBytes > 0 && int64(len(buf.Data)) != buf.TotalBytes {
			return nil, fmt.Errorf("%w: attachment upload incomplete (%d of %d bytes)", contracts.ErrInvalidParams, len(buf.Data), buf.TotalBytes)
		}
		// Persist in upstream's canonical <dataRoot>/agent-session-attachments/<uuid>/<name> layout
		// so isCommittedAgentSessionAttachmentPath(path) and agentSessionAttachment.read({path}) work.
		uploadDir := filepath.Join(attachmentsRoot(), buf.UploadID)
		if err := os.MkdirAll(uploadDir, 0o700); err != nil {
			return nil, err
		}
		finalPath := filepath.Join(uploadDir, buf.Name)
		tmpPath := filepath.Join(uploadDir, ".upload.part")
		if err := os.WriteFile(tmpPath, buf.Data, 0o600); err != nil {
			return nil, err
		}
		if err := os.Rename(tmpPath, finalPath); err != nil {
			_ = os.Remove(tmpPath)
			return nil, err
		}
		if d.journal != nil && buf.SessionID != "" {
			_, _ = d.journal.SaveAttachment(ctx, buf.SessionID, buf.AttachmentID, buf.Name, buf.MimeType, buf.Data)
		}
		return map[string]any{
			"path":       finalPath,
			"name":       buf.Name,
			"byteLength": len(buf.Data),
			"id":         buf.AttachmentID,
			"sessionId":  buf.SessionID,
			"mimeType":   buf.MimeType,
		}, nil
	})

	r.Register("agentSessionAttachment.uploadAbort", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID string `json:"uploadId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		_, existed := st.uploads[p.UploadID]
		delete(st.uploads, p.UploadID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "aborted": existed, "uploadId": p.UploadID}, nil
	})

	r.Register("agentSessionAttachment.uploadStream", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			AttachmentID  string `json:"attachmentId"`
			Name          string `json:"name"`
			MimeType      string `json:"mimeType"`
			ContentBase64 string `json:"contentBase64"`
			DataBase64    string `json:"dataBase64"`
			Text          string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		b64 := p.ContentBase64
		if b64 == "" {
			b64 = p.DataBase64
		}
		data, err := aoDecodeBytes(b64, p.Text)
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > aoMaxUploadBytes {
			return nil, fmt.Errorf("%w: upload exceeds max size %d", contracts.ErrMessageTooBig, aoMaxUploadBytes)
		}
		if d.journal == nil {
			return nil, contracts.ErrUnavailable
		}
		aid := firstNonEmpty(p.AttachmentID, st.nextID("att"))
		return d.journal.SaveAttachment(ctx, p.SessionID, aid, p.Name, p.MimeType, data)
	})

	r.Register("agentSessionAttachment.read", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Path         string `json:"path"`
			SessionID    string `json:"sessionId"`
			AttachmentID string `json:"attachmentId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		// Upstream preview path: { path: "<dataRoot>/agent-session-attachments/<uuid>/<name>" }
		if strings.TrimSpace(p.Path) != "" {
			root := filepath.Clean(attachmentsRoot())
			target := filepath.Clean(strings.TrimSpace(p.Path))
			rel, err := filepath.Rel(root, target)
			if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
				return nil, fmt.Errorf("%w: Not an attachment image", contracts.ErrInvalidParams)
			}
			mime := attachmentImageMimeFromPath(target)
			if mime == "" {
				return nil, fmt.Errorf("%w: Not an attachment image", contracts.ErrInvalidParams)
			}
			data, err := os.ReadFile(target)
			if err != nil {
				return nil, fmt.Errorf("%w: Not an attachment image", contracts.ErrInvalidParams)
			}
			return map[string]any{
				"content":  base64.StdEncoding.EncodeToString(data),
				"isBinary": true,
				"isImage":  true,
				"mimeType": mime,
			}, nil
		}
		if d.journal == nil {
			return nil, contracts.ErrUnavailable
		}
		rec, data, err := d.journal.GetAttachment(p.SessionID, p.AttachmentID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"attachment": rec,
			"dataBase64": base64.StdEncoding.EncodeToString(data),
		}, nil
	})

	r.Register("agentSessionAttachment.readTextChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID    string `json:"sessionId"`
			AttachmentID string `json:"attachmentId"`
			Offset       int    `json:"offset"`
			Limit        int    `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if d.journal == nil {
			return nil, contracts.ErrUnavailable
		}
		rec, data, err := d.journal.GetAttachment(p.SessionID, p.AttachmentID)
		if err != nil {
			return nil, err
		}
		chunk, nextOffset, eof := aoReadChunkUTF8(data, p.Offset, p.Limit)
		return map[string]any{
			"attachmentId": rec.ID,
			"text":         chunk,
			"offset":       p.Offset,
			"nextOffset":   nextOffset,
			"eof":          eof,
			"totalBytes":   len(data),
		}, nil
	})
}

// ============================================================================
// 9. orchestration (65 methods)
// ============================================================================

func (d *Daemon) registerOrchestrationNamespace(r *rpc.Router, st *agentsOrchState) {
	// --- Core T-08 & T-09 ---
	r.Register("orchestration.approvalAnswer", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID                 string `json:"id"`
			HoldID             string `json:"holdId"`
			ApprovalID         string `json:"approvalId"`
			Dispatch           string `json:"dispatch"`
			Prompt             string `json:"prompt"`
			CurrentIncarnation uint64 `json:"currentIncarnation"`
			Incarnation        uint64 `json:"incarnation"`
			Decision           string `json:"decision"`
			Reason             string `json:"reason"`
			ByPerson           bool   `json:"byPerson"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		holdID := firstNonEmpty(p.ID, p.HoldID, p.ApprovalID, p.Dispatch, p.Prompt)
		if holdID == "" {
			return nil, fmt.Errorf("%w: approval hold id is required", contracts.ErrInvalidParams)
		}
		dec, err := aoExtractApprovalDecision(p.Decision)
		if err != nil {
			return nil, err
		}
		inc := p.CurrentIncarnation
		if inc == 0 {
			inc = p.Incarnation
		}
		if d.approvalsContract == nil {
			return nil, contracts.ErrUnavailable
		}
		isPerson := !call.DelegatedMobile && (p.ByPerson || call.Scope == rpc.CallerScopeDesktop)
		var eff contracts.ApprovalDecision
		if isPerson {
			eff, err = d.approvalsContract.AnswerAsPerson(holdID, inc, dec)
		} else {
			eff, err = d.approvalsContract.Answer(holdID, inc, dec, false)
		}
		if err != nil {
			return nil, err
		}
		resp := map[string]any{"id": holdID, "decision": eff, "byPerson": isPerson}
		if p.Reason != "" {
			resp["reason"] = p.Reason
		}
		return resp, nil
	})

	r.Register("orchestration.check", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Terminal   string `json:"terminal"`
			To         string `json:"to"`
			Address    string `json:"address"`
			Unread     bool   `json:"unread"`
			UnreadOnly bool   `json:"unreadOnly"`
			Wait       bool   `json:"wait"`
			TimeoutMs  int    `json:"timeoutMs"`
		}
		if len(params) > 0 {
			if err := decodeParams(params, &p); err != nil {
				return nil, err
			}
		}
		target := firstNonEmpty(p.Terminal, p.To, p.Address)
		unreadOnly := p.Unread || p.UnreadOnly
		wantMail := target != "" || unreadOnly || p.Wait

		collectMessages := func() []aoOrchMessage {
			st.mu.Lock()
			defer st.mu.Unlock()
			out := make([]aoOrchMessage, 0)
			for _, msg := range st.orch.Messages {
				if target != "" && msg.To != target {
					continue
				}
				if unreadOnly && msg.Read {
					continue
				}
				out = append(out, msg)
			}
			return out
		}

		var msgs []aoOrchMessage
		if wantMail {
			msgs = collectMessages()
			if p.Wait && len(msgs) == 0 && d.events != nil {
				waitMs := p.TimeoutMs
				if waitMs <= 0 {
					waitMs = aoDefaultWaitMs
				}
				if waitMs > aoMaxWaitMs {
					waitMs = aoMaxWaitMs
				}
				ch, unsub := d.events.Subscribe(16)
				defer unsub()
				timer := time.NewTimer(time.Duration(waitMs) * time.Millisecond)
				defer timer.Stop()
				for len(msgs) == 0 {
					select {
					case ev, ok := <-ch:
						if !ok {
							goto doneWait
						}
						if ev.Topic == "orchestration.message" {
							msgs = collectMessages()
						}
					case <-timer.C:
						goto doneWait
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
			}
		}
	doneWait:

		var conv orchestration.DagConvergence
		var epoch uint64
		var state orchestration.State
		if d.orchestrator != nil {
			conv = d.orchestrator.Convergence()
			epoch = d.orchestrator.LastDispatchedEpoch()
			state = d.orchestrator.State()
		}
		openApprovals := 0
		if d.approvalBook != nil {
			openApprovals = d.approvalBook.OpenCount()
		}
		st.mu.Lock()
		runs := len(st.orch.Runs)
		tasks := len(st.orch.Tasks)
		workers := len(st.orch.Workers)
		st.mu.Unlock()
		resp := map[string]any{
			"convergence":         conv,
			"convergenceName":     conv.String(),
			"lastDispatchedEpoch": epoch,
			"circuitOpen":         state.CircuitOpen,
			"consecutiveFailures": state.ConsecutiveFailures,
			"openApprovals":       openApprovals,
			"runs":                runs,
			"tasks":               tasks,
			"workers":             workers,
		}
		if wantMail {
			unreadCount := 0
			for _, m := range msgs {
				if !m.Read {
					unreadCount++
				}
			}
			resp["terminal"] = target
			resp["messages"] = msgs
			resp["count"] = len(msgs)
			resp["unreadCount"] = unreadCount
		}
		return resp, nil
	})

	r.Register("orchestration.reset", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ResetAll bool `json:"resetAll"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if d.orchestrator != nil {
			d.orchestrator.ResetCircuit()
		}
		if p.ResetAll {
			st.mu.Lock()
			st.orch = aoOrchSnapshot{
				Runs:             make(map[string]*aoOrchRun),
				Tasks:            make(map[string]*aoOrchTask),
				Gates:            make(map[string]*aoOrchGate),
				Requests:         make(map[string]*aoOrchRequest),
				PeerMail:         make(map[string]*aoPeerMail),
				Dispatches:       make(map[string]*aoDispatchRecord),
				Workers:          make(map[string]*aoOrchWorker),
				Federated:        make(map[string]*aoFederatedEntry),
				Parties:          make(map[string]*aoParty),
				SessionAddresses: make(map[string]string),
			}
			st.mu.Unlock()
			if err := st.persistOrch(ctx); err != nil {
				return nil, err
			}
		}
		return map[string]any{"ok": true}, nil
	})

	r.Register("orchestration.dispatch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TaskID  string `json:"taskId"`
			Epoch   uint64 `json:"epoch"`
			Consume bool   `json:"consume"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if d.orchestrator == nil {
			return nil, contracts.ErrUnavailable
		}
		tok, err := d.orchestrator.IssueToken(p.TaskID, p.Epoch)
		if err != nil {
			return nil, err
		}
		consumed := false
		if p.Consume {
			if err := d.orchestrator.ConsumeToken(tok.Token); err != nil {
				return nil, err
			}
			consumed = true
			tok.InFlight = true
		}
		rec := aoDispatchRecord{
			Token:     tok.Token,
			TaskID:    p.TaskID,
			Epoch:     p.Epoch,
			Consumed:  consumed,
			CreatedAt: nowISO(),
		}
		st.mu.Lock()
		cp := rec
		st.orch.Dispatches[tok.Token] = &cp
		st.mu.Unlock()
		_ = st.persistOrch(ctx)
		return tok, nil
	})

	r.Register("orchestration.dispatchShow", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Token  string `json:"token"`
			TaskID string `json:"taskId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		if p.Token != "" {
			rec, ok := st.orch.Dispatches[p.Token]
			if !ok {
				return nil, fmt.Errorf("%w: dispatch %q not found", contracts.ErrInvalidState, p.Token)
			}
			return *rec, nil
		}
		out := make([]aoDispatchRecord, 0)
		for _, rec := range st.orch.Dispatches {
			if p.TaskID == "" || rec.TaskID == p.TaskID {
				out = append(out, *rec)
			}
		}
		return map[string]any{"dispatches": out, "count": len(out)}, nil
	})

	// --- Runs ---
	createRun := func(ctx context.Context, id, title, goal, worktreeID string, epoch uint64) (aoOrchRun, error) {
		if id == "" {
			id = st.nextID("run")
		}
		if epoch > 0 && d.orchestrator != nil {
			if err := d.orchestrator.CatchUpRun(ctx, epoch); err != nil {
				return aoOrchRun{}, err
			}
		}
		ts := nowISO()
		run := aoOrchRun{
			ID:         id,
			Title:      firstNonEmpty(title, id),
			Goal:       goal,
			WorktreeID: worktreeID,
			Status:     "active",
			Epoch:      epoch,
			CreatedAt:  ts,
			UpdatedAt:  ts,
		}
		st.mu.Lock()
		cp := run
		st.orch.Runs[id] = &cp
		st.orch.CurrentRunID = id
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return aoOrchRun{}, err
		}
		st.publish("orchestration.run", run)
		return run, nil
	}

	r.Register("orchestration.run", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string `json:"id"`
			RunID      string `json:"runId"`
			Title      string `json:"title"`
			Goal       string `json:"goal"`
			WorktreeID string `json:"worktreeId"`
			Epoch      uint64 `json:"epoch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return createRun(ctx, firstNonEmpty(p.RunID, p.ID), p.Title, p.Goal, p.WorktreeID, p.Epoch)
	})

	r.Register("orchestration.runCreate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string `json:"id"`
			Title      string `json:"title"`
			Goal       string `json:"goal"`
			WorktreeID string `json:"worktreeId"`
			Epoch      uint64 `json:"epoch"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return createRun(ctx, p.ID, p.Title, p.Goal, p.WorktreeID, p.Epoch)
	})

	r.Register("orchestration.runCurrent", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		if st.orch.CurrentRunID == "" {
			return map[string]any{"run": nil}, nil
		}
		run := st.orch.Runs[st.orch.CurrentRunID]
		if run == nil {
			return map[string]any{"run": nil}, nil
		}
		return map[string]any{"run": *run}, nil
	})

	r.Register("orchestration.runList", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		out := make([]aoOrchRun, 0, len(st.orch.Runs))
		for _, run := range st.orch.Runs {
			out = append(out, *run)
		}
		cur := st.orch.CurrentRunID
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"runs": out, "currentRunId": cur, "count": len(out)}, nil
	})

	r.Register("orchestration.runShow", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			RunID string `json:"runId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rid := firstNonEmpty(p.RunID, p.ID, st.orch.CurrentRunID)
		run := st.orch.Runs[rid]
		if run == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: run %q not found", contracts.ErrInvalidState, rid)
		}
		runCopy := *run
		var tasks []aoOrchTask
		for _, t := range st.orch.Tasks {
			if t.RunID == rid {
				tasks = append(tasks, *t)
			}
		}
		var gates []aoOrchGate
		for _, g := range st.orch.Gates {
			if g.RunID == rid {
				gates = append(gates, *g)
			}
		}
		var workers []aoOrchWorker
		for _, w := range st.orch.Workers {
			if w.RunID == rid {
				workers = append(workers, *w)
			}
		}
		st.mu.Unlock()
		conv := ""
		if d.orchestrator != nil {
			conv = d.orchestrator.Convergence().String()
		}
		return map[string]any{"run": runCopy, "tasks": tasks, "gates": gates, "workers": workers, "convergence": conv}, nil
	})

	r.Register("orchestration.runStop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			RunID string `json:"runId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		rid := firstNonEmpty(p.RunID, p.ID, st.orch.CurrentRunID)
		run := st.orch.Runs[rid]
		if run == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: run %q not found", contracts.ErrInvalidState, rid)
		}
		run.Status = "stopped"
		run.UpdatedAt = nowISO()
		var toStop []aoOrchWorker
		for _, w := range st.orch.Workers {
			if w.RunID == rid && w.Status == "running" {
				w.Status = "stopped"
				w.UpdatedAt = nowISO()
				toStop = append(toStop, *w)
			}
		}
		st.mu.Unlock()
		for _, w := range toStop {
			if d.ptyMux != nil && w.PTYID != "" {
				_ = d.ptyMux.BeginTermination(w.PTYID, w.IncarnationID)
			}
			if d.approvalBook != nil {
				d.approvalBook.MarkRestarted(w.ID)
			}
		}
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "runId": rid, "stoppedWorkers": len(toStop)}, nil
	})

	r.Register("orchestration.runUse", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID    string `json:"id"`
			RunID string `json:"runId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rid := firstNonEmpty(p.RunID, p.ID)
		st.mu.Lock()
		run := st.orch.Runs[rid]
		if run == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: run %q not found", contracts.ErrInvalidState, rid)
		}
		st.orch.CurrentRunID = rid
		cp := *run
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "run": cp}, nil
	})

	r.Register("orchestration.peerRunCancel", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RunID string `json:"runId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.RunID) == "" {
			return nil, fmt.Errorf("%w: runId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		run := st.orch.Runs[p.RunID]
		if run != nil {
			run.Status = "cancelled"
			run.UpdatedAt = nowISO()
		}
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "runId": p.RunID, "status": "cancelled"}, nil
	})

	// --- Tasks ---
	r.Register("orchestration.taskCreate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string            `json:"id"`
			RunID     string            `json:"runId"`
			Title     string            `json:"title"`
			Assignee  string            `json:"assignee"`
			DependsOn []string          `json:"dependsOn"`
			Status    string            `json:"status"`
			Meta      map[string]string `json:"meta"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := firstNonEmpty(p.ID, st.nextID("task"))
		targetStatus := contracts.TaskPending
		if p.Status != "" {
			var err error
			targetStatus, err = aoParseTaskStatus(p.Status)
			if err != nil {
				return nil, err
			}
		}
		if d.orchestrator != nil && targetStatus != contracts.TaskPending {
			if err := d.orchestrator.MarkTaskStatus(id, targetStatus); err != nil {
				return nil, err
			}
		}
		st.mu.Lock()
		rid := firstNonEmpty(p.RunID, st.orch.CurrentRunID)
		ts := nowISO()
		task := aoOrchTask{
			ID:        id,
			RunID:     rid,
			Title:     firstNonEmpty(p.Title, id),
			Assignee:  p.Assignee,
			DependsOn: p.DependsOn,
			Status:    string(targetStatus),
			Meta:      p.Meta,
			CreatedAt: ts,
			UpdatedAt: ts,
		}
		cp := task
		st.orch.Tasks[id] = &cp
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return task, nil
	})

	r.Register("orchestration.taskList", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Run    string `json:"run"`
			RunID  string `json:"runId"`
			Status string `json:"status"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		targetRun := firstNonEmpty(p.RunID, p.Run)
		st.mu.Lock()
		raw := make([]aoOrchTask, 0, len(st.orch.Tasks))
		for _, t := range st.orch.Tasks {
			raw = append(raw, *t)
		}
		st.mu.Unlock()
		out := make([]aoOrchTask, 0, len(raw))
		for _, cp := range raw {
			if d.orchestrator != nil {
				if live, ok := d.orchestrator.TaskState(cp.ID); ok {
					cp.Status = live.String()
				}
			}
			if targetRun != "" && cp.RunID != targetRun {
				continue
			}
			if p.Status != "" && !strings.EqualFold(cp.Status, p.Status) {
				continue
			}
			out = append(out, cp)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"tasks": out, "count": len(out)}, nil
	})

	r.Register("orchestration.taskUpdate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string            `json:"id"`
			TaskID   string            `json:"taskId"`
			Title    string            `json:"title"`
			Assignee string            `json:"assignee"`
			Status   string            `json:"status"`
			Meta     map[string]string `json:"meta"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		tid := firstNonEmpty(p.TaskID, p.ID)
		if tid == "" {
			return nil, fmt.Errorf("%w: taskId is required", contracts.ErrInvalidParams)
		}
		if p.Status != "" {
			target, err := aoParseTaskStatus(p.Status)
			if err != nil {
				return nil, err
			}
			if d.orchestrator != nil {
				if err := d.orchestrator.MarkTaskStatus(tid, target); err != nil {
					return nil, err
				}
			}
		}
		st.mu.Lock()
		t := st.orch.Tasks[tid]
		if t == nil {
			ts := nowISO()
			t = &aoOrchTask{ID: tid, RunID: st.orch.CurrentRunID, Title: tid, Status: string(contracts.TaskPending), CreatedAt: ts}
			st.orch.Tasks[tid] = t
		}
		if p.Title != "" {
			t.Title = p.Title
		}
		if p.Assignee != "" {
			t.Assignee = p.Assignee
		}
		if p.Status != "" {
			t.Status = strings.ToLower(strings.TrimSpace(p.Status))
		}
		if p.Meta != nil {
			t.Meta = p.Meta
		}
		t.UpdatedAt = nowISO()
		cp := *t
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return cp, nil
	})

	// --- Gates ---
	r.Register("orchestration.gateCreate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			RunID  string `json:"runId"`
			TaskID string `json:"taskId"`
			Kind   string `json:"kind"`
			Title  string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		gid := firstNonEmpty(p.ID, st.nextID("gate"))
		st.mu.Lock()
		gate := aoOrchGate{
			ID:        gid,
			RunID:     firstNonEmpty(p.RunID, st.orch.CurrentRunID),
			TaskID:    p.TaskID,
			Kind:      firstNonEmpty(p.Kind, "approval"),
			Title:     firstNonEmpty(p.Title, gid),
			Status:    "open",
			CreatedAt: nowISO(),
		}
		cp := gate
		st.orch.Gates[gid] = &cp
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return gate, nil
	})

	r.Register("orchestration.gateList", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RunID  string `json:"runId"`
			Status string `json:"status"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]aoOrchGate, 0, len(st.orch.Gates))
		for _, g := range st.orch.Gates {
			if p.RunID != "" && g.RunID != p.RunID {
				continue
			}
			if p.Status != "" && !strings.EqualFold(g.Status, p.Status) {
				continue
			}
			out = append(out, *g)
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"gates": out, "count": len(out)}, nil
	})

	r.Register("orchestration.gateResolve", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID         string `json:"id"`
			GateID     string `json:"gateId"`
			Status     string `json:"status"`
			Resolution string `json:"resolution"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		gid := firstNonEmpty(p.GateID, p.ID)
		status := strings.ToLower(firstNonEmpty(p.Status, "approved"))
		if status != "approved" && status != "rejected" && status != "cancelled" {
			return nil, fmt.Errorf("%w: invalid gate resolution status %q", contracts.ErrInvalidParams, status)
		}
		st.mu.Lock()
		gate := st.orch.Gates[gid]
		if gate == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: gate %q not found", contracts.ErrInvalidState, gid)
		}
		if gate.Status != "open" {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: gate %q already resolved (%s)", contracts.ErrInvalidState, gid, gate.Status)
		}
		gate.Status = status
		gate.Resolution = p.Resolution
		gate.ResolvedAt = nowISO()
		cp := *gate
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return cp, nil
	})

	// --- Messaging, Brief, Identity & Parties ---
	r.Register("orchestration.send", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Run     string `json:"run"`
			RunID   string `json:"runId"`
			From    string `json:"from"`
			To      string `json:"to"`
			Subject string `json:"subject"`
			Body    string `json:"body"`
			Message string `json:"message"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.To) == "" {
			return nil, fmt.Errorf("%w: to is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		runID := firstNonEmpty(p.RunID, p.Run, st.orch.CurrentRunID)
		msg := aoOrchMessage{
			ID:        st.nextID("msg"),
			RunID:     runID,
			From:      p.From,
			To:        p.To,
			Subject:   p.Subject,
			Body:      firstNonEmpty(p.Body, p.Message),
			Kind:      "send",
			CreatedAt: nowISO(),
		}
		st.orch.Messages = append(st.orch.Messages, msg)
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		st.publish("orchestration.message", msg)
		return msg, nil
	})

	r.Register("orchestration.ask", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Run    string `json:"run"`
			RunID  string `json:"runId"`
			From   string `json:"from"`
			To     string `json:"to"`
			Prompt string `json:"prompt"`
			Body   string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.To) == "" {
			return nil, fmt.Errorf("%w: to is required", contracts.ErrInvalidParams)
		}
		reqID := st.nextID("req")
		ts := nowISO()
		prompt := firstNonEmpty(p.Prompt, p.Body)
		st.mu.Lock()
		runID := firstNonEmpty(p.RunID, p.Run, st.orch.CurrentRunID)
		req := aoOrchRequest{
			ID:        reqID,
			From:      p.From,
			To:        p.To,
			Prompt:    prompt,
			Status:    "open",
			CreatedAt: ts,
		}
		msg := aoOrchMessage{
			ID:        st.nextID("msg"),
			RunID:     runID,
			From:      p.From,
			To:        p.To,
			Body:      prompt,
			Kind:      "ask",
			RequestID: reqID,
			CreatedAt: ts,
		}
		cp := req
		st.orch.Requests[reqID] = &cp
		st.orch.Messages = append(st.orch.Messages, msg)
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		st.publish("orchestration.message", msg)
		return req, nil
	})

	r.Register("orchestration.reply", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string `json:"id"`
			RequestID string `json:"requestId"`
			From      string `json:"from"`
			Reply     string `json:"reply"`
			Answer    string `json:"answer"`
			Body      string `json:"body"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		reqID := firstNonEmpty(p.RequestID, p.ID)
		st.mu.Lock()
		req := st.orch.Requests[reqID]
		if req == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: request %q not found", contracts.ErrInvalidState, reqID)
		}
		if req.Status == "replied" {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: request %q already replied", contracts.ErrInvalidState, reqID)
		}
		body := firstNonEmpty(p.Reply, p.Body, p.Answer)
		ts := nowISO()
		req.Status = "replied"
		req.Reply = body
		req.RepliedAt = ts
		cp := *req
		replyMsg := aoOrchMessage{
			ID:        st.nextID("msg"),
			RunID:     st.orch.CurrentRunID,
			From:      firstNonEmpty(p.From, req.To),
			To:        req.From,
			Body:      body,
			Kind:      "reply",
			RequestID: req.ID,
			CreatedAt: ts,
		}
		st.orch.Messages = append(st.orch.Messages, replyMsg)
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		st.publish("orchestration.message", replyMsg)
		return cp, nil
	})

	r.Register("orchestration.inbox", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Run        string `json:"run"`
			RunID      string `json:"runId"`
			Terminal   string `json:"terminal"`
			To         string `json:"to"`
			Address    string `json:"address"`
			Unread     bool   `json:"unread"`
			UnreadOnly bool   `json:"unreadOnly"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		target := firstNonEmpty(p.Address, p.Terminal, p.To)
		targetRun := firstNonEmpty(p.RunID, p.Run)
		unreadOnly := p.Unread || p.UnreadOnly
		st.mu.Lock()
		curRunID := st.orch.CurrentRunID
		out := make([]aoOrchMessage, 0)
		for _, msg := range st.orch.Messages {
			if target != "" && msg.To != target {
				continue
			}
			if targetRun != "" && msg.RunID != targetRun {
				continue
			}
			if unreadOnly && msg.Read {
				continue
			}
			out = append(out, msg)
		}
		st.mu.Unlock()
		return map[string]any{"run_id": firstNonEmpty(targetRun, curRunID), "messages": out, "count": len(out)}, nil
	})

	r.Register("orchestration.brief", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var conv string
		var epoch uint64
		var circuitOpen bool
		if d.orchestrator != nil {
			conv = d.orchestrator.Convergence().String()
			epoch = d.orchestrator.LastDispatchedEpoch()
			circuitOpen = d.orchestrator.State().CircuitOpen
		}
		openApprovals := 0
		if d.approvalBook != nil {
			openApprovals = d.approvalBook.OpenCount()
		}
		st.mu.Lock()
		var curRun any
		if r := st.orch.Runs[st.orch.CurrentRunID]; r != nil {
			curRun = *r
		}
		openGates := 0
		for _, g := range st.orch.Gates {
			if g.Status == "open" {
				openGates++
			}
		}
		openReqs := 0
		for _, req := range st.orch.Requests {
			if req.Status == "open" {
				openReqs++
			}
		}
		brief := map[string]any{
			"currentRun":          curRun,
			"convergence":         conv,
			"lastDispatchedEpoch": epoch,
			"circuitOpen":         circuitOpen,
			"runCount":            len(st.orch.Runs),
			"taskCount":           len(st.orch.Tasks),
			"workerCount":         len(st.orch.Workers),
			"openGates":           openGates,
			"openRequests":        openReqs,
			"openApprovals":       openApprovals,
			"federatedCount":      len(st.orch.Federated),
			"generatedAt":         nowISO(),
		}
		st.mu.Unlock()
		return brief, nil
	})

	r.Register("orchestration.callerShow", func(_ context.Context, call rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.Lock()
		runID := st.orch.CurrentRunID
		st.mu.Unlock()
		return map[string]any{
			"deviceId": call.DeviceID,
			"socketId": call.SocketID,
			"scope":    string(call.Scope),
			"hostId":   d.cfg.HostID,
			"runId":    runID,
		}, nil
	})

	r.Register("orchestration.requestShow", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			RequestID string `json:"requestId"`
			ID        string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rid := firstNonEmpty(p.RequestID, p.ID)
		st.mu.Lock()
		req := st.orch.Requests[rid]
		st.mu.Unlock()
		if req == nil {
			return nil, fmt.Errorf("%w: request %q not found", contracts.ErrInvalidState, rid)
		}
		return *req, nil
	})

	r.Register("orchestration.sessionAddress", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.SessionID) == "" {
			return nil, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		addr, ok := st.orch.SessionAddresses[p.SessionID]
		if !ok {
			addr = "orca_session_id:" + p.SessionID
			st.orch.SessionAddresses[p.SessionID] = addr
		}
		st.mu.Unlock()
		if !ok {
			_ = st.persistOrch(ctx)
		}
		return map[string]any{
			"orcaSessionId": p.SessionID,
			"sessionId":     p.SessionID,
			"address":       addr,
		}, nil
	})

	extractSessionIDFromParty := func(address, sessionID string) string {
		if strings.TrimSpace(sessionID) != "" {
			return strings.TrimSpace(sessionID)
		}
		a := strings.TrimSpace(address)
		if strings.HasPrefix(a, "orca_session_id:") {
			return strings.TrimSpace(strings.TrimPrefix(a, "orca_session_id:"))
		}
		if idx := strings.LastIndex(a, "/session/"); idx >= 0 {
			return strings.TrimSpace(a[idx+len("/session/"):])
		}
		return ""
	}

	r.Register("orchestration.partyLocation", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Address   string `json:"address"`
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := extractSessionIDFromParty(p.Address, p.SessionID)

		st.mu.Lock()
		if p.Address != "" {
			if pt, ok := st.orch.Parties[p.Address]; ok {
				cp := *pt
				st.mu.Unlock()
				wtID := wsStripIDPrefix(cp.WorktreeID)
				out := map[string]any{
					"address":    cp.Address,
					"sessionId":  firstNonEmpty(cp.SessionID, sid),
					"worktreeId": wtID,
					"hostId":     firstNonEmpty(cp.HostID, d.cfg.HostID),
					"openedAt":   cp.OpenedAt,
				}
				if out["sessionId"] != "" && wtID != "" {
					out["location"] = map[string]any{
						"kind":       "chat",
						"sessionId":  out["sessionId"],
						"worktreeId": wtID,
					}
				} else {
					out["location"] = nil
				}
				return out, nil
			}
		}
		if sid != "" {
			if addr := st.orch.SessionAddresses[sid]; addr != "" {
				if pt, ok := st.orch.Parties[addr]; ok {
					cp := *pt
					st.mu.Unlock()
					wtID := wsStripIDPrefix(cp.WorktreeID)
					out := map[string]any{
						"address":    cp.Address,
						"sessionId":  sid,
						"worktreeId": wtID,
						"hostId":     firstNonEmpty(cp.HostID, d.cfg.HostID),
						"openedAt":   cp.OpenedAt,
					}
					if wtID != "" {
						out["location"] = map[string]any{
							"kind":       "chat",
							"sessionId":  sid,
							"worktreeId": wtID,
						}
					} else {
						out["location"] = nil
					}
					return out, nil
				}
			}
		}
		st.mu.Unlock()

		// Resolve directly from structured sessions or Bot chats!
		if sid != "" {
			if meta, err := st.getOrLoadSession(ctx, sid); err == nil {
				wtID := wsStripIDPrefix(meta.WorktreeID)
				addr := firstNonEmpty(p.Address, "orca_session_id:"+sid)
				return map[string]any{
					"location": map[string]any{
						"kind":       "chat",
						"sessionId":  sid,
						"worktreeId": wtID,
					},
					"address":    addr,
					"sessionId":  sid,
					"worktreeId": wtID,
					"hostId":     d.cfg.HostID,
				}, nil
			}
			if bsid, wtID, agent, title, ok := st.resolveBotChatSession(ctx, sid); ok {
				meta := st.ensureMaterializedSession(ctx, bsid, wtID, agent, title)
				d.EnsureAgentSessionTab(ctx, wtID, meta.ID, meta.Agent, meta.Title)
				addr := firstNonEmpty(p.Address, "orca_session_id:"+bsid)
				return map[string]any{
					"location": map[string]any{
						"kind":       "chat",
						"sessionId":  bsid,
						"worktreeId": wtID,
					},
					"address":    addr,
					"sessionId":  bsid,
					"worktreeId": wtID,
					"hostId":     d.cfg.HostID,
				}, nil
			}
		}

		// Per upstream OrchestrationPartyLocationResult contract: unknown party returns { location: null }.
		return map[string]any{"location": nil, "address": p.Address, "sessionId": sid, "hostId": d.cfg.HostID}, nil
	})

	r.Register("orchestration.partyOpen", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Address    string `json:"address"`
			SessionID  string `json:"sessionId"`
			WorktreeID string `json:"worktreeId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := extractSessionIDFromParty(p.Address, p.SessionID)
		wtID := wsStripIDPrefix(p.WorktreeID)
		agent := ""
		title := ""

		if sid != "" {
			if meta, err := st.getOrLoadSession(ctx, sid); err == nil {
				wtID = firstNonEmpty(wtID, wsStripIDPrefix(meta.WorktreeID))
				agent = meta.Agent
				title = meta.Title
			} else if bsid, bwt, bagent, btitle, ok := st.resolveBotChatSession(ctx, sid); ok {
				sid = bsid
				wtID = firstNonEmpty(wtID, bwt)
				agent = bagent
				title = btitle
				meta = st.ensureMaterializedSession(ctx, sid, wtID, agent, title)
				wtID = wsStripIDPrefix(meta.WorktreeID)
			}
		}

		addr := p.Address
		if addr == "" && sid != "" {
			addr = "orca_session_id:" + sid
		}
		if addr == "" {
			addr = st.nextID("party")
		}
		if sid != "" && wtID != "" {
			d.EnsureAgentSessionTab(ctx, wtID, sid, agent, title)
		}
		pt := aoParty{
			Address:    addr,
			SessionID:  sid,
			WorktreeID: wtID,
			HostID:     d.cfg.HostID,
			OpenedAt:   nowISO(),
		}
		st.mu.Lock()
		cp := pt
		st.orch.Parties[addr] = &cp
		if sid != "" {
			st.orch.SessionAddresses[sid] = addr
		}
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		var loc any
		if sid != "" && wtID != "" {
			loc = map[string]any{
				"kind":       "chat",
				"sessionId":  sid,
				"worktreeId": wtID,
			}
		}
		return map[string]any{
			"location":   loc,
			"address":    pt.Address,
			"sessionId":  pt.SessionID,
			"worktreeId": pt.WorktreeID,
			"hostId":     pt.HostID,
			"openedAt":   pt.OpenedAt,
		}, nil
	})

	// --- Peer Mail ---
	r.Register("orchestration.peerMailDeliver", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID      string `json:"id"`
			From    string `json:"from"`
			To      string `json:"to"`
			Payload any    `json:"payload"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.To) == "" {
			return nil, fmt.Errorf("%w: to is required", contracts.ErrInvalidParams)
		}
		ts := nowISO()
		mail := aoPeerMail{
			ID:        firstNonEmpty(p.ID, st.nextID("pmail")),
			From:      p.From,
			To:        p.To,
			Payload:   p.Payload,
			Status:    "pending",
			CreatedAt: ts,
			UpdatedAt: ts,
		}
		st.mu.Lock()
		cp := mail
		st.orch.PeerMail[mail.ID] = &cp
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return mail, nil
	})

	r.Register("orchestration.peerMailPull", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			To string `json:"to"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]aoPeerMail, 0)
		for _, m := range st.orch.PeerMail {
			if m.Status != "pending" {
				continue
			}
			if p.To != "" && m.To != p.To {
				continue
			}
			out = append(out, *m)
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"messages": out, "count": len(out)}, nil
	})

	r.Register("orchestration.peerMailAck", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		m := st.orch.PeerMail[p.ID]
		if m == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: peer mail %q not found", contracts.ErrInvalidState, p.ID)
		}
		m.Status = "acked"
		m.UpdatedAt = nowISO()
		cp := *m
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return cp, nil
	})

	r.Register("orchestration.peerMailReturn", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string `json:"id"`
			Reason string `json:"reason"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		m := st.orch.PeerMail[p.ID]
		if m == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: peer mail %q not found", contracts.ErrInvalidState, p.ID)
		}
		m.Status = "returned"
		m.Reason = p.Reason
		m.UpdatedAt = nowISO()
		cp := *m
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return cp, nil
	})

	// --- Workers & Dock ---
	r.Register("orchestration.sessionWorkers", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]aoOrchWorker, 0)
		for _, w := range st.orch.Workers {
			if p.SessionID == "" || w.SessionID == p.SessionID {
				out = append(out, *w)
			}
		}
		st.mu.Unlock()
		return map[string]any{"workers": out, "count": len(out)}, nil
	})

	findWorkerLocked := func(ref string) *aoOrchWorker {
		if ref == "" {
			return nil
		}
		if w := st.orch.Workers[ref]; w != nil {
			return w
		}
		for _, w := range st.orch.Workers {
			if w != nil && w.DispatchToken != "" && w.DispatchToken == ref {
				return w
			}
		}
		return nil
	}

	r.Register("orchestration.workerStart", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID            string            `json:"id"`
			Name          string            `json:"name"`
			Run           string            `json:"run"`
			RunID         string            `json:"runId"`
			TaskID        string            `json:"taskId"`
			Dispatch      string            `json:"dispatch"`
			DispatchToken string            `json:"dispatchToken"`
			Epoch         uint64            `json:"epoch"`
			SessionID     string            `json:"sessionId"`
			Worktree      string            `json:"worktree"`
			WorktreeID    string            `json:"worktreeId"`
			From          string            `json:"from"`
			On            string            `json:"on"`
			CWD           string            `json:"cwd"`
			Shell         string            `json:"shell"`
			Command       string            `json:"command"`
			Args          []string          `json:"args"`
			Env           map[string]string `json:"env"`
			Agent         string            `json:"agent"`
			Model         string            `json:"model"`
			Cols          uint16            `json:"cols"`
			Rows          uint16            `json:"rows"`
			UseRealPTY    bool              `json:"useRealPTY"`
			Meta          map[string]any    `json:"meta"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wid := firstNonEmpty(p.ID, st.nextID("worker"))
		wtID := firstNonEmpty(p.WorktreeID, p.Worktree)
		agent := firstNonEmpty(p.Agent, "claude")
		ptyID := wid

		st.mu.Lock()
		runID := firstNonEmpty(p.RunID, p.Run, st.orch.CurrentRunID)
		var runEpoch uint64
		if run := st.orch.Runs[runID]; run != nil {
			runEpoch = run.Epoch
		}
		st.mu.Unlock()

		// Pre-validate task state before spawning any OS PTY so terminal tasks fail closed cleanly.
		if p.TaskID != "" && d.orchestrator != nil {
			if cur, ok := d.orchestrator.TaskState(p.TaskID); ok && cur.IsTerminal() {
				return nil, orchestration.ErrTaskAlreadyTerminal
			}
		}

		var (
			rec aoLaunchRecord
			err error
		)
		if p.Command != "" || p.Shell != "" {
			cols, rows := p.Cols, p.Rows
			if cols == 0 {
				cols = aoDefaultCols
			}
			if rows == 0 {
				rows = aoDefaultRows
			}
			rec = aoLaunchRecord{
				LaunchID:   st.nextID("launch"),
				ProviderID: firstNonEmpty(strings.ToLower(agent), "custom"),
				Kind:       "command",
				SessionID:  ptyID,
				PaneKey:    wid,
				WorktreeID: wtID,
				Binary:     firstNonEmpty(p.Command, p.Shell),
				Args:       append([]string(nil), p.Args...),
				Cols:       cols,
				Rows:       rows,
				LaunchedAt: nowISO(),
			}
		} else {
			rec, err = st.resolveLaunch(agent, ptyID, wid, wtID, p.Model, p.Args, p.Cols, p.Rows)
			if err != nil {
				return nil, err
			}
		}
		rec.Name = p.Name
		rec.RunID = runID
		rec.From = p.From
		rec.On = p.On
		rec.CWD = p.CWD
		rec.Shell = p.Shell
		rec.Command = p.Command
		rec.UseRealPTY = p.UseRealPTY
		if len(p.Env) > 0 {
			rec.Env = p.Env
			rec.EnvKeys = sortedMapKeys(p.Env)
		}

		if err := st.spawnPTYForLaunch(ctx, &rec); err != nil {
			return nil, err
		}

		dispatchToken := ""
		var consumedRec *aoDispatchRecord
		if p.TaskID != "" && d.orchestrator != nil {
			epoch := p.Epoch
			if epoch == 0 {
				epoch = runEpoch
			}
			if epoch == 0 {
				epoch = d.orchestrator.LastDispatchedEpoch() + 1
			}
			cur, ok := d.orchestrator.TaskState(p.TaskID)
			if !ok || cur == orchestration.TaskPending || cur == orchestration.TaskBlocked {
				if err := d.orchestrator.MarkTaskStatus(p.TaskID, contracts.TaskReady); err != nil {
					if d.ptyMux != nil {
						_ = d.ptyMux.BeginTermination(ptyID, rec.IncarnationID)
					}
					return nil, err
				}
			}
			explicitTok := firstNonEmpty(p.DispatchToken, p.Dispatch)
			if explicitTok != "" {
				if err := d.orchestrator.ConsumeToken(explicitTok); err != nil {
					if d.ptyMux != nil {
						_ = d.ptyMux.BeginTermination(ptyID, rec.IncarnationID)
					}
					return nil, err
				}
				dispatchToken = explicitTok
			} else {
				tok, err := d.orchestrator.IssueToken(p.TaskID, epoch)
				if err != nil {
					if d.ptyMux != nil {
						_ = d.ptyMux.BeginTermination(ptyID, rec.IncarnationID)
					}
					return nil, err
				}
				if err := d.orchestrator.ConsumeToken(tok.Token); err != nil {
					if d.ptyMux != nil {
						_ = d.ptyMux.BeginTermination(ptyID, rec.IncarnationID)
					}
					return nil, err
				}
				dispatchToken = tok.Token
			}
			consumedRec = &aoDispatchRecord{
				Token:     dispatchToken,
				TaskID:    p.TaskID,
				Epoch:     epoch,
				Consumed:  true,
				CreatedAt: nowISO(),
			}
		}

		st.mu.Lock()
		ts := nowISO()
		if consumedRec != nil {
			st.orch.Dispatches[consumedRec.Token] = consumedRec
			if t := st.orch.Tasks[p.TaskID]; t != nil {
				t.Status = string(contracts.TaskDispatched)
				t.UpdatedAt = ts
			} else {
				st.orch.Tasks[p.TaskID] = &aoOrchTask{
					ID:        p.TaskID,
					RunID:     runID,
					Title:     p.TaskID,
					Status:    string(contracts.TaskDispatched),
					CreatedAt: ts,
					UpdatedAt: ts,
				}
			}
		}
		w := aoOrchWorker{
			ID:              wid,
			Name:            p.Name,
			RunID:           runID,
			TaskID:          p.TaskID,
			DispatchToken:   dispatchToken,
			SessionID:       p.SessionID,
			WorktreeID:      wtID,
			From:            p.From,
			On:              p.On,
			CWD:             p.CWD,
			Shell:           p.Shell,
			Command:         p.Command,
			Agent:           rec.ProviderID,
			Model:           p.Model,
			PTYID:           ptyID,
			IncarnationID:   rec.IncarnationID,
			UsedRealPTY:     rec.UsedRealPTY,
			HookEnvInjected: rec.HookEnvInjected,
			Status:          "running",
			Meta:            p.Meta,
			CreatedAt:       ts,
			UpdatedAt:       ts,
		}
		cp := w
		st.orch.Workers[wid] = &cp
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		st.publish("orchestration.workerStarted", w)
		return w, nil
	})

	stopWorker := func(ctx context.Context, ref, targetStatus string) (aoOrchWorker, error) {
		st.mu.Lock()
		w := findWorkerLocked(ref)
		if w == nil {
			st.mu.Unlock()
			return aoOrchWorker{}, fmt.Errorf("%w: worker %q not found", contracts.ErrInvalidState, ref)
		}
		w.Status = targetStatus
		w.UpdatedAt = nowISO()
		cp := *w
		st.mu.Unlock()
		if d.ptyMux != nil && cp.PTYID != "" {
			_ = d.ptyMux.BeginTermination(cp.PTYID, cp.IncarnationID)
		}
		if d.approvalBook != nil {
			d.approvalBook.MarkRestarted(cp.ID)
		}
		if d.agentStatus != nil {
			_, _ = d.agentStatus.TombstonePaneExit(cp.ID, cp.IncarnationID, true, false)
		}
		if err := st.persistOrch(ctx); err != nil {
			return aoOrchWorker{}, err
		}
		st.publish("orchestration.workerStopped", cp)
		return cp, nil
	}

	r.Register("orchestration.workerStop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Dispatch string `json:"dispatch"`
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return stopWorker(ctx, firstNonEmpty(p.WorkerID, p.ID, p.Dispatch), "stopped")
	})

	r.Register("orchestration.workerAbandon", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Dispatch string `json:"dispatch"`
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return stopWorker(ctx, firstNonEmpty(p.WorkerID, p.ID, p.Dispatch), "abandoned")
	})

	r.Register("orchestration.workerList", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Run       string `json:"run"`
			RunID     string `json:"runId"`
			SessionID string `json:"sessionId"`
			Status    string `json:"status"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		targetRun := firstNonEmpty(p.RunID, p.Run)
		st.mu.Lock()
		out := make([]aoOrchWorker, 0, len(st.orch.Workers))
		for _, w := range st.orch.Workers {
			if targetRun != "" && w.RunID != targetRun {
				continue
			}
			if p.SessionID != "" && w.SessionID != p.SessionID {
				continue
			}
			if p.Status != "" && !strings.EqualFold(w.Status, p.Status) {
				continue
			}
			out = append(out, *w)
		}
		st.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return map[string]any{"workers": out, "count": len(out)}, nil
	})

	r.Register("orchestration.workerShow", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Dispatch string `json:"dispatch"`
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref := firstNonEmpty(p.WorkerID, p.ID, p.Dispatch)
		st.mu.Lock()
		w := findWorkerLocked(ref)
		var cp aoOrchWorker
		if w != nil {
			cp = *w
		}
		st.mu.Unlock()
		if w == nil {
			return nil, fmt.Errorf("%w: worker %q not found", contracts.ErrInvalidState, ref)
		}
		return cp, nil
	})

	r.Register("orchestration.workerRead", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Dispatch  string `json:"dispatch"`
			ID        string `json:"id"`
			WorkerID  string `json:"workerId"`
			AfterSeq  uint64 `json:"afterSeq"`
			TimeoutMs int    `json:"timeoutMs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ref := firstNonEmpty(p.WorkerID, p.ID, p.Dispatch)
		st.mu.Lock()
		w := findWorkerLocked(ref)
		if w == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: worker %q not found", contracts.ErrInvalidState, ref)
		}
		cp := *w
		st.mu.Unlock()
		data := ""
		seq := p.AfterSeq
		if d.ptyMux != nil && cp.PTYID != "" {
			timeout := 50 * time.Millisecond
			if p.TimeoutMs > 0 {
				timeout = time.Duration(min(p.TimeoutMs, aoMaxWaitMs)) * time.Millisecond
			}
			rctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			if frame, err := d.ptyMux.NextFrame(rctx, cp.PTYID, cp.IncarnationID, p.AfterSeq); err == nil {
				data = string(frame.Data)
				seq = frame.Seq
			}
		}
		return map[string]any{"workerId": cp.ID, "status": cp.Status, "seq": seq, "data": data}, nil
	})

	r.Register("orchestration.workerTranscript", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wid := firstNonEmpty(p.WorkerID, p.ID)
		st.mu.Lock()
		w := st.orch.Workers[wid]
		if w == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: worker %q not found", contracts.ErrInvalidState, wid)
		}
		lines := slices.Clone(w.Transcript)
		sid := w.SessionID
		st.mu.Unlock()
		var events []chat.JournalEvent
		if d.journal != nil && sid != "" {
			events, _ = d.journal.Events(sid, chat.EventQuery{})
		}
		return map[string]any{"workerId": wid, "lines": lines, "events": events}, nil
	})

	updateWorkerFlag := func(ctx context.Context, wid string, mutate func(w *aoOrchWorker)) (aoOrchWorker, error) {
		st.mu.Lock()
		w := st.orch.Workers[wid]
		if w == nil {
			st.mu.Unlock()
			return aoOrchWorker{}, fmt.Errorf("%w: worker %q not found", contracts.ErrInvalidState, wid)
		}
		mutate(w)
		w.UpdatedAt = nowISO()
		cp := *w
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return aoOrchWorker{}, err
		}
		return cp, nil
	}

	r.Register("orchestration.workerRetain", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateWorkerFlag(ctx, firstNonEmpty(p.WorkerID, p.ID), func(w *aoOrchWorker) { w.Retained = true })
	})

	r.Register("orchestration.workerRelease", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateWorkerFlag(ctx, firstNonEmpty(p.WorkerID, p.ID), func(w *aoOrchWorker) { w.Retained = false })
	})

	r.Register("orchestration.workerKeepOpen", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
			KeepOpen *bool  `json:"keepOpen"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		val := true
		if p.KeepOpen != nil {
			val = *p.KeepOpen
		}
		return updateWorkerFlag(ctx, firstNonEmpty(p.WorkerID, p.ID), func(w *aoOrchWorker) { w.KeepOpen = val })
	})

	r.Register("orchestration.workerAutoClose", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var closed []string
		st.mu.Lock()
		for id, w := range st.orch.Workers {
			if w.Status != "running" && !w.Retained && !w.KeepOpen {
				closed = append(closed, id)
				delete(st.orch.Workers, id)
			}
		}
		st.mu.Unlock()
		sort.Strings(closed)
		if len(closed) > 0 {
			if err := st.persistOrch(ctx); err != nil {
				return nil, err
			}
		}
		return map[string]any{"closed": closed, "count": len(closed)}, nil
	})

	r.Register("orchestration.workerChatTouch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateWorkerFlag(ctx, firstNonEmpty(p.WorkerID, p.ID), func(w *aoOrchWorker) { w.LastChatTouchAt = nowISO() })
	})

	r.Register("orchestration.workerTerminalUserInput", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			WorkerID string `json:"workerId"`
			Data     string `json:"data"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wid := firstNonEmpty(p.WorkerID, p.ID)
		st.mu.Lock()
		w := st.orch.Workers[wid]
		if w == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: worker %q not found", contracts.ErrInvalidState, wid)
		}
		ptyID, inc := w.PTYID, w.IncarnationID
		st.mu.Unlock()
		if d.ptyMux == nil {
			return nil, contracts.ErrUnavailable
		}
		if err := d.ptyMux.Write(ptyID, inc, []byte(p.Data)); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "workerId": wid, "bytes": len(p.Data)}, nil
	})

	r.Register("orchestration.workerApprovalsSubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sub := st.recordSubscription("orchestration.workerApprovals", p.WorkerID)
		return map[string]any{"subscriptionId": sub.ID, "workerId": p.WorkerID}, nil
	})

	r.Register("orchestration.workerApprovalsUnsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "removed": st.removeSubscription(p.SubscriptionID)}, nil
	})

	r.Register("orchestration.workerDockRead", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorkerID string `json:"workerId"`
			ID       string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wid := firstNonEmpty(p.WorkerID, p.ID)
		st.mu.Lock()
		w := st.orch.Workers[wid]
		st.mu.Unlock()
		if w == nil {
			return nil, fmt.Errorf("%w: worker %q not found", contracts.ErrInvalidState, wid)
		}
		return map[string]any{"workerId": w.ID, "status": w.Status, "result": w.DockResult, "acked": w.DockAcked}, nil
	})

	r.Register("orchestration.workerDockResult", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorkerID string `json:"workerId"`
			ID       string `json:"id"`
			Result   any    `json:"result"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wid := firstNonEmpty(p.WorkerID, p.ID)
		if p.Result != nil {
			return updateWorkerFlag(ctx, wid, func(w *aoOrchWorker) { w.DockResult = p.Result })
		}
		st.mu.Lock()
		w := st.orch.Workers[wid]
		st.mu.Unlock()
		if w == nil {
			return nil, fmt.Errorf("%w: worker %q not found", contracts.ErrInvalidState, wid)
		}
		return map[string]any{"workerId": w.ID, "result": w.DockResult}, nil
	})

	r.Register("orchestration.workerDockAcknowledge", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorkerID string `json:"workerId"`
			ID       string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateWorkerFlag(ctx, firstNonEmpty(p.WorkerID, p.ID), func(w *aoOrchWorker) { w.DockAcked = true })
	})

	r.Register("orchestration.workerDockStop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorkerID string `json:"workerId"`
			ID       string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return stopWorker(ctx, firstNonEmpty(p.WorkerID, p.ID), "stopped")
	})

	r.Register("orchestration.workerDockSubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorkerID string `json:"workerId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sub := st.recordSubscription("orchestration.workerDock", p.WorkerID)
		return map[string]any{"subscriptionId": sub.ID, "workerId": p.WorkerID}, nil
	})

	// --- Federation ---
	r.Register("orchestration.federationImport", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID     string         `json:"id"`
			HostID string         `json:"hostId"`
			RunID  string         `json:"runId"`
			Meta   map[string]any `json:"meta"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		fid := firstNonEmpty(p.ID, st.nextID("fed"))
		ts := nowISO()
		entry := aoFederatedEntry{
			ID:        fid,
			HostID:    p.HostID,
			RunID:     p.RunID,
			Status:    "imported",
			Meta:      p.Meta,
			CreatedAt: ts,
			UpdatedAt: ts,
		}
		st.mu.Lock()
		cp := entry
		st.orch.Federated[fid] = &cp
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return nil, err
		}
		return entry, nil
	})

	updateFed := func(ctx context.Context, fid string, mutate func(f *aoFederatedEntry)) (aoFederatedEntry, error) {
		st.mu.Lock()
		f := st.orch.Federated[fid]
		if f == nil {
			st.mu.Unlock()
			return aoFederatedEntry{}, fmt.Errorf("%w: federated entry %q not found", contracts.ErrInvalidState, fid)
		}
		mutate(f)
		f.UpdatedAt = nowISO()
		cp := *f
		st.mu.Unlock()
		if err := st.persistOrch(ctx); err != nil {
			return aoFederatedEntry{}, err
		}
		return cp, nil
	}

	r.Register("orchestration.federationAttachStart", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		aid := st.nextID("fattach")
		return updateFed(ctx, p.ID, func(f *aoFederatedEntry) {
			f.Status = "attached"
			f.AttachID = aid
		})
	})

	r.Register("orchestration.federationShow", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		f := st.orch.Federated[p.ID]
		st.mu.Unlock()
		if f == nil {
			return nil, fmt.Errorf("%w: federated entry %q not found", contracts.ErrInvalidState, p.ID)
		}
		return *f, nil
	})

	r.Register("orchestration.federationRead", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		f := st.orch.Federated[p.ID]
		st.mu.Unlock()
		if f == nil {
			return nil, fmt.Errorf("%w: federated entry %q not found", contracts.ErrInvalidState, p.ID)
		}
		return map[string]any{"id": f.ID, "status": f.Status, "cursor": f.Cursor, "hostId": f.HostID, "retained": f.Retained}, nil
	})

	r.Register("orchestration.federationReadOutput", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID       string `json:"id"`
			AfterSeq uint64 `json:"afterSeq"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		f := st.orch.Federated[p.ID]
		if f == nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: federated entry %q not found", contracts.ErrInvalidState, p.ID)
		}
		out := make([]aoFedOutputRow, 0)
		for _, row := range f.Output {
			if row.Seq > p.AfterSeq {
				out = append(out, row)
			}
		}
		st.mu.Unlock()
		return map[string]any{"id": p.ID, "output": out}, nil
	})

	r.Register("orchestration.federationPull", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			AfterSeq uint64 `json:"afterSeq"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		out := make([]aoFederatedEntry, 0, len(st.orch.Federated))
		for _, f := range st.orch.Federated {
			out = append(out, *f)
		}
		st.mu.Unlock()
		return map[string]any{"entries": out, "afterSeq": p.AfterSeq}, nil
	})

	r.Register("orchestration.federationAck", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID  string `json:"id"`
			Seq uint64 `json:"seq"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateFed(ctx, p.ID, func(f *aoFederatedEntry) {
			if p.Seq > f.Cursor {
				f.Cursor = p.Seq
			}
		})
	})

	r.Register("orchestration.federationRetain", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateFed(ctx, p.ID, func(f *aoFederatedEntry) { f.Retained = true })
	})

	r.Register("orchestration.federationRelease", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateFed(ctx, p.ID, func(f *aoFederatedEntry) { f.Retained = false })
	})

	r.Register("orchestration.federationStop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return updateFed(ctx, p.ID, func(f *aoFederatedEntry) { f.Status = "stopped" })
	})

	r.Register("orchestration.federationFleetSnapshot", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		conv := ""
		if d.orchestrator != nil {
			conv = d.orchestrator.Convergence().String()
		}
		st.mu.Lock()
		fed := make([]aoFederatedEntry, 0, len(st.orch.Federated))
		for _, f := range st.orch.Federated {
			fed = append(fed, *f)
		}
		workers := make([]aoOrchWorker, 0, len(st.orch.Workers))
		for _, w := range st.orch.Workers {
			workers = append(workers, *w)
		}
		runs := make([]aoOrchRun, 0, len(st.orch.Runs))
		for _, r := range st.orch.Runs {
			runs = append(runs, *r)
		}
		st.mu.Unlock()
		return map[string]any{
			"convergence": conv,
			"federated":   fed,
			"workers":     workers,
			"runs":        runs,
			"capturedAt":  nowISO(),
		}, nil
	})
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func truncateStr(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	end := maxLen
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}
