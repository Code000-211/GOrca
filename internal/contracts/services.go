package contracts

import (
	"context"
	"encoding/json"
	"time"
)

// --- T-02: Persistence Group-Commit & Cutover (formal/PersistenceCutover.lean) ---

// Mutation represents one durable state mutation enqueued for group-commit.
type Mutation struct {
	Key     string
	Payload []byte
}

// CutoverPhase mirrors PersistenceCutover.lean cutover phases.
type CutoverPhase string

const (
	CutoverIdle      CutoverPhase = "idle"
	CutoverPreparing CutoverPhase = "preparing"
	CutoverCommitted CutoverPhase = "committed"
)

// WALCheckpointMode selects SQLite checkpoint behavior (PASSIVE required on 3.51.0-3.51.2).
type WALCheckpointMode string

const (
	WALCheckpointPassive  WALCheckpointMode = "PASSIVE"
	WALCheckpointFull     WALCheckpointMode = "FULL"
	WALCheckpointRestart  WALCheckpointMode = "RESTART"
	WALCheckpointTruncate WALCheckpointMode = "TRUNCATE"
)

// Store is the lean persistence contract implemented by internal/store.
type Store interface {
	EnqueueMutation(ctx context.Context, mut Mutation) (version uint64, err error)
	Flush(ctx context.Context) (committedVersion uint64, err error)
	NeedsReconciliation() bool
	ReconcileFromDisk(ctx context.Context) error
	Checkpoint(ctx context.Context, mode WALCheckpointMode) (WALCheckpointMode, error)
	Close() error
}

// CutoverJournal enforces owner-only catalog cutover and downgrade fencing.
type CutoverJournal interface {
	Phase() CutoverPhase
	BeginCutover(ctx context.Context, ownerID string) error
	CommitCutover(ctx context.Context, ownerID string) error
	CheckLegacyWriteAllowed() error
}

// --- T-03: Instance Lock & Managed-Stop Arbitration (formal/InstanceLockStop.lean) ---

// StopReceipt identifies a managed-stop vs cancel hardlink arbitration outcome.
type StopReceipt string

const (
	StopReceiptNone   StopReceipt = "none"
	StopReceiptStop   StopReceipt = "stopCommitted"
	StopReceiptCancel StopReceipt = "cancelCommitted"
)

// InstanceLock guarantees at most one active orcad owner per profile directory.
type InstanceLock interface {
	AcquireOrReclaim(ctx context.Context, machineID string, pid int) error
	Release() error
	OwnerMachineID() string
	OwnerPID() int
}

// ManagedStopArbitrator arbitrates stopCommitted vs cancelCommitted via exclusive hardlink.
type ManagedStopArbitrator interface {
	CommitStop(ctx context.Context, receiptID string) error
	CommitCancel(ctx context.Context, receiptID string) error
	Outcome(receiptID string) StopReceipt
}

// --- T-04: Worktree Lifecycle (formal/WorktreeLifecycle.lean) ---

// WorktreeStatus mirrors WorktreeLifecycle.lean Status.
type WorktreeStatus string

const (
	WorktreeCreating         WorktreeStatus = "creating"
	WorktreeActive           WorktreeStatus = "active"
	WorktreeDraining         WorktreeStatus = "draining"
	WorktreeArchivedCheckout WorktreeStatus = "archivedCheckout"
	WorktreeDeleteFailed     WorktreeStatus = "deleteFailed"
	WorktreeDeleted          WorktreeStatus = "deleted"
)

// WorktreeDeleteRequest captures options for requestDeleteWith.
type WorktreeDeleteRequest struct {
	WorktreeID       string
	DeleteBranch     bool
	Force            bool
	AllowHookFailure bool
}

// WorktreeRecord is a snapshot of a managed worktree.
type WorktreeRecord struct {
	ID                     string         `json:"id"`
	Path                   string         `json:"path"`
	Branch                 string         `json:"branch"`
	ArchivedBranch         string         `json:"archivedBranch,omitempty"`
	Status                 WorktreeStatus `json:"status"`
	IsPinned               bool           `json:"isPinned"`
	IsMainWorktree         bool           `json:"isMainWorktree"`
	LivePtys               int            `json:"livePtys"`
	LiveBrowsers           int            `json:"liveBrowsers"`
	StructuredSessionsLive int            `json:"structuredSessionsLive"`
}

// WorktreeManager is the lifecycle contract implemented by internal/workspace/worktree.
type WorktreeManager interface {
	Get(id string) (WorktreeRecord, error)
	Create(ctx context.Context, id, path, branch string) (WorktreeRecord, error)
	RequestDelete(ctx context.Context, req WorktreeDeleteRequest) (WorktreeRecord, error)
	FinalizeDelete(ctx context.Context, id string, checkoutIdentityValid bool) error
	RetryFinalizeDelete(ctx context.Context, id string, checkoutIdentityValid bool) error
	RecoverToActive(ctx context.Context, id string) error
	RestoreArchived(ctx context.Context, id, path string) (WorktreeRecord, error)
	StartupReconcile(ctx context.Context) error
}

// --- T-05: Git-Cache & Tiered Admission (formal/GitCache.lean) ---

// AdmissionClass classifies git worker load.
type AdmissionClass string

const (
	AdmissionGeneral  AdmissionClass = "general"
	AdmissionNetwork  AdmissionClass = "network"
	AdmissionCheckout AdmissionClass = "checkout"
)

// Priority separates interactive calls from background scans.
type Priority string

const (
	PriorityInteractive Priority = "interactive"
	PriorityBackground  Priority = "background"
)

// SlotLease represents an acquired scheduler slot; deferred release keeps it
// counted until the underlying child process exits.
type SlotLease struct {
	ID       uint64
	Class    AdmissionClass
	Priority Priority
}

// GitScheduler is the tiered admission and racy-write cache contract.
type GitScheduler interface {
	Acquire(ctx context.Context, class AdmissionClass, prio Priority) (SlotLease, error)
	Release(lease SlotLease)
	MarkTimedOutDeferred(lease SlotLease)
	ReapDeferred(lease SlotLease)
	CanMarkFreshByTimestamp(mtime, scanTime time.Time) bool
}

// --- T-06: PTY Multiplexer & Handover (formal/PtyMultiplexer.lean) ---

// PtyTermState mirrors PtyMultiplexer.lean TermState.
type PtyTermState string

const (
	PtyAlive       PtyTermState = "alive"
	PtyTerminating PtyTermState = "terminating"
	PtyGaveUp      PtyTermState = "gaveUp"
	PtyExited      PtyTermState = "exited"
)

// PtyClientRole separates interactive focus-capable clients from observers.
type PtyClientRole string

const (
	PtyRoleInteractive PtyClientRole = "interactive"
	PtyRoleObserver    PtyClientRole = "observer"
)

// PtyFrame is one sequenced frame emitted by the PTY ring buffer.
type PtyFrame struct {
	SessionID     string
	IncarnationID uint64
	Seq           uint64
	Data          []byte
	Resync        bool
	Exited        bool
	ExitCode      int
}

// PtyMultiplexer is the PTY session contract implemented by internal/pty.
type PtyMultiplexer interface {
	Spawn(ctx context.Context, sessionID string, cols, rows uint16) (incarnationID uint64, err error)
	Write(sessionID string, incarnationID uint64, data []byte) error
	ClaimFocus(sessionID string, incarnationID uint64, clientID string, role PtyClientRole) error
	Resize(sessionID string, incarnationID uint64, clientID string, cols, rows uint16) error
	BeginTermination(sessionID string, incarnationID uint64) error
	CancelTermination(sessionID string, incarnationID uint64, refusal string) error
	PrepareHandover(sessionID string, incarnationID uint64) error
	ResumeHandover(sessionID string, incarnationID uint64) error
	NextFrame(ctx context.Context, sessionID string, incarnationID uint64, afterSeq uint64) (PtyFrame, error)
}

// --- T-07: Option-C CDP Browser Pool (formal/BrowserPool.lean) ---

// BrowserPageState mirrors BrowserPool.lean PageStatus.
type BrowserPageState string

const (
	BrowserPageIdle    BrowserPageState = "idle"
	BrowserPageLeased  BrowserPageState = "leased"
	BrowserPageClosing BrowserPageState = "closing"
	BrowserPageClosed  BrowserPageState = "closed"
)

// BrowserLease is a fenced computer-use lease token.
type BrowserLease struct {
	PageID         string
	AgentID        string
	Token          uint64
	AuthorityEpoch uint64
	HostGeneration uint64
}

// BrowserPool is the Option-C CDP browser pool contract.
type BrowserPool interface {
	OpenPage(ctx context.Context, partitionID, pageID string) error
	AcquireLease(ctx context.Context, pageID, agentID string) (BrowserLease, error)
	RevokeLease(pageID string) error // HumanTakeover
	Execute(ctx context.Context, lease BrowserLease, cmd string) error
	BeginPartitionRetirement(ctx context.Context, partitionID string) error
	ClosePage(ctx context.Context, pageID string) error
}

// --- T-08: Orchestration DAG & Dispatch Tokens (formal/OrchestrationDispatch.lean) ---

// TaskStatus mirrors OrchestrationDispatch.lean TaskStatus.
type TaskStatus string

const (
	TaskPending    TaskStatus = "pending"
	TaskReady      TaskStatus = "ready"
	TaskDispatched TaskStatus = "dispatched"
	TaskCompleted  TaskStatus = "completed"
	TaskFailed     TaskStatus = "failed"
	TaskBlocked    TaskStatus = "blocked"
)

// DispatchToken represents a single-use fenced dispatch token.
type DispatchToken struct {
	Token    string
	TaskID   string
	Epoch    uint64
	InFlight bool
}

// Orchestrator is the DAG, circuit-breaker, and dispatch-token contract.
type Orchestrator interface {
	IssueToken(taskID string, epoch uint64) (DispatchToken, error)
	ConsumeToken(token string) error
	MarkTaskStatus(taskID string, status TaskStatus) error
	RecordFailure(err error) error
	ResetCircuit()
	CatchUpRun(ctx context.Context, epoch uint64) error
}

// --- T-09: Permission & Approval Holds (formal/ApprovalHolds.lean) ---

// ApprovalDecision is the terminal outcome of an ApprovalHold.
type ApprovalDecision string

const (
	ApprovalAllow ApprovalDecision = "allow"
	ApprovalDeny  ApprovalDecision = "deny"
)

// ApprovalHold represents a bounded, exactly-once permission prompt.
type ApprovalHold struct {
	ID               string
	BoundIncarnation uint64
	PersonOnly       bool
	BudgetMs         int
}

// ApprovalBook enforces exactly-once replies, stillBound fencing, and personOnly.
type ApprovalBook interface {
	Register(hold ApprovalHold) error
	Answer(id string, currentIncarnation uint64, decision ApprovalDecision, byPerson bool) (ApprovalDecision, error)
	Timeout(id string) (ApprovalDecision, error)
	HookGone(id string) (ApprovalDecision, error)
	AppQuit() int
}

// --- T-10: Single-Flight OAuth Refresh & E2EE v2 Pairing (formal/OAuthPairing.lean) ---

// OAuthRefreshResult distinguishes committed refreshes from superseded ones.
type OAuthRefreshResult struct {
	Superseded      bool
	AccessToken     string
	HasRefreshToken bool
	Generation      uint64
}

// AuthManager coordinates single-flight OAuth refresh and pairing authorization.
type AuthManager interface {
	StartRefresh(ctx context.Context, loginID string) (startGen uint64, err error)
	CompleteRefresh(loginID string, startGen uint64, accessToken string, newRefreshToken *string) (OAuthRefreshResult, error)
	RevokePairing(deviceID string) error
	IsPairingRevoked(deviceID string) bool
	VerifyRelayHostID(expected, actual string) error
}

// E2EEHostLatch enforces the permanent v2 anti-downgrade latch and rx replay counter.
type E2EEHostLatch interface {
	MarkV2Authenticated(peerID string) error
	AllowV1Handshake(peerID string) error
	AcceptRxCounter(peerID string, seq uint64) error
}

// --- T-11: Provider-Relay Ack Cursor (formal/RelayAckCursor.lean) ---

// RelayCursorSnapshot satisfies keptFrom <= releasedThrough <= ackedSeq <= savedSeq <= pushedSeq.
type RelayCursorSnapshot struct {
	KeptFrom        uint64
	ReleasedThrough uint64
	AckedSeq        uint64
	SavedSeq        uint64
	PushedSeq       uint64
	PendingCut      uint64
}

// RelayCursor maintains lossless replay and acknowledgment progression.
type RelayCursor interface {
	Push(seq uint64) error
	Save(seq uint64) error
	Ack(seq uint64) error
	ReleaseThrough(seq uint64) error
	ReconnectRestart() RelayCursorSnapshot
	Snapshot() RelayCursorSnapshot
}

// --- T-12: Multi-Window Ownership & Pane-Move Fence (formal/WindowOwnership.lean) ---

// WindowClaimState mirrors WindowOwnership.lean ClaimStatus.
type WindowClaimState string

const (
	ClaimUnclaimed WindowClaimState = "unclaimed"
	ClaimOwned     WindowClaimState = "owned"
	ClaimMoving    WindowClaimState = "moving"
)

// MoveTicket carries the monotonic moveFence authorizing a commit or abort.
type MoveTicket struct {
	PtyID      string
	FromWindow string
	ToWindow   string
	MoveFence  uint64
}

// OwnershipCore enforces single-owner PTY claims across desktop windows.
type OwnershipCore interface {
	Claim(ptyID, windowID string) (incarnation uint64, err error)
	Release(ptyID, windowID string) error
	BeginMove(ptyID, fromWindow, toWindow string) (MoveTicket, error)
	CommitMove(ticket MoveTicket) error
	AbortMove(ticket MoveTicket) error
	RehydrateWindow(windowID string) error
}

// --- T-13: Plugin Supervision, Slot Pool & Skill Journals (formal/PluginSupervision.lean) ---

// SupervisorStatus mirrors PluginSupervision.lean SupervisorStatus.
type SupervisorStatus string

const (
	SupervisorStopped SupervisorStatus = "stopped"
	SupervisorRunning SupervisorStatus = "running"
	SupervisorBackoff SupervisorStatus = "backoff"
	SupervisorErrored SupervisorStatus = "errored"
)

// PluginSupervisor enforces crash-window backoff with terminal errored state.
type PluginSupervisor interface {
	Start(ctx context.Context, pluginID string) error
	RecordCrash(pluginID string, at time.Time) (SupervisorStatus, error)
	ManualReset(pluginID string) error
	Status(pluginID string) SupervisorStatus
}

// WorkerSlotPool is a work-conserving FIFO pool supporting draining and waiter abort.
type WorkerSlotPool interface {
	Acquire(ctx context.Context) (slotID uint64, err error)
	Release(slotID uint64)
	BeginDrain()
}

// SkillJournal guards skill mutations behind crash recovery reconciliation.
type SkillJournal interface {
	BeginTransaction(txID string) error
	CommitTransaction(txID string) error
	Reconcile(ctx context.Context) error
	NeedsRecovery() bool
}

// --- Wave-2 Domain Driver Facades ---

// RPCHandler dispatches a single decoded Protocol v3 RPC request.
type RPCHandler interface {
	HandleRPC(ctx context.Context, req RPCRequest) RPCResponse
}

// FSWatcher emits coalesced filesystem change notifications via non-blocking callbacks.
type FSWatcher interface {
	Watch(ctx context.Context, root string) error
	Close() error
}

// AgentDriver abstracts structured and PTY/hook AI agent drivers.
type AgentDriver interface {
	ID() string
	Start(ctx context.Context, worktreePath string, env map[string]string) error
	Send(ctx context.Context, payload json.RawMessage) error
	Stop(ctx context.Context) error
}
