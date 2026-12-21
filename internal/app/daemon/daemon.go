// Package daemon is the composition root for the headless orcad daemon (T-27).
//
// It unites all 12 Wave-1 Lean-verified engines (T-02..T-13) and Wave-2
// domain drivers, protocols, and connectors (T-14..T-26) into a single
// pure-Go lifecycle enforcing:
//
//  1. Single-owner instance locking (internal/daemon.InstanceLock) FIRST.
//  2. SQLite WAL store + 3.51.x WAL-reset probe + CutoverJournal + GroupCommitWriter.
//  3. Startup crash reconciliation (worktree.Reconciler + supervision.TransactionJournal)
//     strictly BEFORE binding any IPC or WebSocket listener.
//  4. Global lock ordering (daemon.mu -> own.mu -> worktree.mu -> leaf locks)
//     and non-blocking cross-subsystem event fan-out via EventBus.
//  5. Complete Protocol v3 RPC router registration covering all 79 namespaces
//     and all 1,367 methods in contracts.RPCMethods.
//  6. Ordered graceful shutdown + managed-stop/cancel hardlink arbitration.
package daemon

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/agent/orchestration"
	"github.com/Code000-211/GORCA/internal/agent/registry"
	"github.com/Code000-211/GORCA/internal/app/ownership"
	"github.com/Code000-211/GORCA/internal/auth"
	botschanges "github.com/Code000-211/GORCA/internal/bots/changes"
	botsengine "github.com/Code000-211/GORCA/internal/bots/engine"
	botsscheduler "github.com/Code000-211/GORCA/internal/bots/scheduler"
	botssharedhosts "github.com/Code000-211/GORCA/internal/bots/sharedhosts"
	browserpool "github.com/Code000-211/GORCA/internal/browser/pool"
	"github.com/Code000-211/GORCA/internal/chat"
	"github.com/Code000-211/GORCA/internal/contracts"
	daemonpkg "github.com/Code000-211/GORCA/internal/daemon"
	"github.com/Code000-211/GORCA/internal/ext/runtime/mcp"
	"github.com/Code000-211/GORCA/internal/ext/runtime/plugins"
	"github.com/Code000-211/GORCA/internal/ext/runtime/skills"
	"github.com/Code000-211/GORCA/internal/ext/supervision"
	"github.com/Code000-211/GORCA/internal/pty"
	"github.com/Code000-211/GORCA/internal/remote/relay"
	"github.com/Code000-211/GORCA/internal/remote/transport"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
	"github.com/Code000-211/GORCA/internal/workspace/fs"
	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
	"github.com/Code000-211/GORCA/internal/workspace/worktree"
)

// LifecycleState reports the high-level lifecycle phase of Daemon.
type LifecycleState string

const (
	StateStopped  LifecycleState = "stopped"
	StateStarting LifecycleState = "starting"
	StateReady    LifecycleState = "ready"
	StateStopping LifecycleState = "stopping"
)

// HealthReport summarizes runtime readiness and subsystem invariants.
type HealthReport struct {
	State               LifecycleState `json:"state"`
	RuntimeID           string         `json:"runtimeId,omitempty"`
	Version             string         `json:"version"`
	PID                 int            `json:"pid"`
	StartedAt           int64          `json:"startedAt,omitempty"`
	SocketPath          string         `json:"socketPath,omitempty"`
	WSPort              int            `json:"wsPort,omitempty"`
	SQLiteVersion       string         `json:"sqliteVersion,omitempty"`
	WALResetUnsafe      bool           `json:"walResetUnsafe"`
	NeedsReconciliation bool           `json:"needsReconciliation"`
	SkillNeedsRecovery  bool           `json:"skillNeedsRecovery"`
	LockOrderChecking   bool           `json:"lockOrderChecking"`
	RegisteredRPCs      int            `json:"registeredRpcs"`
	RegisteredNS        int            `json:"registeredNamespaces"`
	DroppedEvents       uint64         `json:"droppedEvents"`
}

const (
	pairedDevicesSettingKey       = "auth.paired_devices.v1"
	instanceLockHeartbeatInterval = 60 * time.Second
	botSchedulerTickInterval      = 15 * time.Second
)

// PairedDeviceRecord stores secret-free paired-device metadata persisted in SQLite.
// TokenSHA256Hex holds only the hex-encoded SHA-256 digest of the device token.
type PairedDeviceRecord struct {
	DeviceID       string          `json:"deviceId"`
	TokenSHA256Hex string          `json:"tokenSha256,omitempty"`
	PublicKeyB64   string          `json:"publicKeyB64,omitempty"`
	Scope          rpc.CallerScope `json:"scope"`
	CreatedAt      int64           `json:"createdAt"`
	Revoked        bool            `json:"revoked,omitempty"`
}

type persistedPairedDevices struct {
	Version int                  `json:"version"`
	Devices []PairedDeviceRecord `json:"devices"`
}

// Daemon owns the full headless orcad process graph.
//
// Lock discipline: stopMu serializes full lifecycle teardown outside Daemon.mu.
// Daemon.mu sits at contracts.RankDaemon (10) and is NEVER held across blocking
// network/disk/subprocess calls or subsystem Stop hooks.
type Daemon struct {
	cfg       Config
	lockOrder *LockOrderTracker

	// stopMu serializes Stop, ManagedStop, and Start rollback teardown outside mu.
	stopMu sync.Mutex

	mu         sync.Mutex
	state      LifecycleState
	startedAt  int64
	runtimeID  string
	authToken  string
	meta       contracts.RuntimeMetadata
	liveCtx    context.Context
	liveCancel context.CancelFunc
	bgWG       sync.WaitGroup

	cleanupsMu sync.Mutex
	cleanups   []func()

	// T-03: Instance lock & managed-stop hardlink arbiter.
	instanceLock *daemonpkg.InstanceLock
	stopArbiter  *daemonpkg.ManagedStopArbiter

	// T-02: Persistence & cutover journal.
	store   *store.Store
	wtStore *worktreeStoreAdapter

	// T-10: Auth, single-flight OAuth refresh, E2EE v2 latch & accounts/keyring.
	authLatch       *auth.HostLatch
	authManager     *auth.Manager
	accounts        *auth.AccountsService
	pairedPersistMu sync.Mutex
	pairedMu        sync.Mutex
	pairedDevices   map[string]PairedDeviceRecord

	// T-12: Multi-window ownership & pane-move fence.
	ownership         *ownership.OwnershipCore
	ownershipContract *ownership.ContractCore
	moveCoord         *ownership.MoveCoordinator

	// T-04: Worktree lifecycle & startup reconciler.
	worktrees  *worktree.Manager
	reconciler *worktree.Reconciler

	// T-05 & T-15: Git cache, tiered admission scheduler & filesystem watcher.
	gitScheduler *gitcache.Scheduler
	gitCachesMu  sync.Mutex
	gitCaches    map[string]*gitcache.WorktreeCache
	fsWatcher    *fs.Watcher

	// T-06: PTY multiplexer & handover.
	ptyMux             *pty.Multiplexer
	ptyStreamsMu       sync.Mutex
	ptyStreamBySession map[string]uint32
	ptySessionByStream map[uint32]string
	nextPTYStreamID    uint32

	// T-07: Option-C CDP browser pool.
	browserPool     *browserpool.Pool
	browserContract *browserpool.ContractAdapter

	// T-09: Permission & approval holds.
	approvalBook      *approvals.ApprovalBook
	approvalsContract *approvals.ContractBook

	// T-08: Orchestration DAG, circuit breaker & dispatch tokens.
	orchestrator *orchestration.Coordinator

	// T-11 & T-23: Relay ack cursor, queue, epochs, SSH/VM/portforward & cloud relay.
	relayCursor    *relay.AckCursor
	relayQueue     *relay.AckQueue
	relayEpochs    *relay.EpochTracker
	hostMgr        *transport.HostManager
	ephemeralVMs   *transport.EphemeralVMManager
	portForwards   *transport.PortForwardManager
	cloudRelay     *transport.CloudRelayClient
	relayConnected atomic.Bool

	// T-16: Agent registry, revisioned pane status store & loopback hook server.
	agentRegistry *registry.Registry
	agentStatus   *registry.AgentStatusStore
	hookServer    *registry.HookServer
	hookToken     string

	// T-21: Consolidated usage/rateLimits, chat journal, artifacts & AI vault search.
	usage      *chat.UsageService
	rateLimits *chat.RateLimitsService
	journal    *chat.JournalStore
	artifacts  *chat.ArtifactService
	vault      *chat.VaultSearchEngine

	// T-25: Bots engine, scheduler, change ledger & shared bot hosts.
	botChanges     *botschanges.Ledger
	sharedBotHosts *botssharedhosts.Registry
	botEngine      *botsengine.Engine
	botScheduler   *botsscheduler.Scheduler

	// T-13 & T-26: Plugin supervision, slot pool, skill journal, bridge, skills & MCP host.
	pluginSupervisor *supervision.Supervisor
	pluginSlotPool   *supervision.WorkerSlotPool
	skillJournal     *supervision.TransactionJournal
	pluginBridge     *plugins.Bridge
	skillManager     *skills.Manager
	mcpHost          *mcp.Host

	// T-14: Protocol v3 router, binary mux, Unix NDJSON socket & WS + E2EE v2 server.
	router            *rpc.Router
	binaryRouter      *rpc.BinaryMuxRouter
	unixServer        *rpc.UnixServer
	wsServer          *rpc.WSServer
	wsKeyPair         rpc.KeyPair
	wsDevicesMu       sync.Mutex
	wsDevices         map[string]int
	screencastMu      sync.RWMutex
	screencastHandler func(connID string, payload []byte) error

	// Non-blocking cross-subsystem event fan-out.
	events *EventBus

	// Tracked terminal session IDs for listing and clean shutdown.
	ptyIDsMu sync.Mutex
	ptyIDs   map[string]uint64

	// Local runtime bookkeeping for catalog RPCs.
	clientCapsMu sync.RWMutex
	clientCaps   map[string][]string
}

// New validates cfg and constructs a stopped Daemon instance.
// Call Start(ctx) to acquire orcad.lock, open SQLite, reconcile crash state,
// wire all services, and start IPC/WS listeners.
func New(cfg Config) (*Daemon, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Daemon{
		cfg:                cfg,
		lockOrder:          NewLockOrderTracker(cfg.CheckLockOrder),
		state:              StateStopped,
		pairedDevices:      make(map[string]PairedDeviceRecord),
		gitCaches:          make(map[string]*gitcache.WorktreeCache),
		ptyStreamBySession: make(map[string]uint32),
		ptySessionByStream: make(map[uint32]string),
		wsDevices:          make(map[string]int),
		ptyIDs:             make(map[string]uint64),
		clientCaps:         make(map[string][]string),
	}, nil
}

// Start executes the strict ordered orcad startup sequence:
//
//  1. Ensure data root exists (0700) & acquire orcad.lock FIRST.
//  2. Open SQLite WAL store (with 3.51.x WAL-reset guard & CutoverJournal).
//  3. Initialize auth, ownership, worktree manager & skill transaction journal.
//  4. Run worktree.Reconciler.Run & skillJournal.Reconcile BEFORE binding listeners.
//  5. Initialize all Wave-1 & Wave-2 leaf subsystems.
//  6. Register all 79 RPC namespaces and all 1,367 RPC methods on rpc.Router.
//  7. Start Unix NDJSON socket (0600), optional WS + E2EE v2 server, optional
//     Cloud Relay client, and atomically write orca-runtime.json (0600).
//
// Any failure rolls back already-acquired resources cleanly.
func (d *Daemon) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	releaseDaemon, err := d.lockOrder.Acquire("daemon.mu", contracts.RankDaemon)
	if err != nil {
		return err
	}
	d.mu.Lock()
	if d.state != StateStopped {
		st := d.state
		d.mu.Unlock()
		releaseDaemon()
		return fmt.Errorf("%w: daemon cannot start from state %s", contracts.ErrInvalidState, st)
	}
	liveCtx, liveCancel := context.WithCancel(context.Background())
	d.state = StateStarting
	d.liveCtx = liveCtx
	d.liveCancel = liveCancel
	d.mu.Unlock()
	releaseDaemon()

	rollback := true
	defer func() {
		if rollback {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			d.stopMu.Lock()
			d.mu.Lock()
			d.state = StateStopping
			d.mu.Unlock()
			_ = d.stopInternalLocked(stopCtx)
			d.stopMu.Unlock()
		}
	}()

	if err := os.MkdirAll(d.cfg.DataRoot, 0o700); err != nil {
		return fmt.Errorf("create data root %s: %w", d.cfg.DataRoot, err)
	}

	// 1. Instance lock FIRST (T-03) + ManagedStopArbiter.
	lockOpts := d.cfg.LockOptions
	if lockOpts.Version == nil {
		ver := d.cfg.AppVersion
		lockOpts.Version = func() string { return ver }
	}
	if lockOpts.Role == "" {
		if d.cfg.Managed {
			lockOpts.Role = "managed-orcad"
		} else {
			lockOpts.Role = "orcad"
		}
	}
	instLock := daemonpkg.NewInstanceLock(d.cfg.DataRoot, lockOpts)
	if err := instLock.AcquireOrReclaim(ctx, d.cfg.MachineID, os.Getpid()); err != nil {
		return fmt.Errorf("acquire instance lock: %w", err)
	}
	arb := daemonpkg.NewManagedStopArbiter(d.cfg.DataRoot)
	events := NewEventBus(d.cfg.EventBusBuffer)
	d.mu.Lock()
	d.instanceLock = instLock
	d.stopArbiter = arb
	d.events = events
	d.mu.Unlock()

	// 2. SQLite WAL store + 3.51.x WAL-reset guard + CutoverJournal + GroupCommitWriter (T-02).
	dbPath := filepath.Join(d.cfg.DataRoot, "orca.db")
	st, err := store.Open(ctx, dbPath, store.Options{
		OwnerID: d.cfg.OwnerID,
	})
	if err != nil {
		return fmt.Errorf("open sqlite store: %w", err)
	}
	d.mu.Lock()
	d.store = st
	d.wtStore = newWorktreeStoreAdapter(st)
	d.mu.Unlock()

	// 3. Auth (T-10), Ownership (T-12), Worktree (T-04), Skill Journal (T-13).
	latchPath := filepath.Join(d.cfg.DataRoot, "e2ee-v2-latch.json")
	latch, err := auth.NewHostLatch(auth.NewFileLatchStore(latchPath))
	if err != nil {
		return fmt.Errorf("init e2ee host latch: %w", err)
	}
	d.authLatch = latch
	d.authManager = auth.NewManager(latch)
	var kr auth.Keyring
	if d.cfg.UseMemoryKeyring {
		kr = auth.NewMemoryKeyring()
	} else {
		kr = auth.NewOSKeyring()
	}
	d.accounts = auth.NewAccountsService(kr)

	getSetting := func(key string) (string, bool, error) {
		cur := d.getStore()
		if cur == nil {
			return "", false, nil
		}
		rec, ok, err := cur.GetSetting(ctx, key)
		if err != nil {
			return "", false, err
		}
		if !ok {
			return "", false, nil
		}
		return rec.ValueJSON, true, nil
	}
	setSetting := func(key, val string) error {
		cur := d.getStore()
		if cur == nil {
			return nil
		}
		wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return cur.SetSetting(wctx, key, val)
	}
	if err := d.authManager.WithPersistence(getSetting, setSetting); err != nil {
		return fmt.Errorf("init auth manager persistence: %w", err)
	}
	if err := d.accounts.WithPersistence(getSetting, setSetting); err != nil {
		return fmt.Errorf("init accounts persistence: %w", err)
	}
	if err := d.loadPairedDevices(ctx); err != nil {
		return fmt.Errorf("load paired devices: %w", err)
	}

	d.ownership = ownership.NewOwnershipCore()
	d.ownershipContract = ownership.NewContractCore(d.ownership)
	d.moveCoord = ownership.NewMoveCoordinator(d.ownership)

	d.worktrees = worktree.NewManager(
		worktree.WithStore(d.wtStore),
		worktree.WithHostID(d.cfg.HostID),
		worktree.WithEventSink(EventSink[worktree.Event](d.events, "worktree.lifecycle")),
	)
	d.reconciler = worktree.NewReconciler(d.worktrees, d.wtStore, worktree.DefaultDiskProbe)

	skillJournalPath := filepath.Join(d.cfg.DataRoot, "skills-journal.json")
	sj := supervision.NewTransactionJournal(skillJournalPath)
	d.mu.Lock()
	d.skillJournal = sj
	d.mu.Unlock()

	// 4. Crash reconciliation strictly BEFORE opening any IPC or WS listener.
	if err := d.reconciler.Run(ctx, d.wtStore); err != nil {
		return fmt.Errorf("worktree startup reconcile: %w", err)
	}
	if d.skillJournal.NeedsRecovery() {
		if err := d.skillJournal.Reconcile(ctx); err != nil {
			return fmt.Errorf("skill journal reconcile: %w", err)
		}
	}

	// 5. Leaf subsystems.
	gitSched, err := gitcache.NewSchedulerWithConfig(
		uint64(d.cfg.MaxGitWorkers),
		uint64(d.cfg.GitInteractiveHeadroom),
	)
	if err != nil {
		return fmt.Errorf("init git scheduler: %w", err)
	}
	d.gitScheduler = gitSched
	d.fsWatcher = fs.NewWatcher()

	mux := pty.NewMultiplexer(
		pty.WithDefaultCapacity(1<<20),
		pty.WithMultiplexerEventSink(EventSink[pty.SessionEvent](d.events, "pty.event")),
		pty.WithOutputCallback(d.handlePTYOutput),
	)
	d.mu.Lock()
	d.ptyMux = mux
	d.mu.Unlock()

	d.browserPool = browserpool.NewPool(d.cfg.MaxBrowserPages)
	d.browserContract = browserpool.NewContractAdapter(d.browserPool)

	d.approvalBook = approvals.NewApprovalBook()
	d.approvalsContract = d.approvalBook.AsContract()

	d.orchestrator = orchestration.NewCoordinator()

	d.relayCursor = relay.NewAckCursor()
	d.relayQueue = relay.NewAckQueue()
	d.relayEpochs = relay.NewEpochTracker()

	d.hostMgr = transport.NewHostManager()
	d.ephemeralVMs = transport.NewEphemeralVMManager(nil, transport.NewMemoryEphemeralVMStore(), d.authManager)
	d.portForwards = transport.NewPortForwardManager(nil, transport.NewSavedForwardRegistry())
	d.relayConnected.Store(false)
	if !d.cfg.DisableRelay && d.cfg.RelayBaseURL != "" {
		cr := transport.NewCloudRelayClient(transport.CloudRelayClientOptions{
			AuthManager:  d.authManager,
			PinnedHostID: d.cfg.RelayHostID,
			OnDrain: func(msg transport.RelayDrainMessage) {
				d.relayConnected.Store(false)
				if ev := d.getEvents(); ev != nil {
					ev.Publish("relay.drain", msg)
				}
			},
			OnIdleStop: func(code int, reason string) {
				d.relayConnected.Store(false)
				if ev := d.getEvents(); ev != nil {
					ev.Publish("relay.idleStop", map[string]any{"code": code, "reason": reason})
				}
			},
			OnConnOpen: func(msg transport.RelayConnOpenMessage) {
				if ev := d.getEvents(); ev != nil {
					ev.Publish("relay.connOpen", msg)
				}
			},
		})
		d.mu.Lock()
		d.cloudRelay = cr
		d.mu.Unlock()
	}

	d.agentRegistry = registry.NewRegistry()
	d.agentStatus = registry.NewAgentStatusStore()

	usageSvc, err := chat.NewUsageService(d.store)
	if err != nil {
		return fmt.Errorf("init usage service: %w", err)
	}
	if err := usageSvc.RegisterScanner(chat.UsageClaude, chat.NewClaudeJSONLScanner("")); err != nil {
		return fmt.Errorf("register claude usage scanner: %w", err)
	}
	if err := usageSvc.RegisterScanner(chat.UsageCodex, chat.NewCodexJSONLScanner("")); err != nil {
		return fmt.Errorf("register codex usage scanner: %w", err)
	}
	if err := usageSvc.HydrateFromStore(ctx); err != nil {
		return fmt.Errorf("hydrate usage service: %w", err)
	}
	d.usage = usageSvc
	d.rateLimits = chat.NewRateLimitsService(&credentialLookupAdapter{accounts: d.accounts}, nil)

	attachDir := filepath.Join(d.cfg.DataRoot, "chat-attachments")
	journal, err := chat.NewJournalStore(d.store, attachDir)
	if err != nil {
		return fmt.Errorf("init chat journal: %w", err)
	}
	if err := journal.HydrateFromStore(ctx); err != nil {
		return fmt.Errorf("hydrate chat journal: %w", err)
	}
	d.journal = journal

	artifactDir := filepath.Join(d.cfg.DataRoot, "artifacts")
	artifacts, err := chat.NewArtifactService(d.store, artifactDir, nil)
	if err != nil {
		return fmt.Errorf("init artifact service: %w", err)
	}
	if err := artifacts.HydrateFromStore(ctx); err != nil {
		return fmt.Errorf("hydrate artifact service: %w", err)
	}
	d.artifacts = artifacts

	vault, err := chat.NewVaultSearchEngine(ctx, d.store)
	if err != nil {
		return fmt.Errorf("init vault search engine: %w", err)
	}
	d.vault = vault

	d.botChanges = botschanges.NewLedger(1024)
	d.sharedBotHosts = botssharedhosts.NewRegistry(time.Second, 30*time.Second)
	d.botEngine = botsengine.New(
		botsengine.WithStore(d.store),
		botsengine.WithCoordinator(d.orchestrator),
		botsengine.WithChangeLedger(d.botChanges),
		botsengine.WithExecutor(func(_ context.Context, bot botsengine.Bot, input string, tok contracts.DispatchToken) (string, error) {
			out := fmt.Sprintf("executed bot %s (%s) task=%s epoch=%d", bot.ID, bot.Agent, tok.TaskID, tok.Epoch)
			if input != "" {
				out += ": " + input
			}
			if ev := d.getEvents(); ev != nil {
				ev.Publish("bots.taskExecuted", map[string]any{
					"botId":   bot.ID,
					"agent":   bot.Agent,
					"taskId":  tok.TaskID,
					"epoch":   tok.Epoch,
					"token":   tok.Token,
					"input":   input,
					"output":  out,
					"ranAtMs": time.Now().UnixMilli(),
				})
			}
			return out, nil
		}),
	)
	sched := botsscheduler.New(
		botsscheduler.WithStore(d.store),
		botsscheduler.WithRunHandler(func(runCtx context.Context, auto botsscheduler.Automation, epoch uint64) error {
			taskID := fmt.Sprintf("auto:%s:%d", auto.ID, epoch)
			var (
				output string
				runErr error
			)
			if auto.BotID != "" && d.botEngine != nil {
				if _, getErr := d.botEngine.Get(auto.BotID); getErr == nil {
					output, runErr = d.botEngine.RunTask(runCtx, auto.BotID, taskID, epoch, auto.Prompt)
				}
			}
			if ev := d.getEvents(); ev != nil {
				evMsg := ""
				if runErr != nil {
					evMsg = runErr.Error()
				}
				ev.Publish("automation.run", map[string]any{
					"automationId": auto.ID,
					"name":         auto.Name,
					"botId":        auto.BotID,
					"trigger":      string(auto.Trigger),
					"epoch":        epoch,
					"taskId":       taskID,
					"output":       output,
					"success":      runErr == nil,
					"error":        evMsg,
					"ranAtMs":      time.Now().UnixMilli(),
				})
			}
			return runErr
		}),
	)
	d.mu.Lock()
	d.botScheduler = sched
	d.mu.Unlock()

	d.pluginSupervisor = supervision.NewSupervisor(d.cfg.MaxPluginCrashes)
	d.pluginSlotPool = supervision.NewWorkerSlotPool(d.cfg.MaxPluginSlots)
	d.pluginBridge = plugins.NewBridge(plugins.BridgeConfig{
		Supervisor: d.pluginSupervisor,
		SlotPool:   d.pluginSlotPool,
		EventSink:  EventSink[plugins.PluginEvent](d.events, "plugins.event"),
	})
	skillsRoot := filepath.Join(d.cfg.DataRoot, "skills")
	d.skillManager = skills.NewManager(skillsRoot, d.skillJournal, skills.ArchiveLimits{})
	d.mcpHost = mcp.NewHost(mcp.HostConfig{
		EventSink: EventSink[mcp.HostEvent](d.events, "mcp.event"),
	})

	// 6. Generate runtime identity + auth token + hook token, build RPC router & register all 1,367 catalog methods.
	runtimeID := d.cfg.RuntimeID
	if runtimeID == "" {
		runtimeID, err = rpc.GenerateRuntimeID()
		if err != nil {
			return fmt.Errorf("generate runtime id: %w", err)
		}
	}
	authToken := d.cfg.AuthToken
	if authToken == "" {
		authToken, err = rpc.GenerateAuthToken()
		if err != nil {
			return fmt.Errorf("generate auth token: %w", err)
		}
	}
	rawHookTok := make([]byte, registry.DefaultHookTokenBytes)
	if _, err := rand.Read(rawHookTok); err != nil {
		return fmt.Errorf("generate hook token: %w", err)
	}
	hookToken := hex.EncodeToString(rawHookTok)
	d.mu.Lock()
	d.runtimeID = runtimeID
	d.authToken = authToken
	d.hookToken = hookToken
	d.startedAt = time.Now().UnixMilli()
	d.mu.Unlock()

	d.router = rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  runtimeID,
		SourceID:   d.cfg.SourceID,
		AppVersion: d.cfg.AppVersion,
		GraphStatus: func() string {
			return string(d.lifecycleState())
		},
	})
	d.binaryRouter = rpc.NewBinaryMuxRouter()
	d.registerFacades()

	// 7. Start loopback agent hook server, Unix NDJSON socket (0600), optional
	//    WebSocket + E2EE v2 listener, and atomically write orca-runtime.json (0600).
	hs, err := registry.NewHookServer(registry.HookServerConfig{
		Token:     hookToken,
		Registry:  d.agentRegistry,
		Store:     d.agentStatus,
		Approvals: d.approvalBook,
		OnPermission: func(hold *approvals.PermissionHold, payload registry.HookPayload) {
			if ev := d.getEvents(); ev != nil {
				ev.Publish("agent.permission", map[string]any{
					"holdId":    hold.ID(),
					"paneKey":   payload.PaneKey,
					"agent":     payload.Agent,
					"toolName":  payload.ToolName,
					"sessionId": payload.SessionID,
				})
			}
		},
	})
	if err != nil {
		return fmt.Errorf("init hook server: %w", err)
	}
	if err := hs.Start(ctx); err != nil {
		return fmt.Errorf("start hook server: %w", err)
	}
	d.mu.Lock()
	d.hookServer = hs
	d.mu.Unlock()

	unixSrv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath: d.cfg.SocketPath,
		RuntimeID:  runtimeID,
		SourceID:   d.cfg.SourceID,
		AuthToken:  authToken,
		Handler:    d.router,
	})
	if err := unixSrv.Start(); err != nil {
		return fmt.Errorf("start unix rpc server: %w", err)
	}
	d.mu.Lock()
	d.unixServer = unixSrv
	d.mu.Unlock()

	transports := []contracts.RuntimeTransportMetadata{
		{Kind: contracts.TransportUnix, Endpoint: d.cfg.SocketPath},
	}

	if !d.cfg.DisableWS {
		kp, err := loadOrGenerateHostKeyPair(d.cfg.DataRoot)
		if err != nil {
			return fmt.Errorf("load/generate ws e2ee keypair: %w", err)
		}
		d.wsKeyPair = kp
		wsOpts := rpc.WSServerOptions{
			Host:              d.cfg.BindHost,
			Port:              d.cfg.WSPort,
			FallbackPort:      d.cfg.FallbackPort,
			PreferPinnedPort:  d.cfg.PreferPinnedPort,
			RequirePinnedPort: d.cfg.RequirePinnedPort,
			ServerKeyPair:     kp,
			HostLatch:         d.authManager,
			AuthManager:       d.authManager,
			Router:            d.router,
			BinaryRouter:      d.binaryRouter,
			StaticRoot:        d.cfg.WebRoot,
			ResolveDevice:     d.resolveDevice,
			VerifyDeviceKey:   d.verifyDeviceKey,
			OnConnectionReady: d.onWSConnectionReady,
			OnConnectionClose: d.onWSConnectionClose,
		}
		if d.cfg.NoPairing {
			wsOpts.ResolveDevice = func(string) (rpc.DeviceIdentity, bool) { return rpc.DeviceIdentity{}, false }
		}
		wsSrv := rpc.NewWSServer(wsOpts)
		if err := wsSrv.Start(); err != nil {
			return fmt.Errorf("start ws rpc server: %w", err)
		}
		d.mu.Lock()
		d.wsServer = wsSrv
		d.mu.Unlock()
		transports = append(transports, contracts.RuntimeTransportMetadata{
			Kind:     contracts.TransportWebSocket,
			Endpoint: fmt.Sprintf("ws://%s:%d", d.cfg.BindHost, wsSrv.Port()),
		})
	}

	tokCopy := authToken
	meta := contracts.RuntimeMetadata{
		RuntimeID:  runtimeID,
		PID:        os.Getpid(),
		Transports: transports,
		AuthToken:  &tokCopy,
		StartedAt:  d.startedAt,
	}
	if err := rpc.WriteRuntimeMetadata(d.cfg.DataRoot, meta); err != nil {
		return fmt.Errorf("write runtime metadata: %w", err)
	}

	// Start daemon-lifetime background loops: EventBus push pump, InstanceLock
	// heartbeat ticker, and bot scheduler ticker.
	d.startEventPump(liveCtx, runtimeID)
	d.startLockHeartbeat(liveCtx, instLock)
	sched.Start(liveCtx, botSchedulerTickInterval)

	d.mu.Lock()
	d.meta = meta
	d.state = StateReady
	d.mu.Unlock()

	d.events.Publish("daemon.ready", HealthReport{
		State:          StateReady,
		RuntimeID:      runtimeID,
		Version:        d.cfg.AppVersion,
		PID:            os.Getpid(),
		StartedAt:      d.startedAt,
		SocketPath:     d.cfg.SocketPath,
		WSPort:         d.WSPort(),
		RegisteredRPCs: len(contracts.RPCMethods),
		RegisteredNS:   len(contracts.RPCNamespaces),
	})

	rollback = false
	return nil
}

// Stop gracefully shuts down all listeners, background workers, cleanups,
// subprocesses, browser/PTY resources, flushes GroupCommitWriter, removes owned
// orca-runtime.json, and releases orcad.lock. Safe to call concurrently and repeatedly.
func (d *Daemon) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	d.stopMu.Lock()
	defer d.stopMu.Unlock()

	d.mu.Lock()
	if d.state == StateStopped {
		d.mu.Unlock()
		return nil
	}
	d.state = StateStopping
	d.mu.Unlock()
	return d.stopInternalLocked(ctx)
}

func (d *Daemon) stopInternalLocked(ctx context.Context) error {
	var errs []error

	d.mu.Lock()
	runtimeID := d.runtimeID
	liveCancel := d.liveCancel
	d.liveCancel = nil
	d.liveCtx = nil
	cr := d.cloudRelay
	d.cloudRelay = nil
	d.relayConnected.Store(false)
	ws := d.wsServer
	d.wsServer = nil
	us := d.unixServer
	d.unixServer = nil
	hs := d.hookServer
	d.hookServer = nil
	d.hookToken = ""
	sched := d.botScheduler
	rl := d.rateLimits
	d.mu.Unlock()

	// 1. Remove orca-runtime.json if we still own it.
	if runtimeID != "" {
		if _, err := rpc.ClearRuntimeMetadataIfOwned(d.cfg.DataRoot, os.Getpid(), runtimeID); err != nil {
			errs = append(errs, fmt.Errorf("clear runtime metadata: %w", err))
		}
	}

	// 2. Stop remote/local listeners first so no new RPC or hook calls enter.
	if cr != nil {
		if err := cr.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close cloud relay: %w", err))
		}
	}
	if ws != nil {
		if err := ws.Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop ws server: %w", err))
		}
	}
	if us != nil {
		if err := us.Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop unix server: %w", err))
		}
	}
	if hs != nil {
		if err := hs.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close hook server: %w", err))
		}
	}

	// 3. Cancel daemon-lifetime context, stop scheduler/pollers, and join background loops.
	if liveCancel != nil {
		liveCancel()
	}
	if sched != nil {
		sched.Stop()
	}
	if rl != nil {
		rl.StopPolling()
	}
	d.bgWG.Wait()

	// 4. Invoke registered teardown cleanups in LIFO order outside all locks.
	d.cleanupsMu.Lock()
	cleanups := d.cleanups
	d.cleanups = nil
	d.cleanupsMu.Unlock()
	for i := len(cleanups) - 1; i >= 0; i-- {
		if cleanups[i] != nil {
			cleanups[i]()
		}
	}

	d.wsDevicesMu.Lock()
	clear(d.wsDevices)
	d.wsDevicesMu.Unlock()

	d.ptyStreamsMu.Lock()
	clear(d.ptyStreamBySession)
	clear(d.ptySessionByStream)
	d.nextPTYStreamID = 0
	d.ptyStreamsMu.Unlock()

	d.mu.Lock()
	fsw := d.fsWatcher
	d.fsWatcher = nil
	slotPool := d.pluginSlotPool
	pb := d.pluginBridge
	d.pluginBridge = nil
	mcpH := d.mcpHost
	d.mcpHost = nil
	ab := d.approvalBook
	mux := d.ptyMux
	d.ptyMux = nil
	bp := d.browserPool
	d.browserPool = nil
	hm := d.hostMgr
	ev := d.events
	d.events = nil
	st := d.store
	d.store = nil
	lock := d.instanceLock
	d.instanceLock = nil
	d.mu.Unlock()

	// 5. Stop filesystem watcher and drop git caches.
	if fsw != nil {
		if err := fsw.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close fs watcher: %w", err))
		}
	}
	d.gitCachesMu.Lock()
	for k := range d.gitCaches {
		delete(d.gitCaches, k)
	}
	d.gitCachesMu.Unlock()

	// 6. Drain plugins and MCP subprocesses.
	if slotPool != nil {
		slotPool.BeginDrain()
	}
	if pb != nil {
		if err := pb.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close plugin bridge: %w", err))
		}
	}
	if mcpH != nil {
		if err := mcpH.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close mcp host: %w", err))
		}
	}

	// 7. Cancel approval holds, quiesce PTYs, close browser pool & SSH hosts.
	if ab != nil {
		ab.CancelAllOnQuit()
	}
	if mux != nil {
		d.quiescePTYsWith(mux)
		if err := mux.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close pty multiplexer: %w", err))
		}
	}
	if bp != nil {
		if err := bp.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close browser pool: %w", err))
		}
	}
	if hm != nil {
		hm.CloseAll()
	}

	// 8. Close event fan-out bus.
	if ev != nil {
		ev.Close()
	}

	// 9. Flush GroupCommitWriter and close SQLite WAL store.
	if st != nil {
		if _, err := st.Flush(ctx); err != nil && !errors.Is(err, store.ErrNoPendingBatch) {
			errs = append(errs, fmt.Errorf("flush store: %w", err))
		}
		if err := st.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close store: %w", err))
		}
	}

	// 10. Release orcad.lock last.
	if lock != nil {
		if err := lock.Release(); err != nil {
			errs = append(errs, fmt.Errorf("release instance lock: %w", err))
		}
	}

	d.pairedMu.Lock()
	clear(d.pairedDevices)
	d.pairedMu.Unlock()

	d.mu.Lock()
	d.state = StateStopped
	d.mu.Unlock()
	return errors.Join(errs...)
}

func (d *Daemon) quiescePTYs() {
	d.quiescePTYsWith(d.getPTYMux())
}

func (d *Daemon) quiescePTYsWith(mux *pty.Multiplexer) {
	if mux == nil {
		return
	}
	d.ptyIDsMu.Lock()
	snapshot := make(map[string]uint64, len(d.ptyIDs))
	for id, inc := range d.ptyIDs {
		snapshot[id] = inc
	}
	d.ptyIDsMu.Unlock()
	for id, inc := range snapshot {
		_ = mux.BeginTermination(id, inc)
	}
}

func (d *Daemon) getStore() *store.Store {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.store
}

func (d *Daemon) getUnixServer() *rpc.UnixServer {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.unixServer
}

func (d *Daemon) getWSServer() *rpc.WSServer {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.wsServer
}

func (d *Daemon) getPTYMux() *pty.Multiplexer {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ptyMux
}

func (d *Daemon) getEvents() *EventBus {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.events
}

func (d *Daemon) getStopArbiter() *daemonpkg.ManagedStopArbiter {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stopArbiter
}

func (d *Daemon) startEventPump(liveCtx context.Context, runtimeID string) {
	evBus := d.getEvents()
	if evBus == nil {
		return
	}
	ch, unsub := evBus.Subscribe(512)
	d.bgWG.Add(1)
	go func() {
		defer d.bgWG.Done()
		defer unsub()
		for {
			select {
			case <-liveCtx.Done():
				return
			case ev, ok := <-ch:
				if !ok {
					return
				}
				if u := d.getUnixServer(); u != nil {
					u.PushEvent(ev.Topic, ev.Payload)
				}
				if ws := d.getWSServer(); ws != nil {
					d.wsDevicesMu.Lock()
					devIDs := make([]string, 0, len(d.wsDevices))
					for id := range d.wsDevices {
						devIDs = append(devIDs, id)
					}
					d.wsDevicesMu.Unlock()
					if len(devIDs) > 0 {
						var rawPayload json.RawMessage
						if ev.Payload != nil {
							if b, err := json.Marshal(ev.Payload); err == nil {
								rawPayload = b
							}
						}
						rpcEv := contracts.RPCEvent{
							Event:     ev.Topic,
							Payload:   rawPayload,
							Seq:       ev.Seq,
							RuntimeID: runtimeID,
							Timestamp: ev.Timestamp.UnixMilli(),
						}
						for _, devID := range devIDs {
							ws.PushEvent(devID, rpcEv)
						}
					}
				}
			}
		}
	}()
}

func (d *Daemon) startLockHeartbeat(liveCtx context.Context, lock *daemonpkg.InstanceLock) {
	if lock == nil {
		return
	}
	d.bgWG.Add(1)
	go func() {
		defer d.bgWG.Done()
		ticker := time.NewTicker(instanceLockHeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-liveCtx.Done():
				return
			case <-ticker.C:
				if err := lock.Heartbeat(); err != nil {
					if ev := d.getEvents(); ev != nil {
						ev.Publish("daemon.lockHeartbeatFailed", map[string]any{"error": err.Error()})
					}
					return
				}
			}
		}
	}()
}

func (d *Daemon) onWSConnectionReady(connID string, dev rpc.DeviceIdentity) {
	if dev.DeviceID != "" {
		d.wsDevicesMu.Lock()
		if d.wsDevices == nil {
			d.wsDevices = make(map[string]int)
		}
		d.wsDevices[dev.DeviceID]++
		d.wsDevicesMu.Unlock()
	}

	_, _ = d.RegisterScreencastConnection(connID)

	// Bind currently active PTY sessions to inbound 0x74 terminal frames on connID.
	type streamBinding struct {
		sessionID string
		streamID  uint32
	}
	seen := make(map[string]struct{})
	var bindings []streamBinding

	d.ptyStreamsMu.Lock()
	for sid, streamID := range d.ptyStreamBySession {
		bindings = append(bindings, streamBinding{sessionID: sid, streamID: streamID})
		seen[sid] = struct{}{}
	}
	d.ptyStreamsMu.Unlock()

	d.ptyIDsMu.Lock()
	var missing []string
	for sid := range d.ptyIDs {
		if _, ok := seen[sid]; !ok {
			missing = append(missing, sid)
		}
	}
	d.ptyIDsMu.Unlock()

	for _, sid := range missing {
		bindings = append(bindings, streamBinding{sessionID: sid, streamID: d.TerminalStreamID(sid)})
	}
	for _, b := range bindings {
		_, _ = d.RegisterTerminalStream(connID, b.sessionID, b.streamID)
	}
}

func (d *Daemon) onWSConnectionClose(_ string, dev rpc.DeviceIdentity, _ bool) {
	if dev.DeviceID == "" {
		return
	}
	d.wsDevicesMu.Lock()
	if n := d.wsDevices[dev.DeviceID]; n <= 1 {
		delete(d.wsDevices, dev.DeviceID)
	} else {
		d.wsDevices[dev.DeviceID] = n - 1
	}
	d.wsDevicesMu.Unlock()
}

func (d *Daemon) handlePTYOutput(sessionID string, incarnationID uint64, seq uint64, data []byte) {
	if len(data) == 0 {
		return
	}
	payload := make([]byte, len(data))
	copy(payload, data)
	streamID := d.TerminalStreamID(sessionID)
	frame := rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode:   rpc.TerminalOpcodeOutput,
		StreamID: streamID,
		Seq:      seq,
		Payload:  payload,
	})
	if u := d.getUnixServer(); u != nil {
		u.PushBinary(contracts.BinaryTagTerminal, frame)
	}
	if ws := d.getWSServer(); ws != nil {
		ws.BroadcastBinary(contracts.BinaryTagTerminal, frame)
	}
	if ev := d.getEvents(); ev != nil {
		ev.Publish("terminal.data", map[string]any{
			"sessionId":     sessionID,
			"incarnationId": incarnationID,
			"streamId":      streamID,
			"seq":           seq,
			"data":          string(payload),
		})
	}
}

func (d *Daemon) handleTerminalInputFrame(connID, sessionID string, frame rpc.TerminalStreamFrame) {
	mux := d.getPTYMux()
	if mux == nil {
		return
	}
	d.ptyIDsMu.Lock()
	inc := d.ptyIDs[sessionID]
	d.ptyIDsMu.Unlock()
	if inc == 0 {
		if sess, ok := mux.Session(sessionID); ok {
			inc = sess.Snapshot().IncarnationID
		}
	}
	if inc == 0 {
		return
	}
	switch frame.Opcode {
	case rpc.TerminalOpcodeInput:
		if len(frame.Payload) > 0 {
			_ = mux.Write(sessionID, inc, frame.Payload)
		}
	case rpc.TerminalOpcodeResize:
		var dim struct {
			Cols uint16 `json:"cols"`
			Rows uint16 `json:"rows"`
		}
		if len(frame.Payload) > 0 && json.Unmarshal(frame.Payload, &dim) == nil && dim.Cols > 0 && dim.Rows > 0 {
			_ = mux.Resize(sessionID, inc, connID, dim.Cols, dim.Rows)
		}
	}
}

func (d *Daemon) loadPairedDevices(ctx context.Context) error {
	st := d.getStore()
	if st == nil {
		return nil
	}
	rec, found, err := st.GetSetting(ctx, pairedDevicesSettingKey)
	if err != nil {
		return fmt.Errorf("read %s: %w", pairedDevicesSettingKey, err)
	}
	if !found || rec.ValueJSON == "" {
		return nil
	}
	var env persistedPairedDevices
	if err := json.Unmarshal([]byte(rec.ValueJSON), &env); err != nil {
		return fmt.Errorf("%w: invalid %s json: %v", contracts.ErrInvalidState, pairedDevicesSettingKey, err)
	}
	if env.Version != 1 {
		return fmt.Errorf("%w: unsupported %s version %d", contracts.ErrInvalidState, pairedDevicesSettingKey, env.Version)
	}
	loaded := make(map[string]PairedDeviceRecord, len(env.Devices))
	for _, dev := range env.Devices {
		if dev.DeviceID == "" {
			return fmt.Errorf("%w: empty deviceId in %s", contracts.ErrInvalidState, pairedDevicesSettingKey)
		}
		if dev.Scope != rpc.CallerScopeMobile && dev.Scope != rpc.CallerScopePaired {
			return fmt.Errorf("%w: invalid scope %q for device %q", contracts.ErrInvalidState, dev.Scope, dev.DeviceID)
		}
		if dev.Revoked {
			continue
		}
		if dev.TokenSHA256Hex == "" && dev.PublicKeyB64 == "" {
			return fmt.Errorf("%w: empty tokenSha256 and publicKeyB64 for device %q", contracts.ErrInvalidState, dev.DeviceID)
		}
		if d.authManager != nil && d.authManager.IsPairingRevoked(dev.DeviceID) {
			continue
		}
		loaded[dev.DeviceID] = dev
	}
	d.pairedMu.Lock()
	d.pairedDevices = loaded
	d.pairedMu.Unlock()
	return nil
}

func (d *Daemon) encodePairedDevicesLocked() (string, error) {
	ids := make([]string, 0, len(d.pairedDevices))
	for id := range d.pairedDevices {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	list := make([]PairedDeviceRecord, 0, len(ids))
	for _, id := range ids {
		list = append(list, d.pairedDevices[id])
	}
	b, err := json.Marshal(persistedPairedDevices{
		Version: 1,
		Devices: list,
	})
	if err != nil {
		return "", fmt.Errorf("encode %s: %w", pairedDevicesSettingKey, err)
	}
	return string(b), nil
}

// RegisterPairedDeviceToken stores the SHA-256 digest of token for deviceID and
// persists the updated paired-device table under auth.paired_devices.v1.
// Plaintext tokens are never persisted.
func (d *Daemon) RegisterPairedDeviceToken(deviceID, token string, scope rpc.CallerScope) error {
	if strings.TrimSpace(deviceID) == "" || token == "" {
		return fmt.Errorf("%w: deviceID and token are required", contracts.ErrInvalidParams)
	}
	if scope != rpc.CallerScopeMobile && scope != rpc.CallerScopePaired {
		return fmt.Errorf("%w: paired device scope must be mobile or paired, got %q", contracts.ErrInvalidParams, scope)
	}
	if d.authManager != nil && d.authManager.IsPairingRevoked(deviceID) {
		return contracts.ErrPairingRevoked
	}

	sum := sha256.Sum256([]byte(token))
	rec := PairedDeviceRecord{
		DeviceID:       deviceID,
		TokenSHA256Hex: hex.EncodeToString(sum[:]),
		Scope:          scope,
		CreatedAt:      time.Now().UnixMilli(),
	}

	d.pairedPersistMu.Lock()
	defer d.pairedPersistMu.Unlock()

	d.pairedMu.Lock()
	if d.pairedDevices == nil {
		d.pairedDevices = make(map[string]PairedDeviceRecord)
	}
	prev, hadPrev := d.pairedDevices[deviceID]
	d.pairedDevices[deviceID] = rec
	encoded, err := d.encodePairedDevicesLocked()
	if err != nil {
		if hadPrev {
			d.pairedDevices[deviceID] = prev
		} else {
			delete(d.pairedDevices, deviceID)
		}
		d.pairedMu.Unlock()
		return err
	}
	d.pairedMu.Unlock()

	if st := d.getStore(); st != nil {
		wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := st.SetSetting(wctx, pairedDevicesSettingKey, encoded)
		cancel()
		if err != nil {
			d.pairedMu.Lock()
			if hadPrev {
				d.pairedDevices[deviceID] = prev
			} else {
				delete(d.pairedDevices, deviceID)
			}
			d.pairedMu.Unlock()
			return fmt.Errorf("persist %s: %w", pairedDevicesSettingKey, err)
		}
	}
	return nil
}

// loadOrGenerateHostKeyPair persists the daemon's X25519 E2EE host keypair
// in <dataRoot>/host-e2ee-key.json (0600) so paired browsers keep their pinned
// host key across orcad restarts.
func loadOrGenerateHostKeyPair(dataRoot string) (rpc.KeyPair, error) {
	if strings.TrimSpace(dataRoot) == "" {
		return rpc.GenerateKeyPair()
	}
	keyPath := filepath.Join(dataRoot, "host-e2ee-key.json")
	if raw, err := os.ReadFile(keyPath); err == nil {
		var saved struct {
			SecretKeyB64 string `json:"secretKeyB64"`
		}
		if json.Unmarshal(raw, &saved) == nil && saved.SecretKeyB64 != "" {
			if sec, decErr := base64.StdEncoding.DecodeString(saved.SecretKeyB64); decErr == nil && len(sec) == 32 {
				var sk [32]byte
				copy(sk[:], sec)
				if pub, pubErr := rpc.PublicKeyFromSecret(sk); pubErr == nil {
					return rpc.KeyPair{PublicKey: pub, SecretKey: sk}, nil
				}
			}
		}
	}
	kp, err := rpc.GenerateKeyPair()
	if err != nil {
		return rpc.KeyPair{}, err
	}
	raw, err := json.Marshal(struct {
		SecretKeyB64 string `json:"secretKeyB64"`
		PublicKeyB64 string `json:"publicKeyB64"`
	}{
		SecretKeyB64: base64.StdEncoding.EncodeToString(kp.SecretKey[:]),
		PublicKeyB64: base64.StdEncoding.EncodeToString(kp.PublicKey[:]),
	})
	if err == nil {
		_ = os.WriteFile(keyPath, raw, 0o600)
	}
	return kp, nil
}

// RegisterPairedDeviceKey persists an Ed25519 device public key (base64, 32 bytes)
// so browsers/clients can authenticate over E2EE v2 using device-key proofs.
func (d *Daemon) RegisterPairedDeviceKey(deviceID, publicKeyB64 string, scope rpc.CallerScope) error {
	if strings.TrimSpace(deviceID) == "" || strings.TrimSpace(publicKeyB64) == "" {
		return fmt.Errorf("%w: deviceID and publicKeyB64 are required", contracts.ErrInvalidParams)
	}
	pub, err := base64.StdEncoding.DecodeString(strings.TrimSpace(publicKeyB64))
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: publicKeyB64 must be canonical base64 32-byte Ed25519 key", contracts.ErrInvalidParams)
	}
	if scope != rpc.CallerScopeMobile && scope != rpc.CallerScopePaired {
		scope = rpc.CallerScopePaired
	}
	if d.authManager != nil && d.authManager.IsPairingRevoked(deviceID) {
		return contracts.ErrPairingRevoked
	}

	canonicalPub := base64.StdEncoding.EncodeToString(pub)
	d.pairedPersistMu.Lock()
	defer d.pairedPersistMu.Unlock()

	d.pairedMu.Lock()
	if d.pairedDevices == nil {
		d.pairedDevices = make(map[string]PairedDeviceRecord)
	}
	prev, hadPrev := d.pairedDevices[deviceID]
	rec := prev
	if !hadPrev {
		rec = PairedDeviceRecord{
			DeviceID:  deviceID,
			Scope:     scope,
			CreatedAt: time.Now().UnixMilli(),
		}
	}
	rec.PublicKeyB64 = canonicalPub
	if rec.Scope == "" {
		rec.Scope = scope
	}
	d.pairedDevices[deviceID] = rec
	encoded, encErr := d.encodePairedDevicesLocked()
	if encErr != nil {
		if hadPrev {
			d.pairedDevices[deviceID] = prev
		} else {
			delete(d.pairedDevices, deviceID)
		}
		d.pairedMu.Unlock()
		return encErr
	}
	d.pairedMu.Unlock()

	if st := d.getStore(); st != nil {
		wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := st.SetSetting(wctx, pairedDevicesSettingKey, encoded)
		cancel()
		if err != nil {
			d.pairedMu.Lock()
			if hadPrev {
				d.pairedDevices[deviceID] = prev
			} else {
				delete(d.pairedDevices, deviceID)
			}
			d.pairedMu.Unlock()
			return fmt.Errorf("persist %s: %w", pairedDevicesSettingKey, err)
		}
	}
	return nil
}

// verifyDeviceKey verifies upstream's Ed25519 device-key auth proof:
// message = "orca-device-proof/v1\x00auth\x00" || transcriptHash (32 bytes).
func (d *Daemon) verifyDeviceKey(deviceID, proofB64, transcriptHashB64 string) (rpc.DeviceIdentity, bool) {
	if deviceID == "" || proofB64 == "" || transcriptHashB64 == "" {
		return rpc.DeviceIdentity{}, false
	}
	if d.authManager != nil && d.authManager.IsPairingRevoked(deviceID) {
		return rpc.DeviceIdentity{}, false
	}
	d.pairedMu.Lock()
	rec, ok := d.pairedDevices[deviceID]
	d.pairedMu.Unlock()
	if !ok || rec.Revoked || rec.PublicKeyB64 == "" {
		return rpc.DeviceIdentity{}, false
	}
	pub, err := base64.StdEncoding.DecodeString(rec.PublicKeyB64)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return rpc.DeviceIdentity{}, false
	}
	sig, err := base64.StdEncoding.DecodeString(proofB64)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return rpc.DeviceIdentity{}, false
	}
	th, err := base64.StdEncoding.DecodeString(transcriptHashB64)
	if err != nil || len(th) != 32 {
		return rpc.DeviceIdentity{}, false
	}
	msg := make([]byte, 0, len("orca-device-proof/v1\x00auth\x00")+32)
	msg = append(msg, "orca-device-proof/v1\x00auth\x00"...)
	msg = append(msg, th...)
	if !ed25519.Verify(ed25519.PublicKey(pub), msg, sig) {
		return rpc.DeviceIdentity{}, false
	}
	scope := rec.Scope
	if scope == "" {
		scope = rpc.CallerScopePaired
	}
	return rpc.DeviceIdentity{
		DeviceID:        deviceID,
		Scope:           scope,
		DelegatedMobile: scope == rpc.CallerScopeMobile,
	}, true
}

// RevokePairedDeviceToken permanently revokes deviceID in AuthManager, removes
// its token digest from auth.paired_devices.v1, and closes active WS sessions.
func (d *Daemon) RevokePairedDeviceToken(deviceID string) error {
	if strings.TrimSpace(deviceID) == "" {
		return fmt.Errorf("%w: deviceID is required", contracts.ErrInvalidParams)
	}
	if d.authManager != nil {
		if err := d.authManager.RevokePairing(deviceID); err != nil {
			return err
		}
	}

	d.pairedPersistMu.Lock()
	d.pairedMu.Lock()
	prev, hadPrev := d.pairedDevices[deviceID]
	delete(d.pairedDevices, deviceID)
	encoded, err := d.encodePairedDevicesLocked()
	if err != nil {
		if hadPrev {
			d.pairedDevices[deviceID] = prev
		}
		d.pairedMu.Unlock()
		d.pairedPersistMu.Unlock()
		return err
	}
	d.pairedMu.Unlock()

	if st := d.getStore(); st != nil {
		wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := st.SetSetting(wctx, pairedDevicesSettingKey, encoded)
		cancel()
		if err != nil {
			d.pairedMu.Lock()
			if hadPrev {
				d.pairedDevices[deviceID] = prev
			}
			d.pairedMu.Unlock()
			d.pairedPersistMu.Unlock()
			return fmt.Errorf("persist %s: %w", pairedDevicesSettingKey, err)
		}
	}
	d.pairedPersistMu.Unlock()

	if ws := d.getWSServer(); ws != nil {
		ws.RevokeDevice(deviceID)
	}
	return nil
}

// ListPairedDevices returns a sorted snapshot of registered paired devices
// containing only SHA-256 token digests (never plaintext tokens).
func (d *Daemon) ListPairedDevices() []PairedDeviceRecord {
	d.pairedMu.Lock()
	ids := make([]string, 0, len(d.pairedDevices))
	for id := range d.pairedDevices {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]PairedDeviceRecord, 0, len(ids))
	for _, id := range ids {
		out = append(out, d.pairedDevices[id])
	}
	d.pairedMu.Unlock()
	return out
}

func (d *Daemon) resolveDevice(token string) (rpc.DeviceIdentity, bool) {
	if token == "" {
		return rpc.DeviceIdentity{}, false
	}
	d.mu.Lock()
	ownerTok := d.authToken
	d.mu.Unlock()
	if ownerTok != "" && subtle.ConstantTimeCompare([]byte(token), []byte(ownerTok)) == 1 {
		return rpc.DeviceIdentity{
			DeviceID: "local-owner",
			Scope:    rpc.CallerScopePaired,
			Token:    token,
		}, true
	}

	sum := sha256.Sum256([]byte(token))
	hashHex := hex.EncodeToString(sum[:])

	var matched PairedDeviceRecord
	found := false
	d.pairedMu.Lock()
	for _, rec := range d.pairedDevices {
		if rec.Revoked || rec.TokenSHA256Hex == "" {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(hashHex), []byte(rec.TokenSHA256Hex)) == 1 {
			matched = rec
			found = true
		}
	}
	d.pairedMu.Unlock()
	if !found {
		return rpc.DeviceIdentity{}, false
	}
	if d.authManager != nil && d.authManager.IsPairingRevoked(matched.DeviceID) {
		return rpc.DeviceIdentity{}, false
	}
	return rpc.DeviceIdentity{
		DeviceID:        matched.DeviceID,
		Scope:           matched.Scope,
		Token:           token,
		DelegatedMobile: matched.Scope == rpc.CallerScopeMobile,
	}, true
}

// LiveContext returns the daemon-lifetime context cancelled when Stop begins.
// Before Start (or after Stop), it returns an already-cancelled context.
func (d *Daemon) LiveContext() context.Context {
	d.mu.Lock()
	ctx := d.liveCtx
	d.mu.Unlock()
	if ctx != nil {
		return ctx
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// AddCleanup registers a teardown callback invoked in LIFO order during Stop.
func (d *Daemon) AddCleanup(fn func()) {
	if fn == nil {
		return
	}
	d.cleanupsMu.Lock()
	d.cleanups = append(d.cleanups, fn)
	d.cleanupsMu.Unlock()
}

// TerminalStreamID returns the stable uint32 binary-mux stream ID allocated for sessionID.
func (d *Daemon) TerminalStreamID(sessionID string) uint32 {
	if sessionID == "" {
		return 0
	}
	d.ptyStreamsMu.Lock()
	defer d.ptyStreamsMu.Unlock()
	if d.ptyStreamBySession == nil {
		d.ptyStreamBySession = make(map[string]uint32)
		d.ptySessionByStream = make(map[uint32]string)
	}
	if id, ok := d.ptyStreamBySession[sessionID]; ok {
		return id
	}
	d.nextPTYStreamID++
	id := d.nextPTYStreamID
	d.ptyStreamBySession[sessionID] = id
	d.ptySessionByStream[id] = sessionID
	return id
}

// RegisterTerminalStream wires inbound 0x74 terminal frames on (connID, streamID)
// to sessionID so TerminalOpcodeInput writes directly into d.ptyMux.
// Passing streamID == 0 reuses or allocates the canonical stream ID for sessionID.
func (d *Daemon) RegisterTerminalStream(connID, sessionID string, streamID uint32) (func(), error) {
	if d.binaryRouter == nil {
		return nil, fmt.Errorf("%w: binary router unavailable", contracts.ErrUnavailable)
	}
	if sessionID == "" {
		return nil, fmt.Errorf("%w: empty sessionID", contracts.ErrInvalidParams)
	}
	if streamID == 0 {
		streamID = d.TerminalStreamID(sessionID)
	} else {
		d.ptyStreamsMu.Lock()
		if d.ptyStreamBySession == nil {
			d.ptyStreamBySession = make(map[string]uint32)
			d.ptySessionByStream = make(map[uint32]string)
		}
		if prevSession, ok := d.ptySessionByStream[streamID]; ok && prevSession != sessionID {
			delete(d.ptyStreamBySession, prevSession)
		}
		d.ptyStreamBySession[sessionID] = streamID
		d.ptySessionByStream[streamID] = sessionID
		if streamID > d.nextPTYStreamID {
			d.nextPTYStreamID = streamID
		}
		d.ptyStreamsMu.Unlock()
	}
	return d.binaryRouter.RegisterTerminalStream(connID, streamID, func(frame rpc.TerminalStreamFrame) {
		d.handleTerminalInputFrame(connID, sessionID, frame)
	})
}

// BroadcastScreencastFrame pushes a 0x62 screencast binary frame to all connected
// Unix streaming clients and authenticated WebSocket clients.
func (d *Daemon) BroadcastScreencastFrame(frame []byte) {
	if len(frame) == 0 {
		return
	}
	payload := make([]byte, len(frame))
	copy(payload, frame)
	if u := d.getUnixServer(); u != nil {
		u.PushBinary(contracts.BinaryTagScreencast, payload)
	}
	if ws := d.getWSServer(); ws != nil {
		ws.BroadcastBinary(contracts.BinaryTagScreencast, payload)
	}
}

// SetScreencastControlHandler sets the callback invoked when inbound 0x62
// screencast control frames arrive via BinaryMuxRouter.
func (d *Daemon) SetScreencastControlHandler(fn func(connID string, payload []byte) error) {
	d.screencastMu.Lock()
	d.screencastHandler = fn
	d.screencastMu.Unlock()
}

// RegisterScreencastConnection binds connID's inbound 0x62 frames on BinaryMuxRouter
// to the daemon's screencast control handler.
func (d *Daemon) RegisterScreencastConnection(connID string) (func(), error) {
	if d.binaryRouter == nil {
		return nil, fmt.Errorf("%w: binary router unavailable", contracts.ErrUnavailable)
	}
	return d.binaryRouter.RegisterScreencast(connID, func(frame rpc.ScreencastFrame) {
		d.screencastMu.RLock()
		fn := d.screencastHandler
		d.screencastMu.RUnlock()
		if fn == nil {
			return
		}
		encoded, err := rpc.EncodeScreencastFrame(frame)
		if err != nil {
			return
		}
		_ = fn(connID, encoded)
	})
}

// ManagedStop arbitrates a managed stop receipt via internal/daemon.ManagedStopArbiter
// and shuts down the daemon only if stopCommitted wins the exclusive hardlink.
func (d *Daemon) ManagedStop(ctx context.Context, receiptID string) error {
	arb := d.getStopArbiter()
	if arb == nil {
		return fmt.Errorf("%w: daemon not started", contracts.ErrInvalidState)
	}
	err := arb.CommitStop(ctx, receiptID)
	if err != nil {
		if errors.Is(err, contracts.ErrReceiptAlreadyClaimed) && arb.Outcome(receiptID) == contracts.StopReceiptStop {
			return d.Stop(ctx)
		}
		return err
	}
	return d.Stop(ctx)
}

// ManagedStopAsync arbitrates a managed stop receipt and, when stop wins,
// triggers graceful shutdown asynchronously so RPC handlers can send their
// reply before IPC/WS listeners begin draining.
func (d *Daemon) ManagedStopAsync(ctx context.Context, receiptID string) error {
	arb := d.getStopArbiter()
	if arb == nil {
		return fmt.Errorf("%w: daemon not started", contracts.ErrInvalidState)
	}
	err := arb.CommitStop(ctx, receiptID)
	won := err == nil || (errors.Is(err, contracts.ErrReceiptAlreadyClaimed) && arb.Outcome(receiptID) == contracts.StopReceiptStop)
	if !won {
		return err
	}
	go func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = d.Stop(stopCtx)
	}()
	return nil
}

// CancelManagedStop arbitrates a cancel receipt via internal/daemon.ManagedStopArbiter.
func (d *Daemon) CancelManagedStop(ctx context.Context, receiptID string) error {
	arb := d.getStopArbiter()
	if arb == nil {
		return fmt.Errorf("%w: daemon not started", contracts.ErrInvalidState)
	}
	return arb.CommitCancel(ctx, receiptID)
}

// StopOutcome returns the committed hardlink decision for receiptID.
func (d *Daemon) StopOutcome(receiptID string) contracts.StopReceipt {
	arb := d.getStopArbiter()
	if arb == nil {
		return contracts.StopReceiptNone
	}
	return arb.Outcome(receiptID)
}

func (d *Daemon) lifecycleState() LifecycleState {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.state
}

// BootstrapMetadata returns a copy of the active orca-runtime.json metadata.
func (d *Daemon) BootstrapMetadata() contracts.RuntimeMetadata {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := d.meta
	out.Transports = slices.Clone(d.meta.Transports)
	if d.meta.AuthToken != nil {
		tok := *d.meta.AuthToken
		out.AuthToken = &tok
	}
	return out
}

// Health returns a point-in-time runtime readiness report.
func (d *Daemon) Health() HealthReport {
	d.mu.Lock()
	rep := HealthReport{
		State:             d.state,
		RuntimeID:         d.runtimeID,
		Version:           d.cfg.AppVersion,
		PID:               os.Getpid(),
		StartedAt:         d.startedAt,
		SocketPath:        d.cfg.SocketPath,
		LockOrderChecking: d.lockOrder.Enabled(),
		RegisteredRPCs:    len(contracts.RPCMethods),
		RegisteredNS:      len(contracts.RPCNamespaces),
	}
	ws := d.wsServer
	st := d.store
	sj := d.skillJournal
	ev := d.events
	d.mu.Unlock()
	if ws != nil {
		rep.WSPort = ws.Port()
	}
	if st != nil {
		rep.SQLiteVersion = st.SqliteVersion().String()
		rep.WALResetUnsafe = st.WalResetUnsafe()
		rep.NeedsReconciliation = st.NeedsReconciliation()
	}
	if sj != nil {
		rep.SkillNeedsRecovery = sj.NeedsRecovery()
	}
	if ev != nil {
		rep.DroppedEvents = ev.DroppedCount()
	}
	return rep
}

// SocketPath returns the configured Unix NDJSON socket path.
func (d *Daemon) SocketPath() string { return d.cfg.SocketPath }

// WSPort returns the active bound WebSocket port (0 when disabled or stopped).
func (d *Daemon) WSPort() int {
	ws := d.getWSServer()
	if ws == nil {
		return 0
	}
	return ws.Port()
}

// HookServer returns the loopback agent hook HTTP server.
func (d *Daemon) HookServer() *registry.HookServer {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.hookServer
}

// HookToken returns the random 32-byte hex bearer token for the hook server.
func (d *Daemon) HookToken() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.hookToken
}

// HookBaseURL returns the loopback hook endpoint URL (empty when stopped).
func (d *Daemon) HookBaseURL() string {
	hs := d.HookServer()
	if hs == nil {
		return ""
	}
	return hs.URL()
}

// RelayConnected reports whether the cloud relay control WebSocket is actively connected.
func (d *Daemon) RelayConnected() bool {
	d.mu.Lock()
	cr := d.cloudRelay
	d.mu.Unlock()
	if cr == nil || d.cfg.DisableRelay || d.cfg.RelayBaseURL == "" {
		return false
	}
	return d.relayConnected.Load()
}

// Router returns the Protocol v3 RPC router.
func (d *Daemon) Router() *rpc.Router { return d.router }

// BinaryRouter returns the Protocol v3 binary multiplexing router.
func (d *Daemon) BinaryRouter() *rpc.BinaryMuxRouter { return d.binaryRouter }

// Subsystem getters for tests and desktop/CLI embedding.
func (d *Daemon) Store() *store.Store                        { return d.store }
func (d *Daemon) Worktrees() *worktree.Manager               { return d.worktrees }
func (d *Daemon) PTY() *pty.Multiplexer                      { return d.ptyMux }
func (d *Daemon) GitScheduler() *gitcache.Scheduler          { return d.gitScheduler }
func (d *Daemon) Browser() *browserpool.ContractAdapter      { return d.browserContract }
func (d *Daemon) Approvals() *approvals.ContractBook         { return d.approvalsContract }
func (d *Daemon) Orchestrator() *orchestration.Coordinator   { return d.orchestrator }
func (d *Daemon) Auth() *auth.Manager                        { return d.authManager }
func (d *Daemon) Accounts() *auth.AccountsService            { return d.accounts }
func (d *Daemon) Ownership() *ownership.ContractCore         { return d.ownershipContract }
func (d *Daemon) RelayCursor() *relay.AckCursor              { return d.relayCursor }
func (d *Daemon) Plugins() *plugins.Bridge                   { return d.pluginBridge }
func (d *Daemon) Skills() *skills.Manager                    { return d.skillManager }
func (d *Daemon) MCP() *mcp.Host                             { return d.mcpHost }
func (d *Daemon) Bots() *botsengine.Engine                   { return d.botEngine }
func (d *Daemon) Automations() *botsscheduler.Scheduler      { return d.botScheduler }
func (d *Daemon) Agents() *registry.Registry                 { return d.agentRegistry }
func (d *Daemon) AgentStatus() *registry.AgentStatusStore    { return d.agentStatus }
func (d *Daemon) Usage() *chat.UsageService                  { return d.usage }
func (d *Daemon) RateLimits() *chat.RateLimitsService        { return d.rateLimits }
func (d *Daemon) Journal() *chat.JournalStore                { return d.journal }
func (d *Daemon) Artifacts() *chat.ArtifactService           { return d.artifacts }
func (d *Daemon) Vault() *chat.VaultSearchEngine             { return d.vault }
func (d *Daemon) Events() *EventBus                          { return d.events }
func (d *Daemon) LockOrder() *LockOrderTracker               { return d.lockOrder }
func (d *Daemon) ManagedStopArbiter() *daemonpkg.ManagedStopArbiter { return d.stopArbiter }

func normalizeWorktreePath(path string) string {
	if path == "" {
		return ""
	}
	cleaned := filepath.Clean(path)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return filepath.Clean(resolved)
	}
	return cleaned
}

func (d *Daemon) gitCacheFor(path string) *gitcache.WorktreeCache {
	key := normalizeWorktreePath(path)
	d.gitCachesMu.Lock()
	defer d.gitCachesMu.Unlock()
	c, ok := d.gitCaches[key]
	if !ok {
		c = gitcache.NewWorktreeCache(
			key,
			d.gitScheduler,
			gitcache.WithEventSink(EventSink[gitcache.CacheEvent](d.events, "gitcache.event")),
		)
		d.gitCaches[key] = c
	}
	return c
}

// SmokeCheck reads orca-runtime.json under dataRoot and sends status.get over
// the live Unix NDJSON socket to verify a running orcad instance.
func SmokeCheck(ctx context.Context, dataRoot, socketOverride string) (contracts.RPCResponse, error) {
	if dataRoot == "" {
		dataRoot = DefaultDataRoot()
	}
	meta, err := rpc.ReadRuntimeMetadata(dataRoot)
	if err != nil {
		return contracts.RPCResponse{}, fmt.Errorf("read runtime metadata: %w", err)
	}
	if meta == nil {
		return contracts.RPCResponse{}, fmt.Errorf("%w: no running orcad metadata in %s", contracts.ErrUnavailable, dataRoot)
	}
	sockPath := socketOverride
	if sockPath == "" {
		tp, ok := meta.FindTransport(contracts.TransportUnix)
		if !ok {
			return contracts.RPCResponse{}, fmt.Errorf("%w: no unix transport advertised", contracts.ErrUnavailable)
		}
		sockPath = tp.Endpoint
	}
	token := ""
	if meta.AuthToken != nil {
		token = *meta.AuthToken
	}
	req := rpc.WireRPCRequest{
		ID:        "smoke-check-1",
		Method:    "status.get",
		AuthToken: token,
		Params:    []byte(`{"probe":true}`),
	}
	resp, err := rpc.CallUnix(ctx, sockPath, req)
	if err != nil {
		return contracts.RPCResponse{}, fmt.Errorf("smoke check rpc failed: %w", err)
	}
	if resp.OK == nil || !*resp.OK {
		return resp, fmt.Errorf("smoke check returned failure: %+v", resp.Error)
	}
	return resp, nil
}
