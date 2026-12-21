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
	"crypto/subtle"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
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

// Daemon owns the full headless orcad process graph.
//
// Lock discipline: Daemon.mu sits at contracts.RankDaemon (10). It is NEVER
// held across blocking network/disk/subprocess calls or subsystem Stop hooks.
type Daemon struct {
	cfg       Config
	lockOrder *LockOrderTracker

	mu        sync.Mutex
	state     LifecycleState
	startedAt int64
	runtimeID string
	authToken string
	meta      contracts.RuntimeMetadata

	// T-03: Instance lock & managed-stop hardlink arbiter.
	instanceLock *daemonpkg.InstanceLock
	stopArbiter  *daemonpkg.ManagedStopArbiter

	// T-02: Persistence & cutover journal.
	store   *store.Store
	wtStore *worktreeStoreAdapter

	// T-10: Auth, single-flight OAuth refresh, E2EE v2 latch & accounts/keyring.
	authLatch   *auth.HostLatch
	authManager *auth.Manager
	accounts    *auth.AccountsService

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
	ptyMux *pty.Multiplexer

	// T-07: Option-C CDP browser pool.
	browserPool     *browserpool.Pool
	browserContract *browserpool.ContractAdapter

	// T-09: Permission & approval holds.
	approvalBook      *approvals.ApprovalBook
	approvalsContract *approvals.ContractBook

	// T-08: Orchestration DAG, circuit breaker & dispatch tokens.
	orchestrator *orchestration.Coordinator

	// T-11 & T-23: Relay ack cursor, queue, epochs, SSH/VM/portforward & cloud relay.
	relayCursor  *relay.AckCursor
	relayQueue   *relay.AckQueue
	relayEpochs  *relay.EpochTracker
	hostMgr      *transport.HostManager
	ephemeralVMs *transport.EphemeralVMManager
	portForwards *transport.PortForwardManager
	cloudRelay   *transport.CloudRelayClient

	// T-16: Agent registry & revisioned pane status store.
	agentRegistry *registry.Registry
	agentStatus   *registry.AgentStatusStore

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
	router       *rpc.Router
	binaryRouter *rpc.BinaryMuxRouter
	unixServer   *rpc.UnixServer
	wsServer     *rpc.WSServer
	wsKeyPair    rpc.KeyPair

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
		cfg:       cfg,
		lockOrder: NewLockOrderTracker(cfg.CheckLockOrder),
		state:     StateStopped,
		gitCaches: make(map[string]*gitcache.WorktreeCache),
		ptyIDs:    make(map[string]uint64),
		clientCaps: make(map[string][]string),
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
	d.state = StateStarting
	d.mu.Unlock()
	releaseDaemon()

	rollback := true
	defer func() {
		if rollback {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = d.stopInternal(stopCtx)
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
	d.instanceLock = daemonpkg.NewInstanceLock(d.cfg.DataRoot, lockOpts)
	if err := d.instanceLock.AcquireOrReclaim(ctx, d.cfg.MachineID, os.Getpid()); err != nil {
		return fmt.Errorf("acquire instance lock: %w", err)
	}
	d.stopArbiter = daemonpkg.NewManagedStopArbiter(d.cfg.DataRoot)

	// Event bus (strictly non-blocking reverse-notification boundary).
	d.events = NewEventBus(d.cfg.EventBusBuffer)

	// 2. SQLite WAL store + 3.51.x WAL-reset guard + CutoverJournal + GroupCommitWriter (T-02).
	dbPath := filepath.Join(d.cfg.DataRoot, "orca.db")
	st, err := store.Open(ctx, dbPath, store.Options{
		OwnerID: d.cfg.OwnerID,
	})
	if err != nil {
		return fmt.Errorf("open sqlite store: %w", err)
	}
	d.store = st
	d.wtStore = newWorktreeStoreAdapter(st)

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
	d.skillJournal = supervision.NewTransactionJournal(skillJournalPath)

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

	d.ptyMux = pty.NewMultiplexer(
		pty.WithMultiplexerEventSink(EventSink[pty.SessionEvent](d.events, "pty.event")),
	)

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
	if !d.cfg.DisableRelay && d.cfg.RelayBaseURL != "" {
		d.cloudRelay = transport.NewCloudRelayClient(transport.CloudRelayClientOptions{
			AuthManager:  d.authManager,
			PinnedHostID: d.cfg.RelayHostID,
			OnDrain: func(msg transport.RelayDrainMessage) {
				d.events.Publish("relay.drain", msg)
			},
			OnIdleStop: func(code int, reason string) {
				d.events.Publish("relay.idleStop", map[string]any{"code": code, "reason": reason})
			},
			OnConnOpen: func(msg transport.RelayConnOpenMessage) {
				d.events.Publish("relay.connOpen", msg)
			},
		})
	}

	d.agentRegistry = registry.NewRegistry()
	d.agentStatus = registry.NewAgentStatusStore()

	usageSvc, err := chat.NewUsageService(d.store)
	if err != nil {
		return fmt.Errorf("init usage service: %w", err)
	}
	d.usage = usageSvc
	d.rateLimits = chat.NewRateLimitsService(&credentialLookupAdapter{accounts: d.accounts}, nil)

	attachDir := filepath.Join(d.cfg.DataRoot, "chat-attachments")
	journal, err := chat.NewJournalStore(d.store, attachDir)
	if err != nil {
		return fmt.Errorf("init chat journal: %w", err)
	}
	d.journal = journal

	artifactDir := filepath.Join(d.cfg.DataRoot, "artifacts")
	artifacts, err := chat.NewArtifactService(d.store, artifactDir, nil)
	if err != nil {
		return fmt.Errorf("init artifact service: %w", err)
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
	)
	d.botScheduler = botsscheduler.New(
		botsscheduler.WithStore(d.store),
	)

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

	// 6. Generate runtime identity + auth token, build RPC router & register all 1,367 catalog methods.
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
	d.runtimeID = runtimeID
	d.authToken = authToken
	d.startedAt = time.Now().UnixMilli()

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

	// 7. Start Unix NDJSON socket (0600), optional WebSocket + E2EE v2 listener,
	//    and atomically write orca-runtime.json (0600).
	d.unixServer = rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath: d.cfg.SocketPath,
		RuntimeID:  runtimeID,
		SourceID:   d.cfg.SourceID,
		AuthToken:  authToken,
		Handler:    d.router,
	})
	if err := d.unixServer.Start(); err != nil {
		return fmt.Errorf("start unix rpc server: %w", err)
	}

	transports := []contracts.RuntimeTransportMetadata{
		{Kind: contracts.TransportUnix, Endpoint: d.cfg.SocketPath},
	}

	if !d.cfg.DisableWS {
		kp, err := rpc.GenerateKeyPair()
		if err != nil {
			return fmt.Errorf("generate ws e2ee keypair: %w", err)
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
		}
		if d.cfg.NoPairing {
			wsOpts.ResolveDevice = func(string) (rpc.DeviceIdentity, bool) { return rpc.DeviceIdentity{}, false }
		}
		d.wsServer = rpc.NewWSServer(wsOpts)
		if err := d.wsServer.Start(); err != nil {
			return fmt.Errorf("start ws rpc server: %w", err)
		}
		transports = append(transports, contracts.RuntimeTransportMetadata{
			Kind:     contracts.TransportWebSocket,
			Endpoint: fmt.Sprintf("ws://%s:%d", d.cfg.BindHost, d.wsServer.Port()),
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
	d.meta = meta

	d.mu.Lock()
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

// Stop gracefully shuts down all listeners, background workers, subprocesses,
// browser/PTY resources, flushes GroupCommitWriter, removes owned orca-runtime.json,
// and releases orcad.lock. Safe to call multiple times.
func (d *Daemon) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.Lock()
	if d.state == StateStopped {
		d.mu.Unlock()
		return nil
	}
	d.state = StateStopping
	d.mu.Unlock()
	return d.stopInternal(ctx)
}

func (d *Daemon) stopInternal(ctx context.Context) error {
	var errs []error

	// 1. Remove orca-runtime.json if we still own it.
	if d.runtimeID != "" {
		if _, err := rpc.ClearRuntimeMetadataIfOwned(d.cfg.DataRoot, os.Getpid(), d.runtimeID); err != nil {
			errs = append(errs, fmt.Errorf("clear runtime metadata: %w", err))
		}
	}

	// 2. Stop remote/local listeners first so no new RPC calls enter.
	if d.cloudRelay != nil {
		if err := d.cloudRelay.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close cloud relay: %w", err))
		}
		d.cloudRelay = nil
	}
	if d.wsServer != nil {
		if err := d.wsServer.Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop ws server: %w", err))
		}
		d.wsServer = nil
	}
	if d.unixServer != nil {
		if err := d.unixServer.Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop unix server: %w", err))
		}
		d.unixServer = nil
	}

	// 3. Stop pollers and filesystem watchers.
	if d.rateLimits != nil {
		d.rateLimits.StopPolling()
	}
	if d.fsWatcher != nil {
		if err := d.fsWatcher.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close fs watcher: %w", err))
		}
		d.fsWatcher = nil
	}
	d.gitCachesMu.Lock()
	for k := range d.gitCaches {
		delete(d.gitCaches, k)
	}
	d.gitCachesMu.Unlock()

	// 4. Drain plugins and MCP subprocesses.
	if d.pluginSlotPool != nil {
		d.pluginSlotPool.BeginDrain()
	}
	if d.pluginBridge != nil {
		if err := d.pluginBridge.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close plugin bridge: %w", err))
		}
		d.pluginBridge = nil
	}
	if d.mcpHost != nil {
		if err := d.mcpHost.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close mcp host: %w", err))
		}
		d.mcpHost = nil
	}

	// 5. Cancel approval holds, quiesce PTYs, close browser pool & SSH hosts.
	if d.approvalBook != nil {
		d.approvalBook.CancelAllOnQuit()
	}
	if d.ptyMux != nil {
		d.quiescePTYs()
		if err := d.ptyMux.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close pty multiplexer: %w", err))
		}
		d.ptyMux = nil
	}
	if d.browserPool != nil {
		if err := d.browserPool.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close browser pool: %w", err))
		}
		d.browserPool = nil
	}
	if d.hostMgr != nil {
		d.hostMgr.CloseAll()
	}

	// 6. Close event fan-out bus.
	if d.events != nil {
		d.events.Close()
	}

	// 7. Flush GroupCommitWriter and close SQLite WAL store.
	if d.store != nil {
		if _, err := d.store.Flush(ctx); err != nil && !errors.Is(err, store.ErrNoPendingBatch) {
			errs = append(errs, fmt.Errorf("flush store: %w", err))
		}
		if err := d.store.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close store: %w", err))
		}
		d.store = nil
	}

	// 8. Release orcad.lock last.
	if d.instanceLock != nil {
		if err := d.instanceLock.Release(); err != nil {
			errs = append(errs, fmt.Errorf("release instance lock: %w", err))
		}
		d.instanceLock = nil
	}

	d.mu.Lock()
	d.state = StateStopped
	d.mu.Unlock()
	return errors.Join(errs...)
}

func (d *Daemon) quiescePTYs() {
	d.ptyIDsMu.Lock()
	snapshot := make(map[string]uint64, len(d.ptyIDs))
	for id, inc := range d.ptyIDs {
		snapshot[id] = inc
	}
	d.ptyIDsMu.Unlock()
	for id, inc := range snapshot {
		_ = d.ptyMux.BeginTermination(id, inc)
	}
}

func (d *Daemon) resolveDevice(token string) (rpc.DeviceIdentity, bool) {
	if d.authToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(d.authToken)) == 1 {
		return rpc.DeviceIdentity{
			DeviceID: "local-owner",
			Scope:    rpc.CallerScopePaired,
			Token:    token,
		}, true
	}
	return rpc.DeviceIdentity{}, false
}

// ManagedStop arbitrates a managed stop receipt via internal/daemon.ManagedStopArbiter
// and shuts down the daemon only if stopCommitted wins the exclusive hardlink.
func (d *Daemon) ManagedStop(ctx context.Context, receiptID string) error {
	if d.stopArbiter == nil {
		return fmt.Errorf("%w: daemon not started", contracts.ErrInvalidState)
	}
	err := d.stopArbiter.CommitStop(ctx, receiptID)
	if err != nil {
		if errors.Is(err, contracts.ErrReceiptAlreadyClaimed) && d.stopArbiter.Outcome(receiptID) == contracts.StopReceiptStop {
			return d.Stop(ctx)
		}
		return err
	}
	return d.Stop(ctx)
}

// CancelManagedStop arbitrates a cancel receipt via internal/daemon.ManagedStopArbiter.
func (d *Daemon) CancelManagedStop(ctx context.Context, receiptID string) error {
	if d.stopArbiter == nil {
		return fmt.Errorf("%w: daemon not started", contracts.ErrInvalidState)
	}
	return d.stopArbiter.CommitCancel(ctx, receiptID)
}

// StopOutcome returns the committed hardlink decision for receiptID.
func (d *Daemon) StopOutcome(receiptID string) contracts.StopReceipt {
	if d.stopArbiter == nil {
		return contracts.StopReceiptNone
	}
	return d.stopArbiter.Outcome(receiptID)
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
	d.mu.Unlock()
	if d.wsServer != nil {
		rep.WSPort = d.wsServer.Port()
	}
	if d.store != nil {
		rep.SQLiteVersion = d.store.SqliteVersion().String()
		rep.WALResetUnsafe = d.store.WalResetUnsafe()
		rep.NeedsReconciliation = d.store.NeedsReconciliation()
	}
	if d.skillJournal != nil {
		rep.SkillNeedsRecovery = d.skillJournal.NeedsRecovery()
	}
	if d.events != nil {
		rep.DroppedEvents = d.events.DroppedCount()
	}
	return rep
}

// SocketPath returns the configured Unix NDJSON socket path.
func (d *Daemon) SocketPath() string { return d.cfg.SocketPath }

// WSPort returns the active bound WebSocket port (0 when disabled or stopped).
func (d *Daemon) WSPort() int {
	if d.wsServer == nil {
		return 0
	}
	return d.wsServer.Port()
}

// Router returns the Protocol v3 RPC router.
func (d *Daemon) Router() *rpc.Router { return d.router }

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

func (d *Daemon) gitCacheFor(path string) *gitcache.WorktreeCache {
	d.gitCachesMu.Lock()
	defer d.gitCachesMu.Unlock()
	c, ok := d.gitCaches[path]
	if !ok {
		c = gitcache.NewWorktreeCache(
			path,
			d.gitScheduler,
			gitcache.WithEventSink(EventSink[gitcache.CacheEvent](d.events, "gitcache.event")),
		)
		d.gitCaches[path] = c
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
