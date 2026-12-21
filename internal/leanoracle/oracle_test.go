//go:build leanoracle

package leanoracle

import (
	"sync"
	"testing"
)

func stepOK[S, A any](t *testing.T, fn func(S, A) (S, string, error), s S, a A) S {
	t.Helper()
	next, errCode, err := fn(s, a)
	if err != nil {
		t.Fatalf("oracle transport/decode error: %v", err)
	}
	if errCode != "" {
		t.Fatalf("expected ok, got Lean errCode=%q", errCode)
	}
	return next
}

func stepErr[S, A any](t *testing.T, fn func(S, A) (S, string, error), s S, a A, want string) {
	t.Helper()
	_, errCode, err := fn(s, a)
	if err != nil {
		t.Fatalf("oracle transport/decode error: %v", err)
	}
	if errCode != want {
		t.Fatalf("expected Lean errCode=%q, got %q", want, errCode)
	}
}

func TestOracleVersionAndAvailability(t *testing.T) {
	if !Available() {
		t.Fatal("expected Available() == true under -tags leanoracle")
	}
	v, err := Version()
	if err != nil || v != "1.0.0" {
		t.Fatalf("Version() = (%q, %v), want (\"1.0.0\", nil)", v, err)
	}
}

func TestOraclePersistenceCutoverWitnesses(t *testing.T) {
	s, err := InitPersistence()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepPersistence, s, PersistenceAction{Kind: PersistenceEnqueueMutation})
	s = stepOK(t, StepPersistence, s, PersistenceAction{Kind: PersistenceEnqueueMutation})
	s = stepOK(t, StepPersistence, s, PersistenceAction{Kind: PersistenceBeginFlush})
	s = stepOK(t, StepPersistence, s, PersistenceAction{Kind: PersistenceFlushSuccess})
	s = stepOK(t, StepPersistence, s, PersistenceAction{Kind: PersistenceBeginCutover, ActorID: 1})
	s = stepOK(t, StepPersistence, s, PersistenceAction{Kind: PersistenceCommitCutover, ActorID: 1, Epoch: 1})
	if s.CommittedVersion != 2 || s.InMemoryVersion != 2 || s.CutoverPhase != CutoverCommitted {
		t.Fatalf("unexpected persistence state: %+v", s)
	}
	stepErr(t, StepPersistence, s, PersistenceAction{Kind: PersistenceLegacyWriteAttempt, ActorID: 1}, "downgradeFenced")

	s0, err := InitPersistence()
	if err != nil {
		t.Fatal(err)
	}
	s1 := stepOK(t, StepPersistence, s0, PersistenceAction{Kind: PersistenceEnqueueMutation})
	s2 := stepOK(t, StepPersistence, s1, PersistenceAction{Kind: PersistenceBeginFlush})
	s3 := stepOK(t, StepPersistence, s2, PersistenceAction{Kind: PersistenceFlushIndeterminateFailure})
	stepErr(t, StepPersistence, s3, PersistenceAction{Kind: PersistenceEnqueueMutation}, "reconciliationRequired")

	unsafe, err := IsSqliteWalResetUnsafe(3, 51, 1)
	if err != nil || !unsafe {
		t.Fatalf("IsSqliteWalResetUnsafe(3,51,1) = (%v, %v), want (true, nil)", unsafe, err)
	}
	safeMode, err := WalCheckpointSafe(true, WalTruncate)
	if err != nil || safeMode != WalPassive {
		t.Fatalf("WalCheckpointSafe(true, truncate) = (%q, %v), want (passive, nil)", safeMode, err)
	}
}

func TestOracleInstanceLockStopWitnesses(t *testing.T) {
	s, err := InitInstanceLock()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepInstanceLock, s, InstanceLockAction{Kind: InstanceLockAcquire, OwnerID: 101, MachineID: 1})
	s = stepOK(t, StepInstanceLock, s, InstanceLockAction{Kind: InstanceLockHolderCrash})
	stepErr(t, StepInstanceLock, s, InstanceLockAction{Kind: InstanceLockReclaimStale, OwnerID: 202, MachineID: 2}, "foreignMachineClone")
	s = stepOK(t, StepInstanceLock, s, InstanceLockAction{Kind: InstanceLockReclaimStale, OwnerID: 202, MachineID: 1})
	stepErr(t, StepInstanceLock, s, InstanceLockAction{Kind: InstanceLockReclaimStale, OwnerID: 303, MachineID: 1}, "liveLockCannotReclaim")
	s = stepOK(t, StepInstanceLock, s, InstanceLockAction{Kind: InstanceLockCommitStopReceipt})
	stepErr(t, StepInstanceLock, s, InstanceLockAction{Kind: InstanceLockCommitCancelReceipt}, "receiptAlreadyClaimed")
}

func TestOracleWorktreeLifecycleWitnesses(t *testing.T) {
	s, err := InitWorktree()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepWorktree, s, WorktreeAction{Kind: WorktreeFinishCreate})
	s = stepOK(t, StepWorktree, s, WorktreeAction{Kind: WorktreeSpawnPty})
	s = stepOK(t, StepWorktree, s, WorktreeAction{Kind: WorktreeOpenBrowser})
	stepErr(t, StepWorktree, s, WorktreeAction{Kind: WorktreeRequestDelete, Force: false}, "activeChildren")
	s = stepOK(t, StepWorktree, s, WorktreeAction{Kind: WorktreeRequestDeleteWith, Force: true, DeleteBranch: true, AllowHookFailure: false})
	stepErr(t, StepWorktree, s, WorktreeAction{Kind: WorktreeJoinDelete, DeleteBranch: false}, "branchChoiceConflict")
	s = stepOK(t, StepWorktree, s, WorktreeAction{Kind: WorktreeJoinDelete, DeleteBranch: true})
	s = stepOK(t, StepWorktree, s, WorktreeAction{Kind: WorktreeExitPty})
	s = stepOK(t, StepWorktree, s, WorktreeAction{Kind: WorktreeCloseBrowser})
	s = stepOK(t, StepWorktree, s, WorktreeAction{Kind: WorktreeFinalizeDeleteOk})
	if s.Status != WorktreeDeleted || s.DiskPresent {
		t.Fatalf("unexpected worktree state: %+v", s)
	}

	a, _ := InitWorktree()
	a = stepOK(t, StepWorktree, a, WorktreeAction{Kind: WorktreeFinishCreate})
	a = stepOK(t, StepWorktree, a, WorktreeAction{Kind: WorktreeSetStructuredSessionsVerifiable, Verifiable: false})
	stepErr(t, StepWorktree, a, WorktreeAction{Kind: WorktreeArchiveCheckout, BranchID: 42}, "structuredSessionRefused:unverifiable")
}

func TestOracleGitCacheWitnesses(t *testing.T) {
	s, err := InitGitCache()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepGitCache, s, GitCacheAction{Kind: GitCacheOtherWorkerAcquire, Class: AdmissionGeneral, Priority: GitBackground})
	s = stepOK(t, StepGitCache, s, GitCacheAction{Kind: GitCacheOtherWorkerAcquire, Class: AdmissionNetwork, Priority: GitBackground})
	s = stepOK(t, StepGitCache, s, GitCacheAction{Kind: GitCacheOtherWorkerAcquire, Class: AdmissionCheckout, Priority: GitBackground})
	stepErr(t, StepGitCache, s, GitCacheAction{Kind: GitCacheOtherWorkerAcquire, Class: AdmissionGeneral, Priority: GitBackground}, "interactiveHeadroomReserved")
	s = stepOK(t, StepGitCache, s, GitCacheAction{Kind: GitCacheOtherWorkerAcquire, Class: AdmissionGeneral, Priority: GitInteractive})
	stepErr(t, StepGitCache, s, GitCacheAction{Kind: GitCacheOtherWorkerAcquire, Class: AdmissionGeneral, Priority: GitInteractive}, "workerPoolFull")

	fresh, err := CanMarkFreshByTimestamp(5000, 3500)
	if err != nil || fresh {
		t.Fatalf("CanMarkFreshByTimestamp(5000,3500) = (%v, %v), want (false, nil)", fresh, err)
	}
	fresh, err = CanMarkFreshByTimestamp(5000, 3000)
	if err != nil || !fresh {
		t.Fatalf("CanMarkFreshByTimestamp(5000,3000) = (%v, %v), want (true, nil)", fresh, err)
	}
}

func TestOraclePtyMultiplexerWitnesses(t *testing.T) {
	s, err := InitPty()
	if err != nil {
		t.Fatal(err)
	}
	var ev PtyClientEvent
	s, _, code, err := StepPty(s, PtyAction{Kind: PtyOutput, ExpectedIncarnation: 1, Bytes: 100})
	if err != nil || code != "" {
		t.Fatalf("ptyOutput failed: %q %v", code, err)
	}
	s, ev, code, err = StepPty(s, PtyAction{Kind: PtyClientPull, ExpectedIncarnation: 1, Batch: 16})
	if err != nil || code != "" || ev.Kind != PtyEventNone {
		t.Fatalf("pre-attach pull = (%+v, %q, %v), want none", ev, code, err)
	}
	s, _, code, err = StepPty(s, PtyAction{Kind: PtyPhysicalExit, ExpectedIncarnation: 1, ExitCode: -1})
	if err != nil || code != "" {
		t.Fatalf("physicalExit failed: %q %v", code, err)
	}
	s, _, code, err = StepPty(s, PtyAction{Kind: PtyAttachStream, ExpectedIncarnation: 1})
	if err != nil || code != "" {
		t.Fatalf("attachStream failed: %q %v", code, err)
	}
	s, ev, code, err = StepPty(s, PtyAction{Kind: PtyClientPull, ExpectedIncarnation: 1, Batch: 16})
	if err != nil || code != "" || ev.Kind != PtyEventResync || ev.OldestSeq != 36 || ev.HeadSeq != 100 {
		t.Fatalf("resync pull = (%+v, %q, %v)", ev, code, err)
	}
	s, ev, code, err = StepPty(s, PtyAction{Kind: PtyClientPull, ExpectedIncarnation: 1, Batch: 16})
	if err != nil || code != "" || ev.Kind != PtyEventExited || ev.ExitCode != -1 || !s.ExitDelivered {
		t.Fatalf("exited pull = (%+v, %+v, %q, %v)", s, ev, code, err)
	}
	s, _, code, err = StepPty(s, PtyAction{Kind: PtyRespawn})
	if err != nil || code != "" || s.IncarnationID != 2 {
		t.Fatalf("respawn = (%+v, %q, %v)", s, code, err)
	}
	_, _, code, err = StepPty(s, PtyAction{Kind: PtyOutput, ExpectedIncarnation: 1, Bytes: 8})
	if err != nil || code != "staleIncarnation" {
		t.Fatalf("stale ptyOutput = (%q, %v), want staleIncarnation", code, err)
	}
}

func TestOracleBrowserPoolWitnesses(t *testing.T) {
	s, err := InitBrowser()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepBrowser, s, BrowserAction{Kind: BrowserOpenPage, PageID: 1, WorktreeID: 10})
	s = stepOK(t, StepBrowser, s, BrowserAction{Kind: BrowserOpenPage, PageID: 2, WorktreeID: 10})
	s = stepOK(t, StepBrowser, s, BrowserAction{Kind: BrowserAcquireLease, PageID: 1, AgentID: 100})
	s = stepOK(t, StepBrowser, s, BrowserAction{Kind: BrowserAcquireLease, PageID: 2, AgentID: 200})
	stepErr(t, StepBrowser, s, BrowserAction{Kind: BrowserOpenPage, PageID: 3, WorktreeID: 10}, "poolExhausted")
	s = stepOK(t, StepBrowser, s, BrowserAction{Kind: BrowserRevokeLease, PageID: 1, Reason: RevokeHumanTakeover})
	stepErr(t, StepBrowser, s, BrowserAction{Kind: BrowserComputerUseAct, PageID: 1, Token: 1}, "leaseRevoked")
	s = stepOK(t, StepBrowser, s, BrowserAction{Kind: BrowserOpenPage, PageID: 3, WorktreeID: 10})
	if len(s.Pages) != 3 {
		t.Fatalf("expected 3 tracked pages (1 closed + 2 active), got %+v", s.Pages)
	}
}

func TestOracleOrchestrationDispatchWitnesses(t *testing.T) {
	s, err := InitOrchestration()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepOrchestration, s, OrchestrationAction{Kind: OrchIssueToken, TokenID: 10, ReservationID: 1})
	s = stepOK(t, StepOrchestration, s, OrchestrationAction{Kind: OrchMarkTaskReady})
	s = stepOK(t, StepOrchestration, s, OrchestrationAction{Kind: OrchDispatchTask, TokenID: 10, ReservationID: 1})
	s = stepOK(t, StepOrchestration, s, OrchestrationAction{Kind: OrchCompleteTask})
	s = stepOK(t, StepOrchestration, s, OrchestrationAction{Kind: OrchResetTask})
	s = stepOK(t, StepOrchestration, s, OrchestrationAction{Kind: OrchMarkTaskReady})
	stepErr(t, StepOrchestration, s, OrchestrationAction{Kind: OrchDispatchTask, TokenID: 10, ReservationID: 1}, "tokenReplay")
	s = stepOK(t, StepOrchestration, s, OrchestrationAction{Kind: OrchCatchUpRun, Epoch: 1})
	stepErr(t, StepOrchestration, s, OrchestrationAction{Kind: OrchCatchUpRun, Epoch: 1}, "alreadyDispatchedInEpoch")

	conv, err := EvaluateDagConvergence(0, 0, 0, 2, 1, 0)
	if err != nil || conv != DagAllDone {
		t.Fatalf("EvaluateDagConvergence = (%q, %v), want (allDone, nil)", conv, err)
	}
}

func TestOracleApprovalHoldsWitnesses(t *testing.T) {
	s, err := InitApproval()
	if err != nil {
		t.Fatal(err)
	}
	s1 := stepOK(t, StepApproval, s, ApprovalAction{Kind: ApprovalAnswer, Incarnation: 1, Verdict: VerdictAllow})
	if s1.Status.Kind != HoldAnswered || s1.Status.Verdict != VerdictAllow || s1.ReplyCount != 1 {
		t.Fatalf("unexpected approval state: %+v", s1)
	}
	stepErr(t, StepApproval, s1, ApprovalAction{Kind: ApprovalBudgetTimeout, ElapsedMs: ApprovalHoldBudgetMs}, "alreadyReplied")

	sr := stepOK(t, StepApproval, s, ApprovalAction{Kind: ApprovalProcessRestarted})
	stepErr(t, StepApproval, sr, ApprovalAction{Kind: ApprovalAnswer, Incarnation: 1, Verdict: VerdictAllow}, "bindingStale")

	sp := stepOK(t, StepApproval, s, ApprovalAction{Kind: ApprovalMarkPersonOnly})
	stepErr(t, StepApproval, sp, ApprovalAction{Kind: ApprovalAnswer, Incarnation: 1, Verdict: VerdictAllow}, "personOnlyRequired")
}

func TestOracleOAuthPairingWitnesses(t *testing.T) {
	s, err := InitOAuth()
	if err != nil {
		t.Fatal(err)
	}
	s, ev, code, err := StepOAuth(s, OAuthAction{Kind: OAuthStartRefresh})
	if err != nil || code != "" || ev.Kind != OAuthEventRefreshStarted {
		t.Fatalf("startRefresh = (%+v, %q, %v)", ev, code, err)
	}
	s, _, code, err = StepOAuth(s, OAuthAction{Kind: OAuthReplaceAccount})
	if err != nil || code != "" {
		t.Fatalf("replaceAccount failed: %q %v", code, err)
	}
	s, ev, code, err = StepOAuth(s, OAuthAction{Kind: OAuthCompleteRefresh, RotatedRefreshToken: Uint64Ptr(2), ProviderRotates: true})
	if err != nil || code != "" || ev.Kind != OAuthEventRefreshFinished || ev.Outcome != RefreshSuperseded {
		t.Fatalf("superseded completeRefresh = (%+v, %q, %v)", ev, code, err)
	}
	s, _, code, err = StepOAuth(s, OAuthAction{Kind: OAuthV2Handshake})
	if err != nil || code != "" || !s.V2Latched {
		t.Fatalf("v2Handshake = (%+v, %q, %v)", s, code, err)
	}
	_, _, code, err = StepOAuth(s, OAuthAction{Kind: OAuthV1HandshakeAttempt})
	if err != nil || code != "downgradeRejected4001" {
		t.Fatalf("v1 downgrade = (%q, %v), want downgradeRejected4001", code, err)
	}
	_, _, code, err = StepOAuth(s, OAuthAction{Kind: OAuthReceiveFrame, SeqRaw: "18446744073709551616"})
	if err != nil || code != "counterOverflow" {
		t.Fatalf("overflow receiveFrame = (%q, %v), want counterOverflow", code, err)
	}
}

func TestOracleRelayAckCursorWitnesses(t *testing.T) {
	s, err := InitRelay()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepRelay, s, RelayAction{Kind: RelayPushItem})
	s = stepOK(t, StepRelay, s, RelayAction{Kind: RelayPushItem})
	s = stepOK(t, StepRelay, s, RelayAction{Kind: RelaySaveDurable, Seq: 2})
	s = stepOK(t, StepRelay, s, RelayAction{Kind: RelaySendAck, Seq: 1})
	stepErr(t, StepRelay, s, RelayAction{Kind: RelayPruneReleased, Seq: 2}, "invalidPruneSeq")
	s = stepOK(t, StepRelay, s, RelayAction{Kind: RelayPruneReleased, Seq: 1})
	s = stepOK(t, StepRelay, s, RelayAction{Kind: RelayBeginCut, Seq: 2})
	s = stepOK(t, StepRelay, s, RelayAction{Kind: RelayReconnectRestart, Seq: 1})
	if s.PushedSeq != 2 || s.SavedSeq != 1 || s.AckedSeq != 1 || s.ReleasedThrough != 1 || s.KeptFrom != 1 || s.PendingCut != nil {
		t.Fatalf("unexpected relay state: %+v", s)
	}
	stepErr(t, StepRelay, s, RelayAction{Kind: RelayReconnectRestart, Seq: 0}, "replayOutOfRange")
}

func TestOracleWindowOwnershipWitnesses(t *testing.T) {
	s, err := InitWindow()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepWindow, s, WindowAction{Kind: WindowClaim, WinID: 1})
	stepErr(t, StepWindow, s, WindowAction{Kind: WindowClaim, WinID: 2}, "alreadyOwned")
	s = stepOK(t, StepWindow, s, WindowAction{Kind: WindowBeginMove, FromWin: 1, ToWin: 2})
	stepErr(t, StepWindow, s, WindowAction{Kind: WindowCommitMove, ExpectedFence: 99}, "staleMoveFence")
	s = stepOK(t, StepWindow, s, WindowAction{Kind: WindowCommitMove, ExpectedFence: 1})
	stepErr(t, StepWindow, s, WindowAction{Kind: WindowAbortMove, ExpectedFence: 1}, "staleMoveFence")
}

func TestOraclePluginSupervisionWitnesses(t *testing.T) {
	s, err := InitPlugins()
	if err != nil {
		t.Fatal(err)
	}
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginStart})
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginCrash})
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginCompleteRestart})
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginCrash})
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginCompleteRestart})
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginCrash})
	if s.Supervisor != SupErrored || s.CrashesInWindow != 3 {
		t.Fatalf("unexpected plugin state: %+v", s)
	}
	stepErr(t, StepPlugins, s, PluginAction{Kind: PluginStart}, "supervisorErrored")
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginManualReset})
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginBeginSkillJournal, Op: JournalInstall})
	stepErr(t, StepPlugins, s, PluginAction{Kind: PluginBeginSkillJournal, Op: JournalRemoval}, "installLockHeld")
	s = stepOK(t, StepPlugins, s, PluginAction{Kind: PluginCommitSkillJournal})
}

func TestOracleConcurrentWorkerSafety(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				s, err := InitRelay()
				if err != nil {
					t.Errorf("InitRelay: %v", err)
					return
				}
				if _, code, err := StepRelay(s, RelayAction{Kind: RelayPushItem}); err != nil || code != "" {
					t.Errorf("StepRelay: %q %v", code, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
