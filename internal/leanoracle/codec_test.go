package leanoracle

import (
	"errors"
	"reflect"
	"testing"
)

func TestAllCodecsRoundTrip(t *testing.T) {
	t.Run("persistence", func(t *testing.T) {
		states := []PersistenceState{
			{MaxBatchSize: 64, CutoverPhase: CutoverLegacy, OwnerID: 1},
			{
				MaxBatchSize: 64, PendingBatch: 2, InFlightBatch: 1,
				CommittedVersion: 10, InMemoryVersion: 13, NeedsReconciliation: true,
				CutoverPhase: CutoverCommitted, OwnerID: 1, CutoverEpoch: 3,
				WalResetUnsafe: true, LastCheckpointMode: WalModePtr(WalPassive),
			},
		}
		for _, s := range states {
			got, err := DecodePersistenceState(EncodePersistenceState(s))
			if err != nil {
				t.Fatalf("DecodePersistenceState failed: %v", err)
			}
			if !reflect.DeepEqual(got, s) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
			}
		}
		if _, err := DecodePersistenceState("bad"); err == nil {
			t.Fatal("expected error for malformed persistence state")
		}
		if _, err := EncodePersistenceAction(PersistenceAction{Kind: PersistenceRunWalCheckpoint, Requested: "bogus"}); err == nil {
			t.Fatal("expected error for invalid wal mode")
		}
	})

	t.Run("instancelock", func(t *testing.T) {
		states := []InstanceLockState{
			{Lock: LockState{Kind: LockUnlocked}, Receipt: ReceiptNone},
			{
				Lock: LockState{Kind: LockHeld, OwnerID: 101, MachineID: 7, Alive: true},
				ActiveOwners: 1, Receipt: ReceiptStopCommitted, StopCommittedFlag: true,
			},
		}
		for _, s := range states {
			w, err := EncodeInstanceLockState(s)
			if err != nil {
				t.Fatalf("EncodeInstanceLockState failed: %v", err)
			}
			got, err := DecodeInstanceLockState(w)
			if err != nil {
				t.Fatalf("DecodeInstanceLockState failed: %v", err)
			}
			if !reflect.DeepEqual(got, s) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
			}
		}
		if _, err := DecodeInstanceLockState("held:1:2|0|none|false|false"); err == nil {
			t.Fatal("expected error for truncated held token")
		}
	})

	t.Run("worktree", func(t *testing.T) {
		s := WorktreeState{
			Status: WorktreeArchivedCheckout, LivePtys: 0, LiveBrowsers: 0,
			StructuredSessionsLive: 0, StructuredSessionsVerifiable: true,
			DiskPresent: false, IsPinned: true, IsMainWorktree: false,
			ArchiveHookPassed: false, ArchivedBranch: Uint64Ptr(42),
			AcceptedDeleteBranch: BoolPtr(true), CheckoutIdentityValid: false,
		}
		got, err := DecodeWorktreeState(EncodeWorktreeState(s))
		if err != nil {
			t.Fatalf("DecodeWorktreeState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
		if _, err := EncodeWorktreeAction(WorktreeAction{Kind: "nope"}); err == nil {
			t.Fatal("expected error for invalid worktree action")
		}
	})

	t.Run("gitcache", func(t *testing.T) {
		s := GitCacheState{
			MaxWorkers: 4, InteractiveHeadroom: 1, OtherWorkers: 1, DeferredSlots: 1,
			ActiveWorkers: 3, CurrentGen: 5, MutationRevision: 2, CatalogEpoch: 1,
			ScanInFlight: Uint64Ptr(4), ScanClass: AdmissionClassPtr(AdmissionNetwork),
			MutationInFlight: false, Cache: CacheFreshness{Kind: CacheFresh, Gen: 5},
		}
		w, err := EncodeGitCacheState(s)
		if err != nil {
			t.Fatalf("EncodeGitCacheState failed: %v", err)
		}
		got, err := DecodeGitCacheState(w)
		if err != nil {
			t.Fatalf("DecodeGitCacheState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
		if _, err := EncodeGitCacheAction(GitCacheAction{Kind: GitCacheStartScan, Class: AdmissionGeneral, Priority: "bad"}); err == nil {
			t.Fatal("expected error for invalid priority")
		}
	})

	t.Run("pty", func(t *testing.T) {
		s := PtyState{
			IncarnationID: 3, Capacity: 64, HeadSeq: 100,
			TermState: TermState{Kind: TermExited, ExitCode: -15},
			Cols: 120, Rows: 40, SizeOwner: Uint64Ptr(9), ClientCursor: 100,
			ExitDelivered: true, StreamOpened: true, StreamPaused: false, HandoverPaused: false,
		}
		w, err := EncodePtyState(s)
		if err != nil {
			t.Fatalf("EncodePtyState failed: %v", err)
		}
		got, err := DecodePtyState(w)
		if err != nil {
			t.Fatalf("DecodePtyState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
		ev, err := DecodePtyEvent("exited:-15")
		if err != nil || ev.Kind != PtyEventExited || ev.ExitCode != -15 {
			t.Fatalf("unexpected decoded event: %+v, %v", ev, err)
		}
		if ev, err = DecodePtyEvent("resync:36:100"); err != nil || ev.OldestSeq != 36 || ev.HeadSeq != 100 {
			t.Fatalf("unexpected resync event: %+v, %v", ev, err)
		}
	})

	t.Run("browser", func(t *testing.T) {
		s := BrowserState{
			MaxPages: 2, NextToken: 5,
			Pages: []BrowserPage{
				{ID: 1, WorktreeID: 10, Status: PageStatus{Kind: PageClosed}},
				{ID: 2, WorktreeID: 10, Status: PageStatus{Kind: PageLeased, AgentID: 77, Token: 4}},
			},
			DialogOpen: true, QueuedCmds: 0, InFlightCmd: true,
			AuthorityEpoch: 2, HostGeneration: 3, CookieApprovalGen: 4, PartitionRetiring: false,
		}
		w, err := EncodeBrowserState(s)
		if err != nil {
			t.Fatalf("EncodeBrowserState failed: %v", err)
		}
		got, err := DecodeBrowserState(w)
		if err != nil {
			t.Fatalf("DecodeBrowserState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
		empty := BrowserState{MaxPages: 2, NextToken: 1, AuthorityEpoch: 1, HostGeneration: 1, CookieApprovalGen: 1}
		ew, err := EncodeBrowserState(empty)
		if err != nil {
			t.Fatalf("EncodeBrowserState(empty) failed: %v", err)
		}
		egot, err := DecodeBrowserState(ew)
		if err != nil || len(egot.Pages) != 0 {
			t.Fatalf("expected empty pages, got %+v, %v", egot, err)
		}
	})

	t.Run("orchestration", func(t *testing.T) {
		s := OrchestrationState{
			MaxFailures: 3, ConsecutiveFailures: 2, CircuitOpen: false, MaxTokens: 2,
			Tokens: []TokenRecord{
				{ID: 1, ReservationID: 100, Used: true, InFlight: true, Expired: false},
				{ID: 2, ReservationID: 200, Used: false, InFlight: false, Expired: true},
			},
			TaskStatus: TaskDispatched, LastDispatchedEpoch: 7,
		}
		got, err := DecodeOrchestrationState(EncodeOrchestrationState(s))
		if err != nil {
			t.Fatalf("DecodeOrchestrationState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
	})

	t.Run("approvals", func(t *testing.T) {
		s := ApprovalState{
			Status: HoldStatus{Kind: HoldAnswered, Verdict: VerdictDeny},
			Replied: true, ReplyCount: 1, BoundIncarnation: 1, CurrentIncarnation: 2,
			PersonOnly: true, ElapsedMs: 122000, BudgetMs: ApprovalHoldBudgetMs,
		}
		w, err := EncodeApprovalState(s)
		if err != nil {
			t.Fatalf("EncodeApprovalState failed: %v", err)
		}
		got, err := DecodeApprovalState(w)
		if err != nil {
			t.Fatalf("DecodeApprovalState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
	})

	t.Run("oauth", func(t *testing.T) {
		s := OAuthState{
			LoginGeneration: 4, RefreshInFlight: Uint64Ptr(3), HasRefreshToken: true,
			AccessTokenVersion: 2, V2Latched: true,
			TxCounter: OAuthMaxE2EECounter, RxCounter: 42,
			PairingRevoked: false, PinnedRelayHostID: 1,
		}
		got, err := DecodeOAuthState(EncodeOAuthState(s))
		if err != nil {
			t.Fatalf("DecodeOAuthState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
		aw, err := EncodeOAuthAction(OAuthAction{Kind: OAuthReceiveFrame, SeqRaw: "18446744073709551616"})
		if err != nil || aw != "receiveFrame|18446744073709551616" {
			t.Fatalf("unexpected SeqRaw wire: %q, %v", aw, err)
		}
		ev, err := DecodeOAuthEvent("refreshFinished:superseded")
		if err != nil || ev.Kind != OAuthEventRefreshFinished || ev.Outcome != RefreshSuperseded {
			t.Fatalf("unexpected oauth event: %+v, %v", ev, err)
		}
	})

	t.Run("relay", func(t *testing.T) {
		s := RelayState{PushedSeq: 10, SavedSeq: 8, AckedSeq: 6, ReleasedThrough: 4, KeptFrom: 4, PendingCut: Uint64Ptr(9)}
		got, err := DecodeRelayState(EncodeRelayState(s))
		if err != nil {
			t.Fatalf("DecodeRelayState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
	})

	t.Run("window", func(t *testing.T) {
		s := WindowState{
			Claim: ClaimStatus{Kind: ClaimMoving, FromWin: 1, ToWin: 2, MoveFence: 3, IncarnationID: 4},
			HeldInputPending: true, MoveFenceCounter: 3, NextIncarnation: 5,
		}
		w, err := EncodeWindowState(s)
		if err != nil {
			t.Fatalf("EncodeWindowState failed: %v", err)
		}
		got, err := DecodeWindowState(w)
		if err != nil {
			t.Fatalf("DecodeWindowState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
	})

	t.Run("plugins", func(t *testing.T) {
		s := PluginState{
			Supervisor: SupRestarting, MaxCrashesInWindow: 3, CrashesInWindow: 2,
			MaxSlots: 2, ActiveSlots: 2, Waiters: 1, Draining: false,
			PendingJournal: JournalPlacement, InstallLockHeld: true,
		}
		w, err := EncodePluginState(s)
		if err != nil {
			t.Fatalf("EncodePluginState failed: %v", err)
		}
		got, err := DecodePluginState(w)
		if err != nil {
			t.Fatalf("DecodePluginState failed: %v", err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, s)
		}
	})
}

func TestParseWireHelpers(t *testing.T) {
	sw, code, err := parseStepWire("ok|a|b|c")
	if err != nil || code != "" || sw != "a|b|c" {
		t.Fatalf("unexpected ok parse: %q %q %v", sw, code, err)
	}
	sw, code, err = parseStepWire("err|branchChoiceConflict")
	if err != nil || sw != "" || code != "branchChoiceConflict" {
		t.Fatalf("unexpected err parse: %q %q %v", sw, code, err)
	}
	if _, _, err = parseStepWire("err|oracleBadInput:bad"); err == nil {
		t.Fatal("expected error for oracleBadInput")
	}
	sw, ew, code, err := parseStepEventWire("ok|1|64|0|resync:36:100")
	if err != nil || code != "" || sw != "1|64|0" || ew != "resync:36:100" {
		t.Fatalf("unexpected event parse: %q %q %q %v", sw, ew, code, err)
	}
	if _, _, _, err = parseStepEventWire("ok|nodelim"); err == nil {
		t.Fatal("expected error when event delimiter missing")
	}
}

func TestStubModeBehavior(t *testing.T) {
	if Available() {
		t.Skip("running with -tags leanoracle")
	}
	if _, err := Version(); !errors.Is(err, ErrOracleDisabled) {
		t.Fatalf("expected ErrOracleDisabled, got %v", err)
	}
	if _, err := InitWorktree(); !errors.Is(err, ErrOracleDisabled) {
		t.Fatalf("expected ErrOracleDisabled from InitWorktree, got %v", err)
	}
	if _, _, err := StepPersistence(PersistenceState{}, PersistenceAction{Kind: PersistenceEnqueueMutation}); !errors.Is(err, ErrOracleDisabled) {
		t.Fatalf("expected ErrOracleDisabled from StepPersistence, got %v", err)
	}
	if _, _, err := StepPlugins(PluginState{Supervisor: SupInactive, PendingJournal: JournalNone}, PluginAction{Kind: PluginStart}); !errors.Is(err, ErrOracleDisabled) {
		t.Fatalf("expected ErrOracleDisabled from StepPlugins, got %v", err)
	}
}
