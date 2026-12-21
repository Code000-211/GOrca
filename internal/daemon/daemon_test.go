package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func TestConstantsAndContractErrors(t *testing.T) {
	if LockHeartbeatMs != 60000 {
		t.Fatalf("LockHeartbeatMs = %d, want 60000", LockHeartbeatMs)
	}
	if LockFreshMs != 300000 {
		t.Fatalf("LockFreshMs = %d, want 300000", LockFreshMs)
	}
	if LockFreshMs != 5*LockHeartbeatMs {
		t.Fatalf("LockFreshMs = %d, want 5 * LockHeartbeatMs", LockFreshMs)
	}
	if GarbledLockGraceMs != 10000 {
		t.Fatalf("GarbledLockGraceMs = %d, want 10000", GarbledLockGraceMs)
	}

	if !errors.Is(ErrForeignMachineClone, contracts.ErrForeignMachineClone) {
		t.Fatal("ErrForeignMachineClone must match contracts.ErrForeignMachineClone")
	}
	if !errors.Is(ErrReceiptAlreadyClaimed, contracts.ErrReceiptAlreadyClaimed) {
		t.Fatal("ErrReceiptAlreadyClaimed must match contracts.ErrReceiptAlreadyClaimed")
	}
	if !errors.Is(ErrHolderNotOwner, contracts.ErrNotOwner) {
		t.Fatal("ErrHolderNotOwner must unwrap to contracts.ErrNotOwner")
	}

	cases := []struct {
		err  error
		code string
	}{
		{nil, ""},
		{ErrLockAlreadyHeld, "lockAlreadyHeld"},
		{ErrLockNotHeld, "lockNotHeld"},
		{ErrHolderNotOwner, "holderNotOwner"},
		{ErrHolderAlreadyDead, "holderAlreadyDead"},
		{ErrLiveLockCannotReclaim, "liveLockCannotReclaim"},
		{ErrForeignMachineClone, "foreignMachineClone"},
		{ErrReceiptAlreadyClaimed, "receiptAlreadyClaimed"},
	}
	for _, tc := range cases {
		if got := LeanErrorCode(tc.err); got != tc.code {
			t.Errorf("LeanErrorCode(%v) = %q, want %q", tc.err, got, tc.code)
		}
	}
}

// Theorem 1: init_invariant
func TestTheorem_InitInvariant(t *testing.T) {
	s := NewState()
	if err := CheckInvariant(s); err != nil {
		t.Fatalf("init_invariant failed: %v", err)
	}
	if s.Lock.Kind != LockUnlocked || s.ActiveOwners != 0 || s.Receipt != ReceiptNone ||
		s.StopCommittedFlag || s.CancelCommittedFlag {
		t.Fatalf("unexpected initial state: %+v", s)
	}
}

// Theorems 2, 3, 7: step_preserves_invariant, at_most_one_live_owner,
// stop_and_cancel_mutually_exclusive across exhaustive BFS of reachable states.
func TestTheorem_StepPreservesInvariantAndExclusivity(t *testing.T) {
	actions := []Action{
		{Kind: ActionAcquireLock, OwnerID: 1, MachineID: 1},
		{Kind: ActionAcquireLock, OwnerID: 2, MachineID: 2},
		{Kind: ActionReleaseLock, OwnerID: 1, MachineID: 1},
		{Kind: ActionReleaseLock, OwnerID: 2, MachineID: 1},
		{Kind: ActionReleaseLock, OwnerID: 1, MachineID: 2},
		{Kind: ActionHolderCrash},
		{Kind: ActionReclaimStaleLock, OwnerID: 2, MachineID: 1},
		{Kind: ActionReclaimStaleLock, OwnerID: 2, MachineID: 2},
		{Kind: ActionCommitStopReceipt},
		{Kind: ActionCommitCancelReceipt},
	}

	visited := map[State]bool{}
	queue := []State{NewState()}
	visited[NewState()] = true
	transitions := 0

	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]

		if err := CheckInvariant(s); err != nil {
			t.Fatalf("invariant violated at %+v: %v", s, err)
		}
		// at_most_one_live_owner
		if s.ActiveOwners > 1 || LiveCount(s.Lock) > 1 {
			t.Fatalf("multiple live owners at %+v", s)
		}
		// stop_and_cancel_mutually_exclusive
		if s.StopCommittedFlag && s.CancelCommittedFlag {
			t.Fatalf("stop and cancel both committed at %+v", s)
		}

		for _, a := range actions {
			transitions++
			next, err := Step(s, a)
			if err != nil {
				if next != s {
					t.Fatalf("failed step mutated state: before=%+v after=%+v action=%+v err=%v", s, next, a, err)
				}
				continue
			}
			if err := CheckInvariant(next); err != nil {
				t.Fatalf("step_preserves_invariant failed: %+v --(%+v)--> %+v: %v", s, a, next, err)
			}
			if !visited[next] {
				visited[next] = true
				queue = append(queue, next)
			}
		}
	}
	if len(visited) < 10 || transitions < 100 {
		t.Fatalf("unexpectedly small state space: visited=%d transitions=%d", len(visited), transitions)
	}
}

// Theorems 4, 5, 6, 8, 9 + all 5 Lean rfl non-vacuity witnesses.
func TestTheorems_EdgeCasesAndLeanWitnesses(t *testing.T) {
	// Witness 1: acquire -> crash -> reclaim same machine -> commit stop
	got, err := StepMany(NewState(), []Action{
		{Kind: ActionAcquireLock, OwnerID: 101, MachineID: 1},
		{Kind: ActionHolderCrash},
		{Kind: ActionReclaimStaleLock, OwnerID: 202, MachineID: 1},
		{Kind: ActionCommitStopReceipt},
	})
	if err != nil {
		t.Fatalf("happy path failed: %v", err)
	}
	want := State{
		Lock:                LockRecord{Kind: LockHeld, OwnerID: 202, MachineID: 1, Alive: true},
		ActiveOwners:        1,
		Receipt:             ReceiptStopCommitted,
		StopCommittedFlag:   true,
		CancelCommittedFlag: false,
	}
	if got != want {
		t.Fatalf("happy path got %+v, want %+v", got, want)
	}

	// Theorem 4: foreign_machine_lock_cannot_be_reclaimed (dead AND live)
	for _, alive := range []bool{false, true} {
		active := 0
		if alive {
			active = 1
		}
		s := State{
			Lock:         LockRecord{Kind: LockHeld, OwnerID: 101, MachineID: 1, Alive: alive},
			ActiveOwners: active,
			Receipt:      ReceiptNone,
		}
		if _, err := Step(s, Action{Kind: ActionReclaimStaleLock, OwnerID: 202, MachineID: 2}); !errors.Is(err, ErrForeignMachineClone) {
			t.Fatalf("alive=%v: got err=%v, want ErrForeignMachineClone", alive, err)
		}
	}

	// Theorems 5 & 6: live_lock_cannot_be_reclaimed & live_same_machine_lock_rejected
	liveSame := State{
		Lock:         LockRecord{Kind: LockHeld, OwnerID: 101, MachineID: 1, Alive: true},
		ActiveOwners: 1,
		Receipt:      ReceiptNone,
	}
	if _, err := Step(liveSame, Action{Kind: ActionReclaimStaleLock, OwnerID: 202, MachineID: 1}); !errors.Is(err, ErrLiveLockCannotReclaim) {
		t.Fatalf("got err=%v, want ErrLiveLockCannotReclaim", err)
	}

	// Theorem 8: cancel_after_stop_rejected
	stopWon := State{
		Lock:              LockRecord{Kind: LockHeld, OwnerID: 202, MachineID: 1, Alive: true},
		ActiveOwners:      1,
		Receipt:           ReceiptStopCommitted,
		StopCommittedFlag: true,
	}
	if _, err := Step(stopWon, Action{Kind: ActionCommitCancelReceipt}); !errors.Is(err, ErrReceiptAlreadyClaimed) {
		t.Fatalf("cancel after stop got %v, want ErrReceiptAlreadyClaimed", err)
	}
	if _, err := Step(stopWon, Action{Kind: ActionCommitStopReceipt}); !errors.Is(err, ErrReceiptAlreadyClaimed) {
		t.Fatalf("stop after stop got %v, want ErrReceiptAlreadyClaimed", err)
	}

	// Theorem 9: stop_after_cancel_rejected
	cancelWon := State{
		Lock:                LockRecord{Kind: LockUnlocked},
		ActiveOwners:        0,
		Receipt:             ReceiptCancelCommitted,
		CancelCommittedFlag: true,
	}
	if _, err := Step(cancelWon, Action{Kind: ActionCommitStopReceipt}); !errors.Is(err, ErrReceiptAlreadyClaimed) {
		t.Fatalf("stop after cancel got %v, want ErrReceiptAlreadyClaimed", err)
	}
	if _, err := Step(cancelWon, Action{Kind: ActionCommitCancelReceipt}); !errors.Is(err, ErrReceiptAlreadyClaimed) {
		t.Fatalf("cancel after cancel got %v, want ErrReceiptAlreadyClaimed", err)
	}

	// Additional error branches in Step
	if _, err := Step(NewState(), Action{Kind: ActionReleaseLock, OwnerID: 1, MachineID: 1}); !errors.Is(err, ErrLockNotHeld) {
		t.Fatalf("release unlocked got %v, want ErrLockNotHeld", err)
	}
	if _, err := Step(NewState(), Action{Kind: ActionHolderCrash}); !errors.Is(err, ErrLockNotHeld) {
		t.Fatalf("crash unlocked got %v, want ErrLockNotHeld", err)
	}
	if _, err := Step(NewState(), Action{Kind: ActionReclaimStaleLock, OwnerID: 1, MachineID: 1}); !errors.Is(err, ErrLockNotHeld) {
		t.Fatalf("reclaim unlocked got %v, want ErrLockNotHeld", err)
	}
	if _, err := Step(liveSame, Action{Kind: ActionAcquireLock, OwnerID: 202, MachineID: 1}); !errors.Is(err, ErrLockAlreadyHeld) {
		t.Fatalf("acquire held got %v, want ErrLockAlreadyHeld", err)
	}
	if _, err := Step(liveSame, Action{Kind: ActionReleaseLock, OwnerID: 999, MachineID: 1}); !errors.Is(err, ErrHolderNotOwner) {
		t.Fatalf("release wrong owner got %v, want ErrHolderNotOwner", err)
	}
	if _, err := Step(liveSame, Action{Kind: ActionReleaseLock, OwnerID: 101, MachineID: 2}); !errors.Is(err, ErrHolderNotOwner) {
		t.Fatalf("release wrong machine got %v, want ErrHolderNotOwner", err)
	}
	deadSame := State{Lock: LockRecord{Kind: LockHeld, OwnerID: 101, MachineID: 1, Alive: false}, Receipt: ReceiptNone}
	if _, err := Step(deadSame, Action{Kind: ActionReleaseLock, OwnerID: 101, MachineID: 1}); !errors.Is(err, ErrHolderAlreadyDead) {
		t.Fatalf("release dead got %v, want ErrHolderAlreadyDead", err)
	}
	if _, err := Step(deadSame, Action{Kind: ActionHolderCrash}); !errors.Is(err, ErrHolderAlreadyDead) {
		t.Fatalf("crash dead got %v, want ErrHolderAlreadyDead", err)
	}
	if _, err := Step(NewState(), Action{Kind: ActionKind("bogus")}); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("unknown action got %v, want ErrInvalidParams", err)
	}
}

func TestInstanceLock_AcquireHeartbeatInspectRelease(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	l := NewInstanceLock(dir, LockOptions{
		Now:            clock,
		ProcessIsAlive: func(int) bool { return true },
		BootID:         func() string { return "boot-a" },
		Identity:       func() string { return "1000" },
		LinuxPIDNs:     func() string { return "pid:[1]" },
	})

	// Before acquire: unlocked
	if l.OwnerPID() != 0 || l.OwnerMachineID() != "" {
		t.Fatalf("expected unlocked owner fields, got pid=%d machine=%q", l.OwnerPID(), l.OwnerMachineID())
	}
	if err := l.Release(); !errors.Is(err, ErrLockNotHeld) {
		t.Fatalf("release while unlocked got %v, want ErrLockNotHeld", err)
	}
	if err := l.Heartbeat(); !errors.Is(err, ErrLockNotHeld) {
		t.Fatalf("heartbeat while unlocked got %v, want ErrLockNotHeld", err)
	}

	ctx := context.Background()
	if err := l.AcquireOrReclaim(ctx, "machine-1", 4242); err != nil {
		t.Fatalf("AcquireOrReclaim failed: %v", err)
	}
	if l.OwnerPID() != 4242 || l.OwnerMachineID() != "machine-1" {
		t.Fatalf("unexpected owner after acquire: pid=%d machine=%q", l.OwnerPID(), l.OwnerMachineID())
	}
	if err := CheckInvariant(l.State()); err != nil {
		t.Fatalf("state invariant failed: %v", err)
	}

	// Double acquire on same handle fails closed.
	if err := l.AcquireOrReclaim(ctx, "machine-1", 4242); !errors.Is(err, ErrLockAlreadyHeld) {
		t.Fatalf("double acquire got %v, want ErrLockAlreadyHeld", err)
	}

	// Inspect sees the persisted record.
	insp, err := l.Inspect()
	if err != nil {
		t.Fatalf("Inspect failed: %v", err)
	}
	if !insp.Exists || insp.Garbled || insp.Record == nil || insp.Record.PID != 4242 || insp.Record.MachineIdentity != "machine-1" {
		t.Fatalf("unexpected inspection: %+v", insp)
	}

	// Heartbeat refreshes mtime.
	now = now.Add(time.Duration(LockHeartbeatMs) * time.Millisecond)
	if err := l.Heartbeat(); err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}
	info, err := os.Stat(l.LockPath())
	if err != nil {
		t.Fatalf("stat lock: %v", err)
	}
	if !info.ModTime().Equal(now) {
		t.Fatalf("heartbeat mtime = %v, want %v", info.ModTime(), now)
	}

	// Release cleans up orcad.lock and leaves no staged files.
	if err := l.Release(); err != nil {
		t.Fatalf("Release failed: %v", err)
	}
	if _, err := os.Stat(l.LockPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected lock file removed, got %v", err)
	}
	assertNoStagedFiles(t, dir)
}

func TestInstanceLock_CloneMachineAndLiveProtection(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	alive := map[int]bool{101: false, 202: true}

	opts := func(bootID string, local bool) LockOptions {
		return LockOptions{
			Now:             func() time.Time { return now },
			ProcessIsAlive:  func(pid int) bool { return alive[pid] },
			BootID:          func() string { return bootID },
			BootStartedAtMs: func() int64 { return now.Add(-10 * time.Minute).UnixMilli() },
			LinuxPIDNs:      func() string { return "pid:[1]" },
			Identity:        func() string { return "1000" },
			DataRootIsLocal: func(string) bool { return local },
		}
	}

	// 1. Write a dead lock owned by machine-1.
	l1 := NewInstanceLock(dir, opts("boot-1", true))
	if err := l1.AcquireOrReclaim(context.Background(), "machine-1", 101); err != nil {
		t.Fatalf("l1 acquire: %v", err)
	}

	// Foreign machine-2 MUST fail closed with ErrForeignMachineClone even though PID 101 is dead.
	lForeign := NewInstanceLock(dir, opts("boot-2", true))
	if err := lForeign.AcquireOrReclaim(context.Background(), "machine-2", 303); !errors.Is(err, ErrForeignMachineClone) {
		t.Fatalf("foreign machine reclaim got %v, want ErrForeignMachineClone", err)
	}

	// Same machine-1 with dead PID 101 reclaims cleanly.
	lReclaim := NewInstanceLock(dir, opts("boot-1", true))
	if err := lReclaim.AcquireOrReclaim(context.Background(), "machine-1", 202); err != nil {
		t.Fatalf("same-machine dead reclaim failed: %v", err)
	}
	if err := CheckInvariant(lReclaim.State()); err != nil {
		t.Fatalf("invariant failed after reclaim: %v", err)
	}

	// Live same-machine lock MUST fail closed with ErrLiveLockCannotReclaim.
	lSteal := NewInstanceLock(dir, opts("boot-1", true))
	if err := lSteal.AcquireOrReclaim(context.Background(), "machine-1", 404); !errors.Is(err, ErrLiveLockCannotReclaim) {
		t.Fatalf("live same-machine reclaim got %v, want ErrLiveLockCannotReclaim", err)
	}

	// Live clone sharing machine-1 on shared FS (different bootId, fresh < 5m) MUST fail closed.
	lCloneFresh := NewInstanceLock(dir, opts("boot-clone", false))
	if err := lCloneFresh.AcquireOrReclaim(context.Background(), "machine-1", 505); !errors.Is(err, ErrForeignMachineClone) {
		t.Fatalf("fresh clone reclaim got %v, want ErrForeignMachineClone", err)
	}

	// After LockFreshMs (300000ms) with no heartbeat, the clone's lock is stale and reclaimable.
	now = now.Add(time.Duration(LockFreshMs) * time.Millisecond)
	lCloneStale := NewInstanceLock(dir, opts("boot-clone", false))
	if err := lCloneStale.AcquireOrReclaim(context.Background(), "machine-1", 606); err != nil {
		t.Fatalf("stale clone reclaim after LockFreshMs failed: %v", err)
	}
	if lCloneStale.OwnerPID() != 606 {
		t.Fatalf("expected OwnerPID=606, got %d", lCloneStale.OwnerPID())
	}

	// Previous holder's Release must NOT unlink lCloneStale's lock.
	if err := lReclaim.Release(); !errors.Is(err, ErrHolderNotOwner) || !errors.Is(err, contracts.ErrNotOwner) {
		t.Fatalf("displaced holder release got %v, want ErrHolderNotOwner/ErrNotOwner", err)
	}
	if _, err := os.Stat(lCloneStale.LockPath()); err != nil {
		t.Fatalf("displaced release deleted successor lock: %v", err)
	}
	assertNoStagedFiles(t, dir)
}

func TestInstanceLock_GarbledGraceAndUnreadable(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, OrcadLockFileName)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)

	if err := os.WriteFile(lockPath, []byte("{partial-torn"), 0o600); err != nil {
		t.Fatalf("write garbled lock: %v", err)
	}
	if err := os.Chtimes(lockPath, now, now); err != nil {
		t.Fatalf("chtimes garbled lock: %v", err)
	}

	l := NewInstanceLock(dir, LockOptions{
		Now:            func() time.Time { return now },
		ProcessIsAlive: func(int) bool { return false },
		BootID:         func() string { return "boot-1" },
		Identity:       func() string { return "1000" },
	})

	// Within garbledLockGraceMs (10s): must refuse.
	now = now.Add(time.Duration(GarbledLockGraceMs) * time.Millisecond)
	if err := l.AcquireOrReclaim(context.Background(), "machine-1", 10); !errors.Is(err, ErrLiveLockCannotReclaim) {
		t.Fatalf("garbled within grace got %v, want ErrLiveLockCannotReclaim", err)
	}
	insp, err := l.Inspect()
	if err != nil || !insp.Exists || !insp.Garbled {
		t.Fatalf("expected garbled inspection, got insp=%+v err=%v", insp, err)
	}

	// Strictly past garbledLockGraceMs: reclaim succeeds.
	now = now.Add(time.Millisecond)
	if err := l.AcquireOrReclaim(context.Background(), "machine-1", 10); err != nil {
		t.Fatalf("garbled past grace reclaim failed: %v", err)
	}
	if err := l.Release(); err != nil {
		t.Fatalf("release failed: %v", err)
	}

	// Oversized lock (> MaxOrcadLockBytes): must fail closed with ErrLockUnreadable.
	big := make([]byte, MaxOrcadLockBytes+1)
	for i := range big {
		big[i] = 'a'
	}
	if err := os.WriteFile(lockPath, big, 0o600); err != nil {
		t.Fatalf("write oversized lock: %v", err)
	}
	if err := l.AcquireOrReclaim(context.Background(), "machine-1", 11); !errors.Is(err, ErrLockUnreadable) {
		t.Fatalf("oversized lock got %v, want ErrLockUnreadable", err)
	}
}

func TestInstanceLock_NamespaceAndIdentityFencesAndHeartbeatLost(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 21, 13, 0, 0, 0, time.UTC)

	l1 := NewInstanceLock(dir, LockOptions{
		Now:            func() time.Time { return now },
		ProcessIsAlive: func(int) bool { return false },
		BootID:         func() string { return "boot-1" },
		LinuxPIDNs:     func() string { return "pid:[100]" },
		Identity:       func() string { return "1000" },
	})
	if err := l1.AcquireOrReclaim(context.Background(), "machine-1", 101); err != nil {
		t.Fatalf("l1 acquire: %v", err)
	}

	// Different OS identity fails closed.
	lDiffUID := NewInstanceLock(dir, LockOptions{
		Now:            func() time.Time { return now },
		ProcessIsAlive: func(int) bool { return false },
		BootID:         func() string { return "boot-1" },
		LinuxPIDNs:     func() string { return "pid:[100]" },
		Identity:       func() string { return "2000" },
	})
	if err := lDiffUID.AcquireOrReclaim(context.Background(), "machine-1", 102); !errors.Is(err, ErrForeignIdentity) {
		t.Fatalf("different identity got %v, want ErrForeignIdentity", err)
	}

	// Same-boot foreign Linux PID namespace fails closed.
	lDiffNS := NewInstanceLock(dir, LockOptions{
		Now:            func() time.Time { return now },
		ProcessIsAlive: func(int) bool { return false },
		BootID:         func() string { return "boot-1" },
		LinuxPIDNs:     func() string { return "pid:[999]" },
		Identity:       func() string { return "1000" },
	})
	if err := lDiffNS.AcquireOrReclaim(context.Background(), "machine-1", 103); !errors.Is(err, ErrForeignMachineClone) {
		t.Fatalf("different pid ns got %v, want ErrForeignMachineClone", err)
	}

	// Heartbeat detects external deletion and atomically restores lock.
	if err := os.Remove(l1.LockPath()); err != nil {
		t.Fatalf("remove lock: %v", err)
	}
	if err := l1.Heartbeat(); err != nil {
		t.Fatalf("heartbeat restore failed: %v", err)
	}
	if _, err := os.Stat(l1.LockPath()); err != nil {
		t.Fatalf("expected heartbeat to restore lock: %v", err)
	}

	// Heartbeat detects takeover by another nonce.
	replacement := DiskLockRecord{
		PID:             999,
		BootID:          "boot-1",
		Identity:        "1000",
		AcquiredAt:      now.Format(time.RFC3339Nano),
		Nonce:           "other-nonce",
		Role:            "orcad",
		MachineIdentity: "machine-1",
	}
	b, _ := json.Marshal(replacement)
	if err := os.WriteFile(l1.LockPath(), b, 0o600); err != nil {
		t.Fatalf("overwrite lock: %v", err)
	}
	if err := l1.Heartbeat(); !errors.Is(err, ErrHolderNotOwner) {
		t.Fatalf("heartbeat after takeover got %v, want ErrHolderNotOwner", err)
	}

	// Context cancellation & invalid args fail closed.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := l1.AcquireOrReclaim(ctx, "machine-1", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx got %v, want context.Canceled", err)
	}
	if err := l1.AcquireOrReclaim(context.Background(), "", 1); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty machineID got %v, want ErrInvalidParams", err)
	}
	if err := l1.AcquireOrReclaim(context.Background(), "machine-1", 0); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("zero pid got %v, want ErrInvalidParams", err)
	}
}

func TestInstanceLock_ConcurrentAcquireAndReclaimRaces(t *testing.T) {
	// Race 1: N goroutines racing fresh acquisition on the same dataRoot.
	dir := t.TempDir()
	const contenders = 24
	start := make(chan struct{})
	var wins atomic.Int32
	var rejects atomic.Int32
	var wg sync.WaitGroup
	var winnerPID atomic.Int32

	for i := 1; i <= contenders; i++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			l := NewInstanceLock(dir, LockOptions{
				ProcessIsAlive: func(int) bool { return true },
				BootID:         func() string { return "boot-race" },
				Identity:       func() string { return "1000" },
				LinuxPIDNs:     func() string { return "pid:[1]" },
			})
			<-start
			err := l.AcquireOrReclaim(context.Background(), "machine-race", pid)
			if err == nil {
				wins.Add(1)
				winnerPID.Store(int32(pid))
				return
			}
			if errors.Is(err, ErrLiveLockCannotReclaim) {
				rejects.Add(1)
				return
			}
			t.Errorf("unexpected error from contender %d: %v", pid, err)
		}(i)
	}
	close(start)
	wg.Wait()

	if wins.Load() != 1 || rejects.Load() != contenders-1 {
		t.Fatalf("fresh race: wins=%d rejects=%d, want 1 and %d", wins.Load(), rejects.Load(), contenders-1)
	}
	assertNoStagedFiles(t, dir)

	// Race 2: kill the winning PID; N goroutines race stale reclaim on the same lock.
	deadPID := int(winnerPID.Load())
	start2 := make(chan struct{})
	var reclaimWins atomic.Int32
	var reclaimRejects atomic.Int32
	for i := 1; i <= contenders; i++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			l := NewInstanceLock(dir, LockOptions{
				ProcessIsAlive: func(p int) bool { return p != deadPID },
				BootID:         func() string { return "boot-race" },
				Identity:       func() string { return "1000" },
				LinuxPIDNs:     func() string { return "pid:[1]" },
			})
			<-start2
			err := l.AcquireOrReclaim(context.Background(), "machine-race", pid)
			if err == nil {
				reclaimWins.Add(1)
				return
			}
			if errors.Is(err, ErrLiveLockCannotReclaim) {
				reclaimRejects.Add(1)
				return
			}
			t.Errorf("unexpected reclaim error from contender %d: %v", pid, err)
		}(100 + i)
	}
	close(start2)
	wg.Wait()

	if reclaimWins.Load() != 1 || reclaimRejects.Load() != contenders-1 {
		t.Fatalf("reclaim race: wins=%d rejects=%d, want 1 and %d", reclaimWins.Load(), reclaimRejects.Load(), contenders-1)
	}
	assertNoStagedFiles(t, dir)
}

func TestManagedStopArbiter_MutualExclusionAndValidation(t *testing.T) {
	dir := t.TempDir()
	arb1 := NewManagedStopArbiter(dir)
	arb2 := NewManagedStopArbiter(dir)
	ctx := context.Background()

	// Empty state
	if got := arb1.Outcome("tx-1"); got != contracts.StopReceiptNone {
		t.Fatalf("initial outcome = %q, want %q", got, contracts.StopReceiptNone)
	}
	if r, err := arb1.ReadReceipt("tx-1"); err != nil || r != ReceiptNone {
		t.Fatalf("initial ReadReceipt = (%q, %v), want (none, nil)", r, err)
	}

	// Stop wins tx-1; cancel and duplicate stop rejected via os.ErrExist.
	if err := arb1.CommitStop(ctx, "tx-1"); err != nil {
		t.Fatalf("CommitStop failed: %v", err)
	}
	if got := arb2.Outcome("tx-1"); got != contracts.StopReceiptStop {
		t.Fatalf("arb2 Outcome(tx-1) = %q, want %q", got, contracts.StopReceiptStop)
	}
	if err := arb2.CommitCancel(ctx, "tx-1"); !errors.Is(err, ErrReceiptAlreadyClaimed) {
		t.Fatalf("cancel after stop got %v, want ErrReceiptAlreadyClaimed", err)
	}
	if err := arb1.CommitStopReceipt(ctx, "tx-1"); !errors.Is(err, ErrReceiptAlreadyClaimed) {
		t.Fatalf("duplicate stop got %v, want ErrReceiptAlreadyClaimed", err)
	}
	if err := CheckInvariant(arb1.State("tx-1")); err != nil {
		t.Fatalf("arb1 state invariant failed: %v", err)
	}

	// Cancel wins tx-2; stop and duplicate cancel rejected via os.ErrExist.
	if err := arb1.CommitCancelReceipt(ctx, "tx-2"); err != nil {
		t.Fatalf("CommitCancelReceipt failed: %v", err)
	}
	if got := arb2.Outcome("tx-2"); got != contracts.StopReceiptCancel {
		t.Fatalf("arb2 Outcome(tx-2) = %q, want %q", got, contracts.StopReceiptCancel)
	}
	if err := arb2.CommitStop(ctx, "tx-2"); !errors.Is(err, ErrReceiptAlreadyClaimed) {
		t.Fatalf("stop after cancel got %v, want ErrReceiptAlreadyClaimed", err)
	}
	if err := arb1.CommitCancel(ctx, "tx-2"); !errors.Is(err, ErrReceiptAlreadyClaimed) {
		t.Fatalf("duplicate cancel got %v, want ErrReceiptAlreadyClaimed", err)
	}

	// Path traversal / invalid IDs rejected fail-closed.
	for _, bad := range []string{"", ".", "..", "../escape", "a/b", `a\b`, "bad id"} {
		if err := arb1.CommitStop(ctx, bad); !errors.Is(err, contracts.ErrInvalidParams) {
			t.Fatalf("bad receiptID %q got %v, want ErrInvalidParams", bad, err)
		}
		if _, err := arb1.ReadReceipt(bad); !errors.Is(err, contracts.ErrInvalidParams) {
			t.Fatalf("ReadReceipt(%q) got %v, want ErrInvalidParams", bad, err)
		}
	}

	// Context cancellation honored.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := arb1.CommitStop(cctx, "tx-cancel"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx got %v, want context.Canceled", err)
	}

	// Corrupt or trailing-garbage receipt file fails closed on ReadReceipt.
	p, err := arb1.DecisionPath("tx-corrupt")
	if err != nil {
		t.Fatalf("DecisionPath: %v", err)
	}
	if err := os.WriteFile(p, []byte(`{"schemaVersion":1,"kind":"orcad_managed_stop_decision","receiptId":"tx-corrupt","decision":"stopCommitted","committedAt":"2026-12-21T00:00:00Z"}junk`), 0o600); err != nil {
		t.Fatalf("write corrupt receipt: %v", err)
	}
	if _, err := arb1.ReadReceipt("tx-corrupt"); err == nil {
		t.Fatal("expected error reading receipt with trailing garbage")
	}

	// Symlink receipt fails closed.
	symPath, err := arb1.DecisionPath("tx-sym")
	if err != nil {
		t.Fatalf("DecisionPath: %v", err)
	}
	target, _ := arb1.DecisionPath("tx-1")
	if err := os.Symlink(target, symPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := arb1.ReadReceipt("tx-sym"); err == nil {
		t.Fatal("expected error reading symlinked receipt")
	}

	assertNoStagedFiles(t, filepath.Join(dir, StopReceiptsDirName))
}

func TestManagedStopArbiter_ConcurrentStopVsCancelRace(t *testing.T) {
	dir := t.TempDir()
	const rounds = 10
	const contenders = 24

	for round := 0; round < rounds; round++ {
		receiptID := "race-round-" + string(rune('a'+round))
		start := make(chan struct{})
		var stopWins atomic.Int32
		var cancelWins atomic.Int32
		var claimedErrs atomic.Int32
		var wg sync.WaitGroup

		for i := 0; i < contenders; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				// Distinct arbiter instances exercise the kernel os.Link EEXIST barrier directly.
				arb := NewManagedStopArbiter(dir)
				<-start
				var err error
				if idx%2 == 0 {
					err = arb.CommitStop(context.Background(), receiptID)
					if err == nil {
						stopWins.Add(1)
						return
					}
				} else {
					err = arb.CommitCancel(context.Background(), receiptID)
					if err == nil {
						cancelWins.Add(1)
						return
					}
				}
				if errors.Is(err, ErrReceiptAlreadyClaimed) {
					claimedErrs.Add(1)
					return
				}
				t.Errorf("round %d contender %d unexpected error: %v", round, idx, err)
			}(i)
		}
		close(start)
		wg.Wait()

		totalWins := stopWins.Load() + cancelWins.Load()
		if totalWins != 1 || claimedErrs.Load() != contenders-1 {
			t.Fatalf("round %d: stopWins=%d cancelWins=%d claimed=%d (want exactly 1 winner)",
				round, stopWins.Load(), cancelWins.Load(), claimedErrs.Load())
		}
		if stopWins.Load() == 1 && cancelWins.Load() == 1 {
			t.Fatalf("round %d: BOTH stop and cancel committed!", round)
		}

		check := NewManagedStopArbiter(dir)
		got, err := check.ReadReceipt(receiptID)
		if err != nil {
			t.Fatalf("round %d ReadReceipt: %v", round, err)
		}
		if stopWins.Load() == 1 && got != ReceiptStopCommitted {
			t.Fatalf("round %d: stop won but disk has %q", round, got)
		}
		if cancelWins.Load() == 1 && got != ReceiptCancelCommitted {
			t.Fatalf("round %d: cancel won but disk has %q", round, got)
		}
	}
	assertNoStagedFiles(t, filepath.Join(dir, StopReceiptsDirName))
}

func assertNoStagedFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		t.Fatalf("readdir %s: %v", dir, err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".staged") || strings.Contains(e.Name(), ".stale-") {
			t.Errorf("leftover temp file in %s: %s", dir, e.Name())
		}
	}
}
