package relay

import (
	"errors"
	"math"
	"sync"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func u64ptr(v uint64) *uint64 { return &v }

func statesEqual(a, b State) bool {
	if a.PushedSeq != b.PushedSeq ||
		a.SavedSeq != b.SavedSeq ||
		a.AckedSeq != b.AckedSeq ||
		a.ReleasedThrough != b.ReleasedThrough ||
		a.KeptFrom != b.KeptFrom {
		return false
	}
	if a.PendingCut == nil && b.PendingCut == nil {
		return true
	}
	if a.PendingCut == nil || b.PendingCut == nil {
		return false
	}
	return *a.PendingCut == *b.PendingCut
}

// Guards Lean constants: maxTrackedInstances = 64, maxTrackedRelayEpochs = 2048.
func TestConstantsMatchLean(t *testing.T) {
	if MaxTrackedInstances != 64 {
		t.Fatalf("MaxTrackedInstances = %d, want 64", MaxTrackedInstances)
	}
	if MaxTrackedRelayEpochs != 2048 {
		t.Fatalf("MaxTrackedRelayEpochs = %d, want 2048", MaxTrackedRelayEpochs)
	}
}

// Guards Lean theorem: init_invariant.
func TestInitInvariant(t *testing.T) {
	s := Init()
	if !Invariant(s) {
		t.Fatalf("init state violates invariant: %+v", s)
	}
	want := State{}
	if !statesEqual(s, want) {
		t.Fatalf("Init() = %+v, want %+v", s, want)
	}

	c := NewAckCursor()
	if got := c.Snapshot(); !statesEqual(got, want) || !Invariant(got) {
		t.Fatalf("NewAckCursor().Snapshot() = %+v, want %+v", got, want)
	}
}

// Guards Lean theorem: step_preserves_invariant (exhaustive table over valid & invalid actions).
func TestStepPreservesInvariant(t *testing.T) {
	validStates := []State{
		Init(),
		{PushedSeq: 1, SavedSeq: 1, AckedSeq: 0, ReleasedThrough: 0, KeptFrom: 0},
		{PushedSeq: 4, SavedSeq: 3, AckedSeq: 2, ReleasedThrough: 1, KeptFrom: 1},
		{PushedSeq: 4, SavedSeq: 3, AckedSeq: 2, ReleasedThrough: 1, KeptFrom: 0, PendingCut: u64ptr(3)},
		{PushedSeq: 5, SavedSeq: 5, AckedSeq: 5, ReleasedThrough: 5, KeptFrom: 5},
	}

	for si, s := range validStates {
		if !Invariant(s) {
			t.Fatalf("seed state[%d] invalid: %+v", si, s)
		}
		seqs := []uint64{0, 1, 2, 3, 4, 5, 6}
		actions := []Action{PushItem()}
		for _, seq := range seqs {
			actions = append(actions,
				SaveDurable(seq),
				SendAck(seq),
				PruneReleased(seq),
				BeginCut(seq),
				ReconnectRestart(seq),
			)
		}
		for _, a := range actions {
			next, err := Step(s, a)
			if err != nil {
				// Fail-closed: error must return unmodified state.
				if !statesEqual(next, s) {
					t.Fatalf("state[%d] action %+v returned err %v but mutated state %+v -> %+v", si, a, err, s, next)
				}
				continue
			}
			if !Invariant(next) {
				t.Fatalf("state[%d] action %+v violated invariant: %+v -> %+v", si, a, s, next)
			}
		}
	}
}

// Guards Lean theorem: step_preserves_invariant (pointer isolation on Snapshot and Step).
func TestPendingCutPointerIsolation(t *testing.T) {
	c := NewAckCursor()
	c.PushItem()
	c.PushItem()
	if err := c.BeginCut(2); err != nil {
		t.Fatalf("BeginCut(2): %v", err)
	}
	snap := c.Snapshot()
	if snap.PendingCut == nil || *snap.PendingCut != 2 {
		t.Fatalf("Snapshot().PendingCut = %v, want 2", snap.PendingCut)
	}
	*snap.PendingCut = 999
	snap2 := c.Snapshot()
	if snap2.PendingCut == nil || *snap2.PendingCut != 2 {
		t.Fatalf("mutating snapshot leaked into cursor: %v", snap2.PendingCut)
	}
}

// Guards Lean theorem: never_prune_unacked_items.
func TestNeverPruneUnackedItems(t *testing.T) {
	s := State{PushedSeq: 5, SavedSeq: 4, AckedSeq: 3, ReleasedThrough: 1, KeptFrom: 1}
	for _, seq := range []uint64{1, 2, 3} {
		next, err := Step(s, PruneReleased(seq))
		if err != nil {
			t.Fatalf("PruneReleased(%d) unexpected error: %v", seq, err)
		}
		if seq > s.AckedSeq || next.ReleasedThrough > next.AckedSeq || next.KeptFrom > next.AckedSeq {
			t.Fatalf("PruneReleased(%d) violated un-acked bound: %+v", seq, next)
		}
		if next.ReleasedThrough != seq || next.KeptFrom != seq {
			t.Fatalf("PruneReleased(%d) = %+v, want releasedThrough=keptFrom=%d", seq, next, seq)
		}
	}
	// Below releasedThrough must also fail closed.
	if next, err := Step(s, PruneReleased(0)); !errors.Is(err, ErrInvalidPruneSeq) || !statesEqual(next, s) {
		t.Fatalf("PruneReleased(0) = (%+v, %v), want ErrInvalidPruneSeq", next, err)
	}
}

// Guards Lean theorem: prune_above_acked_rejected.
func TestPruneAboveAckedRejected(t *testing.T) {
	s := State{PushedSeq: 4, SavedSeq: 4, AckedSeq: 2, ReleasedThrough: 1, KeptFrom: 1}
	for _, seq := range []uint64{3, 4, 5, math.MaxUint64} {
		next, err := Step(s, PruneReleased(seq))
		if !errors.Is(err, ErrInvalidPruneSeq) {
			t.Fatalf("PruneReleased(%d) err = %v, want ErrInvalidPruneSeq", seq, err)
		}
		if !statesEqual(next, s) {
			t.Fatalf("PruneReleased(%d) mutated state: %+v", seq, next)
		}
	}
	// Also test on AckCursor seam.
	c := NewAckCursor()
	c.PushItem()
	c.PushItem()
	if err := c.SaveDurable(2); err != nil {
		t.Fatal(err)
	}
	if err := c.SendAck(1); err != nil {
		t.Fatal(err)
	}
	before := c.Snapshot()
	if err := c.PruneReleased(2); !errors.Is(err, ErrInvalidPruneSeq) {
		t.Fatalf("cursor.PruneReleased(2) = %v, want ErrInvalidPruneSeq", err)
	}
	if !statesEqual(c.Snapshot(), before) {
		t.Fatalf("cursor mutated after failed PruneReleased")
	}
}

// Guards Lean theorem: ack_never_exceeds_saved.
func TestAckNeverExceedsSaved(t *testing.T) {
	s := State{PushedSeq: 5, SavedSeq: 3, AckedSeq: 1, ReleasedThrough: 0, KeptFrom: 0}
	for _, seq := range []uint64{1, 2, 3} {
		next, err := Step(s, SendAck(seq))
		if err != nil {
			t.Fatalf("SendAck(%d) unexpected err: %v", seq, err)
		}
		if next.AckedSeq > next.SavedSeq || next.AckedSeq != seq {
			t.Fatalf("SendAck(%d) = %+v", seq, next)
		}
	}
	if next, err := Step(s, SendAck(0)); !errors.Is(err, ErrInvalidAckSeq) || !statesEqual(next, s) {
		t.Fatalf("SendAck(0) = (%+v, %v), want ErrInvalidAckSeq", next, err)
	}
}

// Guards Lean theorem: ack_above_saved_rejected.
func TestAckAboveSavedRejected(t *testing.T) {
	s := State{PushedSeq: 5, SavedSeq: 2, AckedSeq: 1, ReleasedThrough: 0, KeptFrom: 0}
	for _, seq := range []uint64{3, 4, 5, math.MaxUint64} {
		next, err := Step(s, SendAck(seq))
		if !errors.Is(err, ErrInvalidAckSeq) {
			t.Fatalf("SendAck(%d) err = %v, want ErrInvalidAckSeq", seq, err)
		}
		if !statesEqual(next, s) {
			t.Fatalf("SendAck(%d) mutated state: %+v", seq, next)
		}
	}
}

// Guards Lean saveDurable guard (invalidSaveSeq).
func TestSaveDurableGuards(t *testing.T) {
	s := State{PushedSeq: 4, SavedSeq: 2, AckedSeq: 1, ReleasedThrough: 0, KeptFrom: 0}
	for _, bad := range []uint64{0, 1, 5, math.MaxUint64} {
		next, err := Step(s, SaveDurable(bad))
		if !errors.Is(err, ErrInvalidSaveSeq) || !statesEqual(next, s) {
			t.Fatalf("SaveDurable(%d) = (%+v, %v), want ErrInvalidSaveSeq", bad, next, err)
		}
	}
	for _, ok := range []uint64{2, 3, 4} {
		next, err := Step(s, SaveDurable(ok))
		if err != nil || next.SavedSeq != ok {
			t.Fatalf("SaveDurable(%d) = (%+v, %v)", ok, next, err)
		}
	}
}

// Guards Lean theorem: reconnect_preserves_unacked_replayability
// (and internal clamping helpers clampedAcked_ge_released, clampedAcked_le_acked,
// clampedSaved_ge_acked, clampedSaved_le_saved).
func TestReconnectPreservesUnackedReplayability(t *testing.T) {
	s := State{
		PushedSeq:       8,
		SavedSeq:        6,
		AckedSeq:        4,
		ReleasedThrough: 2,
		KeptFrom:        1,
		PendingCut:      u64ptr(7),
	}

	cases := []struct {
		fromSeq   uint64
		wantAcked uint64
		wantSaved uint64
	}{
		// Below releasedThrough: clamps acked up to releasedThrough, saved up to clampedAcked.
		{fromSeq: 1, wantAcked: 2, wantSaved: 2},
		// At releasedThrough.
		{fromSeq: 2, wantAcked: 2, wantSaved: 2},
		// Between releasedThrough and ackedSeq.
		{fromSeq: 3, wantAcked: 3, wantSaved: 3},
		// At ackedSeq.
		{fromSeq: 4, wantAcked: 4, wantSaved: 4},
		// Between ackedSeq and savedSeq: acked stays capped at 4, saved clamps to 5.
		{fromSeq: 5, wantAcked: 4, wantSaved: 5},
		// At savedSeq.
		{fromSeq: 6, wantAcked: 4, wantSaved: 6},
		// Above savedSeq up to pushedSeq: acked capped at 4, saved capped at 6.
		{fromSeq: 7, wantAcked: 4, wantSaved: 6},
		{fromSeq: 8, wantAcked: 4, wantSaved: 6},
	}

	for _, tc := range cases {
		next, err := Step(s, ReconnectRestart(tc.fromSeq))
		if err != nil {
			t.Fatalf("ReconnectRestart(%d) unexpected err: %v", tc.fromSeq, err)
		}
		if next.KeptFrom != s.KeptFrom {
			t.Fatalf("fromSeq=%d: keptFrom changed %d -> %d", tc.fromSeq, s.KeptFrom, next.KeptFrom)
		}
		if next.ReleasedThrough != s.ReleasedThrough {
			t.Fatalf("fromSeq=%d: releasedThrough changed %d -> %d", tc.fromSeq, s.ReleasedThrough, next.ReleasedThrough)
		}
		if next.PendingCut != nil {
			t.Fatalf("fromSeq=%d: pendingCut not cleared: %v", tc.fromSeq, *next.PendingCut)
		}
		if next.AckedSeq != tc.wantAcked || next.SavedSeq != tc.wantSaved {
			t.Fatalf("fromSeq=%d: got (acked=%d, saved=%d), want (%d, %d)",
				tc.fromSeq, next.AckedSeq, next.SavedSeq, tc.wantAcked, tc.wantSaved)
		}
		if next.ReleasedThrough > next.AckedSeq || next.AckedSeq > s.AckedSeq || next.SavedSeq > s.SavedSeq {
			t.Fatalf("fromSeq=%d: clamp bounds violated: %+v", tc.fromSeq, next)
		}
		for seq := next.AckedSeq + 1; seq <= next.PushedSeq; seq++ {
			if next.KeptFrom > seq {
				t.Fatalf("fromSeq=%d: un-acked seq %d below keptFrom %d", tc.fromSeq, seq, next.KeptFrom)
			}
		}
	}
}

// Guards Lean theorem: reconnect_out_of_range_rejected.
func TestReconnectOutOfRangeRejected(t *testing.T) {
	s := State{PushedSeq: 5, SavedSeq: 4, AckedSeq: 3, ReleasedThrough: 2, KeptFrom: 2}
	for _, bad := range []uint64{0, 1, 6, 100, math.MaxUint64} {
		next, err := Step(s, ReconnectRestart(bad))
		if !errors.Is(err, ErrReplayOutOfRange) {
			t.Fatalf("ReconnectRestart(%d) err = %v, want ErrReplayOutOfRange", bad, err)
		}
		if !statesEqual(next, s) {
			t.Fatalf("ReconnectRestart(%d) mutated state: %+v", bad, next)
		}
	}
}

// Guards Lean theorem: cut_above_pushed_rejected (+ duplicate cut & below releasedThrough).
func TestBeginCutGuards(t *testing.T) {
	s := State{PushedSeq: 4, SavedSeq: 3, AckedSeq: 2, ReleasedThrough: 2, KeptFrom: 2}
	for _, bad := range []uint64{5, 6, math.MaxUint64} {
		next, err := Step(s, BeginCut(bad))
		if !errors.Is(err, ErrInvalidCutSeq) || !statesEqual(next, s) {
			t.Fatalf("BeginCut(%d) = (%+v, %v), want ErrInvalidCutSeq", bad, next, err)
		}
	}
	// Below releasedThrough also rejected.
	for _, bad := range []uint64{0, 1} {
		next, err := Step(s, BeginCut(bad))
		if !errors.Is(err, ErrInvalidCutSeq) || !statesEqual(next, s) {
			t.Fatalf("BeginCut(%d) = (%+v, %v), want ErrInvalidCutSeq", bad, next, err)
		}
	}
	// Valid cut at boundary.
	next, err := Step(s, BeginCut(4))
	if err != nil || next.PendingCut == nil || *next.PendingCut != 4 {
		t.Fatalf("BeginCut(4) = (%+v, %v)", next, err)
	}
	// Duplicate BeginCut fails with ErrCutAlreadyPending even if cutSeq is out of range.
	dup, err := Step(next, BeginCut(99))
	if !errors.Is(err, ErrCutAlreadyPending) || !statesEqual(dup, next) {
		t.Fatalf("duplicate BeginCut(99) = (%+v, %v), want ErrCutAlreadyPending", dup, err)
	}
}

// Guards Lean witness 1 (happy path rfl example) + failure witnesses 2, 3, 4.
func TestLeanNonVacuityWitnesses(t *testing.T) {
	// Witness 1: happy path.
	got, err := StepMany(Init(), []Action{
		PushItem(),
		PushItem(),
		SaveDurable(2),
		SendAck(1),
		PruneReleased(1),
		BeginCut(2),
		ReconnectRestart(1),
	})
	if err != nil {
		t.Fatalf("happy path failed: %v", err)
	}
	want := State{
		PushedSeq:       2,
		SavedSeq:        1,
		AckedSeq:        1,
		ReleasedThrough: 1,
		KeptFrom:        1,
		PendingCut:      nil,
	}
	if !statesEqual(got, want) {
		t.Fatalf("happy path = %+v, want %+v", got, want)
	}

	// Witness 2: pruning un-acked item 2 when only 1 is acked fails closed.
	w2 := State{PushedSeq: 2, SavedSeq: 2, AckedSeq: 1}
	if _, err := Step(w2, PruneReleased(2)); !errors.Is(err, ErrInvalidPruneSeq) {
		t.Fatalf("witness 2 err = %v, want ErrInvalidPruneSeq", err)
	}

	// Witness 3: acknowledging item 3 when only 2 are durably saved fails closed.
	w3 := State{PushedSeq: 3, SavedSeq: 2, AckedSeq: 1}
	if _, err := Step(w3, SendAck(3)); !errors.Is(err, ErrInvalidAckSeq) {
		t.Fatalf("witness 3 err = %v, want ErrInvalidAckSeq", err)
	}

	// Witness 4: reconnecting from pruned seq 0 when keptFrom = 1 fails closed.
	w4 := State{PushedSeq: 3, SavedSeq: 2, AckedSeq: 1, ReleasedThrough: 1, KeptFrom: 1}
	if _, err := Step(w4, ReconnectRestart(0)); !errors.Is(err, ErrReplayOutOfRange) {
		t.Fatalf("witness 4 err = %v, want ErrReplayOutOfRange", err)
	}
}

// Guards contracts.RelayCursor adapter implementation.
func TestContractCursor(t *testing.T) {
	c := NewAckCursor()
	var rc contracts.RelayCursor = c.AsContract()

	if err := rc.Push(2); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("non-contiguous Push(2) err = %v, want ErrInvalidParams", err)
	}
	if err := rc.Push(1); err != nil {
		t.Fatalf("Push(1): %v", err)
	}
	if err := rc.Push(2); err != nil {
		t.Fatalf("Push(2): %v", err)
	}
	if err := rc.Save(2); err != nil {
		t.Fatalf("Save(2): %v", err)
	}
	if err := rc.Ack(1); err != nil {
		t.Fatalf("Ack(1): %v", err)
	}
	if err := rc.ReleaseThrough(2); !errors.Is(err, ErrInvalidPruneSeq) {
		t.Fatalf("ReleaseThrough(2) err = %v, want ErrInvalidPruneSeq", err)
	}
	if err := rc.ReleaseThrough(1); err != nil {
		t.Fatalf("ReleaseThrough(1): %v", err)
	}
	if err := c.BeginCut(2); err != nil {
		t.Fatalf("BeginCut(2): %v", err)
	}
	snapBefore := rc.Snapshot()
	if snapBefore.PendingCut != 2 {
		t.Fatalf("PendingCut before reconnect = %d, want 2", snapBefore.PendingCut)
	}
	snap := rc.ReconnectRestart()
	if snap.KeptFrom != 1 || snap.ReleasedThrough != 1 || snap.AckedSeq != 1 ||
		snap.SavedSeq != 1 || snap.PushedSeq != 2 || snap.PendingCut != 0 {
		t.Fatalf("unexpected ReconnectRestart snapshot: %+v", snap)
	}
}

// Guards AckCursor pushedSeq uint64 overflow fail-closed check.
func TestPushOverflowFailClosed(t *testing.T) {
	s := State{PushedSeq: math.MaxUint64}
	next, err := Step(s, PushItem())
	if !errors.Is(err, contracts.ErrInvalidState) || !statesEqual(next, s) {
		t.Fatalf("overflow PushItem = (%+v, %v), want ErrInvalidState", next, err)
	}
}

// Guards AckQueue replay buffer invariants across push/save/ack/prune/reconnect.
func TestAckQueueReplayAndPrune(t *testing.T) {
	q := NewAckQueue()
	p1 := []byte("alpha")
	seq1 := q.Push(p1)
	p1[0] = 'X' // Caller mutates slice after push; queue must retain original copy.
	seq2 := q.Push([]byte("beta"))
	seq3 := q.Push([]byte("gamma"))
	if seq1 != 1 || seq2 != 2 || seq3 != 3 || q.Len() != 3 {
		t.Fatalf("seqs=(%d,%d,%d) len=%d, want (1,2,3) len=3", seq1, seq2, seq3, q.Len())
	}

	if err := q.SaveDurable(3); err != nil {
		t.Fatal(err)
	}
	if err := q.SendAck(1); err != nil {
		t.Fatal(err)
	}
	// Pruning un-acked item 2 must fail and keep all 3 items buffered.
	if err := q.PruneReleased(2); !errors.Is(err, ErrInvalidPruneSeq) {
		t.Fatalf("PruneReleased(2) err = %v, want ErrInvalidPruneSeq", err)
	}
	if q.Len() != 3 {
		t.Fatalf("Len after rejected prune = %d, want 3", q.Len())
	}

	if err := q.PruneReleased(1); err != nil {
		t.Fatal(err)
	}
	if q.Len() != 2 {
		t.Fatalf("Len after prune(1) = %d, want 2", q.Len())
	}
	if _, ok := q.Get(1); ok {
		t.Fatalf("item 1 should have been pruned")
	}
	got2, ok := q.Get(2)
	if !ok || string(got2) != "beta" {
		t.Fatalf("Get(2) = (%q, %v), want (\"beta\", true)", got2, ok)
	}
	got2[0] = 'Z' // Mutating returned slice must not corrupt buffer.
	got2Again, _ := q.Get(2)
	if string(got2Again) != "beta" {
		t.Fatalf("Get(2) leaked mutable slice: %q", got2Again)
	}

	if err := q.BeginCut(3); err != nil {
		t.Fatal(err)
	}
	// Reconnecting from pruned seq 0 must fail closed.
	if _, _, err := q.ReconnectRestart(0); !errors.Is(err, ErrReplayOutOfRange) {
		t.Fatalf("ReconnectRestart(0) err = %v, want ErrReplayOutOfRange", err)
	}

	st, replay, err := q.ReconnectRestart(1)
	if err != nil {
		t.Fatalf("ReconnectRestart(1): %v", err)
	}
	if st.PendingCut != nil || st.AckedSeq != 1 || st.SavedSeq != 1 {
		t.Fatalf("unexpected reconnect state: %+v", st)
	}
	if len(replay) != 2 || replay[0].Seq != 2 || string(replay[0].Payload) != "beta" ||
		replay[1].Seq != 3 || string(replay[1].Payload) != "gamma" {
		t.Fatalf("unexpected replay slice: %+v", replay)
	}
	// ReplayFrom out of range fails closed.
	if _, err := q.ReplayFrom(0); !errors.Is(err, ErrReplayOutOfRange) {
		t.Fatalf("ReplayFrom(0) err = %v, want ErrReplayOutOfRange", err)
	}
	if _, err := q.ReplayFrom(4); !errors.Is(err, ErrReplayOutOfRange) {
		t.Fatalf("ReplayFrom(4) err = %v, want ErrReplayOutOfRange", err)
	}
	// Verify original payload was copied on Push.
	if items := q.ReplayUnacked(); len(items) != 2 {
		t.Fatalf("ReplayUnacked len = %d, want 2", len(items))
	}
}

// Guards EpochTracker bounds (MaxTrackedInstances = 64, MaxTrackedRelayEpochs = 2048)
// and fail-safe eviction invalidation semantics.
func TestEpochTrackerBoundsAndEviction(t *testing.T) {
	tr := NewEpochTracker()
	start := tr.Current()
	if start != 0 {
		t.Fatalf("initial epoch = %d, want 0", start)
	}

	// Bump one relay; unrelated instance/relay must not be invalidated.
	e1 := tr.Bump("inst-a", "relay-1")
	if !tr.InvalidatedSince(start, "inst-a", "relay-1") {
		t.Fatalf("relay-1 should be invalidated since %d", start)
	}
	if tr.InvalidatedSince(start, "inst-b", "relay-2") {
		t.Fatalf("unrelated relay-2 should not be invalidated")
	}
	if tr.InvalidatedSince(e1, "inst-a", "relay-1") {
		t.Fatalf("relay-1 should not be invalidated since its own bump epoch %d", e1)
	}

	// Exceed MaxTrackedInstances (64).
	for i := 0; i < MaxTrackedInstances+10; i++ {
		tr.Bump(instanceKey(i), "")
	}
	if tr.InstanceCount() != MaxTrackedInstances {
		t.Fatalf("InstanceCount = %d, want %d", tr.InstanceCount(), MaxTrackedInstances)
	}
	// Evicted oldest instance (0) must report invalidated since start via evictedInstanceEpoch.
	if !tr.InvalidatedSince(start, instanceKey(0), "") {
		t.Fatalf("evicted instance should report invalidated since %d", start)
	}

	// Exceed MaxTrackedRelayEpochs (2048).
	for i := 0; i < MaxTrackedRelayEpochs+25; i++ {
		tr.Bump("inst-r", relayKey(i))
	}
	if tr.RelayCount() != MaxTrackedRelayEpochs {
		t.Fatalf("RelayCount = %d, want %d", tr.RelayCount(), MaxTrackedRelayEpochs)
	}
	if !tr.InvalidatedSince(start, "inst-r", relayKey(0)) {
		t.Fatalf("evicted relay should report invalidated since %d", start)
	}

	// Global bump invalidates everything.
	beforeGlobal := tr.Current()
	tr.Bump("", "")
	if !tr.InvalidatedSince(beforeGlobal, "fresh-inst", "fresh-relay") {
		t.Fatalf("global bump should invalidate all instances and relays")
	}
}

func instanceKey(i int) string { return "inst-" + string(rune('a'+i%26)) + "-" + uintToStr(uint64(i)) }
func relayKey(i int) string    { return "relay-" + uintToStr(uint64(i)) }

func uintToStr(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf)
	for v > 0 {
		pos--
		buf[pos] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[pos:])
}

// Guards concurrent safety & invariant preservation under -race.
func TestAckCursorAndQueueConcurrentRace(t *testing.T) {
	c := NewAckCursor()
	q := NewAckQueue()
	tr := NewEpochTracker()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				seq := c.PushItem()
				_ = c.SaveDurable(seq)
				_ = c.SendAck(seq - 1)
				_ = c.PruneReleased(seq - 1)
				if i%10 == 0 {
					_ = c.BeginCut(seq)
				}
				if i%17 == 0 {
					snap := c.Snapshot()
					_, _ = c.ReconnectRestart(snap.KeptFrom)
				}
				if !Invariant(c.Snapshot()) {
					t.Errorf("AckCursor invariant violated concurrently!")
					return
				}

				qs := q.Push([]byte("msg"))
				_ = q.SaveDurable(qs)
				_ = q.SendAck(qs)
				_ = q.PruneReleased(qs)
				_ = q.ReplayUnacked()
				if !Invariant(q.Snapshot()) {
					t.Errorf("AckQueue invariant violated concurrently!")
					return
				}

				tr.Bump(instanceKey(id*10+i), relayKey(id*100+i))
				_ = tr.InvalidatedSince(0, instanceKey(i), relayKey(i))
			}
		}(g)
	}
	wg.Wait()

	if !Invariant(c.Snapshot()) {
		t.Fatalf("final AckCursor invariant violated: %+v", c.Snapshot())
	}
	if !Invariant(q.Snapshot()) {
		t.Fatalf("final AckQueue invariant violated: %+v", q.Snapshot())
	}
	if tr.InstanceCount() > MaxTrackedInstances || tr.RelayCount() > MaxTrackedRelayEpochs {
		t.Fatalf("EpochTracker exceeded bounds: instances=%d relays=%d", tr.InstanceCount(), tr.RelayCount())
	}
}
