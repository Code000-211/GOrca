package registry

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestStatusStoreRevisionAndTombstones(t *testing.T) {
	now := time.Date(2026, 12, 21, 4, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := NewAgentStatusStore(WithStatusStoreClock(clock), WithMaxTombstones(3))

	events, unsub := store.Subscribe(16)
	defer unsub()

	// Initial insert gets revision 1.
	entry, applied, err := store.Apply(StatusUpdate{
		PaneKey:       "tab1:leaf1",
		ProviderID:    ProviderOpenClaude,
		State:         AgentStateWorking,
		IncarnationID: 1,
		PTYID:         "pty-1",
		Facts:         map[string]string{"model": "claude"},
	})
	if err != nil || !applied || entry.Revision != 1 {
		t.Fatalf("initial apply failed: entry=%+v applied=%v err=%v", entry, applied, err)
	}

	// Explicit stale revision is dropped.
	_, applied, err = store.Apply(StatusUpdate{
		PaneKey:       "tab1:leaf1",
		ProviderID:    ProviderOpenClaude,
		State:         AgentStateIdle,
		Revision:      1,
		IncarnationID: 1,
	})
	if err != nil || applied {
		t.Fatalf("expected stale revision to be dropped, got applied=%v err=%v", applied, err)
	}

	// Higher explicit revision succeeds.
	entry, applied, err = store.Apply(StatusUpdate{
		PaneKey:       "tab1:leaf1",
		ProviderID:    ProviderOpenClaude,
		State:         AgentStateIdle,
		Revision:      5,
		IncarnationID: 1,
	})
	if err != nil || !applied || entry.Revision != 5 || entry.State != AgentStateIdle {
		t.Fatalf("expected revision 5 update, got entry=%+v applied=%v err=%v", entry, applied, err)
	}

	// Alias and parent/child/fact tracking.
	if err := store.RegisterAlias("legacy-1", "tab1:leaf1"); err != nil {
		t.Fatalf("RegisterAlias failed: %v", err)
	}
	_, applied, err = store.Apply(StatusUpdate{
		PaneKey:       "tab1:child1",
		ProviderID:    ProviderQoder,
		ParentPaneKey: "legacy-1",
		State:         AgentStateWorking,
		IncarnationID: 1,
	})
	if err != nil || !applied {
		t.Fatalf("child apply failed: applied=%v err=%v", applied, err)
	}
	if !store.SetFact("legacy-1", "branch", "main") {
		t.Fatal("expected SetFact via alias to succeed")
	}
	gotParent, ok := store.Get("legacy-1")
	if !ok || gotParent.PaneKey != "tab1:leaf1" || gotParent.Facts["branch"] != "main" {
		t.Fatalf("unexpected parent lookup via alias: %+v ok=%v", gotParent, ok)
	}
	if len(gotParent.ChildPaneKeys) != 1 || gotParent.ChildPaneKeys[0] != "tab1:child1" {
		t.Fatalf("expected child link on parent, got %+v", gotParent.ChildPaneKeys)
	}

	// Tombstone on pane exit prevents resurrection for same incarnation.
	tomb, err := store.TombstonePaneExit("legacy-1", 1, true, false)
	if err != nil {
		t.Fatalf("TombstonePaneExit failed: %v", err)
	}
	if tomb.PaneKey != "tab1:leaf1" || tomb.Revision <= 5 || !tomb.EndedByUser {
		t.Fatalf("unexpected tombstone: %+v", tomb)
	}
	if _, ok := store.Get("tab1:leaf1"); ok {
		t.Fatal("expected tombstoned entry to be absent")
	}

	// Same incarnation (with or without higher revision) must NOT resurrect.
	if _, applied, _ := store.Apply(StatusUpdate{
		PaneKey:       "tab1:leaf1",
		ProviderID:    ProviderOpenClaude,
		State:         AgentStateWorking,
		Revision:      tomb.Revision + 10,
		IncarnationID: 1,
	}); applied {
		t.Fatal("post-tombstone update for same incarnation must NOT resurrect status")
	}

	// Strictly newer incarnation DOES supersede tombstone.
	resumed, applied, err := store.Apply(StatusUpdate{
		PaneKey:       "tab1:leaf1",
		ProviderID:    ProviderOpenClaude,
		State:         AgentStateWorking,
		IncarnationID: 2,
	})
	if err != nil || !applied || resumed.IncarnationID != 2 || resumed.State != AgentStateWorking {
		t.Fatalf("expected incarnation 2 to supersede tombstone, got %+v applied=%v err=%v", resumed, applied, err)
	}
	if _, hasTomb := store.GetTombstone("tab1:leaf1"); hasTomb {
		t.Fatal("expected tombstone to be cleared after newer incarnation")
	}

	// Drain at least one subscriber event.
	select {
	case ev := <-events:
		if ev.Kind == "" {
			t.Fatal("received empty event kind")
		}
	default:
		t.Fatal("expected subscriber to receive status events")
	}
}

func TestStatusStoreTombstoneCompaction(t *testing.T) {
	now := time.Date(2026, 12, 21, 5, 0, 0, 0, time.UTC)
	store := NewAgentStatusStore(
		WithStatusStoreClock(func() time.Time { return now }),
		WithMaxTombstones(3),
	)

	// Insert 5 tombstones; maxTombstones=3 should retain only the 3 newest.
	for i := 1; i <= 5; i++ {
		now = now.Add(time.Second)
		pane := fmt.Sprintf("pane-%d", i)
		if _, err := store.TombstonePaneExit(pane, 1, false, true); err != nil {
			t.Fatalf("TombstonePaneExit(%s) failed: %v", pane, err)
		}
	}
	if store.TombstoneCount() != 3 {
		t.Fatalf("expected 3 retained tombstones, got %d", store.TombstoneCount())
	}
	if _, ok := store.GetTombstone("pane-1"); ok {
		t.Fatal("expected oldest tombstone pane-1 to be evicted")
	}
	if _, ok := store.GetTombstone("pane-5"); !ok {
		t.Fatal("expected newest tombstone pane-5 to remain")
	}

	// Age-based compaction removes tombstones >= 5 minutes old.
	removed := store.CompactTombstones(5*time.Minute, now.Add(10*time.Minute))
	if removed != 3 || store.TombstoneCount() != 0 {
		t.Fatalf("expected all 3 tombstones compacted, removed=%d remaining=%d", removed, store.TombstoneCount())
	}
}

func TestStatusStoreConcurrentRace(t *testing.T) {
	store := NewAgentStatusStore(WithMaxTombstones(64))
	_, unsub := store.Subscribe(4) // intentionally tiny buffer to exercise non-blocking drops
	defer unsub()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				pane := fmt.Sprintf("pane-%d", i%12)
				inc := uint64(i/10 + 1)
				_, _, _ = store.Apply(StatusUpdate{
					PaneKey:       pane,
					ProviderID:    ProviderMuse,
					State:         AgentStateWorking,
					IncarnationID: inc,
				})
				if i%15 == 0 {
					_, _ = store.TombstonePaneExit(pane, inc, false, true)
				}
				_, _ = store.Get(pane)
			}
		}(g)
	}
	wg.Wait()
}
