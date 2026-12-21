package registry

import (
	"context"
	"testing"

	"github.com/Code000-211/GORCA/internal/pty"
)

func TestSweepDeadTerminalsWithMux(t *testing.T) {
	store := NewAgentStatusStore()
	mux := pty.NewMultiplexer()
	defer func() { _ = mux.Close() }()

	ctx := context.Background()
	liveInc, err := mux.Spawn(ctx, "pty-live", 80, 24)
	if err != nil {
		t.Fatalf("spawn pty-live: %v", err)
	}
	exitedInc, err := mux.Spawn(ctx, "pty-exited", 80, 24)
	if err != nil {
		t.Fatalf("spawn pty-exited: %v", err)
	}
	if err := mux.PhysicalExit("pty-exited", exitedInc, 0); err != nil {
		t.Fatalf("PhysicalExit: %v", err)
	}

	// Restored live pane: must survive sweep.
	_, _, _ = store.Apply(StatusUpdate{
		PaneKey:       "pane-live",
		ProviderID:    ProviderAmp,
		State:         AgentStateWorking,
		IncarnationID: liveInc,
		PTYID:         "pty-live",
		ConnectionID:  "local",
		Restored:      true,
	})
	// Restored exited pane: must be swept with tombstone & preserveResume=true.
	_, _, _ = store.Apply(StatusUpdate{
		PaneKey:       "pane-exited",
		ProviderID:    ProviderJcode,
		State:         AgentStateWorking,
		IncarnationID: exitedInc,
		PTYID:         "pty-exited",
		ConnectionID:  "local",
		Restored:      true,
	})
	// Restored absent pane: must be swept.
	_, _, _ = store.Apply(StatusUpdate{
		PaneKey:       "pane-absent",
		ProviderID:    ProviderMuse,
		State:         AgentStateIdle,
		IncarnationID: 1,
		PTYID:         "pty-missing",
		ConnectionID:  "local",
		Restored:      true,
	})
	// Restored remote pane: must NOT be swept by local sweep.
	_, _, _ = store.Apply(StatusUpdate{
		PaneKey:       "pane-remote",
		ProviderID:    ProviderQoder,
		State:         AgentStateWorking,
		IncarnationID: 1,
		PTYID:         "pty-missing",
		ConnectionID:  "ssh:box-1",
		Restored:      true,
	})

	swept, err := SweepDeadTerminals(ctx, DeadTerminalSweepConfig{
		Store:            store,
		ProbePTYLiveness: NewMuxLivenessProbe(mux),
	})
	if err != nil {
		t.Fatalf("SweepDeadTerminals failed: %v", err)
	}
	if swept != 2 {
		t.Fatalf("expected 2 swept panes, got %d", swept)
	}
	if _, ok := store.Get("pane-live"); !ok {
		t.Fatal("expected pane-live to remain active")
	}
	if _, ok := store.Get("pane-remote"); !ok {
		t.Fatal("expected pane-remote to remain untouched by local sweep")
	}
	for _, key := range []string{"pane-exited", "pane-absent"} {
		if _, ok := store.Get(key); ok {
			t.Fatalf("expected %s to be cleared", key)
		}
		tomb, ok := store.GetTombstone(key)
		if !ok || tomb.Reason != TombstoneDeadTerminalSweep || !tomb.ResumeKept {
			t.Fatalf("expected dead_terminal_sweep tombstone with ResumeKept for %s, got %+v ok=%v", key, tomb, ok)
		}
	}
}

func TestSweepDeadTerminalsSkipsUnknownProbe(t *testing.T) {
	store := NewAgentStatusStore()
	_, _, _ = store.Apply(StatusUpdate{
		PaneKey:       "pane-unknown",
		ProviderID:    ProviderZCode,
		State:         AgentStateIdle,
		IncarnationID: 1,
		PTYID:         "pty-u",
		Restored:      true,
	})

	swept, err := SweepDeadTerminals(context.Background(), DeadTerminalSweepConfig{
		Store: store,
		ProbePTYLiveness: func(context.Context, string, uint64) (bool, bool) {
			return false, false // could not prove dead
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if swept != 0 {
		t.Fatalf("expected 0 swept when probe is inconclusive, got %d", swept)
	}
	if _, ok := store.Get("pane-unknown"); !ok {
		t.Fatal("expected pane-unknown to survive inconclusive probe")
	}
}
