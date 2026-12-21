package registry

import (
	"context"

	"github.com/Code000-211/GORCA/internal/pty"
)

// PTYLivenessProbe checks whether a PTY session/incarnation is still alive.
// Returning known=false means liveness could not be proven (fail-safe: do not sweep).
type PTYLivenessProbe func(ctx context.Context, ptyID string, incarnationID uint64) (live bool, known bool)

// DeadTerminalSweepConfig wires the dependencies for SweepDeadTerminals.
type DeadTerminalSweepConfig struct {
	Store                *AgentStatusStore
	ProbePTYLiveness     PTYLivenessProbe
	IsLocalExecutionHost func(worktreeID string) bool
	GetBoundPTYID        func(paneKey string) string
	GetPersistedPTYID    func(paneKey string) string
}

// NewMuxLivenessProbe builds a PTYLivenessProbe backed by T-06 internal/pty.Multiplexer.
func NewMuxLivenessProbe(mux *pty.Multiplexer) PTYLivenessProbe {
	return func(_ context.Context, ptyID string, incarnationID uint64) (bool, bool) {
		if mux == nil || ptyID == "" {
			return false, false
		}
		sess, ok := mux.Session(ptyID)
		if !ok {
			return false, true
		}
		st := sess.Snapshot()
		if st.TermState == pty.TermExited {
			return false, true
		}
		if incarnationID > 0 && st.IncarnationID > incarnationID {
			// A newer incarnation has replaced the restored one; the old one is dead.
			return false, true
		}
		return true, true
	}
}

// SweepDeadTerminals retires unconfirmed restored local agent status rows only when
// the PTY provider definitively proves their backing terminal absent/exited.
// Rows whose PTY binding changes mid-probe are skipped to avoid TOCTOU races.
func SweepDeadTerminals(ctx context.Context, cfg DeadTerminalSweepConfig) (int, error) {
	if cfg.Store == nil || cfg.ProbePTYLiveness == nil {
		return 0, nil
	}
	isLocalHost := cfg.IsLocalExecutionHost
	if isLocalHost == nil {
		isLocalHost = func(string) bool { return true }
	}
	getBound := cfg.GetBoundPTYID
	if getBound == nil {
		getBound = func(string) string { return "" }
	}
	getPersisted := cfg.GetPersistedPTYID
	if getPersisted == nil {
		getPersisted = func(string) string { return "" }
	}

	type probeKey struct {
		ptyID string
		inc   uint64
	}
	type probeResult struct {
		live  bool
		known bool
	}
	cache := make(map[probeKey]probeResult)

	restored := cfg.Store.ListUnconfirmedRestored()
	type candidate struct {
		entry      StatusEntry
		boundPTYID string
		absent     bool
	}
	candidates := make([]candidate, 0, len(restored))
	for _, row := range restored {
		if row.ConnectionID != "" && row.ConnectionID != "local" {
			continue
		}
		if !isLocalHost(row.WorktreeID) {
			continue
		}
		boundPTY := getBound(row.PaneKey)
		ptyID := boundPTY
		if ptyID == "" {
			ptyID = getPersisted(row.PaneKey)
		}
		if ptyID == "" {
			ptyID = row.PTYID
		}
		if ptyID == "" {
			continue
		}
		pk := probeKey{ptyID: ptyID, inc: row.IncarnationID}
		res, ok := cache[pk]
		if !ok {
			live, known := cfg.ProbePTYLiveness(ctx, ptyID, row.IncarnationID)
			res = probeResult{live: live, known: known}
			cache[pk] = res
		}
		candidates = append(candidates, candidate{
			entry:      row,
			boundPTYID: boundPTY,
			absent:     res.known && !res.live,
		})
	}

	// Re-check restored entries and bindings after probing completes.
	stillRestored := make(map[string]StatusEntry, len(restored))
	for _, row := range cfg.Store.ListUnconfirmedRestored() {
		stillRestored[row.PaneKey] = row
	}

	swept := 0
	for _, cand := range candidates {
		if !cand.absent {
			continue
		}
		curr, ok := stillRestored[cand.entry.PaneKey]
		if !ok || curr.IncarnationID != cand.entry.IncarnationID {
			continue
		}
		if getBound(cand.entry.PaneKey) != cand.boundPTYID {
			continue
		}
		if _, err := cfg.Store.Clear(
			cand.entry.PaneKey,
			cand.entry.IncarnationID,
			TombstoneDeadTerminalSweep,
			true,  // preserveResume
			false, // endedByUser
		); err == nil {
			swept++
		}
	}
	return swept, nil
}
