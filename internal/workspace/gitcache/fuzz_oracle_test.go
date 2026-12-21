//go:build leanoracle

package gitcache_test

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
)

func toLeanState(s gitcache.State) leanoracle.GitCacheState {
	out := leanoracle.GitCacheState{
		MaxWorkers:          s.MaxWorkers,
		InteractiveHeadroom: s.InteractiveHeadroom,
		OtherWorkers:        s.OtherWorkers,
		DeferredSlots:       s.DeferredSlots,
		ActiveWorkers:       s.ActiveWorkers,
		CurrentGen:          s.CurrentGen,
		MutationRevision:    s.MutationRevision,
		CatalogEpoch:        s.CatalogEpoch,
		MutationInFlight:    s.MutationInFlight,
	}
	if s.ScanInFlight != nil {
		g := *s.ScanInFlight
		out.ScanInFlight = &g
	}
	if s.ScanClass != nil {
		c := leanoracle.AdmissionClass(*s.ScanClass)
		out.ScanClass = &c
	}
	switch s.Cache.Kind {
	case gitcache.FreshnessFresh:
		out.Cache = leanoracle.CacheFreshness{Kind: leanoracle.CacheFresh, Gen: s.Cache.Gen}
	default:
		out.Cache = leanoracle.CacheFreshness{Kind: leanoracle.CacheStale}
	}
	return out
}

func assertStatesEqual(t *testing.T, label string, goState gitcache.State, leanState leanoracle.GitCacheState) {
	t.Helper()
	got := toLeanState(goState)
	if got.MaxWorkers != leanState.MaxWorkers ||
		got.InteractiveHeadroom != leanState.InteractiveHeadroom ||
		got.OtherWorkers != leanState.OtherWorkers ||
		got.DeferredSlots != leanState.DeferredSlots ||
		got.ActiveWorkers != leanState.ActiveWorkers ||
		got.CurrentGen != leanState.CurrentGen ||
		got.MutationRevision != leanState.MutationRevision ||
		got.CatalogEpoch != leanState.CatalogEpoch ||
		got.MutationInFlight != leanState.MutationInFlight ||
		got.Cache != leanState.Cache {
		t.Fatalf("%s: state mismatch\n  go:   %+v\n  lean: %+v", label, got, leanState)
	}
	if (got.ScanInFlight == nil) != (leanState.ScanInFlight == nil) ||
		(got.ScanInFlight != nil && *got.ScanInFlight != *leanState.ScanInFlight) {
		t.Fatalf("%s: scanInFlight mismatch go=%v lean=%v", label, got.ScanInFlight, leanState.ScanInFlight)
	}
	if (got.ScanClass == nil) != (leanState.ScanClass == nil) ||
		(got.ScanClass != nil && *got.ScanClass != *leanState.ScanClass) {
		t.Fatalf("%s: scanClass mismatch go=%v lean=%v", label, got.ScanClass, leanState.ScanClass)
	}
}

func decodeOracleAction(b []byte, pos *int) (gitcache.Action, leanoracle.GitCacheAction) {
	nextByte := func() byte {
		if *pos >= len(b) {
			return 0
		}
		v := b[*pos]
		*pos++
		return v
	}
	nextClass := func() (gitcache.AdmissionClass, leanoracle.AdmissionClass) {
		switch nextByte() % 3 {
		case 0:
			return gitcache.ClassGeneral, leanoracle.AdmissionGeneral
		case 1:
			return gitcache.ClassNetwork, leanoracle.AdmissionNetwork
		default:
			return gitcache.ClassCheckout, leanoracle.AdmissionCheckout
		}
	}
	nextPrio := func() (gitcache.Priority, leanoracle.GitPriority) {
		if nextByte()%2 == 0 {
			return gitcache.PriorityInteractive, leanoracle.GitInteractive
		}
		return gitcache.PriorityBackground, leanoracle.GitBackground
	}
	nextTimestampPair := func() (uint64, uint64) {
		switch nextByte() % 8 {
		case 0:
			return 5000, 3000 // exact 2000ms boundary
		case 1:
			return 5000, 3001 // racy by 1ms
		case 2:
			return 5000, 3500 // racy inside window
		case 3:
			return 5000, 5000 // equal timestamp
		case 4:
			return 5000, 5001 // clock skew by 1ms
		case 5:
			return 5000, 6000 // clock skew
		case 6:
			return math.MaxInt64, math.MaxInt64 - 2000
		default:
			var buf [16]byte
			for i := range buf {
				buf[i] = nextByte()
			}
			return binary.LittleEndian.Uint64(buf[:8]), binary.LittleEndian.Uint64(buf[8:])
		}
	}

	switch nextByte() % 10 {
	case 0:
		return gitcache.FSNotifyAction(), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheFsNotify}
	case 1:
		gc, lc := nextClass()
		gp, lp := nextPrio()
		return gitcache.StartScanAction(gc, gp), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheStartScan, Class: lc, Priority: lp}
	case 2:
		scanMs, mtimeMs := nextTimestampPair()
		return gitcache.FinishScanAction(scanMs, mtimeMs), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheFinishScan, ScanTimeMs: scanMs, FileMtimeMs: mtimeMs}
	case 3:
		return gitcache.TimeoutScanCallerAction(), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheTimeoutScanCaller}
	case 4:
		return gitcache.ReapDeferredSlotAction(), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheReapDeferredSlot}
	case 5:
		gp, lp := nextPrio()
		return gitcache.StartMutationAction(gp), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheStartMutation, Priority: lp}
	case 6:
		return gitcache.FinishMutationAction(), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheFinishMutation}
	case 7:
		gc, lc := nextClass()
		gp, lp := nextPrio()
		return gitcache.OtherWorkerAcquireAction(gc, gp), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheOtherWorkerAcquire, Class: lc, Priority: lp}
	case 8:
		return gitcache.OtherWorkerReleaseAction(), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheOtherWorkerRelease}
	default:
		return gitcache.RestartDaemonAction(), leanoracle.GitCacheAction{Kind: leanoracle.GitCacheRestartDaemon}
	}
}

func TestGitCacheOracleTimestampAndInitParity(t *testing.T) {
	if gitcache.RacyMarginMs != leanoracle.GitCacheRacyMarginMs {
		t.Fatalf("RacyMarginMs=%d, lean=%d", gitcache.RacyMarginMs, leanoracle.GitCacheRacyMarginMs)
	}
	goInit := gitcache.NewState()
	leanInit, err := leanoracle.InitGitCache()
	if err != nil {
		t.Fatalf("InitGitCache: %v", err)
	}
	assertStatesEqual(t, "init", goInit, leanInit)

	cases := [][2]int64{
		{5000, 3000},
		{5000, 3001},
		{5000, 3500},
		{5000, 5000},
		{5000, 5001},
		{5000, 6000},
		{0, 0},
		{2000, 0},
		{1999, 0},
		{math.MaxInt64, math.MaxInt64 - 1999},
		{math.MaxInt64, math.MaxInt64 - 2000},
		{math.MaxInt64 - 1, math.MaxInt64},
	}
	for _, tc := range cases {
		scanMs, mtimeMs := tc[0], tc[1]
		goOK := gitcache.CanMarkFreshByTimestamp(scanMs, mtimeMs)
		leanOK, err := leanoracle.CanMarkFreshByTimestamp(uint64(scanMs), uint64(mtimeMs))
		if err != nil {
			t.Fatalf("CanMarkFreshByTimestamp(%d,%d): %v", scanMs, mtimeMs, err)
		}
		if goOK != leanOK {
			t.Fatalf("CanMarkFreshByTimestamp(%d,%d): go=%v lean=%v", scanMs, mtimeMs, goOK, leanOK)
		}
	}
}

func FuzzGitCacheOracle(f *testing.F) {
	f.Add([]byte{0, 1, 0, 0, 2, 0, 3, 4, 5, 0, 6, 7, 1, 1, 8, 9})
	f.Add([]byte{7, 0, 1, 7, 1, 1, 7, 2, 1, 7, 0, 1, 7, 0, 0, 7, 0, 0})
	f.Add([]byte{1, 0, 0, 0, 2, 1, 1, 0, 0, 2, 4, 1, 0, 0, 2, 0})
	f.Add([]byte{1, 2, 0, 3, 3, 4, 4, 5, 0, 5, 1, 6, 6, 9})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		goState := gitcache.NewState()
		leanState, err := leanoracle.InitGitCache()
		if err != nil {
			t.Fatalf("InitGitCache: %v", err)
		}
		assertStatesEqual(t, "init", goState, leanState)

		pos := 0
		for step := 0; step < 64 && pos < len(data); step++ {
			goAct, leanAct := decodeOracleAction(data, &pos)

			nextGo, goErr := gitcache.Step(goState, goAct)
			nextLean, leanErrCode, err := leanoracle.StepGitCache(leanState, leanAct)
			if err != nil {
				t.Fatalf("step %d (%+v): oracle transport error: %v", step, leanAct, err)
			}

			goErrCode := gitcache.LeanErrorCode(goErr)
			if goErrCode != leanErrCode {
				t.Fatalf("step %d (%+v): err mismatch go=(%q, %v) lean=%q state=%+v",
					step, goAct, goErrCode, goErr, leanErrCode, goState)
			}

			if goErr != nil {
				if !nextGo.Equal(goState) {
					t.Fatalf("step %d (%+v): Go mutated state on error %v", step, goAct, goErr)
				}
				continue
			}

			if !gitcache.Invariant(nextGo) {
				t.Fatalf("step %d (%+v): Go Invariant violated: %+v", step, goAct, nextGo)
			}
			assertStatesEqual(t, "step", nextGo, nextLean)
			goState = nextGo
			leanState = nextLean
		}
	})
}
