package bench_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/app/daemon"
	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/pty"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
)

func shortSocketDir(tb testing.TB) string {
	tb.Helper()
	dir, err := os.MkdirTemp("/tmp", "orca-bench-*")
	if err != nil {
		tb.Fatalf("mkdirtemp: %v", err)
	}
	tb.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func coldStartAndStatus(tb testing.TB) (elapsed time.Duration) {
	tb.Helper()
	dataRoot := tb.TempDir()
	cfg := daemon.DefaultConfig(dataRoot)
	cfg.SocketPath = filepath.Join(shortSocketDir(tb), "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.MachineID = "bench-machine"

	start := time.Now()
	d, err := daemon.New(cfg)
	if err != nil {
		tb.Fatalf("daemon.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		tb.Fatalf("daemon.Start: %v", err)
	}
	resp, err := daemon.SmokeCheck(ctx, dataRoot, "")
	if err != nil {
		_ = d.Stop(context.Background())
		tb.Fatalf("daemon.SmokeCheck: %v", err)
	}
	if resp.OK == nil || !*resp.OK {
		_ = d.Stop(context.Background())
		tb.Fatalf("status.get failed: %+v", resp.Error)
	}
	elapsed = time.Since(start)
	if err := d.Stop(ctx); err != nil {
		tb.Fatalf("daemon.Stop: %v", err)
	}
	return elapsed
}

func BenchmarkOrcadColdStartAndStatus(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = coldStartAndStatus(b)
	}
}

func BenchmarkGitCacheNotifyBurstZeroSpawns(b *testing.B) {
	sched, err := gitcache.NewSchedulerWithConfig(4, 1)
	if err != nil {
		b.Fatalf("NewSchedulerWithConfig: %v", err)
	}
	cache := gitcache.NewWorktreeCache(b.TempDir(), sched)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = cache.NotifyFS()
	}
	b.StopTimer()
	if stats := sched.Stats(); stats.ActiveWorkers != 0 {
		b.Fatalf("expected 0 active workers after NotifyFS bursts, got %d", stats.ActiveWorkers)
	}
}

func BenchmarkPtyRingBufferThroughput(b *testing.B) {
	const (
		ringCap   = 1 << 20 // 1 MiB
		chunkSize = 4096
	)
	ring := pty.NewRingBuffer(ringCap)
	chunk := make([]byte, chunkSize)
	for i := range chunk {
		chunk[i] = byte(i)
	}
	b.SetBytes(chunkSize)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := ring.Write(chunk); err != nil {
			b.Fatalf("ring.Write: %v", err)
		}
	}
}

func newBenchE2EEPair(b *testing.B, cipher string) (client, server *rpc.V2Session) {
	b.Helper()
	clientKP, err := rpc.GenerateKeyPair()
	if err != nil {
		b.Fatalf("GenerateKeyPair client: %v", err)
	}
	serverKP, err := rpc.GenerateKeyPair()
	if err != nil {
		b.Fatalf("GenerateKeyPair server: %v", err)
	}
	latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		b.Fatalf("NewHostLatch: %v", err)
	}
	mgr := auth.NewManager(latch)
	expectedCtx := rpc.DirectE2EEV2Context()

	ch, rawHello, err := rpc.NewClientV2Hello(clientKP, expectedCtx, []string{cipher})
	if err != nil {
		b.Fatalf("NewClientV2Hello: %v", err)
	}
	serverSess, ready, closeCode, err := rpc.AcceptV2Hello("bench-peer", rawHello, expectedCtx, serverKP.SecretKey, mgr, nil)
	if err != nil || closeCode != 0 {
		b.Fatalf("AcceptV2Hello: closeCode=%d err=%v", closeCode, err)
	}
	clientSess, err := rpc.CompleteClientV2Handshake(clientKP.SecretKey, ch, *ready, expectedCtx)
	if err != nil {
		b.Fatalf("CompleteClientV2Handshake: %v", err)
	}
	return clientSess, serverSess
}

func BenchmarkE2EEV2FrameRoundTrip(b *testing.B) {
	const frameSize = 1024
	payload := make([]byte, frameSize)
	if _, err := rand.Read(payload); err != nil {
		b.Fatalf("rand.Read: %v", err)
	}
	for _, cipher := range []string{rpc.E2EEV2CipherAES256GCM, rpc.E2EEV2CipherXSalsa20Poly1305} {
		b.Run(cipher, func(b *testing.B) {
			client, server := newBenchE2EEPair(b, cipher)
			b.SetBytes(frameSize)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sealed, err := client.SealBinary(payload)
				if err != nil {
					b.Fatalf("SealBinary: %v", err)
				}
				if _, err := server.OpenBinary(sealed); err != nil {
					b.Fatalf("OpenBinary: %v", err)
				}
			}
		})
	}
}

func BenchmarkSQLiteGroupCommitBatch64(b *testing.B) {
	const batchSize = 64
	ctx := context.Background()
	dbPath := filepath.Join(b.TempDir(), "bench.db")
	st, err := store.Open(ctx, dbPath, store.Options{
		OwnerID: "bench-owner",
		Writer: store.WriterOptions{
			MaxBatchSize:  batchSize,
			MaxBatchApply: 5 * time.Millisecond,
		},
	})
	if err != nil {
		b.Fatalf("store.Open: %v", err)
	}
	b.Cleanup(func() { _ = st.Close() })

	payload := []byte(`{"state":"active","gen":1}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var wg sync.WaitGroup
		wg.Add(batchSize)
		errCh := make(chan error, batchSize)
		for j := 0; j < batchSize; j++ {
			go func(slot int) {
				defer wg.Done()
				_, enqErr := st.EnqueueMutation(ctx, contracts.Mutation{
					Key:     fmt.Sprintf("k-%d-%d", i, slot),
					Payload: payload,
				})
				if enqErr != nil {
					errCh <- enqErr
				}
			}(j)
		}
		wg.Wait()
		close(errCh)
		for enqErr := range errCh {
			b.Fatalf("EnqueueMutation: %v", enqErr)
		}
	}
}

func TestPerformanceBudgets(t *testing.T) {
	t.Run("cold_start_under_500ms", func(t *testing.T) {
		elapsed := coldStartAndStatus(t)
		const budget = 500 * time.Millisecond
		t.Logf("orcad cold start + Unix status.get elapsed=%v (budget=%v)", elapsed, budget)
		if elapsed >= budget {
			t.Fatalf("cold start exceeded budget: got %v, want < %v", elapsed, budget)
		}
	})

	t.Run("gitcache_10000_fsnotify_zero_spawns", func(t *testing.T) {
		sched, err := gitcache.NewSchedulerWithConfig(4, 1)
		if err != nil {
			t.Fatalf("NewSchedulerWithConfig: %v", err)
		}
		cache := gitcache.NewWorktreeCache(t.TempDir(), sched)
		const bursts = 10_000
		for i := 0; i < bursts; i++ {
			_ = cache.NotifyFS()
		}
		st := cache.State()
		if st.CurrentGen != bursts {
			t.Fatalf("CurrentGen = %d, want %d", st.CurrentGen, bursts)
		}
		if st.Cache.Kind != gitcache.FreshnessStale {
			t.Fatalf("Cache.Kind = %v, want stale", st.Cache.Kind)
		}
		if st.ActiveWorkers != 0 || st.ScanInFlight != nil {
			t.Fatalf("expected no active/in-flight scan after NotifyFS burst, got active=%d scan=%v",
				st.ActiveWorkers, st.ScanInFlight)
		}
		stats := sched.Stats()
		if stats.ActiveWorkers != 0 || stats.ActiveLeases != 0 || stats.DeferredSlots != 0 {
			t.Fatalf("expected zero scheduler activity after NotifyFS burst, got %+v", stats)
		}
	})

	t.Run("pty_producer_never_blocks_on_slow_reader", func(t *testing.T) {
		const (
			ringCap   = 64 * 1024 // 64 KiB
			chunkSize = 4096
			chunks    = 256 // 1 MiB total (16x ring capacity)
		)
		sess := pty.NewSession("bench-pty", pty.WithCapacity(ringCap))
		inc := sess.IncarnationID
		payload := make([]byte, chunkSize)
		for i := range payload {
			payload[i] = byte('A' + (i % 26))
		}

		// No reader is pulling; slow reader stays attached at cursor 0.
		if err := sess.AttachStream(inc); err != nil {
			t.Fatalf("AttachStream: %v", err)
		}

		done := make(chan error, 1)
		start := time.Now()
		go func() {
			for i := 0; i < chunks; i++ {
				if err := sess.WriteOutput(inc, payload); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("WriteOutput failed: %v", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("PTY producer blocked waiting for slow reader")
		}
		t.Logf("wrote %d bytes into %d-byte PTY ring with stalled reader in %v",
			chunks*chunkSize, ringCap, time.Since(start))

		// Slow reader must receive Resync rather than stalling or seeing torn state.
		ev, _, err := sess.NextFrame(inc, chunkSize)
		if err != nil && !errors.Is(err, contracts.ErrResyncRequired) {
			t.Fatalf("NextFrame unexpected error: %v", err)
		}
		if ev.Kind != pty.EventResync {
			t.Fatalf("expected slow reader to receive EventResync, got %+v (err=%v)", ev, err)
		}
		if ev.FromSeq != sess.OldestSeq() || ev.ToSeq != sess.HeadSeq() {
			t.Fatalf("resync range [%d,%d) != [%d,%d)", ev.FromSeq, ev.ToSeq, sess.OldestSeq(), sess.HeadSeq())
		}
	})
}
