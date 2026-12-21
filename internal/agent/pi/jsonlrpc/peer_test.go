package jsonlrpc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestResolveOptionsDefaultsAndValidation(t *testing.T) {
	resolved, err := ResolveOptions(Options{})
	if err != nil {
		t.Fatalf("ResolveOptions(empty) error = %v", err)
	}
	if resolved.MaxLineBytes != 8*1024*1024 {
		t.Fatalf("MaxLineBytes = %d, want 8 MiB", resolved.MaxLineBytes)
	}
	if resolved.MaxQueuedWriteBytes != 32*1024*1024 {
		t.Fatalf("MaxQueuedWriteBytes = %d, want 32 MiB", resolved.MaxQueuedWriteBytes)
	}
	if resolved.MaxPendingRequests != 128 {
		t.Fatalf("MaxPendingRequests = %d, want 128", resolved.MaxPendingRequests)
	}
	if resolved.RequestTimeout != 30*time.Second {
		t.Fatalf("RequestTimeout = %v, want 30s", resolved.RequestTimeout)
	}

	cases := []Options{
		{MaxLineBytes: -1},
		{MaxQueuedWriteBytes: -1},
		{MaxPendingRequests: -1},
		{RequestTimeout: -time.Millisecond},
	}
	for i, opts := range cases {
		if _, err := ResolveOptions(opts); !errors.Is(err, ErrInvalidLimits) {
			t.Errorf("case %d: got err=%v, want ErrInvalidLimits", i, err)
		}
	}
}

func TestPeerRequestResponseAndNotification(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()

	var gotRecords []Record
	var mu sync.Mutex
	recCh := make(chan struct{}, 1)

	peer, err := NewPeer(s2cR, c2sW, Handlers{
		OnRecord: func(r Record) {
			mu.Lock()
			gotRecords = append(gotRecords, r)
			mu.Unlock()
			select {
			case recCh <- struct{}{}:
			default:
			}
		},
	}, Options{})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	defer func() {
		peer.Close(nil)
		peer.Wait()
	}()

	// Fake server goroutine echoing requests and sending one notification.
	go func() {
		sc := bufio.NewScanner(c2sR)
		for sc.Scan() {
			var req map[string]any
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				continue
			}
			cmd, _ := req["type"].(string)
			id, _ := req["id"].(string)
			switch cmd {
			case "ping":
				resp := map[string]any{
					"type":    "response",
					"id":      id,
					"command": "ping",
					"success": true,
					"data":    map[string]any{"pong": true},
				}
				b, _ := json.Marshal(resp)
				_, _ = s2cW.Write(append(b, '\n'))
			case "fail":
				resp := map[string]any{
					"type":    "response",
					"id":      id,
					"command": "fail",
					"success": false,
					"error":   "boom",
				}
				b, _ := json.Marshal(resp)
				_, _ = s2cW.Write(append(b, '\n'))
			case "mismatch":
				resp := map[string]any{
					"type":    "response",
					"id":      id,
					"command": "other_command",
					"success": true,
				}
				b, _ := json.Marshal(resp)
				_, _ = s2cW.Write(append(b, '\n'))
			}
		}
	}()

	data, err := peer.Request(context.Background(), "ping", nil, RequestOptions{})
	if err != nil {
		t.Fatalf("ping failed: %v", err)
	}
	m, ok := data.(map[string]any)
	if !ok || m["pong"] != true {
		t.Fatalf("unexpected ping response: %#v", data)
	}

	_, err = peer.Request(context.Background(), "fail", nil, RequestOptions{})
	var respErr *ResponseError
	if !errors.As(err, &respErr) || respErr.Command != "fail" || respErr.Message != "boom" {
		t.Fatalf("expected ResponseError(fail, boom), got %v", err)
	}

	_, err = peer.Request(context.Background(), "mismatch", nil, RequestOptions{})
	if !errors.Is(err, ErrInvalidResponse) {
		t.Fatalf("expected ErrInvalidResponse on command mismatch, got %v", err)
	}

	_, _ = io.WriteString(s2cW, `{"type":"agent_start","turn":1}`+"\n")
	select {
	case <-recCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for notification")
	}
	mu.Lock()
	if len(gotRecords) != 1 || gotRecords[0].Type() != "agent_start" {
		t.Fatalf("unexpected records: %#v", gotRecords)
	}
	mu.Unlock()
}

func TestPeerPendingCapExceeded(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	defer s2cW.Close()

	// Drain requests so Send never blocks.
	go func() { _, _ = io.Copy(io.Discard, c2sR) }()

	peer, err := NewPeer(s2cR, c2sW, Handlers{}, Options{
		RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	defer func() {
		peer.Close(nil)
		peer.Wait()
	}()

	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Saturate all DefaultMaxPendingRequests (128) slots.
	for i := 0; i < DefaultMaxPendingRequests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = peer.Request(ctx, "hold", nil, RequestOptions{})
		}()
	}

	deadline := time.Now().Add(2 * time.Second)
	for peer.PendingCount() < DefaultMaxPendingRequests && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := peer.PendingCount(); got != DefaultMaxPendingRequests {
		t.Fatalf("PendingCount = %d, want %d", got, DefaultMaxPendingRequests)
	}

	// 129th request must fail immediately with ErrPendingCapExceeded.
	_, err = peer.Request(context.Background(), "overflow", nil, RequestOptions{})
	if !errors.Is(err, ErrPendingCapExceeded) {
		t.Fatalf("expected ErrPendingCapExceeded, got %v", err)
	}

	cancel()
	wg.Wait()
}

func TestPeerRequestTimeout(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	defer s2cW.Close()
	go func() { _, _ = io.Copy(io.Discard, c2sR) }()

	peer, err := NewPeer(s2cR, c2sW, Handlers{}, Options{
		RequestTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	defer func() {
		peer.Close(nil)
		peer.Wait()
	}()

	_, err = peer.Request(context.Background(), "slow", nil, RequestOptions{})
	if !errors.Is(err, ErrRequestTimeout) {
		t.Fatalf("expected ErrRequestTimeout, got %v", err)
	}
}

type blockingWriter struct {
	gate chan struct{}
	once sync.Once
}

func (b *blockingWriter) Write(p []byte) (int, error) {
	<-b.gate
	return len(p), nil
}

func (b *blockingWriter) Close() error {
	b.once.Do(func() { close(b.gate) })
	return nil
}

func TestPeerWriteQueueOverflow(t *testing.T) {
	s2cR, s2cW := io.Pipe()
	defer s2cW.Close()
	bw := &blockingWriter{gate: make(chan struct{})}

	peer, err := NewPeer(s2cR, bw, Handlers{}, Options{
		MaxLineBytes:        1024,
		MaxQueuedWriteBytes: 128,
	})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	defer func() {
		peer.Close(nil)
		peer.Wait()
	}()

	// First write occupies writer goroutine.
	if _, err := peer.SendAsync(Record{"type": "msg", "data": strings.Repeat("a", 50)}); err != nil {
		t.Fatalf("first SendAsync failed: %v", err)
	}
	// Give writer goroutine a moment to dequeue the first item and block in Write.
	time.Sleep(15 * time.Millisecond)

	// Fill the 128-byte queue.
	if _, err := peer.SendAsync(Record{"type": "msg", "data": strings.Repeat("b", 80)}); err != nil {
		t.Fatalf("second SendAsync failed: %v", err)
	}
	// Next write must overflow ErrWriteQueueFull.
	if _, err := peer.SendAsync(Record{"type": "msg", "data": strings.Repeat("c", 80)}); !errors.Is(err, ErrWriteQueueFull) {
		t.Fatalf("expected ErrWriteQueueFull, got %v", err)
	}
}

func TestPeerOversizedEventSkippedAndStreamStaysOpen(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	go func() { _, _ = io.Copy(io.Discard, c2sR) }()

	var skippedType string
	skippedCh := make(chan struct{}, 1)
	nextRecCh := make(chan Record, 1)

	peer, err := NewPeer(s2cR, c2sW, Handlers{
		OnOversizedEvent: func(evType, _ string) {
			skippedType = evType
			select {
			case skippedCh <- struct{}{}:
			default:
			}
		},
		OnRecord: func(r Record) {
			select {
			case nextRecCh <- r:
			default:
			}
		},
	}, Options{MaxLineBytes: 256})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	defer func() {
		peer.Close(nil)
		peer.Wait()
	}()

	// Write oversized regular event followed by a normal event.
	big := fmt.Sprintf(`{"type":"message_update","payload":"%s"}`+"\n", strings.Repeat("x", 1024))
	_, _ = io.WriteString(s2cW, big)
	_, _ = io.WriteString(s2cW, `{"type":"agent_end"}`+"\n")

	select {
	case <-skippedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnOversizedEvent")
	}
	if skippedType != "message_update" {
		t.Fatalf("skippedType = %q, want message_update", skippedType)
	}

	select {
	case r := <-nextRecCh:
		if r.Type() != "agent_end" {
			t.Fatalf("got record %q, want agent_end", r.Type())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stream did not stay open after oversized event")
	}
}

func TestPeerOversizedOptionalReplyRejectsOnlyThatRequest(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()

	peer, err := NewPeer(s2cR, c2sW, Handlers{}, Options{MaxLineBytes: 256})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	defer func() {
		peer.Close(nil)
		peer.Wait()
	}()

	go func() {
		sc := bufio.NewScanner(c2sR)
		for sc.Scan() {
			var req map[string]any
			_ = json.Unmarshal(sc.Bytes(), &req)
			cmd, _ := req["type"].(string)
			id, _ := req["id"].(string)
			if cmd == "big_optional" {
				line := fmt.Sprintf(`{"id":"%s","type":"response","command":"big_optional","success":true,"data":"%s"}`+"\n", id, strings.Repeat("z", 1024))
				_, _ = io.WriteString(s2cW, line)
			} else if cmd == "ping" {
				line := fmt.Sprintf(`{"id":"%s","type":"response","command":"ping","success":true,"data":"ok"}`+"\n", id)
				_, _ = io.WriteString(s2cW, line)
			}
		}
	}()

	_, err = peer.Request(context.Background(), "big_optional", nil, RequestOptions{OversizedReplyReject: true})
	var tooLarge *ReplyTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("expected *ReplyTooLargeError, got %v", err)
	}
	if tooLarge.Command != "big_optional" {
		t.Fatalf("Command = %q, want big_optional", tooLarge.Command)
	}
	if peer.Closed() {
		t.Fatal("peer must remain open after optional oversized reply")
	}

	got, err := peer.Request(context.Background(), "ping", nil, RequestOptions{})
	if err != nil || got != "ok" {
		t.Fatalf("subsequent ping failed: got=%v err=%v", got, err)
	}
}

func TestPeerOversizedRequiredReplyClosesStream(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	go func() { _, _ = io.Copy(io.Discard, c2sR) }()

	closedCh := make(chan error, 1)
	peer, err := NewPeer(s2cR, c2sW, Handlers{
		OnClose: func(err error) { closedCh <- err },
	}, Options{MaxLineBytes: 128})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	defer func() {
		peer.Close(nil)
		peer.Wait()
	}()

	line := fmt.Sprintf(`{"type":"extension_ui_request","id":"d1","payload":"%s"}`+"\n", strings.Repeat("y", 512))
	_, _ = io.WriteString(s2cW, line)

	select {
	case err := <-closedCh:
		if !errors.Is(err, ErrLineTooLong) {
			t.Fatalf("close err = %v, want ErrLineTooLong", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected peer to close on oversized extension_ui_request")
	}
}

type mockPausable struct {
	pauses  atomic.Int32
	resumes atomic.Int32
}

func (m *mockPausable) PauseReading()  { m.pauses.Add(1) }
func (m *mockPausable) ResumeReading() { m.resumes.Add(1) }

func TestReaderPauseHoldsMultiOwner(t *testing.T) {
	m := &mockPausable{}
	holds := NewReaderPauseHolds[string](func() PausableReader { return m })

	a := holds.Control("ownerA")
	b := holds.Control("ownerB")

	a.PauseReading()
	b.PauseReading()
	a.PauseReading() // idempotent for same owner
	if m.pauses.Load() != 1 || m.resumes.Load() != 0 {
		t.Fatalf("pauses=%d resumes=%d, want 1/0", m.pauses.Load(), m.resumes.Load())
	}

	a.ResumeReading()
	if m.resumes.Load() != 0 {
		t.Fatalf("resumed early while ownerB still holds")
	}
	b.ResumeReading()
	if m.resumes.Load() != 1 {
		t.Fatalf("expected resume after last hold released, got %d", m.resumes.Load())
	}
}

func TestPeerPauseResumePreservesBufferedLines(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	go func() { _, _ = io.Copy(io.Discard, c2sR) }()

	var mu sync.Mutex
	var got []string
	doneCh := make(chan struct{})

	peer, err := NewPeer(s2cR, c2sW, Handlers{
		OnRecord: func(r Record) {
			mu.Lock()
			got = append(got, r.Type())
			if len(got) == 3 {
				close(doneCh)
			}
			mu.Unlock()
		},
	}, Options{})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	defer func() {
		peer.Close(nil)
		peer.Wait()
	}()

	peer.PauseReading()
	go func() {
		_, _ = io.WriteString(s2cW, `{"type":"one"}`+"\n")
		_, _ = io.WriteString(s2cW, `{"type":"two"}`+"\n")
		_, _ = io.WriteString(s2cW, `{"type":"three"}`+"\n")
	}()
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	if len(got) != 0 {
		mu.Unlock()
		t.Fatalf("received %v while paused", got)
	}
	mu.Unlock()

	peer.ResumeReading()
	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for buffered lines after resume")
	}

	mu.Lock()
	defer mu.Unlock()
	if strings.Join(got, ",") != "one,two,three" {
		t.Fatalf("got %v, want [one two three]", got)
	}
}

func TestTimelineLaneBackpressureOrdering(t *testing.T) {
	var gate atomic.Bool
	var paused, resumed atomic.Int32
	var mu sync.Mutex
	var delivered []string

	lane := NewTimelineLane(TimelineLaneDeps{
		Consume: func(ev TimelineEvent) (bool, error) {
			if gate.Load() {
				return false, nil
			}
			mu.Lock()
			delivered = append(delivered, ev.Type)
			mu.Unlock()
			return true, nil
		},
		PauseReading:  func() { paused.Add(1) },
		ResumeReading: func() { resumed.Add(1) },
		RetryInterval: 20 * time.Millisecond,
	})
	defer lane.Dispose()

	gate.Store(true)
	if err := lane.Apply(TimelineEvent{Type: "a"}, TimelineEvent{Type: "b"}, TimelineEvent{Type: "c"}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if lane.HeldCount() != 3 || paused.Load() == 0 {
		t.Fatalf("held=%d paused=%d, want 3 / >0", lane.HeldCount(), paused.Load())
	}

	gate.Store(false)
	select {
	case <-lane.Drained():
	case <-time.After(2 * time.Second):
		t.Fatal("lane did not drain after backpressure cleared")
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(delivered, ",") != "a,b,c" {
		t.Fatalf("delivered=%v, want [a b c]", delivered)
	}
}
