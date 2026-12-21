package contracts_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func TestRPCEnvelopeRoundTrips(t *testing.T) {
	t.Run("request", func(t *testing.T) {
		req := contracts.RPCRequest{
			ID:     "req-1",
			Method: "worktree.list",
			Params: json.RawMessage(`{"repoId":"r1"}`),
			ExpectedRuntimeSource: &contracts.ExpectedRuntimeSource{
				SourceID:  "src-1",
				RuntimeID: "rt-1",
			},
			ExecutionHost: "runtime:host-a",
			IdlePassive:   true,
		}
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		var got contracts.RPCRequest
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal request: %v", err)
		}
		if got.ID != req.ID || got.Method != req.Method || got.ExecutionHost != req.ExecutionHost || !got.IdlePassive {
			t.Fatalf("request round-trip mismatch: got %+v want %+v", got, req)
		}
		if got.ExpectedRuntimeSource == nil || *got.ExpectedRuntimeSource != *req.ExpectedRuntimeSource {
			t.Fatalf("expectedRuntimeSource mismatch: got %+v want %+v", got.ExpectedRuntimeSource, req.ExpectedRuntimeSource)
		}
	})

	t.Run("success", func(t *testing.T) {
		resp, err := contracts.NewRPCSuccess("req-2", "rt-42", map[string]any{"count": 3})
		if err != nil {
			t.Fatalf("NewRPCSuccess: %v", err)
		}
		if err := resp.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		raw, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var got contracts.RPCResponse
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if err := got.Validate(); err != nil {
			t.Fatalf("round-trip Validate: %v", err)
		}
		if got.OK == nil || !*got.OK || got.Meta == nil || got.Meta.RuntimeID == nil || *got.Meta.RuntimeID != "rt-42" {
			t.Fatalf("unexpected decoded success frame: %+v", got)
		}
	})

	t.Run("failure", func(t *testing.T) {
		origErr := contracts.NewCodedError("", "worktree pinned", map[string]string{"id": "wt-1"}, contracts.ErrProtectedWorktree)
		resp := contracts.NewRPCFailure("req-3", "rt-42", origErr)
		if err := resp.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		raw, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var got contracts.RPCResponse
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if err := got.Validate(); err != nil {
			t.Fatalf("round-trip Validate: %v", err)
		}
		if got.Error == nil || got.Error.Code != contracts.ErrProtectedWorktree.Error() {
			t.Fatalf("unexpected error code: %+v", got.Error)
		}
	})

	t.Run("keepalive", func(t *testing.T) {
		resp := contracts.NewRPCKeepalive()
		if err := resp.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		raw, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if string(raw) != `{"_keepalive":true}` {
			t.Fatalf("unexpected keepalive JSON: %s", raw)
		}
		var got contracts.RPCResponse
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if err := got.Validate(); err != nil || !got.Keepalive {
			t.Fatalf("keepalive round-trip failed: %+v err=%v", got, err)
		}
	})

	t.Run("event", func(t *testing.T) {
		ev := contracts.RPCEvent{
			Event:     "pty.data",
			Payload:   json.RawMessage(`{"bytes":"abc"}`),
			Seq:       17,
			RuntimeID: "rt-1",
			Timestamp: 1700000000,
		}
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var got contracts.RPCEvent
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if got.Event != ev.Event || got.Seq != ev.Seq || got.RuntimeID != ev.RuntimeID {
			t.Fatalf("event mismatch: got %+v want %+v", got, ev)
		}
	})

	t.Run("malformed_responses_rejected", func(t *testing.T) {
		okTrue := true
		okFalse := false
		cases := []contracts.RPCResponse{
			{},
			{ID: "1"},
			{ID: "1", OK: &okTrue},
			{ID: "1", OK: &okTrue, Result: json.RawMessage(`{}`), Error: &contracts.RPCError{Code: "x"}},
			{ID: "1", OK: &okFalse},
			{ID: "1", OK: &okFalse, Error: &contracts.RPCError{}},
			{Keepalive: true, ID: "1"},
		}
		for i, c := range cases {
			if err := c.Validate(); !errors.Is(err, contracts.ErrInvalidState) {
				t.Errorf("case %d: expected ErrInvalidState, got %v", i, err)
			}
		}
	})
}

func TestRuntimeMetadataLegacyFallback(t *testing.T) {
	raw := `{"runtimeId":"rt-legacy","pid":1234,"transport":{"kind":"unix","endpoint":"/tmp/orca.sock"},"authToken":null,"startedAt":100}`
	var meta contracts.RuntimeMetadata
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		t.Fatalf("unmarshal legacy metadata: %v", err)
	}
	tr, ok := meta.FindTransport(contracts.TransportWebSocket, contracts.TransportUnix)
	if !ok || tr.Kind != contracts.TransportUnix || tr.Endpoint != "/tmp/orca.sock" {
		t.Fatalf("FindTransport legacy fallback failed: %+v ok=%v", tr, ok)
	}
}

func TestCodedErrorAndSentinels(t *testing.T) {
	wrapped := fmt.Errorf("outer: %w", contracts.NewCodedError("", "fence violated", nil, contracts.ErrStaleMoveFence))
	if !errors.Is(wrapped, contracts.ErrStaleMoveFence) {
		t.Fatalf("expected wrapped error to match ErrStaleMoveFence")
	}
	if code := contracts.ErrorCode(wrapped); code != "stale_move_fence" {
		t.Fatalf("expected code stale_move_fence, got %q", code)
	}
	var coded *contracts.CodedError
	if !errors.As(wrapped, &coded) {
		t.Fatalf("expected errors.As(*CodedError) to succeed")
	}
	if code := contracts.ErrorCode(nil); code != "" {
		t.Fatalf("expected empty code for nil, got %q", code)
	}
	if code := contracts.ErrorCode(errors.New("mystery")); code != "runtime_error" {
		t.Fatalf("expected runtime_error fallback, got %q", code)
	}
	// Verify aliases stay identical.
	if contracts.ErrMethodNotAllowed != contracts.ErrMethodNotAllow ||
		contracts.ErrMessageTooLarge != contracts.ErrMessageTooBig ||
		contracts.ErrExpectedRuntimeMismatch != contracts.ErrRuntimeMisMatch {
		t.Fatalf("sentinel aliases diverged")
	}
}

func TestLockOrderHierarchy(t *testing.T) {
	validPairs := [][2]contracts.LockRank{
		{0, contracts.RankDaemon},
		{contracts.RankDaemon, contracts.RankOwnership},
		{contracts.RankOwnership, contracts.RankWorktree},
		{contracts.RankWorktree, contracts.RankPty},
		{contracts.RankWorktree, contracts.RankGitCache},
		{contracts.RankGitCache, contracts.RankGitPool},
		{contracts.RankWorktree, contracts.RankBrowserPool},
		{contracts.RankBrowserPool, contracts.RankBrowserPageExec},
		{contracts.RankWorktree, contracts.RankApprovals},
		{contracts.RankWorktree, contracts.RankAuth},
		{contracts.RankWorktree, contracts.RankRelay},
		{contracts.RankWorktree, contracts.RankPlugins},
	}
	for _, p := range validPairs {
		if err := contracts.ValidateLockTransition(p[0], p[1]); err != nil {
			t.Errorf("expected valid lock transition %d -> %d, got %v", p[0], p[1], err)
		}
	}

	invalidPairs := [][2]contracts.LockRank{
		{contracts.RankDaemon, contracts.RankDaemon},
		{contracts.RankOwnership, contracts.RankDaemon},
		{contracts.RankWorktree, contracts.RankOwnership},
		{contracts.RankPty, contracts.RankWorktree},
		{contracts.RankPty, contracts.RankAuth},
		{contracts.RankAuth, contracts.RankRelay},
		{contracts.RankGitPool, contracts.RankGitCache},
		{contracts.RankBrowserPageExec, contracts.RankBrowserPool},
		{contracts.RankPty, contracts.RankGitPool},
		{contracts.RankGitCache, contracts.RankBrowserPageExec},
	}
	for _, p := range invalidPairs {
		if err := contracts.ValidateLockTransition(p[0], p[1]); !errors.Is(err, contracts.ErrInvalidState) {
			t.Errorf("expected lock violation %d -> %d, got %v", p[0], p[1], err)
		}
	}

	// Non-blocking event sink helper.
	var nilSink contracts.EventSinkFunc[string]
	if nilSink.TryEmit("x") {
		t.Fatalf("nil EventSinkFunc must return false")
	}
	called := false
	sink := contracts.EventSinkFunc[string](func(ev string) bool {
		called = (ev == "ok")
		return true
	})
	if !sink.TryEmit("ok") || !called {
		t.Fatalf("EventSinkFunc did not emit")
	}
}

func TestWindowAPIClassificationCompleteness(t *testing.T) {
	if len(contracts.WindowAPIKeys) != 107 || contracts.WindowAPIKeyCount != 107 {
		t.Fatalf("expected 107 generated window.api keys, got len=%d const=%d",
			len(contracts.WindowAPIKeys), contracts.WindowAPIKeyCount)
	}

	classified := make(map[string]contracts.WindowAPIKeyEntry, len(contracts.WindowAPIClassifications))
	counts := map[contracts.WindowAPIClassification]int{}
	consolidatedTargets := map[string]int{}
	for _, e := range contracts.WindowAPIClassifications {
		if _, dup := classified[e.Key]; dup {
			t.Fatalf("duplicate window.api classification key: %s", e.Key)
		}
		classified[e.Key] = e
		counts[e.Classification]++
		if e.Classification == contracts.WindowAPIConsolidated {
			consolidatedTargets[e.TargetService]++
		}
	}

	generated := make(map[string]bool, len(contracts.WindowAPIKeys))
	for _, k := range contracts.WindowAPIKeys {
		generated[k] = true
		if _, ok := contracts.ClassifyWindowAPIKey(k); !ok {
			t.Errorf("upstream window.api key missing from classification table: %s", k)
		}
	}
	for k := range classified {
		if !generated[k] {
			t.Errorf("classification table contains unknown key not in upstream PreloadApi: %s", k)
		}
	}

	if counts[contracts.WindowAPIActive] != 62 {
		t.Errorf("expected 62 Active keys, got %d", counts[contracts.WindowAPIActive])
	}
	if counts[contracts.WindowAPIConsolidated] != 15 {
		t.Errorf("expected 15 Consolidated keys, got %d", counts[contracts.WindowAPIConsolidated])
	}
	if consolidatedTargets["usage"] != 5 || consolidatedTargets["accounts"] != 10 {
		t.Errorf("unexpected consolidated targets: %+v", consolidatedTargets)
	}
	if counts[contracts.WindowAPIDropBackend] != 19 {
		t.Errorf("expected 19 DropBackend keys, got %d", counts[contracts.WindowAPIDropBackend])
	}
	if counts[contracts.WindowAPIDrop] != 11 {
		t.Errorf("expected 11 Drop keys, got %d", counts[contracts.WindowAPIDrop])
	}
}

func TestRPCCatalogIntegrity(t *testing.T) {
	if len(contracts.RPCMethods) != 1367 || contracts.RPCMethodCount != 1367 {
		t.Fatalf("expected 1367 RPC methods, got len=%d const=%d", len(contracts.RPCMethods), contracts.RPCMethodCount)
	}
	if !sort.StringsAreSorted(contracts.RPCMethods) {
		t.Fatalf("RPCMethods must be sorted")
	}
	if !sort.StringsAreSorted(contracts.RPCNamespaces) {
		t.Fatalf("RPCNamespaces must be sorted")
	}
	seen := make(map[string]bool, len(contracts.RPCMethods))
	for _, m := range contracts.RPCMethods {
		if seen[m] {
			t.Fatalf("duplicate RPC method: %s", m)
		}
		seen[m] = true
	}
	if len(contracts.MobileRPCMethodRoutes) != contracts.MobileRPCAllowlistCount {
		t.Fatalf("MobileRPCAllowlistCount mismatch: map=%d const=%d",
			len(contracts.MobileRPCMethodRoutes), contracts.MobileRPCAllowlistCount)
	}
	for method, route := range contracts.MobileRPCMethodRoutes {
		if !route.IsValid() {
			t.Errorf("invalid mobile route %q for %s", route, method)
		}
	}
	if route, ok := contracts.IsMobileRPCAllowed("worktree.list"); !ok || route != contracts.MobileRouteExecutionHost {
		t.Errorf("expected worktree.list on execution-host, got route=%q ok=%v", route, ok)
	}
	if _, ok := contracts.IsMobileRPCAllowed("nonexistent.method"); ok {
		t.Errorf("expected nonexistent.method to be disallowed")
	}
	if (contracts.MobileRPCMethodRoute("bogus")).IsValid() {
		t.Errorf("bogus route must be invalid")
	}
}
