package rpc_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestBootstrapMetadataAtomicPermissionsAndOwnership(t *testing.T) {
	dir := t.TempDir()
	token, err := rpc.GenerateAuthToken()
	if err != nil {
		t.Fatalf("GenerateAuthToken: %v", err)
	}
	rtID, err := rpc.GenerateRuntimeID()
	if err != nil {
		t.Fatalf("GenerateRuntimeID: %v", err)
	}

	meta := contracts.RuntimeMetadata{
		RuntimeID: rtID,
		PID:       4242,
		Transports: []contracts.RuntimeTransportMetadata{
			{Kind: contracts.TransportUnix, Endpoint: filepath.Join(dir, "orca.sock")},
			{Kind: contracts.TransportWebSocket, Endpoint: "ws://127.0.0.1:6768"},
		},
		AuthToken: &token,
		StartedAt: 1700000000,
	}

	if err := rpc.WriteRuntimeMetadata(dir, meta); err != nil {
		t.Fatalf("WriteRuntimeMetadata: %v", err)
	}

	metaPath := rpc.RuntimeMetadataPath(dir)
	if filepath.Base(metaPath) != "orca-runtime.json" {
		t.Fatalf("expected orca-runtime.json, got %s", metaPath)
	}
	info, err := os.Stat(metaPath)
	if err != nil {
		t.Fatalf("stat metadata: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected mode 0600, got %04o", perm)
	}

	got, err := rpc.ReadRuntimeMetadata(dir)
	if err != nil {
		t.Fatalf("ReadRuntimeMetadata: %v", err)
	}
	if got == nil || got.RuntimeID != rtID || got.PID != 4242 || got.AuthToken == nil || *got.AuthToken != token {
		t.Fatalf("metadata round-trip mismatch: %+v", got)
	}

	// Refuse insecurely permissioned metadata files.
	if err := os.Chmod(metaPath, 0o644); err != nil {
		t.Fatalf("chmod 0644: %v", err)
	}
	if _, err := rpc.ReadRuntimeMetadata(dir); err == nil {
		t.Fatalf("expected insecure 0644 metadata read to fail closed")
	}
	if err := os.Chmod(metaPath, 0o600); err != nil {
		t.Fatalf("chmod 0600: %v", err)
	}

	// ClearRuntimeMetadataIfOwned must not delete another owner's metadata.
	cleared, err := rpc.ClearRuntimeMetadataIfOwned(dir, 9999, rtID)
	if err != nil || cleared {
		t.Fatalf("expected wrong PID not to clear: cleared=%v err=%v", cleared, err)
	}
	cleared, err = rpc.ClearRuntimeMetadataIfOwned(dir, 4242, "other-runtime")
	if err != nil || cleared {
		t.Fatalf("expected wrong runtimeId not to clear: cleared=%v err=%v", cleared, err)
	}
	cleared, err = rpc.ClearRuntimeMetadataIfOwned(dir, 4242, rtID)
	if err != nil || !cleared {
		t.Fatalf("expected matching owner to clear: cleared=%v err=%v", cleared, err)
	}
	after, err := rpc.ReadRuntimeMetadata(dir)
	if err != nil || after != nil {
		t.Fatalf("expected nil after clear: got=%+v err=%v", after, err)
	}
}

func TestBootstrapConstantsAndPortLadder(t *testing.T) {
	if rpc.RuntimeProtocolVersion != 3 || rpc.MinCompatibleRuntimeClientVersion != 2 || rpc.MinCompatibleRuntimeServerVersion != 2 {
		t.Fatalf("unexpected protocol versions: v=%d minC=%d minS=%d",
			rpc.RuntimeProtocolVersion, rpc.MinCompatibleRuntimeClientVersion, rpc.MinCompatibleRuntimeServerVersion)
	}
	if rpc.DefaultWebSocketPort != 6768 || rpc.DevPinnedWebSocketPort != 6769 || rpc.ManagedOrcadBasePort != 6800 {
		t.Fatalf("unexpected port defaults")
	}

	ladder := rpc.WSFallbackPortLadder(6768)
	if len(ladder) != 30 {
		t.Fatalf("expected 30 fallback ports for 6768 (6770..6799 excluding 6769), got %d: %v", len(ladder), ladder)
	}
	if slices.Contains(ladder, 6769) {
		t.Fatalf("ladder must exclude dev-pinned port 6769: %v", ladder)
	}
	if ladder[0] != 6770 || ladder[len(ladder)-1] != 6799 {
		t.Fatalf("unexpected ladder bounds: first=%d last=%d", ladder[0], ladder[len(ladder)-1])
	}
	if got := rpc.WSFallbackPortLadder(0); len(got) != 0 {
		t.Fatalf("expected empty ladder for port 0, got %v", got)
	}

	// Candidate port resolution rules.
	if got := rpc.ResolveCandidatePorts(6768, 6775, false, true, ladder); !slices.Equal(got, []int{6768}) {
		t.Fatalf("requirePinned mismatch: %v", got)
	}
	gotFallbackFirst := rpc.ResolveCandidatePorts(6768, 6775, false, false, ladder)
	if gotFallbackFirst[0] != 6775 || gotFallbackFirst[1] != 6768 {
		t.Fatalf("expected fallback first, got %v", gotFallbackFirst[:4])
	}
	gotPreferPinned := rpc.ResolveCandidatePorts(6768, 6775, true, false, ladder)
	if gotPreferPinned[0] != 6768 || gotPreferPinned[1] != 6775 {
		t.Fatalf("expected pinned first, got %v", gotPreferPinned[:4])
	}
	// Deduplication.
	seen := map[int]bool{}
	for _, p := range gotFallbackFirst {
		if seen[p] {
			t.Fatalf("duplicate port %d in candidate list", p)
		}
		seen[p] = true
	}

	// Persist and clear fallback port.
	dir := t.TempDir()
	if err := rpc.WriteWSFallbackPort(dir, 6775); err != nil {
		t.Fatalf("WriteWSFallbackPort: %v", err)
	}
	p, ok := rpc.ReadWSFallbackPort(dir)
	if !ok || p != 6775 {
		t.Fatalf("ReadWSFallbackPort mismatch: p=%d ok=%v", p, ok)
	}
	if err := rpc.ClearWSFallbackPort(dir); err != nil {
		t.Fatalf("ClearWSFallbackPort: %v", err)
	}
	if _, ok := rpc.ReadWSFallbackPort(dir); ok {
		t.Fatalf("expected fallback port cleared")
	}
}
