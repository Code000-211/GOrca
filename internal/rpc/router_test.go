package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestRouterStatusGetCapabilityNegotiation(t *testing.T) {
	router := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  "rt-status-1",
		AppVersion: "2.0.0-go",
		GraphStatus: func() string {
			return "ready"
		},
	})

	// Full status.get with clientCapabilities negotiation.
	resp := router.Dispatch(context.Background(), rpc.CallContext{
		Scope:    rpc.CallerScopeMobile,
		DeviceID: "dev-9",
	}, contracts.RPCRequest{
		ID:     "s1",
		Method: "status.get",
		Params: json.RawMessage(`{"clientProtocolVersion":3,"clientCapabilities":["rpc.staged-reply.v1","unknown.cap"]}`),
	})
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("expected ok status.get, got %+v", resp)
	}
	var status rpc.StatusResponse
	if err := json.Unmarshal(resp.Result, &status); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if status.ProtocolVersion != 3 || status.MinProtocolVersion != 2 || status.MinClientVersion != 2 || status.MinServerVersion != 2 {
		t.Fatalf("unexpected protocol versions: %+v", status)
	}
	if status.RuntimeID != "rt-status-1" || status.GraphStatus != "ready" || status.PairedDeviceID != "dev-9" || status.AppVersion != "2.0.0-go" {
		t.Fatalf("unexpected status fields: %+v", status)
	}
	if status.RemoteUpdateSupport == nil ||
		status.RemoteUpdateSupport.InstallMode != "unsupported-headless-serve" ||
		status.RemoteUpdateSupport.Automatic ||
		status.RemoteUpdateSupport.Reason != "updater-unavailable" ||
		status.RemoteUpdateSupport.ManualOnly {
		t.Fatalf("unexpected remoteUpdateSupport: %+v", status.RemoteUpdateSupport)
	}
	wantPlatform := runtime.GOOS
	if wantPlatform == "windows" {
		wantPlatform = "win32"
	}
	if status.HostPlatform != wantPlatform {
		t.Fatalf("expected hostPlatform %q, got %q", wantPlatform, status.HostPlatform)
	}
	var rawStatus map[string]any
	if err := json.Unmarshal(resp.Result, &rawStatus); err != nil {
		t.Fatalf("unmarshal raw status: %v", err)
	}
	if rawStatus["hostPlatform"] != wantPlatform {
		t.Fatalf("expected JSON hostPlatform %q, got %v", wantPlatform, rawStatus["hostPlatform"])
	}
	if rawStatus["appVersion"] != "2.0.0-go" {
		t.Fatalf("expected JSON appVersion %q, got %v", "2.0.0-go", rawStatus["appVersion"])
	}
	rawSupport, ok := rawStatus["remoteUpdateSupport"].(map[string]any)
	if !ok ||
		rawSupport["installMode"] != "unsupported-headless-serve" ||
		rawSupport["automatic"] != false ||
		rawSupport["reason"] != "updater-unavailable" {
		t.Fatalf("unexpected JSON remoteUpdateSupport: %v", rawStatus["remoteUpdateSupport"])
	}
	if _, hasManualOnly := rawSupport["manualOnly"]; hasManualOnly {
		t.Fatalf("expected manualOnly omitted from JSON remoteUpdateSupport, got %v", rawSupport)
	}
	requiredCaps := []string{
		rpc.RuntimeStatusCompatCapability,
		rpc.RuntimeEnvironmentsCapability,
		rpc.RuntimeAutomaticWorkCapability,
		rpc.RuntimeSourceFenceCapability,
		rpc.ProjectHostSetupCapability,
		rpc.TaskSourceContextCapability,
		rpc.WorkspaceRunContextCapability,
		rpc.ManagedServerCapability,
		rpc.RemoteServerUpdateCapability,
		rpc.SkillInstallCapability,
		rpc.SkillBundleInstallCapability,
		rpc.SkillInstallCancelCapability,
		rpc.SkillInstallProgressCapability,
		rpc.SkillInstallResultV2Capability,
		rpc.SkillUploadCapability,
		rpc.SkillManagementCapability,
		rpc.SkillInstallProvidersCapability,
		rpc.SkillDeleteCapability,
		rpc.BundledOrcaSkillCapability,
		rpc.BundledOrcaSkillRenamesCapability,
		rpc.BundledOrcaSkillAutoUpdateCapability,
		rpc.MCPServersRuntimeCapability,
		rpc.BotsMobileCapability,
		rpc.BotsCreateCapability,
		rpc.BotsGroupsCapability,
		rpc.BotsToolsOwnedSignInCapability,
		rpc.BotsConnectorsCapability,
		rpc.BotsItemsCapability,
		rpc.BotsItemReassignCapability,
		rpc.BotsAvatarColorCapability,
		rpc.BotsAvatarOutfitCapability,
		rpc.BotsProjectBindingCapability,
		rpc.AutomationListHostScopeCapability,
		rpc.AutomationOwnerFencingCapability,
		rpc.AutomationCreateIdempotencyCapability,
		rpc.AutomationExtraAgentArgsCapability,
		rpc.AutomationSetupChoiceCapability,
		rpc.AutomationSurfaceCapability,
		rpc.AutomationLaunchSetupCapability,
		rpc.FilePathsExistCapability,
		rpc.FileHostPathsExistCapability,
		rpc.FileDocPreviewCapability,
		rpc.FileReadDirPagedCapability,
		rpc.FileWriteDiskPreconditionCapability,
		rpc.FileWriteIdenticalCapability,
		rpc.FileMutationOwnershipCapability,
		rpc.StagedFileSaveCapability,
		rpc.TerminalArtifactChunkCapability,
		rpc.MobileFileWriteCapability,
		rpc.MobileFileContentSearchCapability,
		rpc.FileMobileExplorerMutationsCapability,
		rpc.BrowserTabHistoryStateCapability,
		rpc.BrowserGoogleCookieClearCapability,
		rpc.BrowserProfileCookieClearCapability,
		rpc.BrowserStopHardReloadCapability,
		rpc.BrowserMobileStopCapability,
		rpc.BrowserPageZoomCapability,
		rpc.BrowserSiteDisplayCapability,
		rpc.BrowserSiteFitWidthCapability,
		rpc.BrowserFindInPageCapability,
		rpc.BrowserAudioMuteCapability,
		rpc.BrowserPagePromptsCapability,
	}
	for _, capName := range requiredCaps {
		if !slices.Contains(status.Capabilities, capName) {
			t.Fatalf("missing required capability %q in status.Capabilities: %v", capName, status.Capabilities)
		}
	}
	seenCaps := make(map[string]bool, len(status.Capabilities))
	for _, capName := range status.Capabilities {
		if seenCaps[capName] {
			t.Fatalf("duplicate capability %q in DefaultServerCapabilities", capName)
		}
		seenCaps[capName] = true
	}
	if len(status.NegotiatedCapabilities) != 1 || status.NegotiatedCapabilities[0] != rpc.StagedReplyCapability {
		t.Fatalf("unexpected negotiatedCapabilities: %v", status.NegotiatedCapabilities)
	}

	// Probe mode returns lightweight response.
	probeResp := router.Dispatch(context.Background(), rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
		ID:     "s2",
		Method: "status.get",
		Params: json.RawMessage(`{"probe":true}`),
	})
	if probeResp.OK == nil || !*probeResp.OK {
		t.Fatalf("probe failed: %+v", probeResp)
	}
	var probeMap map[string]any
	if err := json.Unmarshal(probeResp.Result, &probeMap); err != nil {
		t.Fatalf("unmarshal probe: %v", err)
	}
	if len(probeMap) != 2 || probeMap["runtimeId"] != "rt-status-1" || probeMap["graphStatus"] != "ready" {
		t.Fatalf("expected lightweight probe payload, got %v", probeMap)
	}

	// Incompatible clientProtocolVersion (< 2) fails closed.
	oldResp := router.Dispatch(context.Background(), rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
		ID:     "s3",
		Method: "status.get",
		Params: json.RawMessage(`{"clientProtocolVersion":1}`),
	})
	if oldResp.OK == nil || *oldResp.OK || oldResp.Error == nil || oldResp.Error.Code != "incompatible_protocol_version" {
		t.Fatalf("expected incompatible_protocol_version, got %+v", oldResp)
	}
}

func TestRouterStagedOversizedReplies(t *testing.T) {
	router := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:            "rt-stage",
		MaxOutboundJSONBytes: 512,
		StagedReplyPartBytes: 256,
		MaxTotalStagedBytes:  16 * 1024,
	})
	bigPayload := strings.Repeat("A", 1200)
	router.Register("files.read", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		return map[string]string{"content": bigPayload}, nil
	})

	// Without capability: reply_too_large.
	noCap := router.Dispatch(context.Background(), rpc.CallContext{
		Scope:    rpc.CallerScopeDesktop,
		DeviceID: "dev-a",
	}, contracts.RPCRequest{ID: "r1", Method: "files.read"})
	if noCap.OK == nil || *noCap.OK || noCap.Error == nil || noCap.Error.Code != rpc.CodeReplyTooLarge {
		t.Fatalf("expected reply_too_large, got %+v", noCap)
	}

	// With rpc.staged-reply.v1 capability: reply_staged + read parts + device isolation.
	staged := router.Dispatch(context.Background(), rpc.CallContext{
		Scope:        rpc.CallerScopeDesktop,
		DeviceID:     "dev-a",
		Capabilities: []string{rpc.StagedReplyCapability},
	}, contracts.RPCRequest{ID: "r2", Method: "files.read"})
	if staged.OK == nil || *staged.OK || staged.Error == nil || staged.Error.Code != rpc.CodeReplyStaged {
		t.Fatalf("expected reply_staged, got %+v", staged)
	}
	var handle rpc.StagedReplyHandle
	if err := json.Unmarshal(staged.Error.Data, &handle); err != nil {
		t.Fatalf("unmarshal staged handle: %v", err)
	}
	if handle.ReplyID == "" || handle.Length <= 512 || len(handle.PartOffsets) < 2 {
		t.Fatalf("unexpected staged handle: %+v", handle)
	}

	// Another device cannot read dev-a's staged reply.
	wrongDevParams, _ := json.Marshal(map[string]any{"replyId": handle.ReplyID, "offset": 0})
	wrongDev := router.Dispatch(context.Background(), rpc.CallContext{
		Scope:    rpc.CallerScopeDesktop,
		DeviceID: "dev-b",
	}, contracts.RPCRequest{ID: "r3", Method: rpc.MethodReadStagedReply, Params: wrongDevParams})
	if wrongDev.OK == nil || *wrongDev.OK || wrongDev.Error == nil || wrongDev.Error.Code != "not_found" {
		t.Fatalf("expected cross-device staged read refused with not_found, got %+v", wrongDev)
	}

	// Reassemble all parts as dev-a.
	var reassembled strings.Builder
	for _, off := range handle.PartOffsets {
		p, _ := json.Marshal(map[string]any{"replyId": handle.ReplyID, "offset": off})
		partResp := router.Dispatch(context.Background(), rpc.CallContext{
			Scope:    rpc.CallerScopeDesktop,
			DeviceID: "dev-a",
		}, contracts.RPCRequest{ID: "rp", Method: rpc.MethodReadStagedReply, Params: p})
		if partResp.OK == nil || !*partResp.OK {
			t.Fatalf("read part at %d failed: %+v", off, partResp)
		}
		var part struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(partResp.Result, &part); err != nil {
			t.Fatalf("unmarshal part: %v", err)
		}
		reassembled.WriteString(part.Text)
	}
	var finalResp contracts.RPCResponse
	if err := json.Unmarshal([]byte(reassembled.String()), &finalResp); err != nil {
		t.Fatalf("unmarshal reassembled response: %v", err)
	}
	if finalResp.OK == nil || !*finalResp.OK || !strings.Contains(string(finalResp.Result), bigPayload) {
		t.Fatalf("reassembled result mismatch")
	}

	// After reading the final part, staged reply is dropped.
	afterDrop := router.Dispatch(context.Background(), rpc.CallContext{
		Scope:    rpc.CallerScopeDesktop,
		DeviceID: "dev-a",
	}, contracts.RPCRequest{ID: "rp-gone", Method: rpc.MethodReadStagedReply, Params: wrongDevParams})
	if afterDrop.OK == nil || *afterDrop.OK || afterDrop.Error == nil || afterDrop.Error.Code != "not_found" {
		t.Fatalf("expected staged reply removed after last part, got %+v", afterDrop)
	}

	// rpc.callInParts wraps request and answers reply_in_parts even without capability.
	wrapParams, _ := json.Marshal(map[string]any{"method": "files.read"})
	inParts := router.Dispatch(context.Background(), rpc.CallContext{
		Scope:    rpc.CallerScopeDesktop,
		DeviceID: "dev-c",
		SocketID: "sock-c",
	}, contracts.RPCRequest{ID: "r-wrap", Method: rpc.MethodCallInParts, Params: wrapParams})
	if inParts.OK == nil || *inParts.OK || inParts.Error == nil || inParts.Error.Code != rpc.CodeReplyInParts {
		t.Fatalf("expected reply_in_parts, got %+v", inParts)
	}

	// Nested callInParts rejected.
	nestedParams, _ := json.Marshal(map[string]any{"method": rpc.MethodCallInParts})
	nested := router.Dispatch(context.Background(), rpc.CallContext{
		Scope:    rpc.CallerScopeDesktop,
		DeviceID: "dev-c",
	}, contracts.RPCRequest{ID: "r-nest", Method: rpc.MethodCallInParts, Params: nestedParams})
	if nested.OK == nil || *nested.OK || nested.Error == nil || nested.Error.Code != contracts.ErrInvalidParams.Error() {
		t.Fatalf("expected invalid_params on nested callInParts, got %+v", nested)
	}
}

func TestRouterAllowlistTimeoutPanicAndErrors(t *testing.T) {
	router := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:   "rt-misc",
		CallTimeout: 40 * time.Millisecond,
	})
	router.Register("secret.adminOnly", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		return "nope", nil
	})
	router.Register("slow.op", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	router.Register("boom.op", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		panic("unexpected panic")
	})

	// Mobile denied non-allowlisted method.
	denied := router.Dispatch(context.Background(), rpc.CallContext{Scope: rpc.CallerScopeMobile}, contracts.RPCRequest{
		ID:     "m1",
		Method: "secret.adminOnly",
	})
	if !rpc.HasRPCErrorCode(denied, contracts.ErrMethodNotAllowed.Error()) {
		t.Fatalf("expected method_not_allowed, got %+v", denied)
	}

	// Unknown method returns method_not_found.
	missing := router.HandleRPC(context.Background(), contracts.RPCRequest{ID: "m2", Method: "nope.none"})
	if !rpc.HasRPCErrorCode(missing, contracts.ErrMethodNotFound.Error()) {
		t.Fatalf("expected method_not_found, got %+v", missing)
	}

	// Timeout returns deadline_exceeded.
	timedOut := router.HandleRPC(context.Background(), contracts.RPCRequest{ID: "m3", Method: "slow.op"})
	if !rpc.HasRPCErrorCode(timedOut, "deadline_exceeded") {
		t.Fatalf("expected deadline_exceeded, got %+v", timedOut)
	}

	// Panic recovered into runtime_error without crashing.
	panicked := router.HandleRPC(context.Background(), contracts.RPCRequest{ID: "m4", Method: "boom.op"})
	if !rpc.HasRPCErrorCode(panicked, "runtime_error") {
		t.Fatalf("expected runtime_error on panic, got %+v", panicked)
	}

	// ErrorCode mapping sanity.
	if got := rpc.MapErrorCode(errors.New("other")); got != "runtime_error" {
		t.Fatalf("unexpected MapErrorCode: %q", got)
	}
	if got := rpc.MapErrorCode(contracts.ErrProtectedWorktree); got != "protected_worktree" {
		t.Fatalf("unexpected MapErrorCode sentinel: %q", got)
	}
}
