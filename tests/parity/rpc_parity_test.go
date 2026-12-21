package parity_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/app/daemon"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func shortSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "orca-parity-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func startTestDaemon(t *testing.T) (*daemon.Daemon, string) {
	t.Helper()
	dataRoot := t.TempDir()
	cfg := daemon.DefaultConfig(dataRoot)
	cfg.SocketPath = filepath.Join(shortSocketDir(t), "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "parity-test-machine"

	d, err := daemon.New(cfg)
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := d.Stop(stopCtx); err != nil {
			t.Errorf("daemon.Stop: %v", err)
		}
	})
	return d, dataRoot
}

func TestRPCFullCatalogRoutabilityAndMobileAllowlist(t *testing.T) {
	if contracts.RPCMethodCount != 1367 {
		t.Fatalf("contracts.RPCMethodCount = %d, want 1367", contracts.RPCMethodCount)
	}
	if contracts.RPCNamespaceCount != 79 {
		t.Fatalf("contracts.RPCNamespaceCount = %d, want 79", contracts.RPCNamespaceCount)
	}
	if len(contracts.RPCMethods) != contracts.RPCMethodCount {
		t.Fatalf("len(contracts.RPCMethods) = %d, want %d", len(contracts.RPCMethods), contracts.RPCMethodCount)
	}
	if len(contracts.RPCNamespaces) != contracts.RPCNamespaceCount {
		t.Fatalf("len(contracts.RPCNamespaces) = %d, want %d", len(contracts.RPCNamespaces), contracts.RPCNamespaceCount)
	}
	if contracts.MobileRPCAllowlistCount != 649 {
		t.Fatalf("contracts.MobileRPCAllowlistCount = %d, want 649", contracts.MobileRPCAllowlistCount)
	}

	// Verify namespace coverage and uniqueness.
	nsCount := make(map[string]int, len(contracts.RPCNamespaces))
	for _, ns := range contracts.RPCNamespaces {
		if _, dup := nsCount[ns]; dup {
			t.Fatalf("duplicate namespace %q", ns)
		}
		nsCount[ns] = 0
	}
	methodSet := make(map[string]struct{}, len(contracts.RPCMethods))
	for _, method := range contracts.RPCMethods {
		if _, dup := methodSet[method]; dup {
			t.Fatalf("duplicate RPC method %q", method)
		}
		methodSet[method] = struct{}{}
		ns, _, ok := strings.Cut(method, ".")
		if !ok || ns == "" {
			t.Fatalf("RPC method %q missing namespace prefix", method)
		}
		if _, known := nsCount[ns]; !known {
			t.Fatalf("RPC method %q uses unknown namespace %q", method, ns)
		}
		nsCount[ns]++
	}
	for ns, n := range nsCount {
		if n == 0 {
			t.Errorf("namespace %q has zero catalog methods", ns)
		}
	}

	// Boot a real daemon on a temp data root.
	d, dataRoot := startTestDaemon(t)
	ctx := context.Background()

	// Verify live status.get over Unix NDJSON socket via daemon.SmokeCheck.
	smokeResp, err := daemon.SmokeCheck(ctx, dataRoot, "")
	if err != nil {
		t.Fatalf("daemon.SmokeCheck: %v", err)
	}
	if smokeResp.OK == nil || !*smokeResp.OK {
		t.Fatalf("smoke status.get failed: %+v", smokeResp.Error)
	}

	// Verify ALL 1,367 RPC methods across 79 namespaces are live-wired
	// (zero method_not_found and zero not_implemented responses).
	var missingMethods []string
	var notImplMethods []string
	for _, method := range contracts.RPCMethods {
		resp := d.Router().Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
			ID:     "parity-" + method,
			Method: method,
			Params: json.RawMessage(`{}`),
		})
		if resp.Error != nil && resp.Error.Code == contracts.ErrMethodNotFound.Error() {
			missingMethods = append(missingMethods, method)
		}
		if resp.Error != nil && resp.Error.Code == "not_implemented" {
			notImplMethods = append(notImplMethods, method)
		}
	}
	if len(missingMethods) > 0 {
		t.Fatalf("%d/%d RPC methods returned method_not_found; first 10: %v",
			len(missingMethods), len(contracts.RPCMethods), missingMethods[:min(10, len(missingMethods))])
	}
	if len(notImplMethods) > 0 {
		t.Fatalf("%d/%d RPC methods returned not_implemented; first 10: %v",
			len(notImplMethods), len(contracts.RPCMethods), notImplMethods[:min(10, len(notImplMethods))])
	}

	// Verify ALL 649 mobile routes in rpc.MOBILE_RPC_METHOD_ALLOWLIST match contracts.MobileRPCMethodRoutes.
	if len(rpc.MOBILE_RPC_METHOD_ALLOWLIST) != contracts.MobileRPCAllowlistCount {
		t.Fatalf("len(rpc.MOBILE_RPC_METHOD_ALLOWLIST) = %d, want %d",
			len(rpc.MOBILE_RPC_METHOD_ALLOWLIST), contracts.MobileRPCAllowlistCount)
	}
	if len(contracts.MobileRPCMethodRoutes) != contracts.MobileRPCAllowlistCount {
		t.Fatalf("len(contracts.MobileRPCMethodRoutes) = %d, want %d",
			len(contracts.MobileRPCMethodRoutes), contracts.MobileRPCAllowlistCount)
	}
	for method, wantRoute := range contracts.MobileRPCMethodRoutes {
		if _, ok := rpc.MOBILE_RPC_METHOD_ALLOWLIST[method]; !ok {
			t.Errorf("mobile route %q missing from rpc.MOBILE_RPC_METHOD_ALLOWLIST", method)
		}
		if !rpc.IsMobileAllowed(method) {
			t.Errorf("rpc.IsMobileAllowed(%q) = false, want true", method)
		}
		gotRoute, err := rpc.AuthorizeMethod(rpc.CallerScopeMobile, method)
		if err != nil {
			t.Errorf("rpc.AuthorizeMethod(mobile, %q) failed: %v", method, err)
		} else if gotRoute != wantRoute {
			t.Errorf("rpc.AuthorizeMethod(mobile, %q) route = %q, want %q", method, gotRoute, wantRoute)
		}
		switch wantRoute {
		case contracts.MobileRouteExecutionHost, contracts.MobileRoutePairedDesktop, contracts.MobileRouteDefaultScopeHost:
		default:
			t.Errorf("mobile route %q has invalid route kind %q", method, wantRoute)
		}
	}
	for method := range rpc.MOBILE_RPC_METHOD_ALLOWLIST {
		if _, ok := contracts.MobileRPCMethodRoutes[method]; !ok {
			t.Errorf("rpc.MOBILE_RPC_METHOD_ALLOWLIST contains extra method %q absent from contracts.MobileRPCMethodRoutes", method)
		}
	}

	// Verify non-allowlisted method is rejected for mobile callers.
	nonAllowlisted := ""
	for _, method := range contracts.RPCMethods {
		if _, allowed := contracts.MobileRPCMethodRoutes[method]; !allowed {
			nonAllowlisted = method
			break
		}
	}
	if nonAllowlisted == "" {
		t.Fatal("expected at least one non-allowlisted RPC method")
	}
	if _, err := rpc.AuthorizeMethod(rpc.CallerScopeMobile, nonAllowlisted); !errors.Is(err, contracts.ErrMethodNotAllowed) {
		t.Fatalf("AuthorizeMethod(mobile, %q) = %v, want ErrMethodNotAllowed", nonAllowlisted, err)
	}
	mobileDenied := d.Router().Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeMobile}, contracts.RPCRequest{
		ID:     "mobile-deny-1",
		Method: nonAllowlisted,
		Params: json.RawMessage(`{}`),
	})
	if mobileDenied.Error == nil || mobileDenied.Error.Code != contracts.ErrMethodNotAllowed.Error() {
		t.Fatalf("mobile dispatch of %q error = %+v, want %q",
			nonAllowlisted, mobileDenied.Error, contracts.ErrMethodNotAllowed.Error())
	}

	// Verify bogus methods fail closed with method_not_found.
	bogusMethods := []string{
		"__nonexistent_ns__.bogus",
		"worktree.__does_not_exist__",
		"status.__definitely_missing__",
		"noNamespaceSeparator",
	}
	for _, bogus := range bogusMethods {
		resp := d.Router().Dispatch(ctx, rpc.CallContext{Scope: rpc.CallerScopeLocal}, contracts.RPCRequest{
			ID:     "bogus-" + bogus,
			Method: bogus,
			Params: json.RawMessage(`{}`),
		})
		if resp.OK != nil && *resp.OK {
			t.Errorf("bogus method %q unexpectedly succeeded", bogus)
			continue
		}
		if resp.Error == nil || resp.Error.Code != contracts.ErrMethodNotFound.Error() {
			t.Errorf("bogus method %q error = %+v, want %q",
				bogus, resp.Error, contracts.ErrMethodNotFound.Error())
		}
	}
}
