package rpc_test

import (
	"errors"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestMobileAllowlistCount(t *testing.T) {
	if len(rpc.MOBILE_RPC_METHOD_ALLOWLIST) != contracts.MobileRPCAllowlistCount {
		t.Fatalf("expected %d mobile allowlist routes, got %d",
			contracts.MobileRPCAllowlistCount, len(rpc.MOBILE_RPC_METHOD_ALLOWLIST))
	}
	if contracts.MobileRPCAllowlistCount != 649 {
		t.Fatalf("unexpected MobileRPCAllowlistCount: got %d want 649", contracts.MobileRPCAllowlistCount)
	}
	if len(rpc.MOBILE_RPC_METHOD_ALLOWLIST) != len(contracts.MobileRPCMethodRoutes) {
		t.Fatalf("allowlist size %d != contracts.MobileRPCMethodRoutes size %d",
			len(rpc.MOBILE_RPC_METHOD_ALLOWLIST), len(contracts.MobileRPCMethodRoutes))
	}
	for method, route := range contracts.MobileRPCMethodRoutes {
		if _, ok := rpc.MOBILE_RPC_METHOD_ALLOWLIST[method]; !ok {
			t.Errorf("missing route %q in MOBILE_RPC_METHOD_ALLOWLIST", method)
		}
		if gotRoute, ok := rpc.MobileRoute(method); !ok || gotRoute != route {
			t.Errorf("route mismatch for %q: got (%q, %v), want (%q, true)", method, gotRoute, ok, route)
		}
	}
	for method := range rpc.MOBILE_RPC_METHOD_ALLOWLIST {
		if _, ok := contracts.MobileRPCMethodRoutes[method]; !ok {
			t.Errorf("extra route %q in MOBILE_RPC_METHOD_ALLOWLIST not in contracts", method)
		}
	}
}

func TestAuthorizeMethodScopes(t *testing.T) {
	route, err := rpc.AuthorizeMethod(rpc.CallerScopeMobile, "worktree.list")
	if err != nil || route != contracts.MobileRouteExecutionHost {
		t.Fatalf("expected mobile worktree.list allowed on execution-host, got route=%q err=%v", route, err)
	}
	if _, err := rpc.AuthorizeMethod(rpc.CallerScopeMobile, "admin.dangerous.unknown"); !errors.Is(err, contracts.ErrMethodNotAllowed) {
		t.Fatalf("expected ErrMethodNotAllowed for non-allowlisted mobile method, got %v", err)
	}
	for _, scope := range []rpc.CallerScope{rpc.CallerScopeLocal, rpc.CallerScopeDesktop, rpc.CallerScopePaired} {
		if _, err := rpc.AuthorizeMethod(scope, "custom.method"); err != nil {
			t.Fatalf("expected scope %q to allow custom.method, got %v", scope, err)
		}
	}
	if _, err := rpc.AuthorizeMethod(rpc.CallerScope("bogus"), "status.get"); !errors.Is(err, contracts.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for unknown scope, got %v", err)
	}
	if _, err := rpc.AuthorizeMethod(rpc.CallerScopeLocal, ""); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for empty method, got %v", err)
	}
}
