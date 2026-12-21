package rpc

import (
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// MobileRPCAllowlistCount is the exact count of resolved upstream mobile RPC
// routes (contracts.MobileRPCMethodRoutes). Earlier planning notes estimated 270
// routes prior to resolving transitive imports in scripts/gen-contracts; the
// canonical generated table contains 649 routes.
const MobileRPCAllowlistCount = contracts.MobileRPCAllowlistCount

// MOBILE_RPC_METHOD_ALLOWLIST mirrors upstream runtime-rpc-mobile-method-allowlist.ts:
// the exact set of keys in contracts.MobileRPCMethodRoutes.
//
// Treat this map as read-only after package initialization.
var MOBILE_RPC_METHOD_ALLOWLIST = buildMobileAllowlist()

func buildMobileAllowlist() map[string]struct{} {
	out := make(map[string]struct{}, len(contracts.MobileRPCMethodRoutes))
	for method := range contracts.MobileRPCMethodRoutes {
		out[method] = struct{}{}
	}
	return out
}

// CallerScope identifies the authenticated origin class of an RPC request.
type CallerScope string

const (
	CallerScopeLocal   CallerScope = "local"
	CallerScopeDesktop CallerScope = "desktop"
	CallerScopeMobile  CallerScope = "mobile"
	CallerScopePaired  CallerScope = "paired"
)

// IsMobileAllowed reports whether method is present in MOBILE_RPC_METHOD_ALLOWLIST.
func IsMobileAllowed(method string) bool {
	_, ok := contracts.MobileRPCMethodRoutes[method]
	return ok
}

// MobileRoute returns the canonical upstream mobile route for method if allowlisted.
func MobileRoute(method string) (contracts.MobileRPCMethodRoute, bool) {
	return contracts.IsMobileRPCAllowed(method)
}

// AuthorizeMethod enforces caller-scope method policy, failing closed for
// unknown scopes and restricting CallerScopeMobile strictly to
// MOBILE_RPC_METHOD_ALLOWLIST.
func AuthorizeMethod(scope CallerScope, method string) (contracts.MobileRPCMethodRoute, error) {
	if method == "" {
		return "", fmt.Errorf("%w: empty rpc method", contracts.ErrInvalidParams)
	}
	switch scope {
	case CallerScopeMobile:
		route, ok := contracts.IsMobileRPCAllowed(method)
		if !ok {
			return "", fmt.Errorf("%w: mobile scope cannot invoke %q", contracts.ErrMethodNotAllowed, method)
		}
		return route, nil
	case CallerScopeLocal, CallerScopeDesktop, CallerScopePaired:
		route, _ := contracts.IsMobileRPCAllowed(method)
		return route, nil
	default:
		return "", fmt.Errorf("%w: unknown caller scope %q", contracts.ErrUnauthorized, scope)
	}
}
