package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

// errTestNotImplemented is a test-only sentinel used by isolated domain facade
// tests to verify that each domain registrar overwrites every catalog slot.
var errTestNotImplemented = errors.New("not_implemented")

func notImplementedHandler(method string) rpc.MethodHandler {
	return func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return nil, contracts.NewCodedError(
			"not_implemented",
			fmt.Sprintf("test sentinel: RPC method %q was not overridden", method),
			map[string]string{"method": method},
			errTestNotImplemented,
		)
	}
}
