//go:build !linux

package screencast

import (
	"context"
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// DBusClient is a stub interface on non-Linux targets.
type DBusClient interface {
	GetAtspiAddress(ctx context.Context) (string, error)
	Call(ctx context.Context, dest string, path string, iface string, method string, args ...any) (any, error)
	Close() error
}

// AtspiBridge is a fail-closed stub on non-Linux platforms.
type AtspiBridge struct{}

// NewAtspiBridge returns a stub bridge that fails closed with contracts.ErrUnavailable.
func NewAtspiBridge(_ DBusClient, _ func(string) string) *AtspiBridge {
	return &AtspiBridge{}
}

// Execute refuses blocked apps and otherwise returns ErrUnavailable on non-Linux platforms.
func (b *AtspiBridge) Execute(_ context.Context, op AtspiOperation) AtspiResponse {
	if IsBlockedComputerUseApp(op.App) {
		return AtspiResponse{
			OK:    false,
			Error: fmt.Sprintf("computer_blocked_app: refused: %q is blocked for computer use", op.App),
		}
	}
	return AtspiResponse{
		OK:    false,
		Error: fmt.Errorf("computer_unavailable: %w: Linux AT-SPI computer use is only supported on linux", contracts.ErrUnavailable).Error(),
	}
}

// ExecuteJSON returns a fail-closed JSON error on non-Linux platforms.
func (b *AtspiBridge) ExecuteJSON(ctx context.Context, _ []byte) []byte {
	out, _ := b.Execute(ctx, AtspiOperation{}).MarshalJSONLine()
	return out
}
