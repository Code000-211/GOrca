//go:build !linux

package screencast

import (
	"context"
	"fmt"
	"runtime"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// LinuxHostComputerBackend is a fail-closed stub on non-Linux platforms.
type LinuxHostComputerBackend struct{}

// NewLinuxHostComputerBackend returns a fail-closed backend on non-Linux platforms.
func NewLinuxHostComputerBackend(_ func(string) string) *LinuxHostComputerBackend {
	return &LinuxHostComputerBackend{}
}

func (b *LinuxHostComputerBackend) unavailableErr() error {
	return fmt.Errorf("computer_unavailable: %w: Linux desktop computer use is only supported on linux (got %s)", contracts.ErrUnavailable, runtime.GOOS)
}

// GetAtspiAddress fails closed on non-Linux platforms.
func (b *LinuxHostComputerBackend) GetAtspiAddress(_ context.Context) (string, error) {
	return "", b.unavailableErr()
}

// Call fails closed on non-Linux platforms.
func (b *LinuxHostComputerBackend) Call(_ context.Context, _, _, _, _ string, _ ...any) (any, error) {
	return nil, b.unavailableErr()
}

// Close is a no-op on non-Linux platforms.
func (b *LinuxHostComputerBackend) Close() error { return nil }

// Capabilities reports unavailable capabilities on non-Linux platforms.
func (b *LinuxHostComputerBackend) Capabilities(_ context.Context) DesktopCapabilities {
	return DesktopCapabilities{
		Platform:      runtime.GOOS,
		Backend:       "linux-desktop",
		DisplayServer: "none",
		Tools:         map[string]bool{},
		Status:        "unavailable",
		Errors:        []string{b.unavailableErr().Error()},
	}
}

// Permissions reports unavailable permissions on non-Linux platforms.
func (b *LinuxHostComputerBackend) Permissions(_ context.Context) DesktopPermissions {
	return DesktopPermissions{
		Status:        "unavailable",
		Platform:      runtime.GOOS,
		DisplayServer: "none",
		Errors:        []string{b.unavailableErr().Error()},
	}
}

// ListApps fails closed on non-Linux platforms.
func (b *LinuxHostComputerBackend) ListApps(_ context.Context) ([]DesktopAppInfo, error) {
	return nil, b.unavailableErr()
}

// ListWindows fails closed on non-Linux platforms.
func (b *LinuxHostComputerBackend) ListWindows(_ context.Context, _ string) ([]DesktopWindowInfo, error) {
	return nil, b.unavailableErr()
}

// LaunchApp refuses blocked apps and otherwise fails closed on non-Linux platforms.
func (b *LinuxHostComputerBackend) LaunchApp(_ context.Context, app string, _ ...string) (LaunchAppResult, error) {
	if IsBlockedComputerUseApp(app) {
		return LaunchAppResult{}, fmt.Errorf("computer_blocked_app: refused: %q is blocked for computer use", app)
	}
	return LaunchAppResult{}, b.unavailableErr()
}

// CaptureScreenshot fails closed on non-Linux platforms.
func (b *LinuxHostComputerBackend) CaptureScreenshot(_ context.Context, _ AtspiOperation) (ScreenshotResult, error) {
	return ScreenshotResult{}, b.unavailableErr()
}

// ExecuteOperation fails closed on non-Linux platforms.
func (b *LinuxHostComputerBackend) ExecuteOperation(_ context.Context, op AtspiOperation) AtspiResponse {
	if IsBlockedComputerUseApp(op.App) {
		return AtspiResponse{OK: false, Error: fmt.Sprintf("computer_blocked_app: refused: %q is blocked for computer use", op.App)}
	}
	return AtspiResponse{OK: false, Error: b.unavailableErr().Error()}
}
