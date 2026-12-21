// Package codex implements the structured Codex driver speaking JSONL-RPC to
// `codex app-server`, paired with CODEX_HOME TOML config management, project
// trust grants, rollout history/fork helpers, relay framing helpers, and
// approval routing backed by internal/agent/approvals.
package codex

import (
	"errors"
	"fmt"
	"strings"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Sentinel errors surfaced by the Codex driver.
var (
	ErrFrameTooLarge          = errors.New("codex_frame_too_large")
	ErrHandshakeExitUnproven  = errors.New("codex_handshake_exit_unproven")
	ErrUnsupported            = errors.New("codex_app_server_unsupported")
	ErrTimeout                = errors.New("codex_app_server_timeout")
	ErrConnectionClosed       = errors.New("codex_app_server_closed")
	ErrInvalidConfig          = errors.New("codex_invalid_config")
	ErrUnverifiedPath         = errors.New("codex_unverified_path")
	ErrTrustRefused           = errors.New("codex_trust_refused")
	ErrApprovalDenied         = errors.New("codex_approval_denied")
	ErrForkVerificationFailed = errors.New("codex_fork_verification_failed")
)

const (
	// JSONRPCMethodNotFound is the standard JSON-RPC 2.0 error code for missing methods.
	JSONRPCMethodNotFound = -32601
	// JSONRPCOversizedRequest is returned when a server-initiated request exceeds MaxFrameBytes.
	JSONRPCOversizedRequest = -32001
	// JSONRPCInternalError is used when rejecting an invalid or failed server request.
	JSONRPCInternalError = -32603
)

// FrameSizeError reports an oversized JSONL frame exceeding MaxFrameBytes.
type FrameSizeError struct {
	Method        string
	ObservedBytes int
	MaxBytes      int
	Kind          string // "response", "notification", "server-request", or "message"
}

// Error implements error.
func (e *FrameSizeError) Error() string {
	if e == nil {
		return ErrFrameTooLarge.Error()
	}
	kind := e.Kind
	if kind == "" {
		kind = "message"
	}
	if e.Method != "" {
		return fmt.Sprintf("codex %s %s (%d bytes) exceeded max frame size (%d bytes)", e.Method, kind, e.ObservedBytes, e.MaxBytes)
	}
	return fmt.Sprintf("codex %s (%d bytes) exceeded max frame size (%d bytes)", kind, e.ObservedBytes, e.MaxBytes)
}

// Unwrap supports errors.Is against ErrFrameTooLarge and contracts.ErrMessageTooLarge.
func (e *FrameSizeError) Unwrap() []error {
	return []error{ErrFrameTooLarge, contracts.ErrMessageTooLarge}
}

// RequestError reports a JSON-RPC error response returned by codex app-server.
type RequestError struct {
	Method          string
	Code            int
	HasCode         bool
	ProviderMessage string
	Data            any
}

// Error implements error.
func (e *RequestError) Error() string {
	if e == nil {
		return ""
	}
	detail := e.ProviderMessage
	if detail == "" {
		detail = "unknown error"
	}
	if e.HasCode {
		return fmt.Sprintf("codex app-server %s failed (%d): %s", e.Method, e.Code, detail)
	}
	return fmt.Sprintf("codex app-server %s failed: %s", e.Method, detail)
}

// IsMethodNotFoundError reports whether err represents a missing RPC method.
func IsMethodNotFoundError(code int, hasCode bool, message string) bool {
	if hasCode && code == JSONRPCMethodNotFound {
		return true
	}
	return strings.Contains(strings.ToLower(message), "method not found")
}

// HandshakeExitError captures exit-proof diagnostics when initialize fails.
type HandshakeExitError struct {
	Exited     bool
	TreeExited bool
	ExitCode   int
	HasCode    bool
	Signal     string
	StderrTail string
	Cause      error
}

// Error implements error.
func (e *HandshakeExitError) Error() string {
	if e == nil {
		return ErrHandshakeExitUnproven.Error()
	}
	proof := "exit-unproven"
	if e.Exited {
		if e.HasCode {
			proof = fmt.Sprintf("exited code=%d", e.ExitCode)
		} else if e.Signal != "" {
			proof = fmt.Sprintf("exited signal=%s", e.Signal)
		} else {
			proof = "exited"
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "codex app-server handshake failed (%s)", proof)
	if e.Cause != nil {
		fmt.Fprintf(&b, ": %v", e.Cause)
	}
	if tail := strings.TrimSpace(e.StderrTail); tail != "" {
		fmt.Fprintf(&b, " [stderr: %s]", tail)
	}
	return b.String()
}

// Unwrap supports errors.Is and errors.As on the underlying failure and sentinel.
func (e *HandshakeExitError) Unwrap() []error {
	if e == nil {
		return nil
	}
	errs := make([]error, 0, 2)
	if !e.Exited || !e.TreeExited {
		errs = append(errs, ErrHandshakeExitUnproven)
	}
	if e.Cause != nil {
		errs = append(errs, e.Cause)
	}
	return errs
}

// StderrIndicatesMissingAppServer returns true only when stderr explicitly
// reports that the `app-server` subcommand is unrecognized or invalid.
func StderrIndicatesMissingAppServer(stderrTail string) bool {
	if stderrTail == "" {
		return false
	}
	for _, line := range strings.Split(stderrTail, "\n") {
		lower := strings.ToLower(line)
		if !strings.Contains(lower, "app-server") {
			continue
		}
		if strings.Contains(lower, "unrecognized subcommand") ||
			strings.Contains(lower, "unexpected argument") ||
			strings.Contains(lower, "invalid subcommand") {
			return true
		}
	}
	return false
}
