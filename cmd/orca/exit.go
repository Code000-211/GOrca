package main

import (
	"errors"
	"strings"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Canonical CLI exit codes.
const (
	ExitOK               = 0
	ExitError            = 1
	ExitUsage            = 2
	ExitAuth             = 3
	ExitUnavailable      = 4
	ExitDowngradeRefused = 5
	ExitLockContention   = 6
)

// CLIError attaches a machine-readable code and CLI exit code to an error.
type CLIError struct {
	Code     string `json:"code"`
	Message  string `json:"message"`
	ExitCode int    `json:"-"`
	Cause    error  `json:"-"`
}

func (e *CLIError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return e.Code
}

func (e *CLIError) Unwrap() error { return e.Cause }

func newCLIError(code, msg string, exitCode int, cause error) *CLIError {
	return &CLIError{
		Code:     code,
		Message:  msg,
		ExitCode: exitCode,
		Cause:    cause,
	}
}

// ExitCodeForRPCError maps a Protocol v3 RPC error code to a CLI exit code.
func ExitCodeForRPCError(code string) int {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "":
		return ExitError
	case "invalid_params", "bad_request", "invalid_argument":
		return ExitUsage
	case "unauthorized", "forbidden", "pairing_revoked", "permission_denied", "auth_required":
		return ExitAuth
	case "unavailable", "runtime_unavailable", "runtime_busy", "not_found", "method_not_found":
		return ExitUnavailable
	case "downgrade_refused", "e2ee_downgrade_refused", "e2ee_downgrade_rejected":
		return ExitDowngradeRefused
	default:
		return ExitError
	}
}

// ExitCodeForError resolves the exit code for any error returned by the CLI.
func ExitCodeForError(err error) int {
	if err == nil {
		return ExitOK
	}
	var ce *CLIError
	if errors.As(err, &ce) && ce.ExitCode != 0 {
		return ce.ExitCode
	}
	switch {
	case errors.Is(err, ErrE2EEDowngradeRefused):
		return ExitDowngradeRefused
	case errors.Is(err, contracts.ErrInvalidParams):
		return ExitUsage
	case errors.Is(err, contracts.ErrUnauthorized), errors.Is(err, contracts.ErrPairingRevoked):
		return ExitAuth
	case errors.Is(err, contracts.ErrUnavailable), errors.Is(err, contracts.ErrMethodNotFound):
		return ExitUnavailable
	default:
		return ExitError
	}
}

// ErrorCodeOf returns a stable machine-readable error code for err.
func ErrorCodeOf(err error) string {
	if err == nil {
		return ""
	}
	var ce *CLIError
	if errors.As(err, &ce) && ce.Code != "" {
		return ce.Code
	}
	if errors.Is(err, ErrE2EEDowngradeRefused) {
		return "e2ee_downgrade_refused"
	}
	return contracts.ErrorCode(err)
}
