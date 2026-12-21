// Package jsonlrpc provides a reusable, bounded NDJSON RPC peer for structured
// agent subprocesses (e.g. `pi --mode rpc`), matching Orca upstream framing,
// queue, pending-request, timeout, oversized-record, and pause-hold semantics.
package jsonlrpc

import (
	"errors"
	"fmt"
	"time"
)

// Upstream defaults mirrored from upstream/src/main/jsonl-rpc/peer-limits.ts.
const (
	DefaultMaxLineBytes        = 8 * 1024 * 1024  // 8 MiB
	DefaultMaxQueuedWriteBytes = 32 * 1024 * 1024 // 32 MiB
	DefaultMaxPendingRequests  = 128
	DefaultRequestTimeout      = 30 * time.Second
)

// Sentinel errors emitted by Peer and TimelineLane.
var (
	ErrStreamClosed        = errors.New("jsonlrpc: stream closed")
	ErrOutputClosed        = errors.New("jsonlrpc: output is not writable")
	ErrWriteQueueFull      = errors.New("jsonlrpc: write queue capacity exceeded")
	ErrPendingCapExceeded  = errors.New("jsonlrpc: pending request capacity exceeded")
	ErrRequestTimeout      = errors.New("jsonlrpc: request timed out")
	ErrLineTooLong         = errors.New("jsonlrpc: record exceeded line size limit")
	ErrInvalidResponse     = errors.New("jsonlrpc: invalid agent RPC response")
	ErrInvalidLimits       = errors.New("jsonlrpc: limits must be positive")
	ErrTimelineQueueFull   = errors.New("jsonlrpc: timeline queue capacity exceeded")
	ErrTimelineNotDrained  = errors.New("jsonlrpc: timeline has not drained")
	ErrOptionalIDExhausted = errors.New("jsonlrpc: optional request identity exhausted")
)

// Options configures Peer resource limits. Zero values select upstream defaults;
// negative values are rejected by ResolveOptions.
type Options struct {
	MaxLineBytes        int
	MaxQueuedWriteBytes int
	MaxPendingRequests  int
	RequestTimeout      time.Duration
}

// ResolvedOptions contains validated, non-zero limits for a Peer.
type ResolvedOptions struct {
	MaxLineBytes        int
	MaxQueuedWriteBytes int
	MaxPendingRequests  int
	RequestTimeout      time.Duration
}

// ResolveOptions validates opts and fills zero fields with upstream defaults.
func ResolveOptions(opts Options) (ResolvedOptions, error) {
	r := ResolvedOptions{
		MaxLineBytes:        opts.MaxLineBytes,
		MaxQueuedWriteBytes: opts.MaxQueuedWriteBytes,
		MaxPendingRequests:  opts.MaxPendingRequests,
		RequestTimeout:      opts.RequestTimeout,
	}
	if r.MaxLineBytes < 0 {
		return ResolvedOptions{}, fmt.Errorf("%w: maxLineBytes=%d", ErrInvalidLimits, r.MaxLineBytes)
	}
	if r.MaxLineBytes == 0 {
		r.MaxLineBytes = DefaultMaxLineBytes
	}
	if r.MaxQueuedWriteBytes < 0 {
		return ResolvedOptions{}, fmt.Errorf("%w: maxQueuedWriteBytes=%d", ErrInvalidLimits, r.MaxQueuedWriteBytes)
	}
	if r.MaxQueuedWriteBytes == 0 {
		r.MaxQueuedWriteBytes = DefaultMaxQueuedWriteBytes
	}
	if r.MaxPendingRequests < 0 {
		return ResolvedOptions{}, fmt.Errorf("%w: maxPendingRequests=%d", ErrInvalidLimits, r.MaxPendingRequests)
	}
	if r.MaxPendingRequests == 0 {
		r.MaxPendingRequests = DefaultMaxPendingRequests
	}
	if r.RequestTimeout < 0 {
		return ResolvedOptions{}, fmt.Errorf("%w: requestTimeout=%v", ErrInvalidLimits, r.RequestTimeout)
	}
	if r.RequestTimeout == 0 {
		r.RequestTimeout = DefaultRequestTimeout
	}
	return r, nil
}

// ResponseError is returned when the peer replies with success: false.
type ResponseError struct {
	Command string
	Message string
}

func (e *ResponseError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("agent rejected %s", e.Command)
}

// ReplyTooLargeError is returned for an optional request whose reply exceeded MaxLineBytes.
type ReplyTooLargeError struct {
	Command       string
	ObservedBytes int
	MaxBytes      int
}

func (e *ReplyTooLargeError) Error() string {
	return fmt.Sprintf("agent reply to %s exceeded %d bytes (observed %d)", e.Command, e.MaxBytes, e.ObservedBytes)
}

func (e *ReplyTooLargeError) Unwrap() error {
	return ErrLineTooLong
}

// RequestOptions customizes a single Peer.Request call.
type RequestOptions struct {
	// Timeout overrides the peer's default request timeout. Ignored if NoTimeout is true.
	Timeout time.Duration
	// NoTimeout disables the per-request timer (caller context still cancels waiting).
	NoTimeout bool
	// OversizedReplyReject marks this as an optional request whose oversized reply
	// fails only this request with *ReplyTooLargeError instead of closing the stream.
	OversizedReplyReject bool
}
