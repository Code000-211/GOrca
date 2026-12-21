package contracts

import (
	"encoding/json"
	"fmt"
)

// Upstream Protocol v3 constants (matching upstream/src/shared/remote-runtime/).
const (
	RuntimeProtocolVersion            = 3
	MinCompatibleRuntimeClientVersion = 2
	MinCompatibleRuntimeServerVersion = 2

	PrimaryRuntimeMetadataFile = "orca-runtime.json"

	DefaultWebSocketPort        = 6768
	ManagedOrcadBasePort        = 6800
	MaxLocalRuntimeRPCBytes     = 1024 * 1024 // 1 MiB NDJSON frame limit
	E2EEV2DowngradeCloseCode    = 4001
	CloudRelayDrainCloseCode    = 4503
	MaxDurableMutationBatchSize = 64
	MaxDispatchTokens           = 1024
	DispatchCircuitBreakFails   = 3
	ApprovalHoldBudgetMs        = 122_000
	GitRacyWriteMarginMs        = 2_000
	MaxPluginCrashesInWindow    = 3
)

// Binary multiplexing frame prefixes used on Protocol v3 WebSocket connections (ADR-0009).
const (
	BinaryTagGzip       byte = 0x7a // 'z'
	BinaryTagChannel    byte = 0x6d // 'm'
	BinaryTagTerminal   byte = 0x74 // 't'
	BinaryTagScreencast byte = 0x62 // 'b'
	BinaryTagDownload   byte = 0x64 // 'd'
)

// RuntimeTransportKind identifies an advertised transport endpoint in orca-runtime.json.
type RuntimeTransportKind string

const (
	TransportUnix      RuntimeTransportKind = "unix"
	TransportNamedPipe RuntimeTransportKind = "named-pipe"
	TransportWebSocket RuntimeTransportKind = "websocket"
)

// RuntimeTransportMetadata describes one transport listener in orca-runtime.json.
type RuntimeTransportMetadata struct {
	Kind     RuntimeTransportKind `json:"kind"`
	Endpoint string               `json:"endpoint"`
}

// RuntimeMetadata mirrors upstream orca-runtime.json bootstrap metadata.
// It also tolerates legacy singular `transport` objects on unmarshal.
type RuntimeMetadata struct {
	RuntimeID  string                     `json:"runtimeId"`
	PID        int                        `json:"pid"`
	Transports []RuntimeTransportMetadata `json:"transports"`
	AuthToken  *string                    `json:"authToken"`
	StartedAt  int64                      `json:"startedAt"`
	// Legacy singular transport field tolerated on read only.
	LegacyTransport *RuntimeTransportMetadata `json:"transport,omitempty"`
}

// FindTransport returns the first advertised transport matching one of kinds,
// falling back to LegacyTransport for pre-array metadata files.
func (m RuntimeMetadata) FindTransport(kinds ...RuntimeTransportKind) (RuntimeTransportMetadata, bool) {
	for _, t := range m.Transports {
		for _, k := range kinds {
			if t.Kind == k {
				return t, true
			}
		}
	}
	if m.LegacyTransport != nil {
		for _, k := range kinds {
			if m.LegacyTransport.Kind == k {
				return *m.LegacyTransport, true
			}
		}
	}
	return RuntimeTransportMetadata{}, false
}

// ExpectedRuntimeSource pins a request to a specific launching profile and runtimeId.
type ExpectedRuntimeSource struct {
	SourceID  string `json:"sourceId"`
	RuntimeID string `json:"runtimeId"`
}

// RPCRequest is a Protocol v3 NDJSON / WebSocket request frame.
type RPCRequest struct {
	ID                    string                 `json:"id"`
	Method                string                 `json:"method"`
	Params                json.RawMessage        `json:"params,omitempty"`
	ExpectedRuntimeSource *ExpectedRuntimeSource `json:"expectedRuntimeSource,omitempty"`
	ExecutionHost         string                 `json:"executionHost,omitempty"`
	IdlePassive           bool                   `json:"idlePassive,omitempty"`
	OrchestrationID       string                 `json:"orchestrationRequestId,omitempty"`
}

// RPCSuccessMeta holds response metadata for a successful Protocol v3 frame.
type RPCSuccessMeta struct {
	RuntimeID string `json:"runtimeId"`
}

// RPCFailureMeta holds optional response metadata for a failed Protocol v3 frame.
type RPCFailureMeta struct {
	RuntimeID *string `json:"runtimeId,omitempty"`
}

// RPCError is the wire error object inside an RPCResponse failure frame.
type RPCError struct {
	Code    string          `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// RPCResponse is a Protocol v3 response frame (success, failure, or keepalive).
type RPCResponse struct {
	ID        string          `json:"id,omitempty"`
	OK        *bool           `json:"ok,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
	Streaming bool            `json:"streaming,omitempty"`
	Error     *RPCError       `json:"error,omitempty"`
	Meta      *RPCFailureMeta `json:"_meta,omitempty"`
	Keepalive bool            `json:"_keepalive,omitempty"`
}

// NewRPCSuccess builds a Protocol v3 success response frame.
func NewRPCSuccess(id, runtimeID string, result any) (RPCResponse, error) {
	raw, err := json.Marshal(result)
	if err != nil {
		return RPCResponse{}, fmt.Errorf("marshal rpc result: %w", err)
	}
	ok := true
	rt := runtimeID
	return RPCResponse{
		ID:     id,
		OK:     &ok,
		Result: raw,
		Meta:   &RPCFailureMeta{RuntimeID: &rt},
	}, nil
}

// NewRPCFailure builds a Protocol v3 failure response frame from an error.
func NewRPCFailure(id, runtimeID string, err error) RPCResponse {
	ok := false
	code := ErrorCode(err)
	msg := ""
	var data json.RawMessage
	if err != nil {
		msg = err.Error()
		if coded, okAs := err.(*CodedError); okAs {
			msg = coded.Message
			if coded.Data != nil {
				if raw, mErr := json.Marshal(coded.Data); mErr == nil {
					data = raw
				}
			}
		}
	}
	var meta *RPCFailureMeta
	if runtimeID != "" {
		rt := runtimeID
		meta = &RPCFailureMeta{RuntimeID: &rt}
	}
	return RPCResponse{
		ID:    id,
		OK:    &ok,
		Error: &RPCError{Code: code, Message: msg, Data: data},
		Meta:  meta,
	}
}

// NewRPCKeepalive builds a Protocol v3 keepalive frame.
func NewRPCKeepalive() RPCResponse {
	return RPCResponse{Keepalive: true}
}

// Validate checks that a decoded RPCResponse matches one of the three valid
// Protocol v3 wire shapes: keepalive, success (with result), or failure (with error).
func (r RPCResponse) Validate() error {
	if r.Keepalive {
		if r.ID != "" || r.OK != nil || r.Error != nil || len(r.Result) > 0 {
			return fmt.Errorf("%w: keepalive frame must not carry id/ok/result/error", ErrInvalidState)
		}
		return nil
	}
	if r.ID == "" || r.OK == nil {
		return fmt.Errorf("%w: rpc response requires id and ok", ErrInvalidState)
	}
	if *r.OK {
		if len(r.Result) == 0 {
			return fmt.Errorf("%w: successful rpc response requires result", ErrInvalidState)
		}
		if r.Error != nil {
			return fmt.Errorf("%w: successful rpc response must not include error", ErrInvalidState)
		}
		return nil
	}
	if r.Error == nil || r.Error.Code == "" {
		return fmt.Errorf("%w: failed rpc response requires error code", ErrInvalidState)
	}
	return nil
}

// RPCEvent is a Protocol v3 server-to-client push-event envelope.
type RPCEvent struct {
	Event     string          `json:"event"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Seq       uint64          `json:"seq,omitempty"`
	RuntimeID string          `json:"runtimeId,omitempty"`
	Timestamp int64           `json:"timestamp,omitempty"`
}

// MobileRPCMethodRoute classifies where an allowlisted mobile RPC method executes.
// Matches upstream runtime-rpc-mobile-method-routing.ts verbatim.
type MobileRPCMethodRoute string

const (
	MobileRouteExecutionHost    MobileRPCMethodRoute = "execution-host"
	MobileRoutePairedDesktop    MobileRPCMethodRoute = "paired-desktop"
	MobileRouteDefaultScopeHost MobileRPCMethodRoute = "default-scope-host"
)

// IsValid reports whether r is one of the three canonical upstream mobile routes.
func (r MobileRPCMethodRoute) IsValid() bool {
	switch r {
	case MobileRouteExecutionHost, MobileRoutePairedDesktop, MobileRouteDefaultScopeHost:
		return true
	default:
		return false
	}
}
