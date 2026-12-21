package transport

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/remote/relay"
)

// RuntimeClientRelayCapability matches upstream RUNTIME_CLIENT_RELAY_RUNTIME_CAPABILITY.
const RuntimeClientRelayCapability = "runtime.client-relay.v1"

// ExecutionHostPrefix prefixes relayed downstream runtime identifiers.
const ExecutionHostPrefix = "runtime:"

// RelayedWSLEnvironmentPrefix prefixes relayed WSL environment IDs.
const RelayedWSLEnvironmentPrefix = "relayed-wsl:"

// updaterWriteMethods are never forwarded through a paired machine to a relayed host.
var updaterWriteMethods = map[string]struct{}{
	"updater.check":    {},
	"updater.download": {},
	"updater.install":  {},
}

// RelayedWSLTarget identifies a downstream WSL host reached via a paired machine.
type RelayedWSLTarget struct {
	PairedEnvironmentID string
	RemoteRuntimeID     string
}

// ExecutionHost returns the canonical "runtime:<id>" executionHost selector.
func (t RelayedWSLTarget) ExecutionHost() string {
	return FormatExecutionHost(t.RemoteRuntimeID)
}

// FormatExecutionHost builds "runtime:<id>".
func FormatExecutionHost(runtimeID string) string {
	return ExecutionHostPrefix + strings.TrimSpace(runtimeID)
}

// ParseRelayedWSLEnvironmentID parses "relayed-wsl:<pairedEnvId>:<remoteRuntimeId>".
func ParseRelayedWSLEnvironmentID(selector string) (RelayedWSLTarget, bool) {
	if !strings.HasPrefix(selector, RelayedWSLEnvironmentPrefix) {
		return RelayedWSLTarget{}, false
	}
	rest := strings.TrimPrefix(selector, RelayedWSLEnvironmentPrefix)
	paired, runtimeID, ok := strings.Cut(rest, ":")
	if !ok || paired == "" || runtimeID == "" || strings.Contains(runtimeID, ":") {
		return RelayedWSLTarget{}, false
	}
	return RelayedWSLTarget{
		PairedEnvironmentID: paired,
		RemoteRuntimeID:     runtimeID,
	}, true
}

// PairedHostSnapshot reports the paired machine's verification, disconnection, and capability status.
type PairedHostSnapshot struct {
	EnvironmentID        string
	Name                 string
	RuntimeID            string
	Verified             bool
	Retired              bool
	ManuallyDisconnected bool
	Capabilities         []string
}

// HasCapability reports whether the paired machine advertises cap.
func (s PairedHostSnapshot) HasCapability(cap string) bool {
	for _, c := range s.Capabilities {
		if c == cap {
			return true
		}
	}
	return false
}

// RelayedCallOptions controls wake/idlePassive and orchestration metadata for a relayed RPC.
type RelayedCallOptions struct {
	Wake                    bool
	Background              bool
	OrchestrationRequestID  string
	ExpectedRuntimeSource   *contracts.ExpectedRuntimeSource
	OnDispatched            func()
}

// PairedRPCSender sends a Protocol v3 RPCRequest on a paired machine's control socket.
type PairedRPCSender interface {
	SendRPC(ctx context.Context, req contracts.RPCRequest) (contracts.RPCResponse, error)
}

// ClientRelayAdapter implements runtime.client-relay.v1 host relaying over a
// paired machine's control connection, delegating lossless stream replay to
// Wave-1 Lean-verified internal/remote/relay (T-11).
type ClientRelayAdapter struct {
	mu       sync.Mutex
	snapshot func(pairedEnvID string) (PairedHostSnapshot, bool)
	idleMark map[string]bool
	sender   PairedRPCSender
	cursors  map[string]*relay.AckQueue
}

// NewClientRelayAdapter constructs a ClientRelayAdapter.
func NewClientRelayAdapter(sender PairedRPCSender, snapshot func(pairedEnvID string) (PairedHostSnapshot, bool)) *ClientRelayAdapter {
	return &ClientRelayAdapter{
		snapshot: snapshot,
		idleMark: make(map[string]bool),
		sender:   sender,
		cursors:  make(map[string]*relay.AckQueue),
	}
}

// SetHostIdle records whether a relayed downstream host is currently listed idle.
func (a *ClientRelayAdapter) SetHostIdle(target RelayedWSLTarget, idle bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := target.PairedEnvironmentID + "|" + target.RemoteRuntimeID
	if idle {
		a.idleMark[key] = true
	} else {
		delete(a.idleMark, key)
	}
}

// IsHostIdle reports whether a relayed downstream host is listed idle.
func (a *ClientRelayAdapter) IsHostIdle(target RelayedWSLTarget) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.idleMark[target.PairedEnvironmentID+"|"+target.RemoteRuntimeID]
}

// RefusalReason returns a non-nil coded error if calls to pairedEnvID must be refused.
func (a *ClientRelayAdapter) RefusalReason(pairedEnvID string) *contracts.CodedError {
	snap, ok := a.lookupSnapshot(pairedEnvID)
	if !ok {
		return contracts.NewCodedError("remote_runtime_unavailable", "The computer this WSL host runs on isn't connected.", nil, contracts.ErrUnavailable)
	}
	if snap.ManuallyDisconnected {
		return contracts.NewCodedError("runtime_manually_disconnected", "The computer this WSL host runs on is disconnected.", nil, contracts.ErrUnavailable)
	}
	if snap.Verified && !snap.Retired && snap.HasCapability(RuntimeClientRelayCapability) {
		return nil
	}
	if snap.Verified && !snap.Retired {
		return contracts.NewCodedError("remote_runtime_unavailable", "The computer this WSL host runs on needs an Orca update to open it from here.", nil, contracts.ErrUnavailable)
	}
	return contracts.NewCodedError("remote_runtime_unavailable", "The computer this WSL host runs on isn't connected. Reconnect to it, then try again.", nil, contracts.ErrUnavailable)
}

// Call forwards an RPC request to target via the paired machine with executionHost = "runtime:<id>".
// It enforces updater write blocking, capability checking, idlePassive fail-safe tagging,
// and translates remote_runtime_unavailable messages originating from the paired machine.
func (a *ClientRelayAdapter) Call(ctx context.Context, target RelayedWSLTarget, id, method string, params json.RawMessage, opts RelayedCallOptions) (contracts.RPCResponse, error) {
	if target.PairedEnvironmentID == "" || target.RemoteRuntimeID == "" {
		return contracts.RPCResponse{}, fmt.Errorf("%w: incomplete relayed target", contracts.ErrInvalidParams)
	}
	if _, blocked := updaterWriteMethods[method]; blocked {
		return contracts.NewRPCFailure(id, "", contracts.NewCodedError("forbidden", "Update this WSL host from Orca on the computer it runs on.", nil, contracts.ErrMethodNotAllow)), nil
	}
	if refusal := a.RefusalReason(target.PairedEnvironmentID); refusal != nil {
		return contracts.NewRPCFailure(id, "", refusal), nil
	}
	if a.sender == nil {
		return contracts.NewRPCFailure(id, "", contracts.ErrUnavailable), nil
	}

	listedIdle := a.IsHostIdle(target)
	// Conservative: only an explicit wake=true (and non-background) may wake an idle host.
	idlePassive := opts.Background || (!opts.Wake && listedIdle)

	req := contracts.RPCRequest{
		ID:                    id,
		Method:                method,
		Params:                params,
		ExpectedRuntimeSource: opts.ExpectedRuntimeSource,
		ExecutionHost:         target.ExecutionHost(),
		IdlePassive:           idlePassive,
		OrchestrationID:       opts.OrchestrationRequestID,
	}
	if opts.OnDispatched != nil {
		opts.OnDispatched()
	}
	resp, err := a.sender.SendRPC(ctx, req)
	if err != nil {
		return contracts.RPCResponse{}, err
	}

	// Only an OK response from the downstream host's own known runtimeId clears its idle mark.
	snap, _ := a.lookupSnapshot(target.PairedEnvironmentID)
	if resp.OK != nil && *resp.OK && resp.Meta != nil && resp.Meta.RuntimeID != nil {
		answeredBy := *resp.Meta.RuntimeID
		if answeredBy != "" && answeredBy != snap.RuntimeID && answeredBy == target.RemoteRuntimeID {
			a.SetHostIdle(target, false)
		}
	}

	return translateMachineRefusal(resp, snap), nil
}

// StreamCursor returns (creating on demand) the T-11 relay.AckQueue backing a
// streamable/replayable relayed channel.
func (a *ClientRelayAdapter) StreamCursor(streamID string) *relay.AckQueue {
	a.mu.Lock()
	defer a.mu.Unlock()
	q, ok := a.cursors[streamID]
	if !ok {
		q = relay.NewAckQueue()
		a.cursors[streamID] = q
	}
	return q
}

// PushStreamEvent records an outbound stream payload in the T-11 AckQueue and returns its seq.
func (a *ClientRelayAdapter) PushStreamEvent(streamID string, payload []byte) uint64 {
	return a.StreamCursor(streamID).Push(payload)
}

// AckAndPruneStream records durable save, ack, and optional prune on the T-11 AckQueue.
func (a *ClientRelayAdapter) AckAndPruneStream(streamID string, saveSeq, ackSeq, pruneSeq uint64) error {
	q := a.StreamCursor(streamID)
	if saveSeq > 0 {
		if err := q.SaveDurable(saveSeq); err != nil {
			return err
		}
	}
	if ackSeq > 0 {
		if err := q.SendAck(ackSeq); err != nil {
			return err
		}
	}
	if pruneSeq > 0 {
		if err := q.PruneReleased(pruneSeq); err != nil {
			return err
		}
	}
	return nil
}

// ReconnectStream performs a lossless reconnect restart on the T-11 AckQueue,
// returning the clamped cursor state and all un-acknowledged items for replay.
func (a *ClientRelayAdapter) ReconnectStream(streamID string, fromSeq uint64) (relay.State, []relay.ReplayItem, error) {
	return a.StreamCursor(streamID).ReconnectRestart(fromSeq)
}

// CloseStream discards the cursor state for streamID.
func (a *ClientRelayAdapter) CloseStream(streamID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.cursors, streamID)
}

func (a *ClientRelayAdapter) lookupSnapshot(pairedEnvID string) (PairedHostSnapshot, bool) {
	if a.snapshot == nil {
		return PairedHostSnapshot{}, false
	}
	return a.snapshot(pairedEnvID)
}

func translateMachineRefusal(resp contracts.RPCResponse, machine PairedHostSnapshot) contracts.RPCResponse {
	if resp.OK == nil || *resp.OK || resp.Error == nil {
		return resp
	}
	if resp.Error.Code != "remote_runtime_unavailable" {
		return resp
	}
	fromMachine := resp.Meta == nil || resp.Meta.RuntimeID == nil || *resp.Meta.RuntimeID == machine.RuntimeID
	if !fromMachine {
		return resp
	}
	name := machine.Name
	if name == "" {
		name = machine.EnvironmentID
	}
	errCopy := *resp.Error
	errCopy.Message = fmt.Sprintf("%s can't reach this WSL host right now. If it's stopped, start it in Orca on %s, then try again.", name, name)
	resp.Error = &errCopy
	return resp
}
