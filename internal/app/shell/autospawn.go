package shell

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/browser/screencast"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

// AutoSpawnerOptions configures daemon discovery, connection, and optional
// managed orcad spawning.
type AutoSpawnerOptions struct {
	UserDataPath   string
	BinaryPath     string
	Args           []string
	SourceID       string
	SpawnIfMissing bool
	ConnectTimeout time.Duration
	PollInterval   time.Duration
}

// RPCClient talks to a local orcad instance over its mode-0600 NDJSON Unix
// socket using Protocol v3 (internal/rpc), optionally multiplexing over a
// persistent UnixStreamClient established via DialUnixStream.
type RPCClient struct {
	mu         sync.RWMutex
	socketPath string
	runtimeID  string
	sourceID   string
	authToken  string
	stream     *rpc.UnixStreamClient
	nextReqID  atomic.Uint64
}

// RuntimeID returns the connected daemon's runtimeId.
func (c *RPCClient) RuntimeID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.runtimeID
}

// SocketPath returns the connected Unix socket path.
func (c *RPCClient) SocketPath() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.socketPath
}

// StreamConnected reports whether a persistent __orca.subscribe stream is active.
func (c *RPCClient) StreamConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stream != nil
}

func (c *RPCClient) updateEndpoint(socketPath, runtimeID, sourceID, authToken string) {
	c.mu.Lock()
	c.socketPath = socketPath
	c.runtimeID = runtimeID
	c.sourceID = sourceID
	c.authToken = authToken
	c.mu.Unlock()
}

func (c *RPCClient) setStream(stream *rpc.UnixStreamClient) *rpc.UnixStreamClient {
	c.mu.Lock()
	prev := c.stream
	c.stream = stream
	c.mu.Unlock()
	return prev
}

func (c *RPCClient) clearStreamIf(stream *rpc.UnixStreamClient) {
	c.mu.Lock()
	if c.stream == stream {
		c.stream = nil
	}
	c.mu.Unlock()
}

// Call sends a single Protocol v3 RPC request over the connected Unix socket
// (preferring the persistent stream when open, falling back to unary CallUnix)
// and validates the wire response envelope.
func (c *RPCClient) Call(ctx context.Context, method string, params json.RawMessage) (contracts.RPCResponse, error) {
	if method == "" {
		return contracts.RPCResponse{}, fmt.Errorf("%w: empty rpc method", contracts.ErrInvalidParams)
	}
	c.mu.RLock()
	socketPath := c.socketPath
	runtimeID := c.runtimeID
	sourceID := c.sourceID
	authToken := c.authToken
	stream := c.stream
	c.mu.RUnlock()
	if socketPath == "" {
		return contracts.RPCResponse{}, ErrDaemonUnavailable
	}
	reqID := fmt.Sprintf("shell-%d", c.nextReqID.Add(1))
	wire := rpc.WireRPCRequest{
		ID:        reqID,
		Method:    method,
		Params:    params,
		AuthToken: authToken,
	}
	if sourceID != "" && runtimeID != "" {
		wire.ExpectedRuntimeSource = &contracts.ExpectedRuntimeSource{
			SourceID:  sourceID,
			RuntimeID: runtimeID,
		}
	}

	var (
		resp contracts.RPCResponse
		err  error
	)
	if stream != nil {
		resp, err = stream.Call(ctx, wire)
		if errors.Is(err, net.ErrClosed) {
			c.clearStreamIf(stream)
			resp, err = rpc.CallUnix(ctx, socketPath, wire)
		}
	} else {
		resp, err = rpc.CallUnix(ctx, socketPath, wire)
	}
	if err != nil {
		return contracts.RPCResponse{}, fmt.Errorf("%w: %v", ErrDaemonUnavailable, err)
	}
	if err := resp.Validate(); err != nil {
		return contracts.RPCResponse{}, err
	}
	return resp, nil
}

// AutoSpawner discovers a running orcad via orca-runtime.json, maintains a
// persistent Unix event/binary stream via rpc.DialUnixStream, and optionally
// launches a managed child process if none is reachable.
type AutoSpawner struct {
	opts AutoSpawnerOptions

	mu         sync.Mutex
	cmd        *exec.Cmd
	client     *RPCClient
	spawned    bool
	eventSink  func(PushEvent)
	stream     *rpc.UnixStreamClient
	streamDone chan struct{}
}

// NewAutoSpawner constructs an AutoSpawner with safe default timeouts.
func NewAutoSpawner(opts AutoSpawnerOptions) *AutoSpawner {
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = 10 * time.Second
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 50 * time.Millisecond
	}
	return &AutoSpawner{
		opts:   opts,
		client: &RPCClient{},
	}
}

// SetEventSink registers the handler receiving server-pushed event and binary
// frames decoded from the persistent Unix stream. Safe to call before or after Connect.
func (s *AutoSpawner) SetEventSink(fn func(PushEvent)) {
	s.mu.Lock()
	s.eventSink = fn
	s.mu.Unlock()
}

func (s *AutoSpawner) emitEvent(ev PushEvent) {
	s.mu.Lock()
	sink := s.eventSink
	s.mu.Unlock()
	if sink != nil {
		sink(ev)
	}
}

// Client returns the reusable Protocol v3 RPCClient.
func (s *AutoSpawner) Client() *RPCClient {
	return s.client
}

// Connect attaches to an existing orcad via orca-runtime.json, or spawns a
// managed orcad process when SpawnIfMissing is true and BinaryPath is configured.
func (s *AutoSpawner) Connect(ctx context.Context) (*RPCClient, error) {
	if s.opts.UserDataPath == "" {
		return nil, fmt.Errorf("%w: empty userDataPath", contracts.ErrInvalidParams)
	}
	if err := s.tryAttach(ctx); err == nil {
		return s.client, nil
	}
	if !s.opts.SpawnIfMissing {
		return nil, ErrDaemonUnavailable
	}
	if s.opts.BinaryPath == "" {
		return nil, fmt.Errorf("%w: SpawnIfMissing set without BinaryPath", contracts.ErrInvalidParams)
	}
	if err := s.spawnProcess(); err != nil {
		return nil, err
	}

	deadlineCtx, cancel := context.WithTimeout(ctx, s.opts.ConnectTimeout)
	defer cancel()
	ticker := time.NewTicker(s.opts.PollInterval)
	defer ticker.Stop()

	for {
		if err := s.tryAttach(deadlineCtx); err == nil {
			return s.client, nil
		}
		select {
		case <-deadlineCtx.Done():
			_ = s.StopManaged()
			return nil, fmt.Errorf("%w: timed out waiting for spawned orcad: %v", ErrDaemonUnavailable, deadlineCtx.Err())
		case <-ticker.C:
		}
	}
}

func (s *AutoSpawner) tryAttach(ctx context.Context) error {
	meta, err := rpc.ReadRuntimeMetadata(s.opts.UserDataPath)
	if err != nil {
		return err
	}
	if meta == nil {
		return ErrDaemonUnavailable
	}
	tr, ok := meta.FindTransport(contracts.TransportUnix)
	if !ok || tr.Endpoint == "" {
		return fmt.Errorf("%w: runtime metadata lacks unix transport", ErrDaemonUnavailable)
	}
	authToken := ""
	if meta.AuthToken != nil {
		authToken = *meta.AuthToken
	}

	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req := rpc.WireRPCRequest{
		ID:        "shell-probe",
		Method:    "status.get",
		Params:    json.RawMessage(`{"probe":true}`),
		AuthToken: authToken,
	}
	if s.opts.SourceID != "" {
		req.ExpectedRuntimeSource = &contracts.ExpectedRuntimeSource{
			SourceID:  s.opts.SourceID,
			RuntimeID: meta.RuntimeID,
		}
	}
	resp, err := rpc.CallUnix(probeCtx, tr.Endpoint, req)
	if err != nil {
		return err
	}
	if err := resp.Validate(); err != nil {
		return err
	}
	// Accept method_not_found on minimal servers; reject unauthorized / mismatch!
	if resp.OK != nil && !*resp.OK && resp.Error != nil {
		switch resp.Error.Code {
		case contracts.ErrUnauthorized.Error(), contracts.ErrExpectedRuntimeMismatch.Error():
			return contracts.NewCodedError(resp.Error.Code, resp.Error.Message, nil, contracts.ErrUnauthorized)
		}
	}
	s.client.updateEndpoint(tr.Endpoint, meta.RuntimeID, s.opts.SourceID, authToken)

	// Open the persistent event/binary stream alongside unary RPC fallback.
	streamCtx, streamCancel := context.WithTimeout(ctx, 2*time.Second)
	stream, err := rpc.DialUnixStream(streamCtx, tr.Endpoint, authToken)
	streamCancel()
	if err != nil {
		// Reject auth errors explicitly; allow minimal unary-only servers to remain usable.
		if errors.Is(err, contracts.ErrUnauthorized) {
			return err
		}
		return nil
	}
	s.installStream(stream)
	return nil
}

func (s *AutoSpawner) installStream(stream *rpc.UnixStreamClient) {
	if prev := s.client.setStream(stream); prev != nil {
		_ = prev.Close()
	}
	s.mu.Lock()
	prev := s.stream
	prevDone := s.streamDone
	done := make(chan struct{})
	s.stream = stream
	s.streamDone = done
	s.mu.Unlock()

	if prev != nil {
		_ = prev.Close()
		if prevDone != nil {
			<-prevDone
		}
	}

	go func() {
		defer close(done)
		defer s.client.clearStreamIf(stream)
		for sf := range stream.Events() {
			s.forwardStreamFrame(sf)
		}
	}()
}

func (s *AutoSpawner) forwardStreamFrame(sf rpc.StreamFrame) {
	switch sf.Type {
	case "event":
		if sf.Event == "" {
			return
		}
		s.emitEvent(PushEvent{
			Event:   sf.Event,
			Payload: sf.Payload,
			Seq:     sf.Seq,
		})
	case "binary":
		if sf.DataB64 == "" {
			return
		}
		raw, err := base64.StdEncoding.DecodeString(sf.DataB64)
		if err != nil {
			return
		}
		switch sf.Tag {
		case contracts.BinaryTagTerminal:
			if frame, ok := rpc.DecodeTerminalFrame(raw); ok {
				payloadObj := map[string]any{
					"tag":         sf.Tag,
					"streamId":    frame.StreamID,
					"seq":         frame.Seq,
					"opcode":      frame.Opcode,
					"flags":       frame.Flags,
					"dataBase64":  base64.StdEncoding.EncodeToString(frame.Payload),
					"rawBase64":   sf.DataB64,
				}
				if encoded, err := json.Marshal(payloadObj); err == nil {
					s.emitEvent(PushEvent{Event: "pty.binary", Payload: encoded, Seq: frame.Seq})
					s.emitEvent(PushEvent{Event: "terminal.data", Payload: encoded, Seq: frame.Seq})
				}
				return
			}
			fallback, err := json.Marshal(map[string]any{
				"tag":       sf.Tag,
				"rawBase64": sf.DataB64,
			})
			if err == nil {
				s.emitEvent(PushEvent{Event: "pty.binary", Payload: fallback, Seq: sf.Seq})
			}
		case contracts.BinaryTagScreencast:
			if frame, err := screencast.DecodeFrame(raw); err == nil {
				format := "jpeg"
				if frame.Format == screencast.FormatPNG {
					format = "png"
				}
				payloadObj := map[string]any{
					"tag":         sf.Tag,
					"opcode":      frame.Opcode,
					"seq":         frame.Seq,
					"format":      format,
					"metadata":    frame.Metadata,
					"imageBase64": base64.StdEncoding.EncodeToString(frame.Image),
					"rawBase64":   sf.DataB64,
				}
				if encoded, err := json.Marshal(payloadObj); err == nil {
					s.emitEvent(PushEvent{Event: "browser.screencast.frame", Payload: encoded, Seq: uint64(frame.Seq)})
				}
				return
			}
			if _, ok := rpc.DecodeScreencastFrame(raw); ok {
				fallback, err := json.Marshal(map[string]any{
					"tag":       sf.Tag,
					"rawBase64": sf.DataB64,
				})
				if err == nil {
					s.emitEvent(PushEvent{Event: "browser.screencast.frame", Payload: fallback, Seq: sf.Seq})
				}
			}
		}
	}
}

// CloseStream terminates the persistent Unix stream connection (if open) and
// waits for its forwarding goroutine to exit.
func (s *AutoSpawner) CloseStream() {
	s.mu.Lock()
	stream := s.stream
	done := s.streamDone
	s.stream = nil
	s.streamDone = nil
	s.mu.Unlock()
	if stream != nil {
		s.client.clearStreamIf(stream)
		_ = stream.Close()
		if done != nil {
			<-done
		}
	}
}

func (s *AutoSpawner) spawnProcess() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd != nil && s.cmd.Process != nil {
		return nil
	}
	cmd := exec.Command(s.opts.BinaryPath, s.opts.Args...)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("%w: start orcad %q: %v", ErrDaemonUnavailable, s.opts.BinaryPath, err)
	}
	s.cmd = cmd
	s.spawned = true
	return nil
}

// Spawned reports whether this AutoSpawner launched a managed orcad child process.
func (s *AutoSpawner) Spawned() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spawned
}

// StopManaged terminates the persistent stream and any managed orcad process
// started by this AutoSpawner. For pre-existing external daemons, only the
// stream is closed.
func (s *AutoSpawner) StopManaged() error {
	s.CloseStream()

	s.mu.Lock()
	cmd := s.cmd
	s.cmd = nil
	s.spawned = false
	s.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	if killErr != nil && !errors.Is(killErr, exec.ErrNotFound) {
		return killErr
	}
	var exitErr *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		return waitErr
	}
	return nil
}
