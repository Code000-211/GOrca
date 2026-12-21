package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	appdaemon "github.com/Code000-211/GORCA/internal/app/daemon"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/gorilla/websocket"
)

// ErrE2EEDowngradeRefused is returned when a remote endpoint closes the
// WebSocket with code 4001 (E2EE v2 anti-downgrade refusal).
var ErrE2EEDowngradeRefused = errors.New("E2EE v2 downgrade refused by server (close code 4001)")

// MaxStagedReplyParts guards against unbounded loop reassembly.
const MaxStagedReplyParts = 256

// DefaultClientCapabilities are advertised by the CLI on E2EE v2 and status.get handshakes.
var DefaultClientCapabilities = []string{
	rpc.CompressedFramesCapability,
	rpc.BinaryChannelsCapability,
	rpc.StagedReplyCapability,
	rpc.E2EEV2AES256GCMCapability,
	rpc.E2EEV2TokenCapsCapability,
}

// ClientConfig configures local NDJSON or remote WS+E2EE v2 RPC transport.
type ClientConfig struct {
	DataRoot          string
	SocketPath        string
	Profile           string
	RemoteURL         string
	PairingCode       string
	Environment       string
	AuthToken         string
	SourceID          string
	ExpectedRuntimeID string
	Timeout           time.Duration
}

// PairingTarget holds a decoded remote WebSocket endpoint and device auth token.
type PairingTarget struct {
	WSURL string
	Token string
}

// ParsePairingCode parses a pairing code / remote URI into a WebSocket URL and token.
// Supported forms:
//   - ws://host:port#token or wss://host:port#token
//   - ws://host:port?token=... or wss://host:port?token=...
//   - orca://host:port?token=...
//   - host:port:token
func ParsePairingCode(raw string) (PairingTarget, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return PairingTarget{}, fmt.Errorf("%w: empty pairing code", contracts.ErrInvalidParams)
	}
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil {
			return PairingTarget{}, fmt.Errorf("%w: invalid remote URL %q: %v", contracts.ErrInvalidParams, s, err)
		}
		if u.Scheme == "orca" {
			u.Scheme = "ws"
		} else if u.Scheme == "http" {
			u.Scheme = "ws"
		} else if u.Scheme == "https" {
			u.Scheme = "wss"
		}
		if u.Scheme != "ws" && u.Scheme != "wss" {
			return PairingTarget{}, fmt.Errorf("%w: unsupported remote scheme %q", contracts.ErrInvalidParams, u.Scheme)
		}
		tok := strings.TrimSpace(u.Fragment)
		u.Fragment = ""
		q := u.Query()
		if tok == "" {
			tok = strings.TrimSpace(q.Get("token"))
		}
		if tok == "" {
			tok = strings.TrimSpace(q.Get("deviceToken"))
		}
		q.Del("token")
		q.Del("deviceToken")
		u.RawQuery = q.Encode()
		if u.Host == "" {
			return PairingTarget{}, fmt.Errorf("%w: remote URL missing host", contracts.ErrInvalidParams)
		}
		return PairingTarget{WSURL: u.String(), Token: tok}, nil
	}

	// Fallback form: host:port:token
	parts := strings.SplitN(s, ":", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return PairingTarget{}, fmt.Errorf("%w: invalid pairing code format (expected ws://host:port#token or host:port:token)", contracts.ErrInvalidParams)
	}
	return PairingTarget{
		WSURL: fmt.Sprintf("ws://%s:%s", parts[0], parts[1]),
		Token: parts[2],
	}, nil
}

// Client executes Protocol v3 RPC calls over local Unix NDJSON or remote WS+E2EE v2.
type Client struct {
	cfg   ClientConfig
	reqID atomic.Uint64
}

// NewClient constructs a CLI RPC client with safe defaults.
func NewClient(cfg ClientConfig) *Client {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.DataRoot == "" {
		cfg.DataRoot = appdaemon.DefaultDataRoot()
	}
	return &Client{cfg: cfg}
}

func (c *Client) nextID() string {
	return fmt.Sprintf("cli-%d", c.reqID.Add(1))
}

func (c *Client) resolveRemoteTarget() (PairingTarget, bool, error) {
	if strings.TrimSpace(c.cfg.RemoteURL) != "" {
		target, err := ParsePairingCode(c.cfg.RemoteURL)
		if err != nil {
			return PairingTarget{}, true, err
		}
		if target.Token == "" && c.cfg.AuthToken != "" {
			target.Token = c.cfg.AuthToken
		}
		return target, true, nil
	}
	code := strings.TrimSpace(c.cfg.PairingCode)
	if code == "" {
		code = strings.TrimSpace(os.Getenv("ORCA_PAIRING_CODE"))
	}
	if code != "" {
		target, err := ParsePairingCode(code)
		if err != nil {
			return PairingTarget{}, true, err
		}
		if target.Token == "" && c.cfg.AuthToken != "" {
			target.Token = c.cfg.AuthToken
		}
		return target, true, nil
	}
	if env := strings.TrimSpace(c.cfg.Environment); env != "" {
		// Allow --environment to accept a direct pairing code / URL or ORCA_ENV_<NAME> variable.
		envKey := "ORCA_ENV_" + strings.ToUpper(strings.ReplaceAll(env, "-", "_"))
		if val := strings.TrimSpace(os.Getenv(envKey)); val != "" {
			target, err := ParsePairingCode(val)
			return target, true, err
		}
		if strings.Contains(env, "://") || strings.Count(env, ":") >= 2 {
			target, err := ParsePairingCode(env)
			return target, true, err
		}
		return PairingTarget{}, true, newCLIError(
			"environment_not_found",
			fmt.Sprintf("environment %q not configured (set %s or pass --pairing-code)", env, envKey),
			ExitUnavailable,
			contracts.ErrUnavailable,
		)
	}
	return PairingTarget{}, false, nil
}

// Call sends an RPC request using remote WS+E2EE v2 if configured, otherwise
// local orca-runtime.json auto-discovery + Unix NDJSON. Oversized staged replies
// are transparently reassembled via rpc.readStagedReply.
func (c *Client) Call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.Timeout)
		defer cancel()
	}

	var rawParams json.RawMessage
	if params != nil {
		switch p := params.(type) {
		case json.RawMessage:
			rawParams = p
		case []byte:
			rawParams = p
		default:
			enc, err := json.Marshal(params)
			if err != nil {
				return nil, fmt.Errorf("%w: marshal params: %v", contracts.ErrInvalidParams, err)
			}
			rawParams = enc
		}
	}

	target, isRemote, err := c.resolveRemoteTarget()
	if err != nil {
		return nil, err
	}
	if isRemote {
		return c.callRemote(ctx, target, method, rawParams)
	}
	return c.callLocal(ctx, method, rawParams)
}

func (c *Client) resolveLocalEndpoint() (socketPath, authToken string, expected *contracts.ExpectedRuntimeSource, err error) {
	authToken = c.cfg.AuthToken
	socketPath = strings.TrimSpace(c.cfg.SocketPath)

	meta, rErr := rpc.ReadRuntimeMetadata(c.cfg.DataRoot)
	if rErr != nil {
		if socketPath == "" {
			return "", "", nil, newCLIError("runtime_metadata_error", fmt.Sprintf("read orca-runtime.json: %v", rErr), ExitUnavailable, rErr)
		}
	}
	if meta != nil {
		if socketPath == "" {
			if tr, ok := meta.FindTransport(contracts.TransportUnix); ok {
				socketPath = tr.Endpoint
			}
		}
		if authToken == "" && meta.AuthToken != nil {
			authToken = *meta.AuthToken
		}
		if c.cfg.ExpectedRuntimeID != "" || c.cfg.SourceID != "" {
			rtID := c.cfg.ExpectedRuntimeID
			if rtID == "" {
				rtID = meta.RuntimeID
			}
			srcID := c.cfg.SourceID
			if srcID == "" {
				srcID = "orcad"
			}
			expected = &contracts.ExpectedRuntimeSource{
				SourceID:  srcID,
				RuntimeID: rtID,
			}
		}
	}
	if socketPath == "" {
		return "", "", nil, newCLIError(
			"runtime_unavailable",
			fmt.Sprintf("no running orcad found in %s (missing orca-runtime.json); start with `orca serve` or pass --socket", c.cfg.DataRoot),
			ExitUnavailable,
			contracts.ErrUnavailable,
		)
	}
	return socketPath, authToken, expected, nil
}

func (c *Client) callLocal(ctx context.Context, method string, params json.RawMessage) (json.RawMessage, error) {
	socketPath, authToken, expected, err := c.resolveLocalEndpoint()
	if err != nil {
		return nil, err
	}
	send := func(m string, p json.RawMessage) (contracts.RPCResponse, error) {
		req := rpc.WireRPCRequest{
			ID:                    c.nextID(),
			Method:                m,
			Params:                p,
			AuthToken:             authToken,
			ExpectedRuntimeSource: expected,
		}
		return rpc.CallUnix(ctx, socketPath, req)
	}
	resp, err := send(method, params)
	if err != nil {
		return nil, newCLIError("runtime_unavailable", fmt.Sprintf("local rpc call %s failed: %v", method, err), ExitUnavailable, err)
	}
	return c.unwrapOrReassemble(resp, send)
}

func (c *Client) callRemote(ctx context.Context, target PairingTarget, method string, params json.RawMessage) (json.RawMessage, error) {
	if target.Token == "" {
		return nil, newCLIError("auth_required", "remote connection requires a device token in --pairing-code, --remote, or --auth-token", ExitAuth, contracts.ErrUnauthorized)
	}
	conn, sess, err := dialRemoteE2EEV2(ctx, target.WSURL, target.Token)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	send := func(m string, p json.RawMessage) (contracts.RPCResponse, error) {
		id := c.nextID()
		req := rpc.WireRPCRequest{
			ID:          id,
			Method:      m,
			Params:      p,
			DeviceToken: target.Token,
		}
		rawReq, err := json.Marshal(req)
		if err != nil {
			return contracts.RPCResponse{}, err
		}
		sealed, err := sess.SealText(string(rawReq))
		if err != nil {
			return contracts.RPCResponse{}, err
		}
		if dl, ok := ctx.Deadline(); ok {
			_ = conn.SetWriteDeadline(dl)
		}
		if err := conn.WriteMessage(websocket.TextMessage, []byte(sealed)); err != nil {
			return contracts.RPCResponse{}, wrapWSCloseErr(err)
		}
		for {
			if dl, ok := ctx.Deadline(); ok {
				_ = conn.SetReadDeadline(dl)
			}
			msgType, frame, rErr := conn.ReadMessage()
			if rErr != nil {
				return contracts.RPCResponse{}, wrapWSCloseErr(rErr)
			}
			var plainBytes []byte
			switch msgType {
			case websocket.TextMessage:
				plain, oErr := sess.OpenText(string(frame))
				if oErr != nil {
					return contracts.RPCResponse{}, oErr
				}
				plainBytes = []byte(plain)
			case websocket.BinaryMessage:
				plain, oErr := sess.OpenBinary(frame)
				if oErr != nil {
					return contracts.RPCResponse{}, oErr
				}
				if len(plain) > 0 && plain[0] == contracts.BinaryTagGzip {
					kind, inflated, dErr := rpc.DecodeCompressedFrame(plain, rpc.DefaultMaxDecompressionRatio)
					if dErr != nil {
						return contracts.RPCResponse{}, dErr
					}
					if kind != rpc.CompressedKindText {
						continue
					}
					plainBytes = inflated
				} else {
					continue
				}
			default:
				continue
			}

			var resp contracts.RPCResponse
			if err := json.Unmarshal(plainBytes, &resp); err != nil {
				return contracts.RPCResponse{}, err
			}
			if resp.Keepalive {
				continue
			}
			// Skip interleaved push events that lack correlation IDs.
			if resp.ID == "" && resp.OK == nil {
				continue
			}
			if resp.ID == id {
				return resp, nil
			}
		}
	}

	resp, err := send(method, params)
	if err != nil {
		return nil, err
	}
	return c.unwrapOrReassemble(resp, send)
}

func (c *Client) unwrapOrReassemble(
	resp contracts.RPCResponse,
	send func(method string, params json.RawMessage) (contracts.RPCResponse, error),
) (json.RawMessage, error) {
	if resp.OK != nil && *resp.OK {
		return resp.Result, nil
	}
	if resp.Error == nil {
		return nil, newCLIError("rpc_error", "rpc request failed with empty error", ExitError, nil)
	}
	if resp.Error.Code == rpc.CodeReplyStaged || resp.Error.Code == rpc.CodeReplyInParts {
		reassembled, err := readStagedReply(resp.Error.Data, send)
		if err != nil {
			return nil, err
		}
		if reassembled.OK != nil && *reassembled.OK {
			return reassembled.Result, nil
		}
		if reassembled.Error != nil {
			return nil, newCLIError(reassembled.Error.Code, reassembled.Error.Message, ExitCodeForRPCError(reassembled.Error.Code), nil)
		}
	}
	return nil, newCLIError(resp.Error.Code, resp.Error.Message, ExitCodeForRPCError(resp.Error.Code), nil)
}

func readStagedReply(
	handleData json.RawMessage,
	send func(method string, params json.RawMessage) (contracts.RPCResponse, error),
) (contracts.RPCResponse, error) {
	var handle rpc.StagedReplyHandle
	if err := json.Unmarshal(handleData, &handle); err != nil || handle.ReplyID == "" {
		return contracts.RPCResponse{}, newCLIError("invalid_staged_reply", "server returned invalid staged reply handle", ExitError, err)
	}
	var out strings.Builder
	offset := 0
	for part := 0; part < MaxStagedReplyParts; part++ {
		if len(handle.PartOffsets) > 0 {
			if part >= len(handle.PartOffsets) {
				break
			}
			offset = handle.PartOffsets[part]
		}
		params, _ := json.Marshal(map[string]any{
			"replyId": handle.ReplyID,
			"offset":  offset,
		})
		resp, err := send(rpc.MethodReadStagedReply, params)
		if err != nil {
			return contracts.RPCResponse{}, err
		}
		if resp.OK == nil || !*resp.OK {
			code := "staged_reply_read_failed"
			msg := "failed to read staged reply part"
			if resp.Error != nil {
				code = resp.Error.Code
				msg = resp.Error.Message
			}
			return contracts.RPCResponse{}, newCLIError(code, msg, ExitCodeForRPCError(code), nil)
		}
		var chunk struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(resp.Result, &chunk); err != nil {
			return contracts.RPCResponse{}, err
		}
		if chunk.Text == "" {
			break
		}
		out.WriteString(chunk.Text)
		if len(handle.PartOffsets) == 0 {
			offset += len(chunk.Text)
			if handle.Length > 0 && offset >= handle.Length {
				break
			}
		}
	}
	var final contracts.RPCResponse
	if err := json.Unmarshal([]byte(out.String()), &final); err != nil {
		return contracts.RPCResponse{}, newCLIError("invalid_staged_reply", fmt.Sprintf("decode reassembled staged reply: %v", err), ExitError, err)
	}
	return final, nil
}

func dialRemoteE2EEV2(ctx context.Context, wsURL, token string) (*websocket.Conn, *rpc.V2Session, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return nil, nil, newCLIError("remote_connect_failed", fmt.Sprintf("dial %s: %v", wsURL, err), ExitUnavailable, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = conn.Close()
		}
	}()

	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetReadDeadline(dl)
		_ = conn.SetWriteDeadline(dl)
	}

	clientKP, err := rpc.GenerateKeyPair()
	if err != nil {
		return nil, nil, err
	}
	expectedCtx := rpc.DirectE2EEV2Context()
	hello, rawHello, err := rpc.NewClientV2Hello(clientKP, expectedCtx, []string{
		rpc.E2EEV2CipherXSalsa20Poly1305,
		rpc.E2EEV2CipherAES256GCM,
	})
	if err != nil {
		return nil, nil, err
	}
	if err := conn.WriteMessage(websocket.TextMessage, rawHello); err != nil {
		return nil, nil, wrapWSCloseErr(err)
	}

	_, rawReady, err := conn.ReadMessage()
	if err != nil {
		return nil, nil, wrapWSCloseErr(err)
	}
	var ready rpc.E2EEV2Ready
	if err := json.Unmarshal(rawReady, &ready); err != nil {
		return nil, nil, newCLIError("e2ee_handshake_failed", fmt.Sprintf("invalid e2ee_ready: %v", err), ExitDowngradeRefused, err)
	}
	sess, err := rpc.CompleteClientV2Handshake(clientKP.SecretKey, hello, ready, expectedCtx)
	if err != nil {
		return nil, nil, newCLIError("e2ee_handshake_failed", fmt.Sprintf("e2ee v2 handshake failed: %v", err), ExitDowngradeRefused, err)
	}

	authMsg, _ := json.Marshal(map[string]any{
		"type":               "e2ee_auth",
		"v":                  2,
		"transcriptHashB64":  sess.TranscriptHashB64(),
		"deviceToken":        token,
		"capabilities":       DefaultClientCapabilities,
		"clientCapabilities": DefaultClientCapabilities,
	})
	sealedAuth, err := sess.SealText(string(authMsg))
	if err != nil {
		return nil, nil, err
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(sealedAuth)); err != nil {
		return nil, nil, wrapWSCloseErr(err)
	}

	_, rawAuthed, err := conn.ReadMessage()
	if err != nil {
		return nil, nil, wrapWSCloseErr(err)
	}
	authedPlain, err := sess.OpenText(string(rawAuthed))
	if err != nil {
		return nil, nil, newCLIError("e2ee_auth_failed", fmt.Sprintf("decrypt e2ee_authenticated: %v", err), ExitAuth, err)
	}
	var authed struct {
		Type              string `json:"type"`
		V                 int    `json:"v"`
		TranscriptHashB64 string `json:"transcriptHashB64"`
	}
	if err := json.Unmarshal([]byte(authedPlain), &authed); err != nil {
		return nil, nil, newCLIError("e2ee_auth_failed", fmt.Sprintf("invalid e2ee_authenticated: %v", err), ExitAuth, err)
	}
	if authed.Type != "e2ee_authenticated" || authed.V != 2 || authed.TranscriptHashB64 != sess.TranscriptHashB64() {
		return nil, nil, newCLIError("e2ee_auth_failed", "e2ee_authenticated transcript verification failed", ExitDowngradeRefused, ErrE2EEDowngradeRefused)
	}

	cleanup = false
	return conn, sess, nil
}

func wrapWSCloseErr(err error) error {
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		if closeErr.Code == rpc.E2EEV2DowngradeCloseCode {
			reason := closeErr.Text
			if reason == "" {
				reason = "downgrade refused"
			}
			return newCLIError(
				"e2ee_downgrade_refused",
				fmt.Sprintf("E2EE v2 downgrade refused (close code %d): %s", closeErr.Code, reason),
				ExitDowngradeRefused,
				ErrE2EEDowngradeRefused,
			)
		}
		if closeErr.Code == rpc.E2EEV2DecryptErrorCloseCode {
			return newCLIError(
				"e2ee_decrypt_error",
				fmt.Sprintf("E2EE decryption/replay error (close code %d): %s", closeErr.Code, closeErr.Text),
				ExitAuth,
				err,
			)
		}
		return newCLIError("ws_closed", fmt.Sprintf("websocket closed (%d): %s", closeErr.Code, closeErr.Text), ExitUnavailable, err)
	}
	return err
}
