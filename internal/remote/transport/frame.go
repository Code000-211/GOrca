// Package transport provides remote transport adapters for orcad: native Go SSH
// (without legacy-relay), SFTP & tar-over-exec file transfers, TCP port forwarding,
// Cloud Relay & Push HTTP/WebSocket clients, runtime.client-relay.v1 host relaying,
// 13-byte framed JSON-RPC 2.0 WSL hook & browser-network relays, and ephemeral VM
// lifecycle orchestration.
//
// All E2EE v2 anti-downgrade latch, replay counter, pairing revocation, and
// pinnedRelayHostId checks delegate to internal/auth (T-10). All ack-cursor
// replay guarantees delegate to internal/remote/relay (T-11).
package transport

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Exact 13-byte framed JSON-RPC 2.0 and relay handshake constants mirroring
// upstream/src/shared/remote-runtime/relay/relay-frame-decoder.ts,
// upstream/src/main/ssh/protocol/remote-frame-protocol.ts, and
// upstream/src/main/ssh/protocol/relay-handshake.ts.
const (
	HeaderLength     = 13
	MaxMessageSize   = 16 * 1024 * 1024 // 16 MiB
	MaxFramesPerTurn = 64
	MaxBytesPerTurn  = MaxMessageSize + HeaderLength
	MaxTurnDuration  = 4 * time.Millisecond
	MaxRetainedBytes = MaxMessageSize + HeaderLength + 1024*1024

	MessageTypeRegular   byte = 1
	MessageTypeHandshake byte = 2
	MessageTypeKeepAlive byte = 9

	KeepAliveInterval = 5 * time.Second
	IdleTimeout       = 20 * time.Second

	RelayVersion    = "0.1.0"
	RelaySentinel   = "ORCA-RELAY v" + RelayVersion + " READY\n"
	SentinelTimeout = 10 * time.Second

	maxSentinelLineBytes = 4096
)

// Frame sentinel errors.
var (
	ErrFrameTooLarge     = fmt.Errorf("%w: relay frame exceeds %d bytes", contracts.ErrMessageTooBig, MaxMessageSize)
	ErrRetainedTooLarge  = fmt.Errorf("%w: frame decoder retained-input limit exceeded (%d bytes)", contracts.ErrMessageTooBig, MaxRetainedBytes)
	ErrBadSentinel       = fmt.Errorf("%w: invalid relay sentinel banner", contracts.ErrInvalidState)
	ErrSentinelTimeout   = errors.New("relay sentinel handshake timeout")
	ErrInvalidJSONRPC    = fmt.Errorf("%w: invalid json-rpc 2.0 message", contracts.ErrInvalidParams)
	ErrRelayIdleTimeout  = errors.New("relay idle timeout")
	ErrRelayClosed       = errors.New("relay connection closed")
	ErrFrameInvalidType  = fmt.Errorf("%w: unknown frame type", contracts.ErrInvalidParams)
)

// Frame is a single decoded 13-byte big-endian framed relay packet.
// Wire layout: [type:1][id:4 BE][ack:4 BE][length:4 BE][payload:length].
type Frame struct {
	Type    byte
	ID      uint32
	Ack     uint32
	Payload []byte
}

// JSONRPCError is a JSON-RPC 2.0 error object carried inside a Regular frame.
type JSONRPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// JSONRPCMessage represents a JSON-RPC 2.0 request, response, or notification.
type JSONRPCMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *uint32         `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *JSONRPCError   `json:"error,omitempty"`
}

// EncodeFrame serializes a raw frame with the exact 13-byte big-endian header.
// It rejects payloads exceeding MaxMessageSize without allocating the frame.
func EncodeFrame(msgType byte, id, ack uint32, payload []byte) ([]byte, error) {
	if len(payload) > MaxMessageSize {
		return nil, ErrFrameTooLarge
	}
	out := make([]byte, HeaderLength+len(payload))
	out[0] = msgType
	binary.BigEndian.PutUint32(out[1:5], id)
	binary.BigEndian.PutUint32(out[5:9], ack)
	binary.BigEndian.PutUint32(out[9:13], uint32(len(payload)))
	copy(out[HeaderLength:], payload)
	return out, nil
}

// EncodeJSONRPCFrame marshals msg as JSON-RPC 2.0 and wraps it in a Regular frame.
func EncodeJSONRPCFrame(msg JSONRPCMessage, id, ack uint32) ([]byte, error) {
	if msg.JSONRPC == "" {
		msg.JSONRPC = "2.0"
	} else if msg.JSONRPC != "2.0" {
		return nil, fmt.Errorf("%w: got version %q", ErrInvalidJSONRPC, msg.JSONRPC)
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("marshal json-rpc message: %w", err)
	}
	return EncodeFrame(MessageTypeRegular, id, ack, payload)
}

// EncodeHandshakeFrame encodes a Handshake (type 2) frame carrying optional metadata.
func EncodeHandshakeFrame(id, ack uint32, payload []byte) ([]byte, error) {
	return EncodeFrame(MessageTypeHandshake, id, ack, payload)
}

// EncodeKeepAliveFrame encodes a zero-payload KeepAlive (type 9) frame.
func EncodeKeepAliveFrame(id, ack uint32) []byte {
	out := make([]byte, HeaderLength)
	out[0] = MessageTypeKeepAlive
	binary.BigEndian.PutUint32(out[1:5], id)
	binary.BigEndian.PutUint32(out[5:9], ack)
	binary.BigEndian.PutUint32(out[9:13], 0)
	return out
}

// ParseJSONRPCMessage decodes and validates a JSON-RPC 2.0 payload.
func ParseJSONRPCMessage(payload []byte) (JSONRPCMessage, error) {
	var msg JSONRPCMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return JSONRPCMessage{}, fmt.Errorf("%w: %v", ErrInvalidJSONRPC, err)
	}
	if msg.JSONRPC != "2.0" {
		return JSONRPCMessage{}, fmt.Errorf("%w: got version %q", ErrInvalidJSONRPC, msg.JSONRPC)
	}
	return msg, nil
}

// FrameDecoderOptions configures turn budgets and callbacks on FrameDecoder.
type FrameDecoderOptions struct {
	MaxFramesPerTurn int
	MaxBytesPerTurn  int
	MaxTurnDuration  time.Duration
	MaxRetainedBytes int
	Now              func() time.Time
	OnFrame          func(Frame)
	OnError          func(error)
}

// FrameDecoder incrementally decodes 13-byte big-endian framed packets.
// Oversized payloads are streamed and discarded without allocating or retaining
// the payload bytes in memory.
type FrameDecoder struct {
	mu               sync.Mutex
	buf              bytes.Buffer
	oversizedRemain  uint64
	maxFramesPerTurn int
	maxBytesPerTurn  int
	maxTurnDuration  time.Duration
	maxRetainedBytes int
	now              func() time.Time
	onFrame          func(Frame)
	onError          func(error)
}

// NewFrameDecoder builds a FrameDecoder with upstream default limits where unset.
func NewFrameDecoder(opts FrameDecoderOptions) *FrameDecoder {
	maxFrames := opts.MaxFramesPerTurn
	if maxFrames <= 0 {
		maxFrames = MaxFramesPerTurn
	}
	maxBytes := opts.MaxBytesPerTurn
	if maxBytes <= 0 {
		maxBytes = MaxBytesPerTurn
	}
	maxTurn := opts.MaxTurnDuration
	if maxTurn <= 0 {
		maxTurn = MaxTurnDuration
	}
	maxRetained := opts.MaxRetainedBytes
	if maxRetained <= 0 {
		maxRetained = MaxRetainedBytes
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &FrameDecoder{
		maxFramesPerTurn: maxFrames,
		maxBytesPerTurn:  maxBytes,
		maxTurnDuration:  maxTurn,
		maxRetainedBytes: maxRetained,
		now:              now,
		onFrame:          opts.OnFrame,
		onError:          opts.OnError,
	}
}

// Reset discards buffered bytes and any in-progress oversized skip counter.
func (d *FrameDecoder) Reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.buf.Reset()
	d.oversizedRemain = 0
}

// BufferedLen returns the number of currently retained undecoded bytes.
func (d *FrameDecoder) BufferedLen() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.buf.Len()
}

// OversizedRemaining returns the remaining number of bytes being discarded from
// an oversized frame header.
func (d *FrameDecoder) OversizedRemaining() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.oversizedRemain
}

// Feed appends chunk to the decoder and drains up to the configured turn limits.
// It returns true if runnable buffered work remains (caller should call DrainNext).
// Callbacks are invoked outside the decoder mutex so callers may safely call Reset.
func (d *FrameDecoder) Feed(chunk []byte) (more bool, err error) {
	d.mu.Lock()
	// If currently skipping an oversized frame, discard directly from chunk without buffering.
	if d.oversizedRemain > 0 && d.buf.Len() == 0 {
		if uint64(len(chunk)) <= d.oversizedRemain {
			d.oversizedRemain -= uint64(len(chunk))
			d.mu.Unlock()
			return false, nil
		}
		chunk = chunk[d.oversizedRemain:]
		d.oversizedRemain = 0
	}
	if d.buf.Len()+len(chunk) > d.maxRetainedBytes {
		d.buf.Reset()
		d.oversizedRemain = 0
		onErr := d.onError
		d.mu.Unlock()
		if onErr != nil {
			onErr(ErrRetainedTooLarge)
		}
		return false, ErrRetainedTooLarge
	}
	if len(chunk) > 0 {
		_, _ = d.buf.Write(chunk)
	}
	d.mu.Unlock()

	return d.DrainNext()
}

// DrainNext decodes and dispatches up to one turn of buffered frames.
// It returns true if additional complete frames or oversized skips remain.
func (d *FrameDecoder) DrainNext() (bool, error) {
	d.mu.Lock()
	started := d.now()
	frames := 0
	bytesUsed := 0
	var emit []Frame
	var errs []error

	for {
		if frames >= d.maxFramesPerTurn ||
			bytesUsed >= d.maxBytesPerTurn ||
			(frames > 0 && d.now().Sub(started) >= d.maxTurnDuration) {
			break
		}
		if d.oversizedRemain > 0 {
			if d.buf.Len() == 0 {
				break
			}
			budget := max(1, d.maxBytesPerTurn-bytesUsed)
			discard := uint64(d.buf.Len())
			if discard > d.oversizedRemain {
				discard = d.oversizedRemain
			}
			if discard > uint64(budget) {
				discard = uint64(budget)
			}
			d.buf.Next(int(discard))
			d.oversizedRemain -= discard
			bytesUsed += int(discard)
			continue
		}
		if d.buf.Len() < HeaderLength {
			break
		}
		header := d.buf.Bytes()[:HeaderLength]
		length := binary.BigEndian.Uint32(header[9:13])
		if length > MaxMessageSize {
			d.buf.Next(HeaderLength)
			d.oversizedRemain = uint64(length)
			bytesUsed += HeaderLength
			errs = append(errs, fmt.Errorf("%w: got %d bytes", ErrFrameTooLarge, length))
			continue
		}
		total := HeaderLength + int(length)
		if d.buf.Len() < total {
			break
		}
		if frames > 0 && bytesUsed+total > d.maxBytesPerTurn {
			break
		}
		raw := d.buf.Next(total)
		payload := make([]byte, int(length))
		copy(payload, raw[HeaderLength:total])
		emit = append(emit, Frame{
			Type:    raw[0],
			ID:      binary.BigEndian.Uint32(raw[1:5]),
			Ack:     binary.BigEndian.Uint32(raw[5:9]),
			Payload: payload,
		})
		frames++
		bytesUsed += total
	}
	more := d.hasRunnableWorkLocked()
	onFrame := d.onFrame
	onErr := d.onError
	d.mu.Unlock()

	for _, e := range errs {
		if onErr != nil {
			onErr(e)
		}
	}
	for _, f := range emit {
		if onFrame != nil {
			onFrame(f)
		}
	}
	if len(errs) > 0 {
		return more, errs[0]
	}
	return more, nil
}

func (d *FrameDecoder) hasRunnableWorkLocked() bool {
	if d.oversizedRemain > 0 {
		return d.buf.Len() > 0
	}
	if d.buf.Len() < HeaderLength {
		return false
	}
	length := binary.BigEndian.Uint32(d.buf.Bytes()[9:13])
	return length > MaxMessageSize || d.buf.Len() >= HeaderLength+int(length)
}

// WriteSentinel emits the exact ORCA-RELAY v0.1.0 READY\n handshake sentinel.
func WriteSentinel(w io.Writer) error {
	_, err := io.WriteString(w, RelaySentinel)
	return err
}

// ValidateSentinel reads from r until newline (bounded by maxSentinelLineBytes
// and timeout) and checks byte-for-byte equality with RelaySentinel before the
// caller promotes the stream to framed binary mode. It returns a *bufio.Reader
// preserving any bytes already buffered past the sentinel line.
func ValidateSentinel(ctx context.Context, r io.Reader, timeout time.Duration) (*bufio.Reader, error) {
	if timeout <= 0 {
		timeout = SentinelTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	br := bufio.NewReaderSize(r, 4096)
	type result struct {
		line []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		var line []byte
		for {
			if len(line) >= maxSentinelLineBytes {
				ch <- result{err: fmt.Errorf("%w: sentinel exceeds %d bytes", ErrBadSentinel, maxSentinelLineBytes)}
				return
			}
			b, err := br.ReadByte()
			if err != nil {
				ch <- result{line: line, err: err}
				return
			}
			line = append(line, b)
			if b == '\n' {
				ch <- result{line: line}
				return
			}
		}
	}()

	select {
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, ErrSentinelTimeout
		}
		return nil, ctx.Err()
	case res := <-ch:
		if res.err != nil {
			if len(res.line) > 0 && errors.Is(res.err, io.EOF) {
				return nil, fmt.Errorf("%w: truncated banner %q", ErrBadSentinel, string(res.line))
			}
			return nil, res.err
		}
		if string(res.line) != RelaySentinel {
			return nil, fmt.Errorf("%w: got %q, want %q", ErrBadSentinel, string(res.line), RelaySentinel)
		}
		return br, nil
	}
}

// FramedConnOptions configures keepalive and idle-timeout behavior on FramedConn.
type FramedConnOptions struct {
	KeepAliveInterval time.Duration
	IdleTimeout       time.Duration
	Now               func() time.Time
	OnFrame           func(Frame)
	OnError           func(error)
	OnClose           func(error)
}

// FramedConn wraps an io.ReadWriteCloser with serialized 13-byte frame writes,
// periodic KeepAlive emission (5s default), and IdleTimeout enforcement (20s default).
type FramedConn struct {
	rw      io.ReadWriteCloser
	reader  io.Reader
	writeMu sync.Mutex
	mu      sync.Mutex

	keepAliveInterval time.Duration
	idleTimeout       time.Duration
	now               func() time.Time
	onFrame           func(Frame)
	onError           func(error)
	onClose           func(error)

	nextID     uint32
	lastRxAck  uint32
	lastRxTime time.Time
	closed     bool
	closeErr   error
	done       chan struct{}
	decoder    *FrameDecoder
}

// NewFramedConn promotes an already-handshaked stream to framed mode.
// Pass br if ValidateSentinel already wrapped the underlying reader.
func NewFramedConn(rw io.ReadWriteCloser, br *bufio.Reader, opts FramedConnOptions) *FramedConn {
	ka := opts.KeepAliveInterval
	if ka <= 0 {
		ka = KeepAliveInterval
	}
	idle := opts.IdleTimeout
	if idle <= 0 {
		idle = IdleTimeout
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	var r io.Reader = rw
	if br != nil {
		r = br
	}
	fc := &FramedConn{
		rw:                rw,
		reader:            r,
		keepAliveInterval: ka,
		idleTimeout:       idle,
		now:               now,
		onFrame:           opts.OnFrame,
		onError:           opts.OnError,
		onClose:           opts.OnClose,
		lastRxTime:        now(),
		done:              make(chan struct{}),
	}
	fc.decoder = NewFrameDecoder(FrameDecoderOptions{
		OnFrame: func(f Frame) {
			fc.mu.Lock()
			fc.lastRxTime = fc.now()
			if f.ID > fc.lastRxAck {
				fc.lastRxAck = f.ID
			}
			fc.mu.Unlock()
			if f.Type == MessageTypeKeepAlive {
				return
			}
			if fc.onFrame != nil {
				fc.onFrame(f)
			}
		},
		OnError: func(err error) {
			if fc.onError != nil {
				fc.onError(err)
			}
		},
	})
	return fc
}

// Start launches the read loop and keepalive/idle-timeout monitor goroutines.
func (c *FramedConn) Start() {
	go c.readLoop()
	go c.keepAliveLoop()
}

// Done is closed when the FramedConn terminates.
func (c *FramedConn) Done() <-chan struct{} {
	return c.done
}

// CloseError returns the terminal error that closed the connection, if any.
func (c *FramedConn) CloseError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeErr
}

// SendFrame encodes and writes a frame with an auto-incremented id and latest ack.
func (c *FramedConn) SendFrame(msgType byte, payload []byte) (uint32, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, ErrRelayClosed
	}
	c.nextID++
	id := c.nextID
	ack := c.lastRxAck
	c.mu.Unlock()

	raw, err := EncodeFrame(msgType, id, ack, payload)
	if err != nil {
		return 0, err
	}
	if err := c.writeRaw(raw); err != nil {
		return 0, err
	}
	return id, nil
}

// SendJSONRPC encodes and writes a JSON-RPC 2.0 message in a Regular frame.
func (c *FramedConn) SendJSONRPC(msg JSONRPCMessage) (uint32, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, ErrRelayClosed
	}
	c.nextID++
	id := c.nextID
	ack := c.lastRxAck
	c.mu.Unlock()

	raw, err := EncodeJSONRPCFrame(msg, id, ack)
	if err != nil {
		return 0, err
	}
	if err := c.writeRaw(raw); err != nil {
		return 0, err
	}
	return id, nil
}

// SendKeepAlive writes a zero-payload KeepAlive frame carrying the latest ack.
func (c *FramedConn) SendKeepAlive() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrRelayClosed
	}
	id := c.nextID
	ack := c.lastRxAck
	c.mu.Unlock()

	return c.writeRaw(EncodeKeepAliveFrame(id, ack))
}

func (c *FramedConn) writeRaw(raw []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err := c.rw.Write(raw)
	return err
}

// Close closes the connection cleanly and triggers OnClose exactly once.
func (c *FramedConn) Close(reason error) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.closeErr = reason
	onClose := c.onClose
	close(c.done)
	c.mu.Unlock()

	err := c.rw.Close()
	if onClose != nil {
		onClose(reason)
	}
	return err
}

func (c *FramedConn) readLoop() {
	buf := make([]byte, 32*1024)
	for {
		n, err := c.reader.Read(buf)
		if n > 0 {
			more, feedErr := c.decoder.Feed(buf[:n])
			for more {
				more, feedErr = c.decoder.DrainNext()
			}
			if errors.Is(feedErr, ErrRetainedTooLarge) {
				_ = c.Close(feedErr)
				return
			}
		}
		if err != nil {
			_ = c.Close(err)
			return
		}
	}
}

func (c *FramedConn) keepAliveLoop() {
	kaTicker := time.NewTicker(c.keepAliveInterval)
	defer kaTicker.Stop()

	checkInterval := c.idleTimeout / 4
	if checkInterval <= 0 || checkInterval > c.keepAliveInterval {
		checkInterval = c.keepAliveInterval
	}
	idleTicker := time.NewTicker(checkInterval)
	defer idleTicker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-kaTicker.C:
			if err := c.SendKeepAlive(); err != nil {
				_ = c.Close(err)
				return
			}
		case <-idleTicker.C:
			c.mu.Lock()
			idleFor := c.now().Sub(c.lastRxTime)
			c.mu.Unlock()
			if idleFor >= c.idleTimeout {
				_ = c.Close(ErrRelayIdleTimeout)
				return
			}
		}
	}
}
