package rpc

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Binary multiplexing constants matching upstream compressed-frame, binary-channel,
// terminal-stream, screencast, and download-copy wire protocols.
const (
	CompressedFramesCapability = "transport.compressed-frames.v1"
	BinaryChannelsCapability   = "rpc.binary-channels.v1"

	CompressedFrameHeaderBytes   = 6
	CompressedFrameMinBytes      = 1024
	MaxCompressedTextBytes       = 4 * 1024 * 1024
	MaxCompressedBinaryBytes     = 8 * 1024 * 1024
	DefaultMaxDecompressionRatio = 128

	BinaryChannelHeaderBytes   = 8
	BinaryChannelVersion       = 1
	MaxOpenBinaryChannels      = 256
	MaxHostChannelPayloadBytes = MaxE2EEV2OutboundBinaryFrameBytes - MaxE2EEV2FrameOverheadBytes - BinaryChannelHeaderBytes

	TerminalStreamHeaderBytes = 16
	TerminalStreamVersion     = 1

	ScreencastHeaderBytes      = 16
	ScreencastVersion          = 1
	MaxScreencastMetadataBytes = 64 * 1024

	DownloadCopyFrameBytes  = 256 * 1024
	DownloadCopyWindowBytes = 8 * DownloadCopyFrameBytes
	downloadAckBytes        = 8
)

var (
	ErrUnknownBinaryPrefix       = fmt.Errorf("%w: unknown binary frame prefix", contracts.ErrInvalidParams)
	ErrInvalidBinaryFrame        = fmt.Errorf("%w: invalid binary frame", contracts.ErrInvalidParams)
	ErrDecompressionBomb         = fmt.Errorf("%w: gzip decompression ratio exceeded", contracts.ErrMessageTooLarge)
	ErrNestedCompressedFrame     = fmt.Errorf("%w: nested compressed frame rejected", contracts.ErrInvalidParams)
	ErrBinaryHandlerModeConflict = errors.New("binary_handler_mode_conflict")
	ErrTooManyBinaryChannels     = fmt.Errorf("%w: too many open binary channels", contracts.ErrUnavailable)
)

// CompressedPayloadKind distinguishes text vs binary payloads inside 0x7a frames.
type CompressedPayloadKind byte

const (
	CompressedKindText   CompressedPayloadKind = 1
	CompressedKindBinary CompressedPayloadKind = 2
)

// EncodeCompressedFrame wraps payload in a 0x7a gzip frame header.
func EncodeCompressedFrame(kind CompressedPayloadKind, payload []byte) ([]byte, error) {
	if kind != CompressedKindText && kind != CompressedKindBinary {
		return nil, ErrInvalidBinaryFrame
	}
	maxBytes := MaxCompressedBinaryBytes
	if kind == CompressedKindText {
		maxBytes = MaxCompressedTextBytes
	}
	if len(payload) > maxBytes {
		return nil, fmt.Errorf("%w: compressed source exceeds %d bytes", contracts.ErrMessageTooLarge, maxBytes)
	}
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	if _, err := gw.Write(payload); err != nil {
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	gz := gzBuf.Bytes()
	out := make([]byte, CompressedFrameHeaderBytes+len(gz))
	out[0] = contracts.BinaryTagGzip
	out[1] = byte(kind)
	binary.LittleEndian.PutUint32(out[2:6], uint32(len(payload)))
	copy(out[CompressedFrameHeaderBytes:], gz)
	return out, nil
}

// DecodeCompressedFrame inflates a single-member 0x7a gzip frame while strictly
// bounding inflated size (4 MiB text / 8 MiB binary) and decompression ratio.
// Pass maxRatio <= 0 to disable ratio enforcement (size limits always apply).
func DecodeCompressedFrame(frame []byte, maxRatio int) (CompressedPayloadKind, []byte, error) {
	if len(frame) < CompressedFrameHeaderBytes || frame[0] != contracts.BinaryTagGzip {
		return 0, nil, ErrInvalidBinaryFrame
	}
	kind := CompressedPayloadKind(frame[1])
	var maxBytes uint32
	switch kind {
	case CompressedKindText:
		maxBytes = MaxCompressedTextBytes
	case CompressedKindBinary:
		maxBytes = MaxCompressedBinaryBytes
	default:
		return 0, nil, ErrInvalidBinaryFrame
	}
	claimed := binary.LittleEndian.Uint32(frame[2:6])
	if claimed > maxBytes {
		return 0, nil, fmt.Errorf("%w: compressed frame claims %d bytes", contracts.ErrMessageTooLarge, claimed)
	}
	gzBytes := frame[CompressedFrameHeaderBytes:]
	if len(gzBytes) == 0 {
		return 0, nil, ErrInvalidBinaryFrame
	}
	if maxRatio > 0 && uint64(claimed) > uint64(len(gzBytes))*uint64(maxRatio) {
		return 0, nil, ErrDecompressionBomb
	}
	gr, err := gzip.NewReader(bytes.NewReader(gzBytes))
	if err != nil {
		return 0, nil, fmt.Errorf("%w: invalid gzip header", ErrInvalidBinaryFrame)
	}
	defer gr.Close()
	gr.Multistream(false)

	// Read one byte past the claim so a lying gzip member fails the length check.
	inflated, err := io.ReadAll(io.LimitReader(gr, int64(claimed)+1))
	if err != nil {
		return 0, nil, fmt.Errorf("%w: gzip inflate failed: %v", ErrInvalidBinaryFrame, err)
	}
	if uint64(len(inflated)) != uint64(claimed) {
		return 0, nil, fmt.Errorf("%w: inflated length %d != claimed %d", ErrInvalidBinaryFrame, len(inflated), claimed)
	}
	if err := gr.Close(); err != nil {
		return 0, nil, fmt.Errorf("%w: invalid gzip trailer", ErrInvalidBinaryFrame)
	}
	return kind, inflated, nil
}

// ChannelOpcode identifies binary-channel control opcodes inside 0x6d frames.
type ChannelOpcode byte

const (
	ChannelOpcodeData  ChannelOpcode = 1
	ChannelOpcodeClose ChannelOpcode = 2
)

// ChannelFrame represents one decoded 0x6d binary channel envelope.
type ChannelFrame struct {
	Opcode  ChannelOpcode
	Channel uint32
	Payload []byte
}

// EncodeChannelFrame encodes a 0x6d binary channel frame (channel 1..2^32-1).
func EncodeChannelFrame(f ChannelFrame) ([]byte, error) {
	if f.Channel == 0 {
		return nil, fmt.Errorf("%w: channel must be >= 1", ErrInvalidBinaryFrame)
	}
	if f.Opcode != ChannelOpcodeData && f.Opcode != ChannelOpcodeClose {
		return nil, fmt.Errorf("%w: invalid channel opcode %d", ErrInvalidBinaryFrame, f.Opcode)
	}
	out := make([]byte, BinaryChannelHeaderBytes+len(f.Payload))
	out[0] = contracts.BinaryTagChannel
	out[1] = BinaryChannelVersion
	out[2] = byte(f.Opcode)
	out[3] = 0
	binary.LittleEndian.PutUint32(out[4:8], f.Channel)
	copy(out[BinaryChannelHeaderBytes:], f.Payload)
	return out, nil
}

// DecodeChannelFrame decodes a 0x6d binary channel frame without copying payload.
func DecodeChannelFrame(bytesIn []byte) (ChannelFrame, bool) {
	if len(bytesIn) < BinaryChannelHeaderBytes ||
		bytesIn[0] != contracts.BinaryTagChannel ||
		bytesIn[1] != BinaryChannelVersion ||
		bytesIn[3] != 0 {
		return ChannelFrame{}, false
	}
	op := ChannelOpcode(bytesIn[2])
	ch := binary.LittleEndian.Uint32(bytesIn[4:8])
	if (op != ChannelOpcodeData && op != ChannelOpcodeClose) || ch == 0 {
		return ChannelFrame{}, false
	}
	return ChannelFrame{
		Opcode:  op,
		Channel: ch,
		Payload: bytesIn[BinaryChannelHeaderBytes:],
	}, true
}

// TerminalStreamOpcode mirrors all 20 upstream TerminalStreamOpcode values.
type TerminalStreamOpcode byte

const (
	TerminalOpcodeOutput              TerminalStreamOpcode = 1
	TerminalOpcodeSnapshotStart       TerminalStreamOpcode = 2
	TerminalOpcodeSnapshotChunk       TerminalStreamOpcode = 3
	TerminalOpcodeSnapshotEnd         TerminalStreamOpcode = 4
	TerminalOpcodeResized             TerminalStreamOpcode = 5
	TerminalOpcodeError               TerminalStreamOpcode = 6
	TerminalOpcodeInput               TerminalStreamOpcode = 7
	TerminalOpcodeResize              TerminalStreamOpcode = 8
	TerminalOpcodeSubscribe           TerminalStreamOpcode = 9
	TerminalOpcodeUnsubscribe         TerminalStreamOpcode = 10
	TerminalOpcodeSnapshotRequest     TerminalStreamOpcode = 11
	TerminalOpcodeMetadata            TerminalStreamOpcode = 12
	TerminalOpcodeAck                 TerminalStreamOpcode = 13
	TerminalOpcodeClaimViewport       TerminalStreamOpcode = 14
	TerminalOpcodeOutputSpan          TerminalStreamOpcode = 15
	TerminalOpcodeSetOutputPaused     TerminalStreamOpcode = 16
	TerminalOpcodeWriteUnavailable    TerminalStreamOpcode = 17
	TerminalOpcodeInputAck            TerminalStreamOpcode = 18
	TerminalOpcodePausedOutputDropped TerminalStreamOpcode = 19
	TerminalOpcodeSetOutputCadence    TerminalStreamOpcode = 20
)

// TerminalStreamFrame mirrors upstream 0x74 terminal stream frames.
type TerminalStreamFrame struct {
	Opcode   TerminalStreamOpcode
	Flags    byte
	StreamID uint32
	Seq      uint64
	Payload  []byte
}

// EncodeTerminalFrame encodes a 0x74 terminal stream frame with a 16-byte header.
func EncodeTerminalFrame(f TerminalStreamFrame) []byte {
	out := make([]byte, TerminalStreamHeaderBytes+len(f.Payload))
	out[0] = contracts.BinaryTagTerminal
	out[1] = TerminalStreamVersion
	out[2] = byte(f.Opcode)
	out[3] = f.Flags
	binary.LittleEndian.PutUint32(out[4:8], f.StreamID)
	binary.LittleEndian.PutUint32(out[8:12], uint32(f.Seq>>32))
	binary.LittleEndian.PutUint32(out[12:16], uint32(f.Seq))
	copy(out[TerminalStreamHeaderBytes:], f.Payload)
	return out
}

// DecodeTerminalFrame decodes a 0x74 terminal stream frame.
func DecodeTerminalFrame(b []byte) (TerminalStreamFrame, bool) {
	if len(b) < TerminalStreamHeaderBytes ||
		b[0] != contracts.BinaryTagTerminal ||
		b[1] != TerminalStreamVersion {
		return TerminalStreamFrame{}, false
	}
	op := TerminalStreamOpcode(b[2])
	if op < TerminalOpcodeOutput || op > TerminalOpcodeSetOutputCadence {
		return TerminalStreamFrame{}, false
	}
	high := uint64(binary.LittleEndian.Uint32(b[8:12]))
	low := uint64(binary.LittleEndian.Uint32(b[12:16]))
	return TerminalStreamFrame{
		Opcode:   op,
		Flags:    b[3],
		StreamID: binary.LittleEndian.Uint32(b[4:8]),
		Seq:      (high << 32) | low,
		Payload:  b[TerminalStreamHeaderBytes:],
	}, true
}

// ReadTerminalStreamID inspects the streamId from a 0x74 header without decoding payload.
func ReadTerminalStreamID(b []byte) (uint32, bool) {
	if len(b) < TerminalStreamHeaderBytes ||
		b[0] != contracts.BinaryTagTerminal ||
		b[1] != TerminalStreamVersion {
		return 0, false
	}
	return binary.LittleEndian.Uint32(b[4:8]), true
}

// ScreencastOpcode mirrors upstream BrowserScreencastOpcode.
type ScreencastOpcode byte

const (
	ScreencastOpcodeFrame          ScreencastOpcode = 1
	ScreencastOpcodeAck            ScreencastOpcode = 2
	ScreencastOpcodeUpdateViewport ScreencastOpcode = 3
)

// ScreencastFormat identifies encoded screencast frame image bytes.
type ScreencastFormat byte

const (
	ScreencastFormatJPEG ScreencastFormat = 1
	ScreencastFormatPNG  ScreencastFormat = 2
)

// ScreencastFrame mirrors upstream 0x62 screencast frames and control packets.
type ScreencastFrame struct {
	Opcode   ScreencastOpcode
	Format   ScreencastFormat
	Seq      uint32
	Metadata map[string]any
	Image    []byte
}

// EncodeScreencastFrame encodes a 0x62 screencast frame or control packet.
func EncodeScreencastFrame(f ScreencastFrame) ([]byte, error) {
	var metaBytes []byte
	if f.Metadata != nil {
		var err error
		metaBytes, err = json.Marshal(f.Metadata)
		if err != nil {
			return nil, err
		}
		if len(metaBytes) > MaxScreencastMetadataBytes {
			return nil, fmt.Errorf("%w: screencast metadata exceeds %d bytes", contracts.ErrMessageTooLarge, MaxScreencastMetadataBytes)
		}
	}
	out := make([]byte, ScreencastHeaderBytes+len(metaBytes)+len(f.Image))
	out[0] = contracts.BinaryTagScreencast
	out[1] = ScreencastVersion
	out[2] = byte(f.Opcode)
	out[3] = byte(f.Format)
	binary.LittleEndian.PutUint32(out[4:8], f.Seq)
	binary.LittleEndian.PutUint32(out[8:12], uint32(len(metaBytes)))
	binary.LittleEndian.PutUint32(out[12:16], 0)
	copy(out[ScreencastHeaderBytes:], metaBytes)
	copy(out[ScreencastHeaderBytes+len(metaBytes):], f.Image)
	return out, nil
}

// DecodeScreencastFrame decodes a 0x62 screencast frame or control packet.
func DecodeScreencastFrame(b []byte) (ScreencastFrame, bool) {
	if len(b) < ScreencastHeaderBytes ||
		b[0] != contracts.BinaryTagScreencast ||
		b[1] != ScreencastVersion ||
		binary.LittleEndian.Uint32(b[12:16]) != 0 {
		return ScreencastFrame{}, false
	}
	op := ScreencastOpcode(b[2])
	if op != ScreencastOpcodeFrame && op != ScreencastOpcodeAck && op != ScreencastOpcodeUpdateViewport {
		return ScreencastFrame{}, false
	}
	metaLen := int(binary.LittleEndian.Uint32(b[8:12]))
	if metaLen > MaxScreencastMetadataBytes || ScreencastHeaderBytes+metaLen > len(b) {
		return ScreencastFrame{}, false
	}
	frame := ScreencastFrame{
		Opcode: op,
		Format: ScreencastFormat(b[3]),
		Seq:    binary.LittleEndian.Uint32(b[4:8]),
	}
	if op == ScreencastOpcodeFrame && frame.Format != ScreencastFormatJPEG && frame.Format != ScreencastFormatPNG {
		return ScreencastFrame{}, false
	}
	if metaLen > 0 {
		var meta map[string]any
		if err := json.Unmarshal(b[ScreencastHeaderBytes:ScreencastHeaderBytes+metaLen], &meta); err != nil {
			return ScreencastFrame{}, false
		}
		frame.Metadata = meta
	}
	if op == ScreencastOpcodeFrame {
		frame.Image = b[ScreencastHeaderBytes+metaLen:]
	}
	return frame, true
}

// EncodeDownloadChunk prefixes a raw file chunk with 0x64 so payloads starting
// with 0x7a are never misclassified as gzip frames.
func EncodeDownloadChunk(chunk []byte) []byte {
	out := make([]byte, 1+len(chunk))
	out[0] = contracts.BinaryTagDownload
	copy(out[1:], chunk)
	return out
}

// DecodeDownloadChunk validates the 0x64 prefix and returns the chunk slice.
func DecodeDownloadChunk(b []byte) ([]byte, bool) {
	if len(b) < 1 || b[0] != contracts.BinaryTagDownload {
		return nil, false
	}
	return b[1:], true
}

// EncodeDownloadAck encodes written byte count as an 8-byte little-endian float64
// matching upstream encodeBrowserDownloadCopyAck.
func EncodeDownloadAck(writtenBytes uint64) []byte {
	var out [downloadAckBytes]byte
	binary.LittleEndian.PutUint64(out[:], math.Float64bits(float64(writtenBytes)))
	return out[:]
}

// DecodeDownloadAck decodes an 8-byte little-endian float64 download ack.
func DecodeDownloadAck(b []byte) (uint64, bool) {
	if len(b) != downloadAckBytes {
		return 0, false
	}
	v := math.Float64frombits(binary.LittleEndian.Uint64(b))
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > (1<<53)-1 || math.Trunc(v) != v {
		return 0, false
	}
	return uint64(v), true
}

// OpenedBinaryChannel represents one multiplexed 0x6d channel bound to a socket.
type OpenedBinaryChannel struct {
	ConnectionID string
	Channel      uint32
	SendBinary   func([]byte) bool
	Release      func()
}

type openChannelEntry struct {
	connectionID string
	onClose      func(connectionID string)
}

// BinaryChannels tracks open 0x6d channels per socket connection (max 256 per socket),
// matching upstream RuntimeBinaryChannels.
type BinaryChannels struct {
	mu       sync.Mutex
	bySocket map[string]map[uint32]*openChannelEntry
}

// NewBinaryChannels constructs an empty BinaryChannels registry.
func NewBinaryChannels() *BinaryChannels {
	return &BinaryChannels{
		bySocket: make(map[string]map[uint32]*openChannelEntry),
	}
}

// Open registers or joins channel on socketConnID. onClose executes strictly outside mu.
func (bc *BinaryChannels) Open(socketConnID string, channel uint32, sendFn func([]byte) bool, onClose func(connID string)) (OpenedBinaryChannel, error) {
	if socketConnID == "" || channel == 0 {
		return OpenedBinaryChannel{}, ErrInvalidBinaryFrame
	}
	bc.mu.Lock()
	channels := bc.bySocket[socketConnID]
	current := channels[channel]
	opener := current == nil
	if opener {
		if len(channels) >= MaxOpenBinaryChannels {
			bc.mu.Unlock()
			return OpenedBinaryChannel{}, ErrTooManyBinaryChannels
		}
		if channels == nil {
			channels = make(map[uint32]*openChannelEntry)
			bc.bySocket[socketConnID] = channels
		}
		current = &openChannelEntry{
			connectionID: fmt.Sprintf("%s#%d", socketConnID, channel),
			onClose:      onClose,
		}
		channels[channel] = current
	}
	entry := current
	bc.mu.Unlock()

	send := func(payload []byte) bool {
		if sendFn == nil || len(payload) > MaxHostChannelPayloadBytes {
			return false
		}
		bc.mu.Lock()
		stillOpen := bc.bySocket[socketConnID][channel] == entry
		bc.mu.Unlock()
		if !stillOpen {
			return false
		}
		frame, err := EncodeChannelFrame(ChannelFrame{
			Opcode:  ChannelOpcodeData,
			Channel: channel,
			Payload: payload,
		})
		if err != nil {
			return false
		}
		return sendFn(frame)
	}
	release := func() {
		if opener {
			bc.Close(socketConnID, channel)
		}
	}
	return OpenedBinaryChannel{
		ConnectionID: entry.connectionID,
		Channel:      channel,
		SendBinary:   send,
		Release:      release,
	}, nil
}

// Route handles a 0x6d frame on a socket that has opened channels.
// Returns true when handled/dropped (so channel frames never leak to socket-level handlers).
func (bc *BinaryChannels) Route(socketConnID string, data []byte, deliver func(channelConnID string, payload []byte)) bool {
	if len(data) == 0 || data[0] != contracts.BinaryTagChannel {
		return false
	}
	bc.mu.Lock()
	channels, usesChannels := bc.bySocket[socketConnID]
	if !usesChannels {
		bc.mu.Unlock()
		return false
	}
	frame, ok := DecodeChannelFrame(data)
	if !ok {
		bc.mu.Unlock()
		return true
	}
	if frame.Opcode == ChannelOpcodeClose {
		entry := channels[frame.Channel]
		delete(channels, frame.Channel)
		bc.mu.Unlock()
		if entry != nil && entry.onClose != nil {
			entry.onClose(entry.connectionID)
		}
		return true
	}
	entry := channels[frame.Channel]
	bc.mu.Unlock()
	if entry != nil && deliver != nil {
		deliver(entry.connectionID, frame.Payload)
	}
	return true
}

// Close closes a single channel and invokes its onClose callback outside mu.
func (bc *BinaryChannels) Close(socketConnID string, channel uint32) {
	bc.mu.Lock()
	channels := bc.bySocket[socketConnID]
	entry := channels[channel]
	if entry != nil {
		delete(channels, channel)
	}
	bc.mu.Unlock()
	if entry != nil && entry.onClose != nil {
		entry.onClose(entry.connectionID)
	}
}

// CloseSocket closes every channel on socketConnID and drops its socket table.
func (bc *BinaryChannels) CloseSocket(socketConnID string) {
	bc.mu.Lock()
	channels := bc.bySocket[socketConnID]
	delete(bc.bySocket, socketConnID)
	bc.mu.Unlock()
	for _, entry := range channels {
		if entry.onClose != nil {
			entry.onClose(entry.connectionID)
		}
	}
}

// BinaryMuxRouter dispatches inbound binary frames across all 5 Protocol v3 prefixes:
// 0x7a (gzip), 0x6d (channels), 0x74 (terminal), 0x62 (screencast), and 0x64 (download).
type BinaryMuxRouter struct {
	mu                 sync.Mutex
	maxRatio           int
	channels           *BinaryChannels
	terminalHandlers   map[string]map[uint32]func(TerminalStreamFrame)
	screencastHandlers map[string]func(ScreencastFrame)
	downloadHandlers   map[string]func([]byte)
	textHandlers       map[string]func([]byte)
	rawHandlers        map[string]func([]byte)
}

// NewBinaryMuxRouter constructs a BinaryMuxRouter with DefaultMaxDecompressionRatio.
func NewBinaryMuxRouter() *BinaryMuxRouter {
	return &BinaryMuxRouter{
		maxRatio:           DefaultMaxDecompressionRatio,
		channels:           NewBinaryChannels(),
		terminalHandlers:   make(map[string]map[uint32]func(TerminalStreamFrame)),
		screencastHandlers: make(map[string]func(ScreencastFrame)),
		downloadHandlers:   make(map[string]func([]byte)),
		textHandlers:       make(map[string]func([]byte)),
		rawHandlers:        make(map[string]func([]byte)),
	}
}

// SetMaxDecompressionRatio updates the gzip inflation ratio limit (<= 0 disables ratio check).
func (r *BinaryMuxRouter) SetMaxDecompressionRatio(ratio int) {
	r.mu.Lock()
	r.maxRatio = ratio
	r.mu.Unlock()
}

// Channels returns the underlying BinaryChannels registry.
func (r *BinaryMuxRouter) Channels() *BinaryChannels {
	return r.channels
}

// RegisterTerminalStream registers a handler for a specific (connID, streamID).
// Conflicts with RegisterRaw on the same connID.
func (r *BinaryMuxRouter) RegisterTerminalStream(connID string, streamID uint32, fn func(TerminalStreamFrame)) (func(), error) {
	if connID == "" || fn == nil {
		return func() {}, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, hasRaw := r.rawHandlers[connID]; hasRaw {
		return nil, ErrBinaryHandlerModeConflict
	}
	streams := r.terminalHandlers[connID]
	if streams == nil {
		streams = make(map[uint32]func(TerminalStreamFrame))
		r.terminalHandlers[connID] = streams
	}
	streams[streamID] = fn
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if cur := r.terminalHandlers[connID]; cur != nil {
			delete(cur, streamID)
			if len(cur) == 0 {
				delete(r.terminalHandlers, connID)
			}
		}
	}, nil
}

// RegisterRaw registers a raw binary message handler on connID.
// Conflicts with RegisterTerminalStream on the same connID.
func (r *BinaryMuxRouter) RegisterRaw(connID string, fn func([]byte)) (func(), error) {
	if connID == "" || fn == nil {
		return func() {}, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, hasRaw := r.rawHandlers[connID]; hasRaw {
		return nil, ErrBinaryHandlerModeConflict
	}
	if _, hasTerm := r.terminalHandlers[connID]; hasTerm {
		return nil, ErrBinaryHandlerModeConflict
	}
	r.rawHandlers[connID] = fn
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.rawHandlers, connID)
	}, nil
}

// RegisterScreencast registers a 0x62 screencast frame handler on connID.
func (r *BinaryMuxRouter) RegisterScreencast(connID string, fn func(ScreencastFrame)) (func(), error) {
	if connID == "" || fn == nil {
		return func() {}, nil
	}
	r.mu.Lock()
	r.screencastHandlers[connID] = fn
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.screencastHandlers, connID)
		r.mu.Unlock()
	}, nil
}

// RegisterDownload registers a 0x64 download chunk handler on connID.
func (r *BinaryMuxRouter) RegisterDownload(connID string, fn func([]byte)) (func(), error) {
	if connID == "" || fn == nil {
		return func() {}, nil
	}
	r.mu.Lock()
	r.downloadHandlers[connID] = fn
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.downloadHandlers, connID)
		r.mu.Unlock()
	}, nil
}

// RegisterText registers a handler for inflated 0x7a CompressedKindText JSON-RPC
// frames on connID without conflicting with terminal/screencast/download handlers.
// When a raw handler is also registered on connID, the raw handler takes precedence.
func (r *BinaryMuxRouter) RegisterText(connID string, fn func([]byte)) (func(), error) {
	if connID == "" || fn == nil {
		return func() {}, nil
	}
	r.mu.Lock()
	r.textHandlers[connID] = fn
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.textHandlers, connID)
		r.mu.Unlock()
	}, nil
}

// DeleteConnection removes all handlers and closes all channels for connID.
func (r *BinaryMuxRouter) DeleteConnection(connID string) {
	r.channels.CloseSocket(connID)
	r.mu.Lock()
	delete(r.terminalHandlers, connID)
	delete(r.screencastHandlers, connID)
	delete(r.downloadHandlers, connID)
	delete(r.textHandlers, connID)
	delete(r.rawHandlers, connID)
	r.mu.Unlock()
}

// Dispatch routes a single binary message according to its leading multiplex prefix.
func (r *BinaryMuxRouter) Dispatch(connID string, data []byte) error {
	return r.dispatchDepth(connID, data, 0)
}

func (r *BinaryMuxRouter) dispatchDepth(connID string, data []byte, depth int) error {
	if connID == "" || len(data) == 0 {
		return ErrInvalidBinaryFrame
	}
	switch data[0] {
	case contracts.BinaryTagGzip: // 0x7a
		if depth > 0 {
			return ErrNestedCompressedFrame
		}
		r.mu.Lock()
		maxRatio := r.maxRatio
		r.mu.Unlock()
		kind, inflated, err := DecodeCompressedFrame(data, maxRatio)
		if err != nil {
			return err
		}
		if kind == CompressedKindBinary {
			return r.dispatchDepth(connID, inflated, depth+1)
		}
		// Inflated text frame: prefer raw handler, otherwise deliver to text handler.
		r.mu.Lock()
		rawFn := r.rawHandlers[connID]
		textFn := r.textHandlers[connID]
		r.mu.Unlock()
		if rawFn != nil {
			rawFn(inflated)
		} else if textFn != nil {
			textFn(inflated)
		}
		return nil

	case contracts.BinaryTagChannel: // 0x6d
		var dispatchErr error
		routed := r.channels.Route(connID, data, func(channelConnID string, payload []byte) {
			dispatchErr = r.dispatchDepth(channelConnID, payload, depth)
		})
		if routed {
			return dispatchErr
		}
		r.mu.Lock()
		rawFn := r.rawHandlers[connID]
		r.mu.Unlock()
		if rawFn != nil {
			rawFn(data)
			return nil
		}
		return ErrInvalidBinaryFrame

	case contracts.BinaryTagTerminal: // 0x74
		r.mu.Lock()
		rawFn := r.rawHandlers[connID]
		var termFn func(TerminalStreamFrame)
		frame, ok := DecodeTerminalFrame(data)
		if ok {
			termFn = r.terminalHandlers[connID][frame.StreamID]
		}
		r.mu.Unlock()
		if rawFn != nil {
			rawFn(data)
			return nil
		}
		if !ok {
			return ErrInvalidBinaryFrame
		}
		if termFn != nil {
			termFn(frame)
		}
		return nil

	case contracts.BinaryTagScreencast: // 0x62
		r.mu.Lock()
		rawFn := r.rawHandlers[connID]
		scFn := r.screencastHandlers[connID]
		r.mu.Unlock()
		if rawFn != nil {
			rawFn(data)
			return nil
		}
		frame, ok := DecodeScreencastFrame(data)
		if !ok {
			return ErrInvalidBinaryFrame
		}
		if scFn != nil {
			scFn(frame)
		}
		return nil

	case contracts.BinaryTagDownload: // 0x64
		r.mu.Lock()
		rawFn := r.rawHandlers[connID]
		dlFn := r.downloadHandlers[connID]
		r.mu.Unlock()
		if rawFn != nil {
			rawFn(data)
			return nil
		}
		chunk, ok := DecodeDownloadChunk(data)
		if !ok {
			return ErrInvalidBinaryFrame
		}
		if dlFn != nil {
			dlFn(chunk)
		}
		return nil

	default:
		r.mu.Lock()
		rawFn := r.rawHandlers[connID]
		r.mu.Unlock()
		if rawFn != nil {
			rawFn(data)
			return nil
		}
		return fmt.Errorf("%w: 0x%02x", ErrUnknownBinaryPrefix, data[0])
	}
}
