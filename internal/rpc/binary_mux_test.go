package rpc_test

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestBinaryMuxAllFivePrefixes(t *testing.T) {
	router := rpc.NewBinaryMuxRouter()
	var (
		mu          sync.Mutex
		gotTerminal []rpc.TerminalStreamFrame
		gotScreen   []rpc.ScreencastFrame
		gotDownload [][]byte
		gotClosed   bool
	)

	if _, err := router.RegisterTerminalStream("conn-1", 42, func(f rpc.TerminalStreamFrame) {
		mu.Lock()
		gotTerminal = append(gotTerminal, f)
		mu.Unlock()
	}); err != nil {
		t.Fatalf("RegisterTerminalStream: %v", err)
	}
	if _, err := router.RegisterScreencast("conn-1", func(f rpc.ScreencastFrame) {
		mu.Lock()
		gotScreen = append(gotScreen, f)
		mu.Unlock()
	}); err != nil {
		t.Fatalf("RegisterScreencast: %v", err)
	}
	if _, err := router.RegisterDownload("conn-1", func(chunk []byte) {
		mu.Lock()
		gotDownload = append(gotDownload, bytes.Clone(chunk))
		mu.Unlock()
	}); err != nil {
		t.Fatalf("RegisterDownload: %v", err)
	}

	// 1. 0x74 terminal stream frame.
	termBytes := rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode:   rpc.TerminalOpcodeOutput,
		StreamID: 42,
		Seq:      0x0102030405,
		Payload:  []byte("ls -la\n"),
	})
	if termBytes[0] != contracts.BinaryTagTerminal {
		t.Fatalf("expected 0x74 prefix, got 0x%02x", termBytes[0])
	}
	if err := router.Dispatch("conn-1", termBytes); err != nil {
		t.Fatalf("Dispatch terminal: %v", err)
	}

	// 2. 0x62 screencast frame.
	scBytes, err := rpc.EncodeScreencastFrame(rpc.ScreencastFrame{
		Opcode:   rpc.ScreencastOpcodeFrame,
		Format:   rpc.ScreencastFormatJPEG,
		Seq:      7,
		Metadata: map[string]any{"deviceWidth": 1280, "deviceHeight": 720},
		Image:    []byte{0xff, 0xd8, 0xff, 0xe0},
	})
	if err != nil {
		t.Fatalf("EncodeScreencastFrame: %v", err)
	}
	if scBytes[0] != contracts.BinaryTagScreencast {
		t.Fatalf("expected 0x62 prefix, got 0x%02x", scBytes[0])
	}
	if err := router.Dispatch("conn-1", scBytes); err != nil {
		t.Fatalf("Dispatch screencast: %v", err)
	}

	// 3. 0x64 download chunk (even when payload begins with 0x7a!).
	dlPayload := []byte{0x7a, 0x01, 0xde, 0xad, 0xbe, 0xef}
	dlBytes := rpc.EncodeDownloadChunk(dlPayload)
	if dlBytes[0] != contracts.BinaryTagDownload {
		t.Fatalf("expected 0x64 prefix, got 0x%02x", dlBytes[0])
	}
	if err := router.Dispatch("conn-1", dlBytes); err != nil {
		t.Fatalf("Dispatch download: %v", err)
	}
	ack := rpc.EncodeDownloadAck(262144)
	if gotAck, ok := rpc.DecodeDownloadAck(ack); !ok || gotAck != 262144 {
		t.Fatalf("download ack round-trip failed: got=%d ok=%v", gotAck, ok)
	}

	// 4. 0x7a gzip-compressed terminal frame.
	bigTerm := rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode:   rpc.TerminalOpcodeOutput,
		StreamID: 42,
		Seq:      99,
		Payload:  bytes.Repeat([]byte("hello world "), 200),
	})
	gzFrame, err := rpc.EncodeCompressedFrame(rpc.CompressedKindBinary, bigTerm)
	if err != nil {
		t.Fatalf("EncodeCompressedFrame: %v", err)
	}
	if gzFrame[0] != contracts.BinaryTagGzip {
		t.Fatalf("expected 0x7a prefix, got 0x%02x", gzFrame[0])
	}
	if err := router.Dispatch("conn-1", gzFrame); err != nil {
		t.Fatalf("Dispatch gzip terminal: %v", err)
	}

	// 5. 0x6d binary channel Data + Close.
	ch := router.Channels()
	opened, err := ch.Open("conn-1", 9, func(b []byte) bool { return true }, func(connID string) {
		mu.Lock()
		gotClosed = (connID == "conn-1#9")
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("Channels.Open: %v", err)
	}
	if _, err := router.RegisterTerminalStream(opened.ConnectionID, 1, func(f rpc.TerminalStreamFrame) {
		mu.Lock()
		gotTerminal = append(gotTerminal, f)
		mu.Unlock()
	}); err != nil {
		t.Fatalf("RegisterTerminalStream on channel: %v", err)
	}
	chData, err := rpc.EncodeChannelFrame(rpc.ChannelFrame{
		Opcode:  rpc.ChannelOpcodeData,
		Channel: 9,
		Payload: rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
			Opcode:   rpc.TerminalOpcodeInput,
			StreamID: 1,
			Seq:      1,
			Payload:  []byte("pwd\n"),
		}),
	})
	if err != nil {
		t.Fatalf("EncodeChannelFrame data: %v", err)
	}
	if chData[0] != contracts.BinaryTagChannel {
		t.Fatalf("expected 0x6d prefix, got 0x%02x", chData[0])
	}
	if err := router.Dispatch("conn-1", chData); err != nil {
		t.Fatalf("Dispatch channel data: %v", err)
	}
	chClose, err := rpc.EncodeChannelFrame(rpc.ChannelFrame{
		Opcode:  rpc.ChannelOpcodeClose,
		Channel: 9,
	})
	if err != nil {
		t.Fatalf("EncodeChannelFrame close: %v", err)
	}
	if err := router.Dispatch("conn-1", chClose); err != nil {
		t.Fatalf("Dispatch channel close: %v", err)
	}

	// Verify all deliveries.
	mu.Lock()
	defer mu.Unlock()
	if len(gotTerminal) != 3 {
		t.Fatalf("expected 3 terminal frames (direct, gzip, channel), got %d", len(gotTerminal))
	}
	if gotTerminal[0].Seq != 0x0102030405 || string(gotTerminal[0].Payload) != "ls -la\n" {
		t.Fatalf("terminal[0] mismatch: %+v", gotTerminal[0])
	}
	if gotTerminal[1].Seq != 99 || len(gotTerminal[1].Payload) != 2400 {
		t.Fatalf("terminal[1] mismatch: seq=%d len=%d", gotTerminal[1].Seq, len(gotTerminal[1].Payload))
	}
	if gotTerminal[2].Opcode != rpc.TerminalOpcodeInput || string(gotTerminal[2].Payload) != "pwd\n" {
		t.Fatalf("terminal[2] mismatch: %+v", gotTerminal[2])
	}
	if len(gotScreen) != 1 || gotScreen[0].Format != rpc.ScreencastFormatJPEG || gotScreen[0].Seq != 7 {
		t.Fatalf("screencast mismatch: %+v", gotScreen)
	}
	if len(gotDownload) != 1 || !bytes.Equal(gotDownload[0], dlPayload) {
		t.Fatalf("download mismatch: %x", gotDownload)
	}
	if !gotClosed {
		t.Fatalf("expected channel close callback to run for conn-1#9")
	}

	// Unknown prefix fails closed.
	if err := router.Dispatch("conn-1", []byte{0x99, 0x00}); !errors.Is(err, rpc.ErrUnknownBinaryPrefix) {
		t.Fatalf("expected ErrUnknownBinaryPrefix, got %v", err)
	}
}

func TestBinaryMuxGzipBombsAndBoundsRejected(t *testing.T) {
	// Construct a frame claiming > MaxCompressedTextBytes.
	oversizedClaim := make([]byte, rpc.CompressedFrameHeaderBytes+8)
	oversizedClaim[0] = contracts.BinaryTagGzip
	oversizedClaim[1] = byte(rpc.CompressedKindText)
	binary.LittleEndian.PutUint32(oversizedClaim[2:6], uint32(rpc.MaxCompressedTextBytes+1))
	if _, _, err := rpc.DecodeCompressedFrame(oversizedClaim, rpc.DefaultMaxDecompressionRatio); !errors.Is(err, contracts.ErrMessageTooLarge) {
		t.Fatalf("expected ErrMessageTooLarge on oversized claim, got %v", err)
	}

	// Construct a real gzip bomb (512 KiB of zeros compresses to ~550 bytes -> ratio > 900).
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	zeros := make([]byte, 512*1024)
	if _, err := gw.Write(zeros); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	bomb := make([]byte, rpc.CompressedFrameHeaderBytes+buf.Len())
	bomb[0] = contracts.BinaryTagGzip
	bomb[1] = byte(rpc.CompressedKindBinary)
	binary.LittleEndian.PutUint32(bomb[2:6], uint32(len(zeros)))
	copy(bomb[rpc.CompressedFrameHeaderBytes:], buf.Bytes())
	if _, _, err := rpc.DecodeCompressedFrame(bomb, rpc.DefaultMaxDecompressionRatio); !errors.Is(err, rpc.ErrDecompressionBomb) {
		t.Fatalf("expected ErrDecompressionBomb on high-ratio gzip, got %v", err)
	}

	// Mismatched claimed length (actual payload larger than claimed).
	var buf2 bytes.Buffer
	gw2 := gzip.NewWriter(&buf2)
	_, _ = gw2.Write(bytes.Repeat([]byte("abc"), 100))
	_ = gw2.Close()
	lying := make([]byte, rpc.CompressedFrameHeaderBytes+buf2.Len())
	lying[0] = contracts.BinaryTagGzip
	lying[1] = byte(rpc.CompressedKindText)
	binary.LittleEndian.PutUint32(lying[2:6], 100) // lies: actual is 300
	copy(lying[rpc.CompressedFrameHeaderBytes:], buf2.Bytes())
	if _, _, err := rpc.DecodeCompressedFrame(lying, 0); err == nil {
		t.Fatalf("expected length mismatch error for lying gzip frame")
	}
}

func TestBinaryMuxModeConflictAndChannelCap(t *testing.T) {
	router := rpc.NewBinaryMuxRouter()
	if _, err := router.RegisterRaw("c1", func([]byte) {}); err != nil {
		t.Fatalf("RegisterRaw: %v", err)
	}
	if _, err := router.RegisterTerminalStream("c1", 1, func(rpc.TerminalStreamFrame) {}); !errors.Is(err, rpc.ErrBinaryHandlerModeConflict) {
		t.Fatalf("expected ErrBinaryHandlerModeConflict, got %v", err)
	}

	ch := router.Channels()
	for i := uint32(1); i <= rpc.MaxOpenBinaryChannels; i++ {
		if _, err := ch.Open("c-cap", i, nil, nil); err != nil {
			t.Fatalf("open channel %d: %v", i, err)
		}
	}
	if _, err := ch.Open("c-cap", rpc.MaxOpenBinaryChannels+1, nil, nil); !errors.Is(err, rpc.ErrTooManyBinaryChannels) {
		t.Fatalf("expected ErrTooManyBinaryChannels, got %v", err)
	}
	ch.CloseSocket("c-cap")
}
