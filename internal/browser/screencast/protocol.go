// Package screencast implements Option-C (<webview>-free) CDP screencast
// streaming, fenced input proxying, native Chrome companion windows, browser
// password/extension facades, emulator AVCC streaming, and the Linux AT-SPI
// computer-use bridge.
//
// All browser pool slots, Computer-Use lease fencing, HumanTakeover revocation,
// per-page execMu serialization, JS dialog command-queue clearing, authority
// epoch/generation fencing, and partition retirement are delegated strictly to
// internal/browser/pool (T-07).
package screencast

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
)

// Binary channel 0x62 wire constants matching upstream
// src/shared/browser/screencast/browser-screencast-protocol.ts.
const (
	ScreencastKind             byte = 0x62
	ScreencastVersion          byte = 1
	ScreencastHeaderBytes           = 16
	MaxScreencastMetadataBytes      = 64 * 1024
	MaxMetadataStructTokens         = 512
	MaxMetadataNestingDepth         = 8
)

// ScreencastOpcode identifies the message type in header byte 2.
type ScreencastOpcode byte

const (
	OpcodeFrame          ScreencastOpcode = 1
	OpcodeAck            ScreencastOpcode = 2
	OpcodeUpdateViewport ScreencastOpcode = 3
)

// ScreencastFormat identifies the encoded image payload format in header byte 3.
type ScreencastFormat string

const (
	FormatJPEG ScreencastFormat = "jpeg"
	FormatPNG  ScreencastFormat = "png"
)

func formatToByte(f ScreencastFormat) (byte, error) {
	switch f {
	case FormatJPEG:
		return 1, nil
	case FormatPNG:
		return 2, nil
	default:
		return 0, fmt.Errorf("screencast: unsupported image format %q", f)
	}
}

func byteToFormat(b byte) (ScreencastFormat, bool) {
	switch b {
	case 1:
		return FormatJPEG, true
	case 2:
		return FormatPNG, true
	default:
		return "", false
	}
}

// FrameMetadata matches BrowserScreencastFrameMetadata in upstream protocol.
type FrameMetadata struct {
	OffsetTop       *float64 `json:"offsetTop,omitempty"`
	PageScaleFactor *float64 `json:"pageScaleFactor,omitempty"`
	DeviceWidth     *float64 `json:"deviceWidth,omitempty"`
	DeviceHeight    *float64 `json:"deviceHeight,omitempty"`
	ImageWidth      *float64 `json:"imageWidth,omitempty"`
	ImageHeight     *float64 `json:"imageHeight,omitempty"`
	ScrollOffsetX   *float64 `json:"scrollOffsetX,omitempty"`
	ScrollOffsetY   *float64 `json:"scrollOffsetY,omitempty"`
	Timestamp       *float64 `json:"timestamp,omitempty"`
	ZoomFactor      *float64 `json:"zoomFactor,omitempty"`
	CleanMark       *float64 `json:"cleanMark,omitempty"`
}

func floatPtr(v float64) *float64 {
	return &v
}

// Clone returns a deep copy of m with independent pointer fields.
func (m FrameMetadata) Clone() FrameMetadata {
	out := FrameMetadata{}
	cp := func(p *float64) *float64 {
		if p == nil {
			return nil
		}
		v := *p
		return &v
	}
	out.OffsetTop = cp(m.OffsetTop)
	out.PageScaleFactor = cp(m.PageScaleFactor)
	out.DeviceWidth = cp(m.DeviceWidth)
	out.DeviceHeight = cp(m.DeviceHeight)
	out.ImageWidth = cp(m.ImageWidth)
	out.ImageHeight = cp(m.ImageHeight)
	out.ScrollOffsetX = cp(m.ScrollOffsetX)
	out.ScrollOffsetY = cp(m.ScrollOffsetY)
	out.Timestamp = cp(m.Timestamp)
	out.ZoomFactor = cp(m.ZoomFactor)
	out.CleanMark = cp(m.CleanMark)
	return out
}

// ViewportUpdate matches BrowserScreencastViewportUpdate in upstream protocol.
type ViewportUpdate struct {
	ViewportWidth     *float64 `json:"viewportWidth,omitempty"`
	ViewportHeight    *float64 `json:"viewportHeight,omitempty"`
	DeviceScaleFactor *float64 `json:"deviceScaleFactor,omitempty"`
	Mobile            *bool    `json:"mobile,omitempty"`
	MaxWidth          *float64 `json:"maxWidth,omitempty"`
	MaxHeight         *float64 `json:"maxHeight,omitempty"`
	RequestID         *int64   `json:"requestId,omitempty"`
}

// ControlMessage represents a decoded Ack or UpdateViewport message.
type ControlMessage struct {
	Opcode   ScreencastOpcode
	Seq      uint32
	Viewport ViewportUpdate
}

// Frame represents a decoded binary channel 0x62 Frame message.
type Frame struct {
	Opcode   ScreencastOpcode
	Seq      uint32
	Format   ScreencastFormat
	Metadata FrameMetadata
	Image    []byte
}

// Protocol errors returned by frame/control codecs.
var (
	ErrInvalidHeader      = errors.New("screencast: invalid binary header")
	ErrMetadataTooLarge   = errors.New("screencast: metadata exceeds 64 KiB limit")
	ErrMetadataComplexity = errors.New("screencast: metadata exceeds JSON structure limits")
	ErrInvalidMetadata    = errors.New("screencast: invalid metadata JSON")
)

// assertJSONStructureLimits mirrors assertJsonTextStructureWithinLimits.
func assertJSONStructureLimits(data []byte) error {
	if len(data) > MaxScreencastMetadataBytes {
		return ErrMetadataTooLarge
	}
	depth := 0
	tokens := 0
	inString := false
	escaped := false
	for _, b := range data {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if b == '\\' {
				escaped = true
			} else if b == '"' {
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			tokens++
			if depth > MaxMetadataNestingDepth || tokens > MaxMetadataStructTokens {
				return ErrMetadataComplexity
			}
		case '}', ']':
			depth--
			tokens++
			if depth < 0 || tokens > MaxMetadataStructTokens {
				return ErrMetadataComplexity
			}
		case ',', ':':
			tokens++
			if tokens > MaxMetadataStructTokens {
				return ErrMetadataComplexity
			}
		}
	}
	if inString || depth != 0 {
		return ErrInvalidMetadata
	}
	return nil
}

func decodeJSONObject(data []byte) (map[string]any, error) {
	if err := assertJSONStructureLimits(data); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, ErrInvalidMetadata
	}
	// Reject trailing non-whitespace tokens.
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, ErrInvalidMetadata
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, ErrInvalidMetadata
	}
	return obj, nil
}

func readFiniteFloat(obj map[string]any, key string) *float64 {
	v, ok := obj[key]
	if !ok {
		return nil
	}
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil
		}
		return &f
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return nil
		}
		return &n
	default:
		return nil
	}
}

// EncodeFrame serializes a Frame using the exact 16-byte LE header on channel 0x62.
func EncodeFrame(f Frame) ([]byte, error) {
	fmtByte, err := formatToByte(f.Format)
	if err != nil {
		return nil, err
	}
	meta, err := json.Marshal(f.Metadata)
	if err != nil {
		return nil, err
	}
	if len(meta) > MaxScreencastMetadataBytes {
		return nil, ErrMetadataTooLarge
	}
	out := make([]byte, ScreencastHeaderBytes+len(meta)+len(f.Image))
	out[0] = ScreencastKind
	out[1] = ScreencastVersion
	out[2] = byte(OpcodeFrame)
	out[3] = fmtByte
	binary.LittleEndian.PutUint32(out[4:8], f.Seq)
	binary.LittleEndian.PutUint32(out[8:12], uint32(len(meta)))
	binary.LittleEndian.PutUint32(out[12:16], 0)
	copy(out[ScreencastHeaderBytes:], meta)
	copy(out[ScreencastHeaderBytes+len(meta):], f.Image)
	return out, nil
}

// DecodeFrame decodes a binary channel 0x62 Frame message.
func DecodeFrame(data []byte) (Frame, error) {
	if len(data) < ScreencastHeaderBytes {
		return Frame{}, ErrInvalidHeader
	}
	if data[0] != ScreencastKind || data[1] != ScreencastVersion {
		return Frame{}, ErrInvalidHeader
	}
	if ScreencastOpcode(data[2]) != OpcodeFrame {
		return Frame{}, ErrInvalidHeader
	}
	format, ok := byteToFormat(data[3])
	if !ok {
		return Frame{}, ErrInvalidHeader
	}
	if binary.LittleEndian.Uint32(data[12:16]) != 0 {
		return Frame{}, ErrInvalidHeader
	}
	seq := binary.LittleEndian.Uint32(data[4:8])
	metaLen := binary.LittleEndian.Uint32(data[8:12])
	if metaLen > MaxScreencastMetadataBytes {
		return Frame{}, ErrMetadataTooLarge
	}
	imageStart := ScreencastHeaderBytes + int(metaLen)
	if imageStart > len(data) {
		return Frame{}, ErrInvalidHeader
	}
	obj, err := decodeJSONObject(data[ScreencastHeaderBytes:imageStart])
	if err != nil {
		return Frame{}, err
	}
	meta := FrameMetadata{
		OffsetTop:       readFiniteFloat(obj, "offsetTop"),
		PageScaleFactor: readFiniteFloat(obj, "pageScaleFactor"),
		DeviceWidth:     readFiniteFloat(obj, "deviceWidth"),
		DeviceHeight:    readFiniteFloat(obj, "deviceHeight"),
		ImageWidth:      readFiniteFloat(obj, "imageWidth"),
		ImageHeight:     readFiniteFloat(obj, "imageHeight"),
		ScrollOffsetX:   readFiniteFloat(obj, "scrollOffsetX"),
		ScrollOffsetY:   readFiniteFloat(obj, "scrollOffsetY"),
		Timestamp:       readFiniteFloat(obj, "timestamp"),
		ZoomFactor:      readFiniteFloat(obj, "zoomFactor"),
		CleanMark:       readFiniteFloat(obj, "cleanMark"),
	}
	img := make([]byte, len(data)-imageStart)
	copy(img, data[imageStart:])
	return Frame{
		Opcode:   OpcodeFrame,
		Seq:      seq,
		Format:   format,
		Metadata: meta,
		Image:    img,
	}, nil
}

// ReadFrameSeq reads seq from an encoded frame header without decoding JSON metadata.
func ReadFrameSeq(data []byte) (uint32, bool) {
	if len(data) < ScreencastHeaderBytes {
		return 0, false
	}
	return binary.LittleEndian.Uint32(data[4:8]), true
}

// IsFrameBytes performs the cheap 3-byte header check used for relay backpressure.
func IsFrameBytes(data []byte) bool {
	return len(data) >= ScreencastHeaderBytes &&
		data[0] == ScreencastKind &&
		data[1] == ScreencastVersion &&
		ScreencastOpcode(data[2]) == OpcodeFrame
}

// EncodeAck encodes an Ack control message for seq.
func EncodeAck(seq uint32) []byte {
	out := make([]byte, ScreencastHeaderBytes)
	out[0] = ScreencastKind
	out[1] = ScreencastVersion
	out[2] = byte(OpcodeAck)
	out[3] = 0
	binary.LittleEndian.PutUint32(out[4:8], seq)
	binary.LittleEndian.PutUint32(out[8:12], 0)
	binary.LittleEndian.PutUint32(out[12:16], 0)
	return out
}

// EncodeUpdateViewport encodes an UpdateViewport control message.
func EncodeUpdateViewport(v ViewportUpdate) ([]byte, error) {
	meta, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(meta) > MaxScreencastMetadataBytes {
		return nil, ErrMetadataTooLarge
	}
	out := make([]byte, ScreencastHeaderBytes+len(meta))
	out[0] = ScreencastKind
	out[1] = ScreencastVersion
	out[2] = byte(OpcodeUpdateViewport)
	out[3] = 0
	binary.LittleEndian.PutUint32(out[4:8], 0)
	binary.LittleEndian.PutUint32(out[8:12], uint32(len(meta)))
	binary.LittleEndian.PutUint32(out[12:16], 0)
	copy(out[ScreencastHeaderBytes:], meta)
	return out, nil
}

// DecodeControlMessage decodes an Ack or UpdateViewport control message.
func DecodeControlMessage(data []byte) (ControlMessage, error) {
	if len(data) < ScreencastHeaderBytes {
		return ControlMessage{}, ErrInvalidHeader
	}
	if data[0] != ScreencastKind || data[1] != ScreencastVersion {
		return ControlMessage{}, ErrInvalidHeader
	}
	if binary.LittleEndian.Uint32(data[12:16]) != 0 {
		return ControlMessage{}, ErrInvalidHeader
	}
	opcode := ScreencastOpcode(data[2])
	switch opcode {
	case OpcodeAck:
		metaLen := binary.LittleEndian.Uint32(data[8:12])
		if metaLen != 0 || len(data) != ScreencastHeaderBytes {
			return ControlMessage{}, ErrInvalidHeader
		}
		return ControlMessage{
			Opcode: OpcodeAck,
			Seq:    binary.LittleEndian.Uint32(data[4:8]),
		}, nil
	case OpcodeUpdateViewport:
		metaLen := binary.LittleEndian.Uint32(data[8:12])
		if metaLen > MaxScreencastMetadataBytes || ScreencastHeaderBytes+int(metaLen) != len(data) {
			return ControlMessage{}, ErrInvalidHeader
		}
		obj, err := decodeJSONObject(data[ScreencastHeaderBytes:])
		if err != nil {
			return ControlMessage{}, err
		}
		vp := ViewportUpdate{
			ViewportWidth:     readFiniteFloat(obj, "viewportWidth"),
			ViewportHeight:    readFiniteFloat(obj, "viewportHeight"),
			DeviceScaleFactor: readFiniteFloat(obj, "deviceScaleFactor"),
			MaxWidth:          readFiniteFloat(obj, "maxWidth"),
			MaxHeight:         readFiniteFloat(obj, "maxHeight"),
		}
		if m, ok := obj["mobile"].(bool); ok {
			vp.Mobile = &m
		}
		if reqF := readFiniteFloat(obj, "requestId"); reqF != nil && *reqF > 0 && math.Trunc(*reqF) == *reqF {
			id := int64(*reqF)
			vp.RequestID = &id
		}
		return ControlMessage{
			Opcode:   OpcodeUpdateViewport,
			Viewport: vp,
		}, nil
	default:
		return ControlMessage{}, ErrInvalidHeader
	}
}
