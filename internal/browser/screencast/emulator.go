package screencast

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// Constants matching upstream emulator/avcc-frame-parser.ts and avcc-frame-stream.ts.
const (
	AvccDescriptionTag byte   = 1
	AvccKeyFrameTag    byte   = 2
	AvccDeltaTag       byte   = 3
	AvccSeedTag        byte   = 4
	MaxAvccPacketBytes uint32 = 32 * 1024 * 1024

	// StallMs matches upstream STALL_MS = 3_000 (3 seconds).
	StallMs = 3_000
)

// ErrAvccStalled is reported when an active AVCC stream goes silent past StallMs.
var ErrAvccStalled = errors.New("Simulator video stream stalled.")

// AvccFrame is a decoded AVCC/H.264 access unit or avcC description packet.
type AvccFrame struct {
	Config   bool
	KeyFrame bool
	Bytes    []byte
}

// AvccFrameParser parses the serve-sim /stream.avcc wire format:
// u32 BE length (tag + payload), followed by 1-byte tag (1..4) and payload.
// Seed frames (tag 4, connect-time JPEG preview) are skipped for the decoder.
type AvccFrameParser struct {
	onFrame     func(AvccFrame)
	header      [5]byte
	headerUsed  int
	payload     []byte
	payloadUsed int
	tag         byte
}

// NewAvccFrameParser creates an incremental AVCC stream parser.
func NewAvccFrameParser(onFrame func(AvccFrame)) *AvccFrameParser {
	return &AvccFrameParser{onFrame: onFrame}
}

// Push feeds an arbitrary chunk of wire bytes into the parser.
func (p *AvccFrameParser) Push(chunk []byte) error {
	offset := 0
	for offset < len(chunk) {
		if p.payload == nil {
			take := len(p.header) - p.headerUsed
			if rem := len(chunk) - offset; rem < take {
				take = rem
			}
			copy(p.header[p.headerUsed:], chunk[offset:offset+take])
			p.headerUsed += take
			offset += take
			if p.headerUsed < len(p.header) {
				return nil
			}
			length := binary.BigEndian.Uint32(p.header[0:4])
			p.tag = p.header[4]
			if length < 2 || length > MaxAvccPacketBytes || p.tag < AvccDescriptionTag || p.tag > AvccSeedTag {
				return fmt.Errorf("Invalid simulator video packet (length %d, tag %d).", length, p.tag)
			}
			p.payload = make([]byte, length-1)
			p.payloadUsed = 0
			p.headerUsed = 0
		}
		take := len(p.payload) - p.payloadUsed
		if rem := len(chunk) - offset; rem < take {
			take = rem
		}
		copy(p.payload[p.payloadUsed:], chunk[offset:offset+take])
		p.payloadUsed += take
		offset += take
		if p.payloadUsed < len(p.payload) {
			return nil
		}
		frameBytes := p.payload
		tag := p.tag
		p.payload = nil
		p.payloadUsed = 0
		if tag != AvccSeedTag && p.onFrame != nil {
			p.onFrame(AvccFrame{
				Config:   tag == AvccDescriptionTag,
				KeyFrame: tag == AvccKeyFrameTag,
				Bytes:    frameBytes,
			})
		}
	}
	return nil
}

// EncodeAvccPacket builds a single wire packet (useful for tests & muxers).
func EncodeAvccPacket(tag byte, payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(out[0:4], uint32(1+len(payload)))
	out[4] = tag
	copy(out[5:], payload)
	return out
}

// AvccStreamCallbacks receives decoded frames and terminal stream errors.
type AvccStreamCallbacks struct {
	OnFrame func(AvccFrame)
	OnError func(err error)
}

// AvccFrameStream streams AVCC/H.264 packets from an HTTP/HTTPS endpoint with
// the upstream 3 000 ms stall watchdog (first-frame wait is exempt until data arrives).
type AvccFrameStream struct {
	streamURL string
	callbacks AvccStreamCallbacks
	stall     time.Duration
	client    *http.Client

	mu      sync.Mutex
	stopped bool
	cancel  context.CancelFunc
	done    chan struct{}
}

// NewAvccFrameStream creates an AvccFrameStream using the default StallMs = 3000 watchdog.
func NewAvccFrameStream(streamURL string, callbacks AvccStreamCallbacks, stallMs int) *AvccFrameStream {
	if stallMs <= 0 {
		stallMs = StallMs
	}
	return &AvccFrameStream{
		streamURL: streamURL,
		callbacks: callbacks,
		stall:     time.Duration(stallMs) * time.Millisecond,
		client:    &http.Client{},
	}
}

// StallDuration returns the configured stall timeout.
func (s *AvccFrameStream) StallDuration() time.Duration {
	return s.stall
}

// Start begins streaming in a background goroutine.
func (s *AvccFrameStream) Start(parent context.Context) error {
	s.mu.Lock()
	if s.cancel != nil {
		s.mu.Unlock()
		return errors.New("screencast: avcc stream already started")
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	s.cancel = cancel
	s.done = done
	s.stopped = false
	s.mu.Unlock()

	go func() {
		defer close(done)
		s.run(ctx)
	}()
	return nil
}

// Stop cancels the stream and waits briefly for the reader goroutine to exit.
func (s *AvccFrameStream) Stop() {
	s.mu.Lock()
	s.stopped = true
	cancel := s.cancel
	done := s.done
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (s *AvccFrameStream) fail(err error) {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	cancel := s.cancel
	cb := s.callbacks.OnError
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if cb != nil {
		cb(err)
	}
}

func (s *AvccFrameStream) run(ctx context.Context) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.streamURL, nil)
	if err != nil {
		s.fail(err)
		return
	}
	resp, err := s.client.Do(req)
	if err != nil {
		s.fail(err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		s.fail(fmt.Errorf("Simulator video stream returned HTTP %d.", resp.StatusCode))
		return
	}

	parser := NewAvccFrameParser(func(f AvccFrame) {
		s.mu.Lock()
		stopped := s.stopped
		cb := s.callbacks.OnFrame
		s.mu.Unlock()
		if !stopped && cb != nil {
			cb(f)
		}
	})

	var lastDataAtMu sync.Mutex
	var lastDataAt time.Time
	stopWatch := make(chan struct{})
	defer close(stopWatch)

	startWatchdog := func() {
		go func() {
			timer := time.NewTimer(s.stall)
			defer timer.Stop()
			for {
				select {
				case <-stopWatch:
					return
				case <-ctx.Done():
					return
				case <-timer.C:
					lastDataAtMu.Lock()
					idle := time.Since(lastDataAt)
					lastDataAtMu.Unlock()
					if idle >= s.stall {
						s.fail(ErrAvccStalled)
						return
					}
					timer.Reset(s.stall - idle)
				}
			}
		}()
	}

	buf := make([]byte, 32*1024)
	watched := false
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			lastDataAtMu.Lock()
			lastDataAt = time.Now()
			lastDataAtMu.Unlock()
			if !watched {
				watched = true
				startWatchdog()
			}
			if err := parser.Push(buf[:n]); err != nil {
				s.fail(err)
				return
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				s.fail(errors.New("Simulator video stream closed."))
			} else {
				s.fail(readErr)
			}
			return
		}
	}
}

// EmulatorDevice describes one Android/iOS emulator or simulator device.
type EmulatorDevice struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Platform string `json:"platform"` // "android" | "ios"
	State    string `json:"state"`    // "booted" | "shutdown" | "offline"
	OS       string `json:"os,omitempty"`
}

// EmulatorInventory tracks discovered emulator/simulator devices.
type EmulatorInventory struct {
	mu      sync.Mutex
	devices map[string]EmulatorDevice
}

// NewEmulatorInventory creates an empty EmulatorInventory.
func NewEmulatorInventory() *EmulatorInventory {
	return &EmulatorInventory{devices: make(map[string]EmulatorDevice)}
}

// Upsert records or updates a device entry.
func (inv *EmulatorInventory) Upsert(d EmulatorDevice) error {
	if d.ID == "" {
		return errors.New("screencast: emulator device id is required")
	}
	inv.mu.Lock()
	inv.devices[d.ID] = d
	inv.mu.Unlock()
	return nil
}

// Remove deletes a device by ID.
func (inv *EmulatorInventory) Remove(id string) {
	inv.mu.Lock()
	delete(inv.devices, id)
	inv.mu.Unlock()
}

// List returns all known devices.
func (inv *EmulatorInventory) List() []EmulatorDevice {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	out := make([]EmulatorDevice, 0, len(inv.devices))
	for _, d := range inv.devices {
		out = append(out, d)
	}
	return out
}
