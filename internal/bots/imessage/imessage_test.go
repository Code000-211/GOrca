package imessage

import (
	"context"
	"errors"
	"testing"

	"github.com/Code000-211/GORCA/internal/bots"
)

type mockTransport struct {
	sent   []string
	closed bool
}

func (m *mockTransport) SendText(_ context.Context, _, text string) (string, error) {
	m.sent = append(m.sent, text)
	return "im-1", nil
}

func (m *mockTransport) Close() error {
	m.closed = true
	return nil
}

func TestIMessageLinuxFallbackAndMockTransport(t *testing.T) {
	// Without transport on Linux, returns ErrPlatformUnsupported cleanly.
	unsupported := New(nil)
	unsupported.osName = "linux"
	if _, err := unsupported.Send(context.Background(), bots.OutboundMessage{ChatID: "+1555", Text: "hi"}); !errors.Is(err, bots.ErrPlatformUnsupported) {
		t.Fatalf("expected ErrPlatformUnsupported, got %v", err)
	}

	// With injected mock transport, full send/receive flow works on Linux.
	tr := &mockTransport{}
	a := New(tr)
	var received []bots.InboundMessage
	if err := a.Subscribe(context.Background(), func(_ context.Context, msg bots.InboundMessage) error {
		received = append(received, msg)
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	rec, err := a.Send(context.Background(), bots.OutboundMessage{ChatID: "+1555", Text: "ping"})
	if err != nil || rec.MessageID != "im-1" || len(tr.sent) != 1 {
		t.Fatalf("Send: %+v err=%v", rec, err)
	}
	if err := a.DeliverInbound(context.Background(), bots.InboundMessage{MessageID: "in-1", ChatID: "+1555", Text: "pong"}); err != nil {
		t.Fatalf("DeliverInbound: %v", err)
	}
	if len(received) != 1 || received[0].Platform != bots.PlatformIMessage {
		t.Fatalf("unexpected inbound: %+v", received)
	}
	if err := a.Close(); err != nil || !tr.closed {
		t.Fatalf("Close failed")
	}
}
