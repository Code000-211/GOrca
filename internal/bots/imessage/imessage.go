package imessage

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/bots"
)

// Compile-time check that Adapter satisfies bots.MessengerAdapter.
var _ bots.MessengerAdapter = (*Adapter)(nil)

// Transport abstracts the macOS Messages bridge so unit tests run cleanly on Linux.
type Transport interface {
	SendText(ctx context.Context, handle, text string) (messageID string, err error)
	Close() error
}

// Adapter is the platform-gated iMessage adapter.
// Without an injected Transport on non-darwin hosts, Send/Edit/Ack/Subscribe
// cleanly return bots.ErrPlatformUnsupported.
type Adapter struct {
	transport Transport
	osName    string

	mu       sync.Mutex
	closed   bool
	handlers []bots.MessageHandler
}

// New constructs an iMessage Adapter. Pass nil transport to use the host OS check.
func New(transport Transport) *Adapter {
	return &Adapter{
		transport: transport,
		osName:    runtime.GOOS,
	}
}

// Platform implements bots.MessengerAdapter.
func (a *Adapter) Platform() bots.Platform { return bots.PlatformIMessage }

func (a *Adapter) ensureSupported() error {
	if a.transport == nil && a.osName != "darwin" {
		return fmt.Errorf("%w: iMessage requires macOS", bots.ErrPlatformUnsupported)
	}
	if a.transport == nil {
		return fmt.Errorf("%w: iMessage bridge transport not configured", bots.ErrPlatformUnsupported)
	}
	return nil
}

// Send implements bots.MessengerAdapter.
func (a *Adapter) Send(ctx context.Context, msg bots.OutboundMessage) (bots.MessageReceipt, error) {
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return bots.MessageReceipt{}, bots.ErrAdapterClosed
	}
	if err := a.ensureSupported(); err != nil {
		return bots.MessageReceipt{}, err
	}
	if strings.TrimSpace(msg.Text) == "" {
		return bots.MessageReceipt{}, bots.ErrEmptyMessage
	}
	id, err := a.transport.SendText(ctx, msg.ChatID, msg.Text)
	if err != nil {
		return bots.MessageReceipt{}, err
	}
	return bots.MessageReceipt{
		Platform:  bots.PlatformIMessage,
		MessageID: id,
		ChatID:    msg.ChatID,
		SentAt:    time.Now().UTC(),
	}, nil
}

// Edit implements bots.MessengerAdapter.
func (a *Adapter) Edit(_ context.Context, _, _, _ string) error {
	if err := a.ensureSupported(); err != nil {
		return err
	}
	return bots.ErrPlatformUnsupported
}

// Ack implements bots.MessengerAdapter.
func (a *Adapter) Ack(_ context.Context, _, _ string) error {
	return a.ensureSupported()
}

// Subscribe registers an inbound message handler.
func (a *Adapter) Subscribe(_ context.Context, handler bots.MessageHandler) error {
	if err := a.ensureSupported(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return bots.ErrAdapterClosed
	}
	if handler != nil {
		a.handlers = append(a.handlers, handler)
	}
	return nil
}

// DeliverInbound delivers a normalized inbound message from a macOS bridge to subscribers.
func (a *Adapter) DeliverInbound(ctx context.Context, msg bots.InboundMessage) error {
	msg.Platform = bots.PlatformIMessage
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now().UTC()
	}
	a.mu.Lock()
	handlers := append([]bots.MessageHandler(nil), a.handlers...)
	a.mu.Unlock()
	for _, h := range handlers {
		if err := h(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}

// Close shuts down the adapter and underlying transport.
func (a *Adapter) Close() error {
	a.mu.Lock()
	a.closed = true
	a.handlers = nil
	t := a.transport
	a.mu.Unlock()
	if t != nil {
		return t.Close()
	}
	return nil
}
