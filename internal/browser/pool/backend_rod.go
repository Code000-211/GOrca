package pool

import (
	"context"
	"errors"
	"sync"

	"github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/proto"
)

// RodBackend implements CDPBackend on top of github.com/go-rod/rod.
type RodBackend struct {
	browser *rod.Browser
}

var _ CDPBackend = (*RodBackend)(nil)

// NewRodBackend connects to a CDP browser endpoint at controlURL.
func NewRodBackend(controlURL string) (*RodBackend, error) {
	if controlURL == "" {
		return nil, errors.New("browser/pool: empty CDP control URL")
	}
	browser := rod.New().ControlURL(controlURL)
	if err := browser.Connect(); err != nil {
		return nil, err
	}
	return &RodBackend{browser: browser}, nil
}

// NewRodBackendFromBrowser wraps an already-connected *rod.Browser instance.
func NewRodBackendFromBrowser(browser *rod.Browser) (*RodBackend, error) {
	if browser == nil {
		return nil, errors.New("browser/pool: nil rod browser")
	}
	return &RodBackend{browser: browser}, nil
}

// OpenPage creates a new CDP page target and wires JS dialog open/close events
// to the provided pool callbacks.
func (b *RodBackend) OpenPage(ctx context.Context, _, _ uint64, onDialogOpened, onDialogClosed func()) (CDPPage, error) {
	page, err := b.browser.Context(ctx).Page(proto.TargetCreateTarget{URL: "about:blank"})
	if err != nil {
		return nil, err
	}
	eventCtx, cancel := context.WithCancel(context.Background())
	wait := page.Context(eventCtx).EachEvent(
		func(_ *proto.PageJavascriptDialogOpening) {
			if onDialogOpened != nil {
				onDialogOpened()
			}
		},
		func(_ *proto.PageJavascriptDialogClosed) {
			if onDialogClosed != nil {
				onDialogClosed()
			}
		},
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		wait()
	}()
	return &rodPage{
		page:        page,
		cancelEvent: cancel,
		eventsDone:  done,
	}, nil
}

// Close closes the underlying rod browser connection.
func (b *RodBackend) Close() error {
	if b == nil || b.browser == nil {
		return nil
	}
	return b.browser.Close()
}

type rodPage struct {
	page        *rod.Page
	cancelEvent context.CancelFunc
	eventsDone  <-chan struct{}
	closeOnce   sync.Once
	closeErr    error
}

var _ CDPPage = (*rodPage)(nil)

func (p *rodPage) Execute(ctx context.Context, cmd string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := p.page.Context(ctx).Eval(cmd)
	return err
}

func (p *rodPage) Navigate(ctx context.Context, url string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return p.page.Context(ctx).Navigate(url)
}

func (p *rodPage) Close(ctx context.Context) error {
	p.closeOnce.Do(func() {
		p.cancelEvent()
		<-p.eventsDone
		p.closeErr = p.page.Context(ctx).Close()
	})
	return p.closeErr
}
