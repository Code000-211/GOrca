package pool

import "context"

// CDPPage represents a single remote CDP browser tab/page managed by the pool.
// Implementations are invoked outside Pool.mu and serialized per page via execMu
// for computer-use and remote command execution.
type CDPPage interface {
	Execute(ctx context.Context, cmd string) error
	Navigate(ctx context.Context, url string) error
	Close(ctx context.Context) error
}

// CDPBackend abstracts browser process connection and tab lifecycle so the pool
// can run against github.com/go-rod/rod in production and headless fakes in tests.
type CDPBackend interface {
	OpenPage(ctx context.Context, pid, worktreeID uint64, onDialogOpened, onDialogClosed func()) (CDPPage, error)
	Close() error
}

// Option configures a Pool at construction time.
type Option func(*poolConfig)

type poolConfig struct {
	backend CDPBackend
}

// WithBackend attaches a CDPBackend driver adapter to the Pool.
// Passing nil leaves the pool in pure state-machine mode.
func WithBackend(backend CDPBackend) Option {
	return func(cfg *poolConfig) {
		cfg.backend = backend
	}
}
