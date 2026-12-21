package auth

import (
	"errors"
	"fmt"
	"sync"

	gokeyring "github.com/zalando/go-keyring"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// KeyringServicePrefix namespaces all OS keyring entries written by orcad.
const KeyringServicePrefix = "com.orca.gorca"

// ErrSecretNotFound indicates no secret is stored for the given (service, user).
var ErrSecretNotFound = errors.New("secret_not_found")

// Keyring abstracts encrypted OS credential storage so headless CI and unit
// tests can inject MemoryKeyring without requiring a live Secret Service daemon.
type Keyring interface {
	Get(service, user string) (string, error)
	Set(service, user, secret string) error
	Delete(service, user string) error
}

func validateKeyringKey(service, user string) error {
	if service == "" || user == "" {
		return fmt.Errorf("%w: keyring service and user must be non-empty", contracts.ErrInvalidParams)
	}
	return nil
}

// OSKeyring adapts github.com/zalando/go-keyring (Secret Service on Linux,
// Keychain on macOS, Credential Manager on Windows). It fails closed on OS
// keyring errors and never falls back to plaintext storage.
type OSKeyring struct{}

// NewOSKeyring returns the platform OS keyring adapter.
func NewOSKeyring() OSKeyring {
	return OSKeyring{}
}

// Get retrieves a secret from the OS keyring.
func (OSKeyring) Get(service, user string) (string, error) {
	if err := validateKeyringKey(service, user); err != nil {
		return "", err
	}
	secret, err := gokeyring.Get(service, user)
	if err != nil {
		if errors.Is(err, gokeyring.ErrNotFound) {
			return "", ErrSecretNotFound
		}
		return "", fmt.Errorf("os keyring get failed: %w", err)
	}
	return secret, nil
}

// Set stores a secret in the OS keyring.
func (OSKeyring) Set(service, user, secret string) error {
	if err := validateKeyringKey(service, user); err != nil {
		return err
	}
	if secret == "" {
		return fmt.Errorf("%w: keyring secret must be non-empty", contracts.ErrInvalidParams)
	}
	if err := gokeyring.Set(service, user, secret); err != nil {
		return fmt.Errorf("os keyring set failed: %w", err)
	}
	return nil
}

// Delete removes a secret from the OS keyring.
func (OSKeyring) Delete(service, user string) error {
	if err := validateKeyringKey(service, user); err != nil {
		return err
	}
	if err := gokeyring.Delete(service, user); err != nil {
		if errors.Is(err, gokeyring.ErrNotFound) {
			return ErrSecretNotFound
		}
		return fmt.Errorf("os keyring delete failed: %w", err)
	}
	return nil
}

// MemoryKeyring is a thread-safe in-memory Keyring for headless CI and tests.
type MemoryKeyring struct {
	mu      sync.Mutex
	entries map[string]map[string]string
}

// NewMemoryKeyring creates an empty MemoryKeyring.
func NewMemoryKeyring() *MemoryKeyring {
	return &MemoryKeyring{
		entries: make(map[string]map[string]string),
	}
}

// Get retrieves a stored secret or returns ErrSecretNotFound.
func (m *MemoryKeyring) Get(service, user string) (string, error) {
	if err := validateKeyringKey(service, user); err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	users, ok := m.entries[service]
	if !ok {
		return "", ErrSecretNotFound
	}
	secret, ok := users[user]
	if !ok {
		return "", ErrSecretNotFound
	}
	return secret, nil
}

// Set stores secret isolated under (service, user).
func (m *MemoryKeyring) Set(service, user, secret string) error {
	if err := validateKeyringKey(service, user); err != nil {
		return err
	}
	if secret == "" {
		return fmt.Errorf("%w: keyring secret must be non-empty", contracts.ErrInvalidParams)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	users, ok := m.entries[service]
	if !ok {
		users = make(map[string]string)
		m.entries[service] = users
	}
	users[user] = secret
	return nil
}

// Delete removes (service, user) or returns ErrSecretNotFound.
func (m *MemoryKeyring) Delete(service, user string) error {
	if err := validateKeyringKey(service, user); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	users, ok := m.entries[service]
	if !ok {
		return ErrSecretNotFound
	}
	if _, exists := users[user]; !exists {
		return ErrSecretNotFound
	}
	delete(users, user)
	if len(users) == 0 {
		delete(m.entries, service)
	}
	return nil
}
