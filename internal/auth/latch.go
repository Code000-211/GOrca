package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	defaultHostPeerID = "default"
	maxLatchedHosts   = 512
	maxLatchFileBytes = 64 * 1024
	maxHostKeyLength  = 128
)

// ErrLatchCapacityReached is returned when adding a new latched peer would
// exceed maxLatchedHosts. Existing entries are never evicted because doing so
// would violate v2_latch_monotonic.
var ErrLatchCapacityReached = fmt.Errorf("%w: e2ee v2 latch capacity reached", contracts.ErrInvalidState)

// LatchStore persists the monotonic set of E2EE v2-latched peer identifiers.
type LatchStore interface {
	Load() ([]string, error)
	Save(hosts []string) error
}

// MemoryLatchStore keeps the latch set in memory for tests or ephemeral sessions.
type MemoryLatchStore struct {
	mu    sync.Mutex
	hosts []string
}

// NewMemoryLatchStore creates an empty in-memory LatchStore.
func NewMemoryLatchStore() *MemoryLatchStore {
	return &MemoryLatchStore{}
}

// Load returns a copy of the stored latched host identifiers.
func (m *MemoryLatchStore) Load() ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, len(m.hosts))
	copy(out, m.hosts)
	return out, nil
}

// Save replaces the stored host list with a defensive copy.
func (m *MemoryLatchStore) Save(hosts []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, len(hosts))
	copy(out, hosts)
	m.hosts = out
	return nil
}

type latchFileEnvelope struct {
	Version int      `json:"version"`
	Hosts   []string `json:"hosts"`
}

// FileLatchStore persists latched hosts to an owner-only JSON file (0600)
// via atomic temp-file rename. Corrupt or unsafe files fail closed on Load.
type FileLatchStore struct {
	mu   sync.Mutex
	path string
}

// NewFileLatchStore creates a FileLatchStore backed by path.
func NewFileLatchStore(path string) *FileLatchStore {
	return &FileLatchStore{path: path}
}

// Load reads and validates the persisted host list. Missing files yield an empty slice.
func (f *FileLatchStore) Load() ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.path == "" {
		return nil, fmt.Errorf("%w: empty latch file path", contracts.ErrInvalidParams)
	}
	info, err := os.Lstat(f.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("e2ee latch stat failed: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: latch path is not a regular file", contracts.ErrInvalidState)
	}
	if info.Size() > maxLatchFileBytes {
		return nil, fmt.Errorf("%w: latch file exceeds %d bytes", contracts.ErrInvalidState, maxLatchFileBytes)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: latch file permissions %o are not owner-only", contracts.ErrInvalidState, info.Mode().Perm())
	}
	raw, err := os.ReadFile(f.path)
	if err != nil {
		return nil, fmt.Errorf("e2ee latch read failed: %w", err)
	}
	var env latchFileEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: invalid e2ee latch json: %v", contracts.ErrInvalidState, err)
	}
	if env.Version != 1 {
		return nil, fmt.Errorf("%w: unsupported e2ee latch version %d", contracts.ErrInvalidState, env.Version)
	}
	for _, h := range env.Hosts {
		if h == "" || len(h) > maxHostKeyLength {
			return nil, fmt.Errorf("%w: invalid latched host entry", contracts.ErrInvalidState)
		}
	}
	out := make([]string, len(env.Hosts))
	copy(out, env.Hosts)
	return out, nil
}

// Save atomically persists hosts with 0600 permissions.
func (f *FileLatchStore) Save(hosts []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.path == "" {
		return fmt.Errorf("%w: empty latch file path", contracts.ErrInvalidParams)
	}
	env := latchFileEnvelope{
		Version: 1,
		Hosts:   hosts,
	}
	encoded, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("e2ee latch marshal failed: %w", err)
	}
	if len(encoded) > maxLatchFileBytes {
		return fmt.Errorf("%w: encoded latch file exceeds %d bytes", contracts.ErrInvalidState, maxLatchFileBytes)
	}
	dir := filepath.Dir(f.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("e2ee latch mkdir failed: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".e2ee-latch-*.tmp")
	if err != nil {
		return fmt.Errorf("e2ee latch temp file failed: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("e2ee latch chmod failed: %w", err)
	}
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("e2ee latch write failed: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("e2ee latch sync failed: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("e2ee latch close failed: %w", err)
	}
	if err := os.Rename(tmpPath, f.path); err != nil {
		return fmt.Errorf("e2ee latch rename failed: %w", err)
	}
	cleanup = false
	return nil
}

// HostLatch enforces the persistent monotonic E2EE v2 anti-downgrade latch and
// per-peer inbound replay protection. It intentionally provides no unlatch
// operation so v2_latch_monotonic holds unconditionally.
//
// HostLatch exposes the host-scoped T-10 methods (RecordV2Handshake,
// AllowV1Handshake, IsV2Latched) alongside peer-scoped methods used by Manager
// to satisfy contracts.E2EEHostLatch.
type HostLatch struct {
	mu      sync.Mutex
	store   LatchStore
	latched map[string]struct{}
	rxPeers map[string]*CipherSession
}

// NewHostLatch loads existing latched peers from store (or uses an in-memory
// store when store is nil). Any load error fails closed.
func NewHostLatch(store LatchStore) (*HostLatch, error) {
	if store == nil {
		store = NewMemoryLatchStore()
	}
	existing, err := store.Load()
	if err != nil {
		return nil, err
	}
	latched := make(map[string]struct{}, len(existing))
	for _, h := range existing {
		if h == "" || len(h) > maxHostKeyLength {
			return nil, fmt.Errorf("%w: invalid latched host entry", contracts.ErrInvalidState)
		}
		latched[h] = struct{}{}
	}
	if len(latched) > maxLatchedHosts {
		return nil, ErrLatchCapacityReached
	}
	return &HostLatch{
		store:   store,
		latched: latched,
		rxPeers: make(map[string]*CipherSession),
	}, nil
}

// RecordV2Handshake permanently latches the default host entry to E2EE v2.
func (l *HostLatch) RecordV2Handshake() error {
	return l.MarkV2Authenticated(defaultHostPeerID)
}

// AllowV1Handshake rejects v1 on the default host entry with
// ErrDowngradeRejected4001 once latched.
func (l *HostLatch) AllowV1Handshake() error {
	return l.allowV1(defaultHostPeerID)
}

// IsV2Latched reports whether the default host entry is permanently latched to v2.
func (l *HostLatch) IsV2Latched() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.latched[defaultHostPeerID]
	return ok
}

// MarkV2Authenticated permanently latches peerID to E2EE v2 and persists the
// updated set. If persistence fails, the in-memory latch remains set
// (fail-closed) and the persistence error is returned.
func (l *HostLatch) MarkV2Authenticated(peerID string) error {
	if peerID == "" || len(peerID) > maxHostKeyLength {
		return fmt.Errorf("%w: invalid peerID", contracts.ErrInvalidParams)
	}
	l.mu.Lock()
	if _, already := l.latched[peerID]; already {
		l.mu.Unlock()
		return nil
	}
	if len(l.latched) >= maxLatchedHosts {
		l.mu.Unlock()
		return ErrLatchCapacityReached
	}
	l.latched[peerID] = struct{}{}
	snapshot := make([]string, 0, len(l.latched))
	for h := range l.latched {
		snapshot = append(snapshot, h)
	}
	slices.Sort(snapshot)
	store := l.store
	l.mu.Unlock()

	return store.Save(snapshot)
}

func (l *HostLatch) allowV1(peerID string) error {
	if peerID == "" {
		return fmt.Errorf("%w: empty peerID", contracts.ErrInvalidParams)
	}
	l.mu.Lock()
	_, latched := l.latched[peerID]
	l.mu.Unlock()
	if latched {
		return ErrDowngradeRejected4001
	}
	return nil
}

// AllowV1HandshakeForPeer enforces the monotonic E2EE v2 anti-downgrade latch
// for peerID, returning ErrDowngradeRejected4001 once peerID is latched.
func (l *HostLatch) AllowV1HandshakeForPeer(peerID string) error {
	return l.allowV1(peerID)
}

// IsPeerV2Latched reports whether peerID is permanently latched to E2EE v2.
func (l *HostLatch) IsPeerV2Latched(peerID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.latched[peerID]
	return ok
}

// AcceptRxCounter enforces strict monotonic inbound sequence numbers per peer.
func (l *HostLatch) AcceptRxCounter(peerID string, seq uint64) error {
	if peerID == "" {
		return fmt.Errorf("%w: empty peerID", contracts.ErrInvalidParams)
	}
	l.mu.Lock()
	sess, ok := l.rxPeers[peerID]
	if !ok {
		sess = NewCipherSession()
		l.rxPeers[peerID] = sess
	}
	l.mu.Unlock()
	return sess.AcceptRxSeq(seq)
}

// RemoveRxPeer removes the ephemeral per-session inbound replay tracker for
// peerKey. It is a safe no-op when peerKey is empty or absent, and never
// modifies the persistent monotonic E2EE v2 latch set (preserving
// v2_latch_monotonic).
func (l *HostLatch) RemoveRxPeer(peerKey string) {
	if l == nil || peerKey == "" {
		return
	}
	l.mu.Lock()
	delete(l.rxPeers, peerKey)
	l.mu.Unlock()
}
