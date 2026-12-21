package sharedhosts

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/bots"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// LinkStatus tracks the lifecycle of a sharedBotHost pairing link.
type LinkStatus string

const (
	LinkPending  LinkStatus = "pending"
	LinkActive   LinkStatus = "active"
	LinkRevoked  LinkStatus = "revoked"
)

// HostKey holds an Ed25519 identity keypair or public key for verifying a shared host.
type HostKey struct {
	HostID      string            `json:"hostId"`
	PublicKey   ed25519.PublicKey `json:"publicKey"`
	Fingerprint string            `json:"fingerprint"`
}

// GenerateHostKey generates a new Ed25519 keypair and returns the public HostKey and private key.
func GenerateHostKey(hostID string) (HostKey, ed25519.PrivateKey, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return HostKey{}, nil, err
	}
	return HostKey{
		HostID:      hostID,
		PublicKey:   pub,
		Fingerprint: Fingerprint(pub),
	}, priv, nil
}

// Fingerprint returns the hex-encoded SHA-256 fingerprint of a public key.
func Fingerprint(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:])
}

// VerifySignature verifies an Ed25519 signature over message using key.
func (k HostKey) VerifySignature(message, sig []byte) bool {
	if len(k.PublicKey) != ed25519.PublicKeySize {
		return false
	}
	return ed25519.Verify(k.PublicKey, message, sig)
}

// HeldKind classifies a queued outbound action waiting on host acceptance.
type HeldKind string

const (
	HeldCall   HeldKind = "call"
	HeldSend   HeldKind = "send"
	HeldUpload HeldKind = "upload"
)

// HeldItem is an action queued while a shared host link is pending or reconnecting.
type HeldItem struct {
	ID        string    `json:"id"`
	HostID    string    `json:"hostId"`
	Kind      HeldKind  `json:"kind"`
	Payload   []byte    `json:"payload"`
	QueuedAt  time.Time `json:"queuedAt"`
}

// Answer represents a routed reply from a shared bot host.
type Answer struct {
	CallID    string    `json:"callId"`
	HostID    string    `json:"hostId"`
	Payload   []byte    `json:"payload"`
	ReceivedAt time.Time `json:"receivedAt"`
}

// HostLink represents the state of one sharedBotHost pairing.
type HostLink struct {
	HostID        string     `json:"hostId"`
	Key           HostKey    `json:"key"`
	Status        LinkStatus `json:"status"`
	PairedAt      time.Time  `json:"pairedAt"`
	AcceptedAt    time.Time  `json:"acceptedAt,omitempty"`
	RevokedAt     time.Time  `json:"revokedAt,omitempty"`
	AcceptAttempts int       `json:"acceptAttempts"`
	NextRetryAt   time.Time  `json:"nextRetryAt,omitempty"`
}

// Registry manages sharedBotHosts pairing, acceptance, revocation,
// held-call/send/upload queuing, exponential accept backoff, and answer routing.
type Registry struct {
	baseBackoff time.Duration
	maxBackoff  time.Duration

	mu      sync.RWMutex
	links   map[string]*HostLink
	held    map[string][]HeldItem
	answers map[string]chan Answer
}

// NewRegistry constructs a Registry with capped exponential accept backoff.
func NewRegistry(baseBackoff, maxBackoff time.Duration) *Registry {
	if baseBackoff <= 0 {
		baseBackoff = 500 * time.Millisecond
	}
	if maxBackoff <= 0 {
		maxBackoff = 30 * time.Second
	}
	return &Registry{
		baseBackoff: baseBackoff,
		maxBackoff:  maxBackoff,
		links:       make(map[string]*HostLink),
		held:        make(map[string][]HeldItem),
		answers:     make(map[string]chan Answer),
	}
}

// Pair initiates a pending shared host link with a verified key.
func (r *Registry) Pair(key HostKey) (HostLink, error) {
	if key.HostID == "" {
		return HostLink{}, fmt.Errorf("%w: hostId is required", contracts.ErrInvalidParams)
	}
	if len(key.PublicKey) != ed25519.PublicKeySize {
		return HostLink{}, fmt.Errorf("%w: invalid Ed25519 public key", contracts.ErrInvalidParams)
	}
	if key.Fingerprint == "" {
		key.Fingerprint = Fingerprint(key.PublicKey)
	} else if key.Fingerprint != Fingerprint(key.PublicKey) {
		return HostLink{}, fmt.Errorf("%w: key fingerprint mismatch", bots.ErrInvalidSignature)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.links[key.HostID]; ok && existing.Status == LinkRevoked {
		return HostLink{}, bots.ErrHostRevoked
	}
	link := &HostLink{
		HostID:   key.HostID,
		Key:      key,
		Status:   LinkPending,
		PairedAt: time.Now().UTC(),
	}
	r.links[key.HostID] = link
	return *link, nil
}

// Accept activates a pending host link after verifying a signed challenge.
// Returns any held items queued while the link was pending.
func (r *Registry) Accept(hostID string, challenge, sig []byte) (HostLink, []HeldItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	link, ok := r.links[hostID]
	if !ok {
		return HostLink{}, nil, bots.ErrHostNotFound
	}
	if link.Status == LinkRevoked {
		return HostLink{}, nil, bots.ErrHostRevoked
	}
	if !link.Key.VerifySignature(challenge, sig) {
		link.AcceptAttempts++
		delay := r.baseBackoff << min(link.AcceptAttempts-1, 10)
		if delay > r.maxBackoff {
			delay = r.maxBackoff
		}
		link.NextRetryAt = time.Now().UTC().Add(delay)
		return HostLink{}, nil, bots.ErrInvalidSignature
	}
	link.Status = LinkActive
	link.AcceptedAt = time.Now().UTC()
	link.NextRetryAt = time.Time{}

	items := r.held[hostID]
	delete(r.held, hostID)
	return *link, items, nil
}

// Revoke permanently revokes a shared host link and drops its held queue.
func (r *Registry) Revoke(hostID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	link, ok := r.links[hostID]
	if !ok {
		return bots.ErrHostNotFound
	}
	link.Status = LinkRevoked
	link.RevokedAt = time.Now().UTC()
	delete(r.held, hostID)
	return nil
}

// Get returns a snapshot of the host link.
func (r *Registry) Get(hostID string) (HostLink, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	link, ok := r.links[hostID]
	if !ok {
		return HostLink{}, bots.ErrHostNotFound
	}
	return *link, nil
}

// Hold queues a call/send/upload item while the host is pending.
// Returns bots.ErrHostRevoked if revoked.
func (r *Registry) Hold(hostID string, item HeldItem) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	link, ok := r.links[hostID]
	if !ok {
		return bots.ErrHostNotFound
	}
	if link.Status == LinkRevoked {
		return bots.ErrHostRevoked
	}
	item.HostID = hostID
	if item.QueuedAt.IsZero() {
		item.QueuedAt = time.Now().UTC()
	}
	item.Payload = append([]byte(nil), item.Payload...)
	r.held[hostID] = append(r.held[hostID], item)
	return nil
}

// RegisterAnswerWaiter registers a single-item channel for a pending host call answer.
func (r *Registry) RegisterAnswerWaiter(callID string) <-chan Answer {
	ch := make(chan Answer, 1)
	r.mu.Lock()
	r.answers[callID] = ch
	r.mu.Unlock()
	return ch
}

// RouteAnswer delivers an answer to a waiting caller if registered.
// Returns true if a waiter received the answer.
func (r *Registry) RouteAnswer(ans Answer) bool {
	r.mu.Lock()
	ch, ok := r.answers[ans.CallID]
	if ok {
		delete(r.answers, ans.CallID)
	}
	r.mu.Unlock()
	if !ok {
		return false
	}
	if ans.ReceivedAt.IsZero() {
		ans.ReceivedAt = time.Now().UTC()
	}
	ch <- ans
	close(ch)
	return true
}
