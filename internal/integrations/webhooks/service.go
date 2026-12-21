// Package webhooks provides webhook registration persisted via contracts.Store
// (T-02), constant-time HMAC-SHA256 signature verification, idempotent
// delivery-ID deduplication, and SSRF-safe outbound dispatching.
package webhooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/integrations"
)

const (
	storeKey           = "integrations.webhooks.registry"
	defaultMaxDedupIDs = 2048
)

// Webhook defines a registered inbound or outbound webhook endpoint.
type Webhook struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	Secret    string    `json:"secret,omitempty"`
	Events    []string  `json:"events"`
	Active    bool      `json:"active"`
	CreatedAt time.Time `json:"createdAt"`
}

// ComputeSignature returns the canonical HMAC-SHA256 header value "sha256=<hex>".
func ComputeSignature(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// VerifySignature validates signatureHeader ("sha256=<hex>" or raw hex) against
// payload using secret in constant time.
func VerifySignature(secret string, payload []byte, signatureHeader string) error {
	if secret == "" {
		return fmt.Errorf("%w: empty webhook secret", integrations.ErrInvalidSignature)
	}
	sig := strings.TrimSpace(signatureHeader)
	if sig == "" {
		return fmt.Errorf("%w: missing signature header", integrations.ErrInvalidSignature)
	}
	sig = strings.TrimPrefix(sig, "sha256=")
	got, err := hex.DecodeString(sig)
	if err != nil {
		return fmt.Errorf("%w: malformed hex signature", integrations.ErrInvalidSignature)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	expected := mac.Sum(nil)
	if !hmac.Equal(got, expected) {
		return integrations.ErrInvalidSignature
	}
	return nil
}

// Service manages webhook CRUD, inbound verification + deduplication, and
// SSRF-safe outbound event dispatch.
type Service struct {
	store      contracts.Store
	http       integrations.HTTPDoer
	urlGuard   integrations.URLGuardOptions
	maxDedup   int
	now        func() time.Time

	mu      sync.RWMutex
	hooks   map[string]Webhook
	seenIDs map[string]struct{}
	order   []string
}

// Config configures a webhook Service.
type Config struct {
	Store       contracts.Store
	HTTP        integrations.HTTPDoer
	URLGuard    *integrations.URLGuardOptions
	MaxDedupIDs int
}

// New creates a webhook Service.
func New(cfg Config) *Service {
	guard := integrations.DefaultURLGuardOptions()
	if cfg.URLGuard != nil {
		guard = *cfg.URLGuard
	}
	hc := cfg.HTTP
	if hc == nil {
		hc = &http.Client{
			Timeout:   integrations.DefaultTimeout,
			Transport: integrations.NewSSRFGuardedTransport(guard),
		}
	}
	maxDedup := cfg.MaxDedupIDs
	if maxDedup <= 0 {
		maxDedup = defaultMaxDedupIDs
	}
	return &Service{
		store:    cfg.Store,
		http:     hc,
		urlGuard: guard,
		maxDedup: maxDedup,
		now:      time.Now,
		hooks:    make(map[string]Webhook),
		seenIDs:  make(map[string]struct{}),
	}
}

// Register creates or updates a webhook after validating its URL against SSRF policy.
func (s *Service) Register(ctx context.Context, hook Webhook) error {
	if hook.ID == "" {
		return fmt.Errorf("%w: webhook id is required", contracts.ErrInvalidParams)
	}
	if _, err := integrations.ValidateOutboundURL(hook.URL, s.urlGuard); err != nil {
		return err
	}
	if hook.CreatedAt.IsZero() {
		hook.CreatedAt = s.now()
	}
	s.mu.Lock()
	s.hooks[hook.ID] = hook
	snapshot := s.snapshotLocked()
	s.mu.Unlock()
	return s.persist(ctx, snapshot)
}

// Delete removes a webhook by ID and persists the updated registry.
func (s *Service) Delete(ctx context.Context, id string) error {
	s.mu.Lock()
	delete(s.hooks, id)
	snapshot := s.snapshotLocked()
	s.mu.Unlock()
	return s.persist(ctx, snapshot)
}

// Get returns a webhook by ID.
func (s *Service) Get(id string) (Webhook, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.hooks[id]
	return h, ok
}

// List returns a snapshot of all registered webhooks.
func (s *Service) List() []Webhook {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshotLocked()
}

func (s *Service) snapshotLocked() []Webhook {
	out := make([]Webhook, 0, len(s.hooks))
	for _, h := range s.hooks {
		out = append(out, h)
	}
	return out
}

func (s *Service) persist(ctx context.Context, snapshot []Webhook) error {
	if s.store == nil {
		return nil
	}
	data, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	_, err = s.store.EnqueueMutation(ctx, contracts.Mutation{
		Key:     storeKey,
		Payload: data,
	})
	return err
}

// VerifyAndAccept validates an inbound webhook's HMAC-SHA256 signature and
// atomically records deliveryID to reject duplicate replays.
func (s *Service) VerifyAndAccept(secret, deliveryID, signatureHeader string, payload []byte) error {
	if err := VerifySignature(secret, payload, signatureHeader); err != nil {
		return err
	}
	if deliveryID == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.seenIDs[deliveryID]; dup {
		return fmt.Errorf("%w: %s", integrations.ErrDuplicateDelivery, deliveryID)
	}
	s.seenIDs[deliveryID] = struct{}{}
	s.order = append(s.order, deliveryID)
	for len(s.order) > s.maxDedup {
		oldest := s.order[0]
		s.order = s.order[1:]
		delete(s.seenIDs, oldest)
	}
	return nil
}

// Dispatch delivers an HMAC-signed event payload to a registered webhook after
// re-validating the target URL against SSRF policy.
func (s *Service) Dispatch(ctx context.Context, hookID, event, deliveryID string, payload []byte) (int, error) {
	hook, ok := s.Get(hookID)
	if !ok {
		return 0, integrations.ErrNotFound
	}
	if !hook.Active {
		return 0, fmt.Errorf("%w: webhook %q is inactive", contracts.ErrInvalidState, hookID)
	}
	if _, err := integrations.ValidateOutboundURL(hook.URL, s.urlGuard); err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.URL, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if event != "" {
		req.Header.Set("X-Orca-Event", event)
	}
	if deliveryID != "" {
		req.Header.Set("X-Orca-Delivery", deliveryID)
	}
	if hook.Secret != "" {
		req.Header.Set("X-Hub-Signature-256", ComputeSignature(hook.Secret, payload))
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, integrations.MapStatusError("webhook", resp.StatusCode, nil, resp.Header)
	}
	return resp.StatusCode, nil
}
