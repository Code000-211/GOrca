package integrations_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/integrations"
)

type mockAuthManager struct {
	mu          sync.Mutex
	gen         uint64
	startCalls  int
	finishCalls int
	supersede   bool
}

func (m *mockAuthManager) StartRefresh(_ context.Context, _ string) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.startCalls++
	return m.gen, nil
}

func (m *mockAuthManager) CompleteRefresh(_ string, startGen uint64, accessToken string, newRefresh *string) (contracts.OAuthRefreshResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.finishCalls++
	if m.supersede || startGen < m.gen {
		return contracts.OAuthRefreshResult{Superseded: true, Generation: m.gen + 1}, nil
	}
	return contracts.OAuthRefreshResult{
		AccessToken:     accessToken,
		HasRefreshToken: newRefresh != nil,
		Generation:      m.gen,
	}, nil
}

func (m *mockAuthManager) RevokePairing(string) error              { return nil }
func (m *mockAuthManager) IsPairingRevoked(string) bool            { return false }
func (m *mockAuthManager) VerifyRelayHostID(string, string) error  { return nil }

func TestClient_401RefreshAndRetry(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		auth := r.Header.Get("Authorization")
		if n == 1 {
			if auth != "Bearer stale-tok" {
				t.Errorf("first request auth = %q, want Bearer stale-tok", auth)
			}
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"expired"}`))
			return
		}
		if auth != "Bearer fresh-tok" {
			t.Errorf("retry request auth = %q, want Bearer fresh-tok", auth)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	mgr := &mockAuthManager{gen: 3}
	rot := "rot-1"
	bridge := integrations.NewAuthBridge(mgr, "login-1", "stale-tok", func(context.Context, string) (string, *string, error) {
		return "fresh-tok", &rot, nil
	})
	client := integrations.NewClient(integrations.ClientConfig{
		Provider: "test",
		BaseURL:  srv.URL,
		Auth:     bridge,
	})

	var out struct{ OK bool }
	if _, err := client.DoJSON(context.Background(), http.MethodGet, "/ping", nil, &out); err != nil {
		t.Fatalf("DoJSON failed: %v", err)
	}
	if !out.OK {
		t.Fatalf("expected ok=true")
	}
	if mgr.startCalls != 1 || mgr.finishCalls != 1 {
		t.Fatalf("expected 1 start/finish refresh call, got %d/%d", mgr.startCalls, mgr.finishCalls)
	}
}

func TestClient_401SupersededFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	mgr := &mockAuthManager{gen: 1, supersede: true}
	bridge := integrations.NewAuthBridge(mgr, "login-1", "stale", func(context.Context, string) (string, *string, error) {
		return "new", nil, nil
	})
	client := integrations.NewClient(integrations.ClientConfig{
		Provider: "test",
		BaseURL:  srv.URL,
		Auth:     bridge,
	})
	_, err := client.DoJSON(context.Background(), http.MethodGet, "/ping", nil, nil)
	if err == nil || !strings.Contains(err.Error(), contracts.ErrRefreshSuperseded.Error()) {
		t.Fatalf("expected superseded error, got %v", err)
	}
}

func TestClient_429RateLimitBackoff(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) <= 2 {
			w.Header().Set("Retry-After", "1")
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte("slow down"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	var sleeps []time.Duration
	client := integrations.NewClient(integrations.ClientConfig{
		Provider: "test",
		BaseURL:  srv.URL,
		Retry: integrations.RetryPolicy{
			MaxRetries:  3,
			BaseBackoff: 10 * time.Millisecond,
			MaxBackoff:  500 * time.Millisecond,
			Sleep: func(_ context.Context, d time.Duration) error {
				sleeps = append(sleeps, d)
				return nil
			},
		},
	})
	var out struct{ OK bool }
	if _, err := client.DoJSON(context.Background(), http.MethodGet, "/limited", nil, &out); err != nil {
		t.Fatalf("expected retry success, got %v", err)
	}
	if len(sleeps) != 2 {
		t.Fatalf("expected 2 backoff sleeps, got %d", len(sleeps))
	}
	if sleeps[0] != 500*time.Millisecond {
		t.Fatalf("expected Retry-After capped at 500ms, got %v", sleeps[0])
	}
}

func TestClient_ResponseSizeCap(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("a", 2048)))
	}))
	defer srv.Close()

	client := integrations.NewClient(integrations.ClientConfig{
		Provider:         "test",
		BaseURL:          srv.URL,
		MaxResponseBytes: 128,
	})
	_, _, err := client.DoRaw(context.Background(), http.MethodGet, "/big", nil, "")
	if !errors.Is(err, integrations.ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}
}

func TestAuthBridge_CLIFallback(t *testing.T) {
	bridge := integrations.NewAuthBridge(nil, "", "", nil)
	bridge.SetFallback(func(context.Context) (string, error) {
		return "ghp_from_cli", nil
	})
	tok, err := bridge.Token(context.Background())
	if err != nil || tok != "ghp_from_cli" {
		t.Fatalf("got (%q, %v), want (ghp_from_cli, nil)", tok, err)
	}
}

func TestSSRFGuards(t *testing.T) {
	blocked := []string{
		"http://127.0.0.1/secret",
		"http://localhost:8080/",
		"http://foo.localhost/",
		"http://metadata.internal/",
		"http://printer.local/",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.1/",
		"http://172.16.0.5/",
		"http://192.168.1.1/",
		"http://100.64.0.1/",
		"http://[::1]/",
		"http://[fe80::1%25eth0]/",
		"http://[::ffff:127.0.0.1]/",
		"http://user:pass@example.com/",
		"file:///etc/passwd",
		"ftp://example.com/data",
	}
	opts := integrations.DefaultURLGuardOptions()
	for _, raw := range blocked {
		if _, err := integrations.ValidateOutboundURL(raw, opts); !errors.Is(err, integrations.ErrSSRFBlocked) {
			t.Errorf("ValidateOutboundURL(%q) = %v, want ErrSSRFBlocked", raw, err)
		}
	}

	if _, err := integrations.ValidateOutboundURL("https://example.com/page", opts); err != nil {
		t.Errorf("expected public URL allowed, got %v", err)
	}
	if !integrations.IsBlockedIP(net.ParseIP("169.254.169.254")) {
		t.Errorf("metadata IP must be blocked")
	}
	if integrations.IsBlockedIP(net.ParseIP("93.184.216.34")) {
		t.Errorf("public IP must not be blocked")
	}

	allow := integrations.URLGuardOptions{AllowHTTP: true, AllowHosts: map[string]bool{"127.0.0.1": true}}
	if _, err := integrations.ValidateOutboundURL("http://127.0.0.1:9000/hook", allow); err != nil {
		t.Errorf("explicit allowlist should permit host, got %v", err)
	}
}

func TestParseRateLimitHeaders(t *testing.T) {
	h := http.Header{}
	h.Set("X-RateLimit-Limit", "5000")
	h.Set("X-RateLimit-Remaining", "42")
	h.Set("X-RateLimit-Reset", "1700000000")
	h.Set("Retry-After", "5")
	info := integrations.ParseRateLimitHeaders(h)
	if info.Limit != 5000 || info.Remaining != 42 || !info.HasRemain {
		t.Fatalf("unexpected rate limit info: %+v", info)
	}
	if info.ResetAt.Unix() != 1700000000 {
		t.Fatalf("unexpected resetAt: %v", info.ResetAt)
	}
	if info.RetryAfter != 5*time.Second {
		t.Fatalf("unexpected retryAfter: %v", info.RetryAfter)
	}
}
