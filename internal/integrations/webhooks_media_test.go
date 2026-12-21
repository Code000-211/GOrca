package integrations_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Code000-211/GORCA/internal/integrations"
	"github.com/Code000-211/GORCA/internal/integrations/avatars"
	"github.com/Code000-211/GORCA/internal/integrations/linkpreview"
	"github.com/Code000-211/GORCA/internal/integrations/repoicons"
	"github.com/Code000-211/GORCA/internal/integrations/webhooks"
)

func TestWebhooks_HMACDedupAndDispatch(t *testing.T) {
	var gotSig string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("X-Hub-Signature-256")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	st := &memStore{}
	allow := integrations.URLGuardOptions{AllowHTTP: true, AllowHosts: map[string]bool{"127.0.0.1": true}}
	svc := webhooks.New(webhooks.Config{Store: st, URLGuard: &allow})
	ctx := context.Background()

	// SSRF guard must still block metadata endpoint.
	if err := svc.Register(ctx, webhooks.Webhook{ID: "bad", URL: "http://169.254.169.254/hook"}); !errors.Is(err, integrations.ErrSSRFBlocked) {
		t.Fatalf("expected SSRF block for metadata URL, got %v", err)
	}

	hook := webhooks.Webhook{ID: "h1", URL: srv.URL, Secret: "topsecret", Events: []string{"push"}, Active: true}
	if err := svc.Register(ctx, hook); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if len(st.muts) != 1 || len(svc.List()) != 1 {
		t.Fatalf("expected webhook persisted in store")
	}

	payload := []byte(`{"event":"push"}`)
	sig := webhooks.ComputeSignature("topsecret", payload)
	if err := svc.VerifyAndAccept("topsecret", "del-1", sig, payload); err != nil {
		t.Fatalf("VerifyAndAccept valid failed: %v", err)
	}
	if err := svc.VerifyAndAccept("topsecret", "del-1", sig, payload); !errors.Is(err, integrations.ErrDuplicateDelivery) {
		t.Fatalf("expected ErrDuplicateDelivery, got %v", err)
	}
	if err := svc.VerifyAndAccept("topsecret", "del-2", "sha256=deadbeef", payload); !errors.Is(err, integrations.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}

	status, err := svc.Dispatch(ctx, "h1", "push", "del-out-1", payload)
	if err != nil || status != http.StatusAccepted {
		t.Fatalf("Dispatch = (%d, %v)", status, err)
	}
	if gotSig != sig {
		t.Fatalf("outbound signature = %q, want %q", gotSig, sig)
	}
}

func TestLinkPreview_MetadataAndSSRF(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<html><head>
				<title>Fallback</title>
				<meta property="og:title" content="Orca &amp; Go"/>
				<meta property="og:description" content="Pure Go daemon"/>
				<meta property="og:image" content="https://example.com/img.png"/>
				<meta property="og:site_name" content="Orca"/>
			</head></html>`))
		case "/json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		case "/big":
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte(strings.Repeat("x", 1024)))
		}
	}))
	defer srv.Close()

	strict := linkpreview.New(linkpreview.Config{})
	if _, err := strict.Fetch(context.Background(), "http://127.0.0.1/ok"); !errors.Is(err, integrations.ErrSSRFBlocked) {
		t.Fatalf("strict fetcher must block loopback, got %v", err)
	}

	allow := integrations.URLGuardOptions{AllowHTTP: true, AllowHosts: map[string]bool{"127.0.0.1": true}}
	f := linkpreview.New(linkpreview.Config{URLGuard: &allow, MaxBytes: 512})
	meta, err := f.Fetch(context.Background(), srv.URL+"/ok")
	if err != nil {
		t.Fatalf("Fetch ok: %v", err)
	}
	if meta.Title != "Orca & Go" || meta.Description != "Pure Go daemon" || meta.SiteName != "Orca" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	if _, err := f.Fetch(context.Background(), srv.URL+"/json"); !errors.Is(err, integrations.ErrInvalidContentType) {
		t.Fatalf("expected ErrInvalidContentType, got %v", err)
	}
	if _, err := f.Fetch(context.Background(), srv.URL+"/big"); !errors.Is(err, integrations.ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}
}

func TestRepoIconsAndAvatars(t *testing.T) {
	cache := repoicons.NewCache()
	icon, ok := cache.Discover("acme/orca", []string{"docs/logo.png", "assets/logo.svg"})
	if !ok || icon.Path != "assets/logo.svg" || icon.MimeType != "image/svg+xml" {
		t.Fatalf("unexpected discovered icon: (%+v, %v)", icon, ok)
	}
	if safe, _ := repoicons.ValidateSVG([]byte(`<svg><script>alert(1)</script></svg>`)); safe {
		t.Fatalf("script SVG must be rejected")
	}
	if safe, _ := repoicons.ValidateSVG([]byte(`<svg onload="x()"></svg>`)); safe {
		t.Fatalf("event handler SVG must be rejected")
	}
	if safe, reason := repoicons.ValidateSVG([]byte(`<svg><circle r="10"/></svg>`)); !safe {
		t.Fatalf("clean SVG rejected: %s", reason)
	}

	avStore := avatars.NewStore()
	a1 := avStore.GetOrGenerate("alice@example.com", 64)
	a2 := avStore.GetOrGenerate("alice@example.com", 64)
	if !bytes.Equal(a1.Data, a2.Data) || a1.MimeType != "image/svg+xml" {
		t.Fatalf("identicon must be deterministic and cached")
	}
	conn := avStore.GetConnectorAvatar("github", 48)
	if !strings.Contains(string(conn.Data), ">GH<") {
		t.Fatalf("expected GH badge SVG, got %s", string(conn.Data))
	}
}
