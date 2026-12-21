package rpc_test

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestStaticAssetsServingTraversalGzipAndSPA(t *testing.T) {
	root := t.TempDir()
	assetsDir := filepath.Join(root, "assets")
	if err := os.MkdirAll(assetsDir, 0o755); err != nil {
		t.Fatalf("mkdir assets: %v", err)
	}
	htmlBody := "<!doctype html><html><body>orca-web</body></html>"
	if err := os.WriteFile(filepath.Join(root, "web-index.html"), []byte(htmlBody), 0o644); err != nil {
		t.Fatalf("write web-index.html: %v", err)
	}
	jsBody := strings.Repeat("console.log('orca');\n", 100) // > 1024 bytes for gzip
	if err := os.WriteFile(filepath.Join(assetsDir, "app.js"), []byte(jsBody), 0o644); err != nil {
		t.Fatalf("write app.js: %v", err)
	}
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("TOP_SECRET"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	_ = os.Symlink(outside, filepath.Join(assetsDir, "escape.js"))

	h := rpc.NewStaticAssetsHandler(rpc.StaticAssetsOptions{RootDir: root})
	srv := httptest.NewServer(h)
	defer srv.Close()

	// Root serves web-index.html with no-cache.
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != htmlBody {
		t.Fatalf("GET / mismatch: status=%d body=%q", resp.StatusCode, body)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Fatalf("expected no-cache for HTML, got %q", cc)
	}

	// SPA client route falls back to web-index.html.
	resp, err = http.Get(srv.URL + "/workspace/alpha/pane")
	if err != nil {
		t.Fatalf("GET SPA route: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != htmlBody {
		t.Fatalf("SPA fallback failed: status=%d body=%q", resp.StatusCode, body)
	}

	// Asset serves immutable cache-control and gzip when accepted.
	req, _ := http.NewRequest("GET", srv.URL+"/assets/app.js", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /assets/app.js: %v", err)
	}
	if resp.StatusCode != 200 || resp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzipped 200 asset, got status=%d enc=%q", resp.StatusCode, resp.Header.Get("Content-Encoding"))
	}
	if !strings.Contains(resp.Header.Get("Cache-Control"), "immutable") {
		t.Fatalf("expected immutable cache control, got %q", resp.Header.Get("Cache-Control"))
	}
	gr, err := gzip.NewReader(resp.Body)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	inflated, _ := io.ReadAll(gr)
	_ = gr.Close()
	resp.Body.Close()
	if string(inflated) != jsBody {
		t.Fatalf("gzip asset content mismatch")
	}

	// q=0 disables gzip.
	reqNoGz, _ := http.NewRequest("GET", srv.URL+"/assets/app.js", nil)
	reqNoGz.Header.Set("Accept-Encoding", "gzip;q=0")
	resp, err = http.DefaultClient.Do(reqNoGz)
	if err != nil {
		t.Fatalf("GET gzip;q=0: %v", err)
	}
	resp.Body.Close()
	if resp.Header.Get("Content-Encoding") != "" {
		t.Fatalf("expected no gzip for q=0, got %q", resp.Header.Get("Content-Encoding"))
	}

	// Path traversal attempts return 400 (or 404 for symlink escape).
	for _, badPath := range []string{
		"/assets/../../etc/passwd",
		"/%2e%2e/secret.txt",
		"/assets/%5cfoo.js",
	} {
		rec := httptest.NewRecorder()
		reqBad := httptest.NewRequest("GET", "http://127.0.0.1"+badPath, nil)
		h.ServeHTTP(rec, reqBad)
		if rec.Code != 400 && rec.Code != 404 {
			t.Errorf("path %q: expected 400/404, got %d", badPath, rec.Code)
		}
	}
	// Symlink escaping root must not leak secret.
	resp, err = http.Get(srv.URL + "/assets/escape.js")
	if err != nil {
		t.Fatalf("GET symlink escape: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode == 200 || strings.Contains(string(body), "TOP_SECRET") {
		t.Fatalf("symlink escape leaked file: status=%d body=%q", resp.StatusCode, body)
	}

	// POST returns 405 with Allow: GET, HEAD.
	resp, err = http.Post(srv.URL+"/", "text/plain", nil)
	if err != nil {
		t.Fatalf("POST /: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 405 || resp.Header.Get("Allow") != "GET, HEAD" {
		t.Fatalf("expected 405 Allow: GET, HEAD, got status=%d allow=%q", resp.StatusCode, resp.Header.Get("Allow"))
	}

	// Proxy-prefixed asset path resolves to /assets/app.js.
	resp, err = http.Get(srv.URL + "/proxy/subpath/assets/app.js")
	if err != nil {
		t.Fatalf("GET proxy asset: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 for proxy-prefixed asset, got %d", resp.StatusCode)
	}
}
