package shell

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/Code000-211/GORCA/internal/app/ownership"
	"github.com/Code000-211/GORCA/internal/browser/screencast"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

type fakePluginReader struct {
	bySHA     map[string]*AssetBytes
	installed map[string]*AssetBytes
}

func (f *fakePluginReader) ReadBySHA(_ context.Context, sha256 string) (*AssetBytes, error) {
	if a, ok := f.bySHA[sha256]; ok {
		return a, nil
	}
	return nil, os.ErrNotExist
}

func (f *fakePluginReader) ReadInstalled(_ context.Context, pluginKey, contentHash, slot string, _ bool) (*AssetBytes, error) {
	if a, ok := f.installed[pluginKey+"|"+contentHash+"|"+slot]; ok {
		return a, nil
	}
	return nil, os.ErrNotExist
}

type fakeDesktopWindow struct {
	mu        sync.Mutex
	key       string
	title     string
	geom      WindowGeometry
	focused   bool
	closed    bool
	onClosing func()
	events    []string
}

func (w *fakeDesktopWindow) Key() string { return w.key }
func (w *fakeDesktopWindow) SetTitle(title string) {
	w.mu.Lock()
	w.title = title
	w.mu.Unlock()
}
func (w *fakeDesktopWindow) Show() {}
func (w *fakeDesktopWindow) Hide() {}
func (w *fakeDesktopWindow) Focus() {
	w.mu.Lock()
	w.focused = true
	w.mu.Unlock()
}
func (w *fakeDesktopWindow) Close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
}
func (w *fakeDesktopWindow) Geometry() WindowGeometry {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.geom
}
func (w *fakeDesktopWindow) SetGeometry(g WindowGeometry) {
	w.mu.Lock()
	w.geom = g
	w.mu.Unlock()
}
func (w *fakeDesktopWindow) IsFocused() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.focused
}
func (w *fakeDesktopWindow) EmitEvent(name string, _ any) bool {
	w.mu.Lock()
	w.events = append(w.events, name)
	w.mu.Unlock()
	return true
}
func (w *fakeDesktopWindow) OnClosing(fn func()) {
	w.mu.Lock()
	w.onClosing = fn
	w.mu.Unlock()
}

type fakeDesktopRuntime struct {
	mu       sync.Mutex
	inited   bool
	quit     bool
	windows  map[string]*fakeDesktopWindow
	opened   []string
	menu     MenuSpec
	tray     TraySpec
	clipText string
	notifs   []NotificationRequest
}

func newFakeRuntime() *fakeDesktopRuntime {
	return &fakeDesktopRuntime{windows: make(map[string]*fakeDesktopWindow)}
}

func (r *fakeDesktopRuntime) Init(RuntimeConfig) error {
	r.mu.Lock()
	r.inited = true
	r.mu.Unlock()
	return nil
}

func (r *fakeDesktopRuntime) CreateWindow(opts WindowOptions, _ BootState) (DesktopWindow, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w := &fakeDesktopWindow{key: opts.WindowKey, title: opts.Title, geom: opts.Geometry}
	r.windows[opts.WindowKey] = w
	return w, nil
}

func (r *fakeDesktopRuntime) Run() error                           { return nil }
func (r *fakeDesktopRuntime) Quit()                                { r.mu.Lock(); r.quit = true; r.mu.Unlock() }
func (r *fakeDesktopRuntime) Dialogs() DialogService               { return r }
func (r *fakeDesktopRuntime) Clipboard() ClipboardService          { return r }
func (r *fakeDesktopRuntime) Notifications() NotificationService   { return r }
func (r *fakeDesktopRuntime) External() ExternalOpener             { return r }
func (r *fakeDesktopRuntime) Menus() MenuBuilder                   { return r }
func (r *fakeDesktopRuntime) Tray() TrayController                 { return r }
func (r *fakeDesktopRuntime) OpenFile(context.Context, OpenFileOptions) ([]string, error) {
	return []string{"/tmp/selected.txt"}, nil
}
func (r *fakeDesktopRuntime) SaveFile(context.Context, SaveFileOptions) (string, error) {
	return "/tmp/saved.txt", nil
}
func (r *fakeDesktopRuntime) ReadText(context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.clipText, nil
}
func (r *fakeDesktopRuntime) WriteText(_ context.Context, text string) error {
	r.mu.Lock()
	r.clipText = text
	r.mu.Unlock()
	return nil
}
func (r *fakeDesktopRuntime) Notify(_ context.Context, req NotificationRequest) error {
	r.mu.Lock()
	r.notifs = append(r.notifs, req)
	r.mu.Unlock()
	return nil
}
func (r *fakeDesktopRuntime) OpenURL(_ context.Context, rawURL string) error {
	r.mu.Lock()
	r.opened = append(r.opened, rawURL)
	r.mu.Unlock()
	return nil
}
func (r *fakeDesktopRuntime) SetApplicationMenu(spec MenuSpec) error {
	r.mu.Lock()
	r.menu = spec
	r.mu.Unlock()
	return nil
}
func (r *fakeDesktopRuntime) SetTray(spec TraySpec) error {
	r.mu.Lock()
	r.tray = spec
	r.mu.Unlock()
	return nil
}
func (r *fakeDesktopRuntime) Destroy() {}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func publicResolver(_ context.Context, _ string) ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr("151.101.1.69")}, nil
}

func TestSchemeMediaRangeAndGuards(t *testing.T) {
	dir := t.TempDir()
	videoPath := filepath.Join(dir, "clip.mp4")
	payload := []byte("0123456789abcdef")
	if err := os.WriteFile(videoPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	h := NewSchemeHandler(SchemeHandlerOptions{})
	if err := h.Grants().MintMediaGrant(MediaGrant{Token: "tok1", OwnerKey: "main", FilePath: videoPath}); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		method     string
		url        string
		rng        string
		wantStatus int
		wantBody   string
		wantCR     string
	}{
		{"full GET", http.MethodGet, "orca-media://file/tok1", "", http.StatusOK, "0123456789abcdef", ""},
		{"proxy prefix GET", http.MethodGet, DefaultSchemeBase + "/orca-media/file/tok1", "", http.StatusOK, "0123456789abcdef", ""},
		{"HEAD", http.MethodHead, "orca-media://file/tok1", "", http.StatusOK, "", ""},
		{"range bounded", http.MethodGet, "orca-media://file/tok1", "bytes=0-3", http.StatusPartialContent, "0123", "bytes 0-3/16"},
		{"range open-ended", http.MethodGet, "orca-media://file/tok1", "bytes=12-", http.StatusPartialContent, "cdef", "bytes 12-15/16"},
		{"range suffix", http.MethodGet, "orca-media://file/tok1", "bytes=-4", http.StatusPartialContent, "cdef", "bytes 12-15/16"},
		{"range unsatisfiable", http.MethodGet, "orca-media://file/tok1", "bytes=99-120", http.StatusRequestedRangeNotSatisfiable, "", "bytes */16"},
		{"method not allowed", http.MethodPost, "orca-media://file/tok1", "", http.StatusMethodNotAllowed, "", ""},
		{"unknown token", http.MethodGet, "orca-media://file/missing", "", http.StatusNotFound, "", ""},
		{"traversal token", http.MethodGet, DefaultSchemeBase + "/orca-media/file/..%2fsecret", "", http.StatusBadRequest, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.url, nil)
			if tc.rng != "" {
				req.Header.Set("Range", tc.rng)
			}
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != tc.wantStatus {
				t.Fatalf("status got %d want %d", rr.Code, tc.wantStatus)
			}
			if rr.Body.String() != tc.wantBody {
				t.Fatalf("body got %q want %q", rr.Body.String(), tc.wantBody)
			}
			if tc.wantCR != "" && rr.Header().Get("Content-Range") != tc.wantCR {
				t.Fatalf("Content-Range got %q want %q", rr.Header().Get("Content-Range"), tc.wantCR)
			}
		})
	}
}

func TestSchemePreviewTraversalAndSymlinkEscape(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "doc.html"), []byte("<h1>hi</h1>"), 0o600); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secret, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(root, "escape.txt")); err != nil {
		t.Fatal(err)
	}

	grantID := strings.Repeat("a", 32)
	h := NewSchemeHandler(SchemeHandlerOptions{})
	if err := h.Grants().MintPreviewGrant(PreviewGrant{GrantID: grantID, OwnerKey: "main", RootDir: root}); err != nil {
		t.Fatal(err)
	}

	// Valid HTML returns CSP sandbox + nosniff.
	req := httptest.NewRequest(http.MethodGet, "orca-preview://"+grantID+"/doc.html", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Header().Get("Content-Security-Policy"), "sandbox") {
		t.Fatalf("unexpected doc.html response: code=%d csp=%q", rr.Code, rr.Header().Get("Content-Security-Policy"))
	}
	if rr.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff header")
	}

	// Path traversal and symlink escape rejected.
	for _, bad := range []string{
		DefaultSchemeBase + "/orca-preview/" + grantID + "/../secret.txt",
		DefaultSchemeBase + "/orca-preview/" + grantID + "/%2e%2e/secret.txt",
		DefaultSchemeBase + "/orca-preview/" + grantID + "/sub%5csecret.txt",
		"orca-preview://" + grantID + "/escape.txt",
		"orca-preview://not-a-hex-grant/doc.html",
	} {
		rr = httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, bad, nil))
		if rr.Code == http.StatusOK {
			t.Fatalf("expected rejection for %s, got 200", bad)
		}
	}

	// Owner grant revocation clears both preview and media grants.
	h.Grants().RevokeOwnerGrants("main")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "orca-preview://"+grantID+"/doc.html", nil))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after revoke, got %d", rr.Code)
	}
}

func TestSchemeJiraPluginAndConnectorAvatar(t *testing.T) {
	uuid := "123e4567-e89b-12d3-a456-426614174000"
	sha := strings.Repeat("b", 64)
	pluginKey := "acme.demo"
	pluginHash := strings.Repeat("c", 64)

	h := NewSchemeHandler(SchemeHandlerOptions{
		JiraReader: func(_ context.Context, ref string) (*AssetBytes, error) {
			if ref != uuid {
				return nil, os.ErrNotExist
			}
			return &AssetBytes{Data: []byte("PNGDATA"), MIMEType: "image/png"}, nil
		},
		PluginReader: &fakePluginReader{
			bySHA: map[string]*AssetBytes{
				sha: {Data: []byte("SHADATA"), MIMEType: "image/webp", Immutable: true},
			},
			installed: map[string]*AssetBytes{
				pluginKey + "|" + pluginHash + "|font-0-0": {Data: []byte("FONT"), MIMEType: "font/woff2", IsFont: true, Immutable: true},
				pluginKey + "|dev|theme-0-video":           {Data: []byte("0123456789"), MIMEType: "video/mp4"},
			},
		},
		HostResolver: publicResolver,
		HTTPClient: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "avatars.githubusercontent.com" && r.URL.Path == "/redirect-evil" {
					return &http.Response{
						StatusCode: http.StatusFound,
						Header:     http.Header{"Location": {"https://evil.example.com/a.png"}},
						Body:       io.NopCloser(strings.NewReader("")),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"image/png"}},
					Body:       io.NopCloser(bytes.NewReader([]byte("AVATAR"))),
				}, nil
			}),
		},
	})

	// Jira image valid & invalid UUID.
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "orca-jira-image://attachment/"+uuid, nil))
	if rr.Code != http.StatusOK || rr.Body.String() != "PNGDATA" || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("jira image failed: code=%d body=%q", rr.Code, rr.Body.String())
	}
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "orca-jira-image://attachment/not-a-uuid", nil))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for bad jira uuid, got %d", rr.Code)
	}

	// Plugin image SHA + font CORS + dev video range.
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "orca-plugin-image://sha/"+sha, nil))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Header().Get("Cache-Control"), "immutable") {
		t.Fatalf("plugin sha failed: code=%d cc=%q", rr.Code, rr.Header().Get("Cache-Control"))
	}
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "orca-plugin-image://installed/"+pluginKey+"/"+pluginHash+"/font-0-0", nil))
	if rr.Code != http.StatusOK || rr.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("plugin font failed: code=%d cors=%q", rr.Code, rr.Header().Get("Access-Control-Allow-Origin"))
	}
	reqVid := httptest.NewRequest(http.MethodGet, "orca-plugin-image://installed/"+pluginKey+"/dev/theme-0-video", nil)
	reqVid.Header.Set("Range", "bytes=2-5")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, reqVid)
	if rr.Code != http.StatusPartialContent || rr.Body.String() != "2345" || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("plugin dev video failed: code=%d body=%q cc=%q", rr.Code, rr.Body.String(), rr.Header().Get("Cache-Control"))
	}

	// Connector avatar allowlist + SSRF checks.
	goodAvatar := base64.RawURLEncoding.EncodeToString([]byte("https://avatars.githubusercontent.com/u/1"))
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "orca-connector-avatar://image/"+goodAvatar, nil))
	if rr.Code != http.StatusOK || rr.Body.String() != "AVATAR" {
		t.Fatalf("avatar fetch failed: code=%d body=%q", rr.Code, rr.Body.String())
	}

	ssrfTargets := []string{
		"http://avatars.githubusercontent.com/u/1",
		"https://evil.example.com/a.png",
		"https://user:pass@avatars.githubusercontent.com/u/1",
		"https://avatars.githubusercontent.com:8443/u/1",
		"https://avatars.githubusercontent.com/redirect-evil",
	}
	for _, target := range ssrfTargets {
		enc := base64.RawURLEncoding.EncodeToString([]byte(target))
		rr = httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "orca-connector-avatar://image/"+enc, nil))
		if rr.Code != http.StatusForbidden {
			t.Fatalf("expected 403 SSRF block for %s, got %d", target, rr.Code)
		}
	}

	// Private / loopback / link-local / CGNAT IP resolver block.
	for _, ip := range []string{"127.0.0.1", "10.0.0.5", "169.254.169.254", "100.64.0.1", "::1"} {
		_, err := ValidateConnectorAvatarURL(context.Background(), "https://avatars.githubusercontent.com/u/1", func(context.Context, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr(ip)}, nil
		})
		if !errors.Is(err, ErrSSRFBlocked) {
			t.Fatalf("expected ErrSSRFBlocked for IP %s, got %v", ip, err)
		}
	}
}

func TestBootStateInjectionAndThreeHTMLRoots(t *testing.T) {
	assets := fstest.MapFS{
		"index.html":  {Data: []byte("<!doctype html><html><head><title>Orca</title><script type=\"module\" src=\"./assets/index.js\"></script></head><body><div id='root'></div></body></html>")},
		"popout.html": {Data: []byte("<!doctype html><html><head><title>Popout</title><script type=\"module\" src=\"./assets/popout.js\"></script></head><body><div id='root'></div></body></html>")},
		"space.html":  {Data: []byte("<!doctype html><html><head><title>Space</title><script type=\"module\" src=\"./assets/space.js\"></script></head><body><div id='root'></div></body></html>")},
	}
	sh := NewShell(ShellOptions{
		Assets: assets,
		SettingsProvider: func(context.Context) (json.RawMessage, error) {
			return json.RawMessage(`{"theme":"dark","locale":"en","evil":"</script><script>alert(1)"}`), nil
		},
	})

	for _, tc := range []struct {
		path string
		root WindowRoot
	}{
		{"/", WindowRootMain},
		{"/index.html", WindowRootMain},
		{"/popout.html?windowKey=pop-1", WindowRootPopout},
		{"/space.html", WindowRootSpace},
	} {
		rr := httptest.NewRecorder()
		sh.AssetHandler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("%s returned %d", tc.path, rr.Code)
		}
		body := rr.Body.String()
		bootIdx := strings.Index(body, `window.__ORCA_BOOT__=`)
		wailsIdx := strings.Index(body, `<script type="module" src="/wails/runtime.js"></script>`)
		appIdx := strings.Index(body, `src="./assets/`)
		if bootIdx < 0 || wailsIdx < 0 || appIdx < 0 {
			t.Fatalf("%s missing boot/wails/app script tags: %s", tc.path, body)
		}
		if !(bootIdx < wailsIdx && wailsIdx < appIdx) {
			t.Fatalf("%s script order wrong: boot=%d wails=%d app=%d", tc.path, bootIdx, wailsIdx, appIdx)
		}
		if strings.Contains(body, `</script><script>alert(1)`) {
			t.Fatalf("%s failed to escape script tag breakout", tc.path)
		}
		if !strings.Contains(body, `"windowRoot":"`+string(tc.root)+`"`) {
			t.Fatalf("%s missing windowRoot=%s in %s", tc.path, tc.root, body)
		}
	}

	// Idempotent runtime script tag check.
	already := []byte(`<html><head><script type="module" src="/wails/runtime.js"></script></head></html>`)
	out, err := InjectBootState(already, BootState{WindowKey: "index", WindowRoot: WindowRootMain, Platform: "linux"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(out), "/wails/runtime.js") != 1 {
		t.Fatalf("expected single /wails/runtime.js tag, got %s", string(out))
	}

	// Traversal rejected on asset handler.
	rr := httptest.NewRecorder()
	sh.AssetHandler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/../etc/passwd", nil))
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for asset traversal, got %d", rr.Code)
	}
}

func TestWindowManagerOwnershipIntegrationAndRace(t *testing.T) {
	rt := newFakeRuntime()
	ownCore := ownership.NewOwnershipCore()
	own := ownership.NewContractCore(ownCore)
	geomPath := filepath.Join(t.TempDir(), "geom.json")
	wm := NewWindowManager(WindowManagerOptions{
		Runtime:   rt,
		Ownership: own,
		Geometry:  NewMemoryGeometryStore(geomPath),
	})
	ctx := context.Background()

	if _, err := wm.Open(ctx, WindowOptions{WindowKey: "main", Root: WindowRootMain}); err != nil {
		t.Fatal(err)
	}
	if _, err := wm.Open(ctx, WindowOptions{WindowKey: "popout", Root: WindowRootPopout}); err != nil {
		t.Fatal(err)
	}
	if _, err := wm.Open(ctx, WindowOptions{WindowKey: "bad", Root: WindowRoot("nope")}); !errors.Is(err, ErrInvalidWindowRoot) {
		t.Fatalf("expected ErrInvalidWindowRoot, got %v", err)
	}

	// Single-owner claim invariant.
	if _, err := wm.ClaimPTY("pty-1", "main"); err != nil {
		t.Fatal(err)
	}
	if _, err := wm.ClaimPTY("pty-1", "popout"); !errors.Is(err, contracts.ErrAlreadyOwned) {
		t.Fatalf("expected ErrAlreadyOwned, got %v", err)
	}

	// Fenced move + stale fence rejection.
	ticket, err := wm.BeginMovePTY("pty-1", "main", "popout")
	if err != nil {
		t.Fatal(err)
	}
	stale := ticket
	stale.MoveFence++
	if err := wm.CommitMovePTY(stale); !errors.Is(err, contracts.ErrStaleMoveFence) {
		t.Fatalf("expected ErrStaleMoveFence, got %v", err)
	}
	if err := wm.CommitMovePTY(ticket); err != nil {
		t.Fatal(err)
	}
	if owner, ok := own.OwnerOf("pty-1"); !ok || owner != "popout" {
		t.Fatalf("expected owner popout, got %q (%v)", owner, ok)
	}

	// Rehydrate clears held input and aborts in-flight move back to source.
	if _, err := wm.BeginMovePTY("pty-1", "popout", "main"); err != nil {
		t.Fatal(err)
	}
	if err := wm.RehydrateWindow("main"); err != nil {
		t.Fatal(err)
	}
	if owner, ok := own.OwnerOf("pty-1"); !ok || owner != "popout" {
		t.Fatalf("expected owner restored to popout after rehydrate, got %q (%v)", owner, ok)
	}

	// Close releases owned PTYs and persists geometry.
	if err := wm.Close("popout"); err != nil {
		t.Fatal(err)
	}
	if _, ok := own.OwnerOf("pty-1"); ok {
		t.Fatal("expected pty-1 released after window close")
	}
	reloaded := NewMemoryGeometryStore(geomPath)
	if g, ok := reloaded.Load("popout"); !ok || g.Width != 960 || g.Height != 700 {
		t.Fatalf("expected persisted popout geometry, got %+v (%v)", g, ok)
	}

	// Concurrent stress test under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := "space-r"
			_, _ = wm.Open(ctx, WindowOptions{WindowKey: key, Root: WindowRootSpace})
			_, _ = wm.ClaimPTY("pty-race", key)
			wm.BroadcastEvent("pty.output", map[string]int{"id": id})
			_ = wm.Focus(key)
		}(i)
	}
	wg.Wait()
	wm.CloseAll()
}

type testRPCHandlerFunc func(context.Context, contracts.RPCRequest) contracts.RPCResponse

func (f testRPCHandlerFunc) HandleRPC(ctx context.Context, req contracts.RPCRequest) contracts.RPCResponse {
	return f(ctx, req)
}

func TestAutoSpawnerUnixSocketAndMismatch(t *testing.T) {
	userData := t.TempDir()
	sockPath := filepath.Join(userData, "orcad.sock")
	token, err := rpc.GenerateAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	rtID := "rt-test-123"
	srcID := "profile-a"

	var (
		mu      sync.Mutex
		methods []string
	)
	srv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath: sockPath,
		RuntimeID:  rtID,
		SourceID:   srcID,
		AuthToken:  token,
		Handler: testRPCHandlerFunc(func(_ context.Context, req contracts.RPCRequest) contracts.RPCResponse {
			mu.Lock()
			methods = append(methods, req.Method)
			mu.Unlock()
			resp, err := contracts.NewRPCSuccess(req.ID, rtID, map[string]any{"pong": true, "method": req.Method})
			if err != nil {
				return contracts.NewRPCFailure(req.ID, rtID, err)
			}
			return resp
		}),
	})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	if err := rpc.WriteRuntimeMetadata(userData, contracts.RuntimeMetadata{
		RuntimeID: rtID,
		PID:       os.Getpid(),
		AuthToken: &token,
		StartedAt: time.Now().UnixMilli(),
		Transports: []contracts.RuntimeTransportMetadata{
			{Kind: contracts.TransportUnix, Endpoint: sockPath},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Happy path connect + persistent stream + event/binary forwarding + RPC fallback.
	rt := newFakeRuntime()
	spawner := NewAutoSpawner(AutoSpawnerOptions{UserDataPath: userData, SourceID: srcID})
	sh := NewShell(ShellOptions{Runtime: rt, Spawner: spawner})
	if err := sh.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sh.Shutdown(context.Background()) }()

	client := spawner.Client()
	if !client.StreamConnected() {
		t.Fatal("expected persistent DialUnixStream connected")
	}
	mu.Lock()
	probed := slicesContains(methods, "status.get")
	pinged := slicesContains(methods, "runtime.ping")
	mu.Unlock()
	if !probed || pinged {
		t.Fatalf("expected status.get probe without runtime.ping, got methods=%v", methods)
	}

	resp, err := client.Call(context.Background(), "settings.get", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if resp.OK == nil || !*resp.OK || !strings.Contains(string(resp.Result), `"method":"settings.get"`) {
		t.Fatalf("unexpected rpc response: %+v", resp)
	}

	// Broadcast event, 0x74 PTY binary, and 0x62 screencast binary over UnixStream.
	srv.PushEvent("worktree.changed", map[string]any{"id": "wt-1"})
	ptyWire := rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode:   rpc.TerminalOpcodeOutput,
		StreamID: 7,
		Seq:      2,
		Payload:  []byte("hello-pty"),
	})
	srv.PushBinary(contracts.BinaryTagTerminal, ptyWire)
	w, h := 640.0, 480.0
	scWire, err := screencast.EncodeFrame(screencast.Frame{
		Opcode:   screencast.OpcodeFrame,
		Seq:      3,
		Format:   screencast.FormatJPEG,
		Metadata: screencast.FrameMetadata{DeviceWidth: &w, DeviceHeight: &h},
		Image:    []byte{0xff, 0xd8, 0xff, 0xd9},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.PushBinary(contracts.BinaryTagScreencast, scWire)

	waitForEvent := func(want string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			rt.mu.Lock()
			win := rt.windows[string(WindowRootMain)]
			rt.mu.Unlock()
			if win != nil {
				win.mu.Lock()
				found := slicesContains(win.events, want)
				win.mu.Unlock()
				if found {
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for forwarded event %q", want)
	}
	waitForEvent("worktree.changed")
	waitForEvent("pty.binary")
	waitForEvent("terminal.data")
	waitForEvent("browser.screencast.frame")

	// Control packet RPC fallback (ScreencastSink nil -> browser.screencast.ack & browser.screencast).
	if err := sh.RelayScreencastControl(context.Background(), "page-1", screencast.EncodeAck(5)); err != nil {
		t.Fatalf("ack rpc fallback failed: %v", err)
	}
	vpW := 1024.0
	vpH := 768.0
	vpPkt, err := screencast.EncodeUpdateViewport(screencast.ViewportUpdate{
		ViewportWidth:  &vpW,
		ViewportHeight: &vpH,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sh.RelayScreencastControl(context.Background(), "page-1", vpPkt); err != nil {
		t.Fatalf("viewport rpc fallback failed: %v", err)
	}
	if err := sh.Bridge().SendTerminalBinary("pty-1", ptyWire); err != nil {
		t.Fatalf("terminal binary rpc fallback failed: %v", err)
	}
	mu.Lock()
	hasAck := slicesContains(methods, "browser.screencast.ack")
	hasViewport := slicesContains(methods, "browser.screencast")
	hasTermSend := slicesContains(methods, "terminal.send")
	mu.Unlock()
	if !hasAck || !hasViewport || !hasTermSend {
		t.Fatalf("expected screencast/terminal rpc fallbacks, got methods=%v", methods)
	}

	// Wrong SourceID rejected fail-closed.
	bad := NewAutoSpawner(AutoSpawnerOptions{UserDataPath: userData, SourceID: "wrong-profile"})
	if _, err := bad.Connect(context.Background()); err == nil {
		t.Fatal("expected mismatch failure for wrong sourceId")
	}

	// Missing daemon fails closed when SpawnIfMissing=false.
	missing := NewAutoSpawner(AutoSpawnerOptions{UserDataPath: t.TempDir()})
	if _, err := missing.Connect(context.Background()); !errors.Is(err, ErrDaemonUnavailable) {
		t.Fatalf("expected ErrDaemonUnavailable, got %v", err)
	}

	// Managed spawn timeout cleanly kills child process and returns ErrDaemonUnavailable.
	spawnScript := filepath.Join(t.TempDir(), "fake-orcad.sh")
	if err := os.WriteFile(spawnScript, []byte("#!/bin/sh\nsleep 30\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	spawning := NewAutoSpawner(AutoSpawnerOptions{
		UserDataPath:   t.TempDir(),
		BinaryPath:     spawnScript,
		SpawnIfMissing: true,
		ConnectTimeout: 120 * time.Millisecond,
		PollInterval:   20 * time.Millisecond,
	})
	if _, err := spawning.Connect(context.Background()); !errors.Is(err, ErrDaemonUnavailable) {
		t.Fatalf("expected ErrDaemonUnavailable on spawn timeout, got %v", err)
	}
	if spawning.Spawned() {
		t.Fatal("expected spawned child cleaned up after timeout")
	}
}

func TestScreencastBridgeExternalURLAndMenus(t *testing.T) {
	rt := newFakeRuntime()
	var gotCtrl []byte
	sh := NewShell(ShellOptions{
		Runtime: rt,
		ScreencastSink: func(_ context.Context, _ string, pkt []byte) error {
			gotCtrl = append([]byte(nil), pkt...)
			return nil
		},
	})
	if err := sh.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sh.Shutdown(context.Background()) }()

	if len(rt.menu.Items) == 0 || len(rt.tray.Menu.Items) == 0 {
		t.Fatal("expected default menu and tray installed")
	}

	// External URL allowlist.
	if err := sh.OpenExternalURL(context.Background(), "https://orca.dev"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"javascript:alert(1)", "file:///etc/passwd", "data:text/html,hi"} {
		if err := sh.OpenExternalURL(context.Background(), bad); !errors.Is(err, ErrExternalURLBlocked) {
			t.Fatalf("expected ErrExternalURLBlocked for %s, got %v", bad, err)
		}
	}

	// Option-C Screencast 0x62 round-trip compatible with internal/rpc binary mux.
	w := 800.0
	h := 600.0
	wire, err := sh.RelayScreencastFrame(screencast.Frame{
		Opcode:   screencast.OpcodeFrame,
		Seq:      7,
		Format:   screencast.FormatJPEG,
		Metadata: screencast.FrameMetadata{DeviceWidth: &w, DeviceHeight: &h},
		Image:    []byte{0xff, 0xd8, 0xff, 0xd9},
	})
	if err != nil {
		t.Fatal(err)
	}
	if wire[0] != contracts.BinaryTagScreencast {
		t.Fatalf("expected 0x62 prefix, got 0x%02x", wire[0])
	}
	ctrl := screencast.EncodeAck(7)
	if err := sh.RelayScreencastControl(context.Background(), "page-1", ctrl); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotCtrl, ctrl) {
		t.Fatal("control packet mismatch")
	}

	// Window API catalog coverage check via bridge.
	status := sh.Bridge().GetWindowAPIStatus()
	if status["total"] != 107 || status["active"] != 62 || status["consolidated"] != 15 || status["drop_backend"] != 19 || status["drop"] != 11 {
		t.Fatalf("unexpected window api status counts: %+v", status)
	}
}

func slicesContains(items []string, want string) bool {
	for _, it := range items {
		if it == want {
			return true
		}
	}
	return false
}
