package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Code000-211/GORCA/internal/browser/screencast"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func newTestBrowserFacadeDaemon(t *testing.T, maxBrowserPages int) (*Daemon, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	sockDir, err := os.MkdirTemp("/tmp", "orca-bc-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.DisableLiveBrowser = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-browser-facade"
	if maxBrowserPages > 0 {
		cfg.MaxBrowserPages = maxBrowserPages
	}

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start daemon: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = d.Stop(stopCtx)
		browserFacadeRegistry.Delete(d)
	})
	d.registerBrowserComputerDomainFacades(d.Router())
	return d, ctx
}

func rpcCallRaw(d *Daemon, ctx context.Context, method string, params any) contracts.RPCResponse {
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			panic(err)
		}
		raw = b
	}
	return d.Router().HandleRPC(ctx, contracts.RPCRequest{
		ID:     "test-" + method,
		Method: method,
		Params: raw,
	})
}

func rpcMustOK(t *testing.T, d *Daemon, ctx context.Context, method string, params any) map[string]any {
	t.Helper()
	resp := rpcCallRaw(d, ctx, method, params)
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("RPC %s failed unexpectedly: %+v", method, resp.Error)
	}
	var out map[string]any
	if len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, &out); err != nil {
			t.Fatalf("unmarshal result for %s: %v", method, err)
		}
	}
	return out
}

func rpcMustErrCode(t *testing.T, d *Daemon, ctx context.Context, method string, params any, wantCode string) {
	t.Helper()
	resp := rpcCallRaw(d, ctx, method, params)
	if resp.OK != nil && *resp.OK {
		t.Fatalf("expected RPC %s to fail with %q, but succeeded: %s", method, wantCode, string(resp.Result))
	}
	if resp.Error == nil || resp.Error.Code != wantCode {
		t.Fatalf("expected RPC %s error code %q, got %+v", method, wantCode, resp.Error)
	}
}

func TestFacadeBrowserComputerAll179Registered(t *testing.T) {
	d, ctx := newTestBrowserFacadeDaemon(t, 8)

	wantCounts := map[string]int{
		"browser":              135,
		"desktopBrowserBridge": 7,
		"computer":             16,
		"emulator":             21,
	}
	gotCounts := make(map[string]int)
	var assigned []string
	for _, m := range contracts.RPCMethods {
		ns := strings.SplitN(m, ".", 2)[0]
		if _, ok := wantCounts[ns]; ok {
			gotCounts[ns]++
			assigned = append(assigned, m)
		}
	}
	for ns, want := range wantCounts {
		if gotCounts[ns] != want {
			t.Fatalf("catalog count mismatch for %s: got %d, want %d", ns, gotCounts[ns], want)
		}
	}
	if len(assigned) != 179 {
		t.Fatalf("expected 179 assigned methods, got %d", len(assigned))
	}

	// Ensure a tab exists so page-scoped methods hit real logic.
	rpcMustOK(t, d, ctx, "browser.tabCreate", map[string]any{"pageId": "cov-p1", "url": "https://example.com"})

	for _, method := range assigned {
		resp := rpcCallRaw(d, ctx, method, map[string]any{"pageId": "cov-p1"})
		if resp.Error != nil {
			if resp.Error.Code == "not_implemented" || resp.Error.Code == "method_not_found" {
				t.Errorf("method %s returned forbidden error code %q: %s", method, resp.Error.Code, resp.Error.Message)
			}
		}
	}
}

func TestFacadeBrowserComputerPoolInvariants(t *testing.T) {
	d, ctx := newTestBrowserFacadeDaemon(t, 2)
	s := d.browserFacade()

	// 1. Open p1 and p2 (fills maxPages=2).
	p1 := rpcMustOK(t, d, ctx, "browser.tabCreate", map[string]any{"pageId": "p1", "url": "https://one.example"})
	rpcMustOK(t, d, ctx, "browser.tabCreate", map[string]any{"pageId": "p2", "url": "https://two.example"})
	pid1 := uint64(p1["pid"].(float64))

	// Lease p1 directly on d.browserPool.
	tok1, epoch1, gen1, err := d.browserPool.AcquireLeaseWithAuthority(pid1, 1)
	if err != nil {
		t.Fatalf("AcquireLeaseWithAuthority: %v", err)
	}

	// 2. Closing a leased page fails closed (page_not_idle).
	rpcMustErrCode(t, d, ctx, "browser.tabClose", map[string]any{"pageId": "p1"}, "page_not_idle")

	// 3. Opening p3 evicts idle p2, never leased p1.
	rpcMustOK(t, d, ctx, "browser.tabCreate", map[string]any{"pageId": "p3", "url": "https://three.example"})
	listed := rpcMustOK(t, d, ctx, "browser.tabList", nil)
	if int(listed["activeCount"].(float64)) != 2 {
		t.Fatalf("expected activeCount=2 after eviction, got %v", listed["activeCount"])
	}
	tabs := listed["tabs"].([]any)
	found := map[string]bool{}
	for _, item := range tabs {
		found[item.(map[string]any)["pageId"].(string)] = true
	}
	if !found["p1"] || !found["p3"] || found["p2"] {
		t.Fatalf("unexpected tabs after eviction: %v", found)
	}

	// 4. Unfenced caller while p1 is leased fails closed (lease_revoked).
	rpcMustErrCode(t, d, ctx, "browser.click", map[string]any{"pageId": "p1", "selector": "#ok"}, "lease_revoked")

	// Fenced caller with valid (token, epoch, gen) succeeds.
	rpcMustOK(t, d, ctx, "browser.click", map[string]any{
		"pageId": "p1", "selector": "#ok",
		"token": tok1, "authorityEpoch": epoch1, "hostGeneration": gen1,
	})

	// 5. JS dialog open blocks commands until dialogAccept resolves it.
	d.browserPool.BrowserDialogOpened()
	rpcMustErrCode(t, d, ctx, "browser.mouseClick", map[string]any{
		"pageId": "p1", "x": 10, "y": 20,
		"token": tok1, "authorityEpoch": epoch1, "hostGeneration": gen1,
	}, "dialog_open")
	rpcMustErrCode(t, d, ctx, "browser.goto", map[string]any{"pageId": "p3", "url": "https://blocked.example"}, "dialog_open")

	rpcMustOK(t, d, ctx, "browser.dialogAccept", map[string]any{"pageId": "p1"})
	if d.browserPool.Snapshot().DialogOpen {
		t.Fatal("expected dialogOpen=false after browser.dialogAccept")
	}

	// 6. Authority rotation fences stale (epoch, gen).
	newEpoch, newGen := d.browserPool.RotateAuthorityEpoch()
	rpcMustErrCode(t, d, ctx, "browser.mouseClick", map[string]any{
		"pageId": "p1", "x": 10, "y": 20,
		"token": tok1, "authorityEpoch": epoch1, "hostGeneration": gen1,
	}, "stale_authority")
	rpcMustOK(t, d, ctx, "browser.mouseClick", map[string]any{
		"pageId": "p1", "x": 10, "y": 20,
		"token": tok1, "authorityEpoch": newEpoch, "hostGeneration": newGen,
	})

	// 7. reclaimForDesktop enforces HumanTakeover revocation.
	rec := rpcMustOK(t, d, ctx, "browser.screencast.reclaimForDesktop", map[string]any{"pageId": "p1"})
	if rec["revokedLease"] != true {
		t.Fatalf("expected revokedLease=true, got %v", rec)
	}
	rpcMustErrCode(t, d, ctx, "browser.keypress", map[string]any{
		"pageId": "p1", "key": "Enter",
		"token": tok1, "authorityEpoch": newEpoch, "hostGeneration": newGen,
	}, "lease_revoked")

	// 8. Cookie approval generation gating.
	oldCookieGen := d.browserPool.CookieApprovalGen()
	rpcMustOK(t, d, ctx, "browser.cookie.set", map[string]any{
		"name": "sid", "value": "abc", "domain": "example.com", "approvalGen": oldCookieGen,
	})
	cleared := rpcMustOK(t, d, ctx, "browser.profileClearCookies", nil)
	if uint64(cleared["cookieApprovalGen"].(float64)) <= oldCookieGen {
		t.Fatalf("expected cookieApprovalGen to advance past %d, got %v", oldCookieGen, cleared["cookieApprovalGen"])
	}
	rpcMustErrCode(t, d, ctx, "browser.cookie.set", map[string]any{
		"name": "sid", "value": "stale", "domain": "example.com", "approvalGen": oldCookieGen,
	}, "stale_cookie_approval")

	// 9. Partition retirement refuses active pages and blocks new tabCreate.
	rpcMustOK(t, d, ctx, "browser.profileCreate", map[string]any{"id": "work", "name": "Work"})
	rpcMustErrCode(t, d, ctx, "browser.profileDelete", map[string]any{"id": "work", "retire": true}, "partition_in_use")
	rpcMustOK(t, d, ctx, "browser.tabClose", map[string]any{"pageId": "p1"})
	rpcMustOK(t, d, ctx, "browser.tabClose", map[string]any{"pageId": "p3"})
	rpcMustOK(t, d, ctx, "browser.profileDelete", map[string]any{"id": "work", "retire": true})

	if err := d.browserPool.BeginPartitionRetirement(); err != nil {
		t.Fatalf("BeginPartitionRetirement: %v", err)
	}
	rpcMustErrCode(t, d, ctx, "browser.tabCreate", map[string]any{"pageId": "blocked"}, "partition_retiring")
	if err := d.browserPool.FinishPartitionRetirement(); err != nil {
		t.Fatalf("FinishPartitionRetirement: %v", err)
	}

	if err := d.browserPool.CheckInvariant(); err != nil {
		t.Fatalf("pool invariant violated: %v", err)
	}
	_ = s
}

func TestFacadeBrowserComputerBrowserWorkflows(t *testing.T) {
	d, ctx := newTestBrowserFacadeDaemon(t, 4)

	rpcMustOK(t, d, ctx, "browser.tabCreate", map[string]any{"pageId": "w1", "url": "https://a.example", "title": "A"})
	rpcMustOK(t, d, ctx, "browser.goto", map[string]any{"pageId": "w1", "url": "https://b.example", "title": "B"})
	back := rpcMustOK(t, d, ctx, "browser.back", map[string]any{"pageId": "w1"})
	if back["url"] != "https://a.example" {
		t.Fatalf("expected back url https://a.example, got %v", back["url"])
	}
	fwd := rpcMustOK(t, d, ctx, "browser.forward", map[string]any{"pageId": "w1"})
	if fwd["url"] != "https://b.example" {
		t.Fatalf("expected forward url https://b.example, got %v", fwd["url"])
	}

	// Clipboard round-trip through FencedInputProxy.
	rpcMustOK(t, d, ctx, "browser.clipboardWrite", map[string]any{"pageId": "w1", "text": "hello-orca"})
	clip := rpcMustOK(t, d, ctx, "browser.clipboardRead", map[string]any{"pageId": "w1"})
	if clip["text"] != "hello-orca" {
		t.Fatalf("expected clipboard hello-orca, got %v", clip["text"])
	}

	// Snapshot + treeDiff.
	rpcMustOK(t, d, ctx, "browser.snapshot", map[string]any{"pageId": "w1", "treeDiff": false})
	snap2 := rpcMustOK(t, d, ctx, "browser.snapshot", map[string]any{"pageId": "w1", "treeDiff": true})
	if snap2["treeDiff"] == nil {
		t.Fatalf("expected compact treeDiff on identical consecutive snapshot, got %v", snap2)
	}

	// Password CSV import via profileImportFromBrowser & identity match.
	csv := "url,username,password,name\nhttps://b.example/login,alice,s3cr3t,Example\n"
	imp := rpcMustOK(t, d, ctx, "browser.profileImportFromBrowser", map[string]any{"browser": "chrome", "csv": csv})
	pwSum := imp["passwords"].(map[string]any)
	if int(pwSum["Added"].(float64)) != 1 {
		t.Fatalf("expected 1 imported password, got %v", pwSum)
	}
	ident := rpcMustOK(t, d, ctx, "browser.identity.get", map[string]any{"pageId": "w1"})
	exact := ident["matches"].(map[string]any)["exact"].([]any)
	if len(exact) != 1 {
		t.Fatalf("expected 1 exact password match, got %v", ident)
	}

	// PDF lifecycle.
	pdf := rpcMustOK(t, d, ctx, "browser.pdf", map[string]any{"pageId": "w1"})
	pdfID := pdf["id"].(string)
	readPDF := rpcMustOK(t, d, ctx, "browser.readPrintPdf", map[string]any{"id": pdfID})
	if readPDF["id"] != pdfID {
		t.Fatalf("unexpected readPrintPdf: %v", readPDF)
	}
	rpcMustOK(t, d, ctx, "browser.releasePrintPdf", map[string]any{"id": pdfID})

	// Storage local & session.
	rpcMustOK(t, d, ctx, "browser.storage.local.set", map[string]any{"pageId": "w1", "key": "k1", "value": "v1"})
	lv := rpcMustOK(t, d, ctx, "browser.storage.local.get", map[string]any{"pageId": "w1", "key": "k1"})
	if lv["value"] != "v1" {
		t.Fatalf("expected v1, got %v", lv)
	}
	rpcMustOK(t, d, ctx, "browser.storage.local.clear", map[string]any{"pageId": "w1"})

	// Screencast start/ack/unsubscribe + viewport.
	sc := rpcMustOK(t, d, ctx, "browser.screencast", map[string]any{"pageId": "w1", "quality": 65, "maxWidth": 1024, "maxHeight": 600})
	if sc["active"] != true {
		t.Fatalf("expected screencast active=true, got %v", sc)
	}
	rpcMustOK(t, d, ctx, "browser.viewport", map[string]any{"pageId": "w1", "width": 1440, "height": 900})
	rpcMustOK(t, d, ctx, "browser.screencast.ack", map[string]any{"pageId": "w1", "seq": 3})
	rpcMustOK(t, d, ctx, "browser.screencast.unsubscribe", map[string]any{"pageId": "w1"})

	// Grab watch -> pickedPresent -> await.
	rpcMustOK(t, d, ctx, "browser.grab.watch", map[string]any{"pageId": "w1"})
	rpcMustOK(t, d, ctx, "browser.grab.pickedPresent", map[string]any{"pageId": "w1", "picked": map[string]any{"tag": "button"}})
	awaited := rpcMustOK(t, d, ctx, "browser.grab.await", map[string]any{"pageId": "w1"})
	if awaited["picked"] == nil {
		t.Fatalf("expected picked element from grab.await, got %v", awaited)
	}

	// clientHost fileChannel & desktopBrowserBridge round-trip.
	fc := rpcMustOK(t, d, ctx, "browser.clientHost.fileChannel.begin", map[string]any{"pageId": "w1", "filename": "a.txt"})
	fcID := fc["channel"].(map[string]any)["id"].(string)
	rpcMustOK(t, d, ctx, "browser.clientHost.fileChannel.write", map[string]any{"id": fcID, "data": "orca"})
	rd := rpcMustOK(t, d, ctx, "browser.clientHost.fileChannel.read", map[string]any{"id": fcID})
	decoded, _ := base64.StdEncoding.DecodeString(rd["data"].(string))
	if string(decoded) != "orca" {
		t.Fatalf("expected fileChannel data 'orca', got %q", string(decoded))
	}
	rpcMustOK(t, d, ctx, "browser.clientHost.fileChannel.abort", map[string]any{"id": fcID})

	rpcMustOK(t, d, ctx, "desktopBrowserBridge.attach", map[string]any{"bridgeId": "b1"})
	rpcMustOK(t, d, ctx, "desktopBrowserBridge.downloadWrite", map[string]any{"id": "dl-1", "data": "hello"})
	dbr := rpcMustOK(t, d, ctx, "desktopBrowserBridge.fileRead", map[string]any{"id": "dl-1"})
	dbrBytes, _ := base64.StdEncoding.DecodeString(dbr["data"].(string))
	if string(dbrBytes) != "hello" {
		t.Fatalf("expected bridge fileRead 'hello', got %q", string(dbrBytes))
	}
	rpcMustOK(t, d, ctx, "desktopBrowserBridge.downloadAbort", map[string]any{"id": "dl-1"})
	rpcMustErrCode(t, d, ctx, "desktopBrowserBridge.downloadWrite", map[string]any{"id": "dl-1", "data": "more"}, "invalid_params")
}

func TestFacadeBrowserComputerAtspiBridge(t *testing.T) {
	// Even if desktop env vars are set to fake values with no real D-Bus/AT-SPI
	// or display server, the real LinuxHostComputerBackend MUST NOT fabricate
	// status: "granted".
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/nonexistent/orca-test-dbus.sock")
	t.Setenv("DISPLAY", "")
	t.Setenv("WAYLAND_DISPLAY", "")

	d, ctx := newTestBrowserFacadeDaemon(t, 2)

	caps := rpcMustOK(t, d, ctx, "computer.capabilities", nil)
	if caps["desktopSessionReady"] != false {
		t.Fatalf("expected truthful desktopSessionReady=false without display/dbus, got %v", caps)
	}
	if caps["status"] == "granted" {
		t.Fatalf("expected truthful non-granted status without live AT-SPI/display, got %v", caps)
	}
	perm := rpcMustOK(t, d, ctx, "computer.permissionsStatus", nil)
	if perm["status"] != "unavailable" {
		t.Fatalf("expected unavailable status without live desktop session, got %v", perm)
	}
	if perm["accessibility"] != false || perm["screenCapture"] != false {
		t.Fatalf("expected accessibility=false and screenCapture=false, got %v", perm)
	}
	permFull := rpcMustOK(t, d, ctx, "computer.permissions", nil)
	if permFull["status"] != "unavailable" {
		t.Fatalf("expected computer.permissions unavailable, got %v", permFull)
	}

	// Blocked password manager apps are strictly refused everywhere.
	for _, app := range []string{"1Password", "Bitwarden", "LastPass"} {
		rpcMustErrCode(t, d, ctx, "computer.launchApp", map[string]any{"app": app}, "computer_blocked_app")
		rpcMustErrCode(t, d, ctx, "computer.listWindows", map[string]any{"app": app}, "computer_blocked_app")
		rpcMustErrCode(t, d, ctx, "computer.click", map[string]any{"app": app, "x": 1, "y": 2}, "computer_blocked_app")
		rpcMustErrCode(t, d, ctx, "computer.typeText", map[string]any{"app": app, "text": "x"}, "computer_blocked_app")
	}

	// Non-blocked app on headless Linux fails closed with computer_unavailable (never not_implemented).
	rpcMustErrCode(t, d, ctx, "computer.getAppState", map[string]any{"app": "Firefox"}, "computer_unavailable")
	rpcMustErrCode(t, d, ctx, "computer.listApps", nil, "computer_unavailable")
	rpcMustErrCode(t, d, ctx, "computer.launchApp", map[string]any{"app": "true"}, "computer_unavailable")
}

func TestFacadeBrowserComputerReadImageConfinement(t *testing.T) {
	d, ctx := newTestBrowserFacadeDaemon(t, 2)

	// Arbitrary host paths and parent traversals MUST fail closed.
	rpcMustErrCode(t, d, ctx, "browser.readImage", map[string]any{"path": "/etc/passwd"}, "path_not_allowed")
	rpcMustErrCode(t, d, ctx, "browser.readImage", map[string]any{"path": "/etc/hosts"}, "path_not_allowed")
	rpcMustErrCode(t, d, ctx, "browser.readImage", map[string]any{"path": "../secret.png"}, "path_not_allowed")
	rpcMustErrCode(t, d, ctx, "browser.readImage", map[string]any{"path": "sub/../../etc/passwd"}, "path_not_allowed")
	rpcMustErrCode(t, d, ctx, "browser.readImage", map[string]any{"path": "bad\x00.png"}, "path_not_allowed")

	// Symlink inside an allowed directory pointing to /etc/passwd MUST fail closed.
	browserDir := filepath.Join(d.cfg.DataRoot, "browser")
	if err := os.MkdirAll(browserDir, 0o700); err != nil {
		t.Fatalf("mkdir browserDir: %v", err)
	}
	symPath := filepath.Join(browserDir, "evil.png")
	if err := os.Symlink("/etc/passwd", symPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	rpcMustErrCode(t, d, ctx, "browser.readImage", map[string]any{"path": symPath}, "path_not_allowed")
	rpcMustErrCode(t, d, ctx, "browser.readImage", map[string]any{"path": "evil.png"}, "path_not_allowed")

	// Regular files inside <DataRoot>/browser, <DataRoot>/clipboard, <DataRoot>/artifacts,
	// and os.TempDir() are permitted.
	want := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	for _, sub := range []string{"browser", "clipboard", "artifacts"} {
		dir := filepath.Join(d.cfg.DataRoot, sub)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", sub, err)
		}
		p := filepath.Join(dir, "ok.png")
		if err := os.WriteFile(p, want, 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		res := rpcMustOK(t, d, ctx, "browser.readImage", map[string]any{"path": p})
		got, err := base64.StdEncoding.DecodeString(res["data"].(string))
		if err != nil || string(got) != string(want) {
			t.Fatalf("readImage %s mismatch: err=%v got=%x", p, err, got)
		}
	}
	relRes := rpcMustOK(t, d, ctx, "browser.readImage", map[string]any{"path": "ok.png"})
	if int(relRes["size"].(float64)) != len(want) {
		t.Fatalf("expected relative readImage size=%d, got %v", len(want), relRes)
	}
	tmpImg := filepath.Join(t.TempDir(), "tmp.png")
	if err := os.WriteFile(tmpImg, want, 0o600); err != nil {
		t.Fatalf("write tmpImg: %v", err)
	}
	tmpRes := rpcMustOK(t, d, ctx, "browser.readImage", map[string]any{"path": tmpImg})
	if int(tmpRes["size"].(float64)) != len(want) {
		t.Fatalf("expected temp readImage size=%d, got %v", len(want), tmpRes)
	}
}

func TestFacadeBrowserComputerScreencastBroadcastAndControl(t *testing.T) {
	d, ctx := newTestBrowserFacadeDaemon(t, 4)

	evCh, unsubEv := d.Events().Subscribe(64)
	defer unsubEv()

	tok := *d.BootstrapMetadata().AuthToken
	stream, err := rpc.DialUnixStream(ctx, d.cfg.SocketPath, tok)
	if err != nil {
		t.Fatalf("DialUnixStream: %v", err)
	}
	defer stream.Close()

	unregSC, err := d.RegisterScreencastConnection("sc-test-1")
	if err != nil {
		t.Fatalf("RegisterScreencastConnection: %v", err)
	}
	defer unregSC()

	// Spin up a local mock CDP WebSocket endpoint exercising WSCDPTransport end-to-end.
	var cmdMu sync.Mutex
	var seenMethods []string
	var viewportWidths []float64
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	frameSent := make(chan struct{}, 1)
	wsClosed := make(chan struct{}, 1)
	fakeFrame := []byte{0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 'J', 'F', 'I', 'F'}
	cdpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, uerr := upgrader.Upgrade(w, r, nil)
		if uerr != nil {
			return
		}
		defer func() {
			_ = conn.Close()
			select {
			case wsClosed <- struct{}{}:
			default:
			}
		}()
		var writeMu sync.Mutex
		writeJSON := func(v any) error {
			writeMu.Lock()
			defer writeMu.Unlock()
			return conn.WriteJSON(v)
		}
		for {
			_, raw, rerr := conn.ReadMessage()
			if rerr != nil {
				return
			}
			var req struct {
				ID     int64          `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			if jerr := json.Unmarshal(raw, &req); jerr != nil {
				continue
			}
			cmdMu.Lock()
			seenMethods = append(seenMethods, req.Method)
			if req.Method == "Emulation.setDeviceMetricsOverride" {
				if wv, ok := req.Params["width"].(float64); ok {
					viewportWidths = append(viewportWidths, wv)
				}
			}
			cmdMu.Unlock()

			var result any = map[string]any{}
			switch req.Method {
			case "Runtime.evaluate":
				expr, _ := req.Params["expression"].(string)
				if strings.Contains(expr, "JSON.stringify") {
					result = map[string]any{
						"result": map[string]any{
							"type":  "string",
							"value": `{"title":"CDP Title","url":"https://cdp.example/live","text":"Hello CDP"}`,
						},
					}
				} else {
					result = map[string]any{
						"result": map[string]any{"type": "string", "value": "eval-from-cdp"},
					}
				}
			case "Page.captureScreenshot":
				result = map[string]any{"data": base64.StdEncoding.EncodeToString([]byte("real-png-bytes"))}
			case "Page.printToPDF":
				result = map[string]any{"data": base64.StdEncoding.EncodeToString([]byte("%PDF-1.7-real"))}
			}
			_ = writeJSON(map[string]any{"id": req.ID, "result": result})

			if req.Method == "Page.startScreencast" {
				select {
				case frameSent <- struct{}{}:
					go func() {
						_ = writeJSON(map[string]any{
							"method": "Page.screencastFrame",
							"params": map[string]any{
								"data":      base64.StdEncoding.EncodeToString(fakeFrame),
								"sessionId": 1,
								"metadata": map[string]any{
									"deviceWidth":  800,
									"deviceHeight": 600,
								},
							},
						})
					}()
				default:
				}
			}
		}
	}))
	defer cdpSrv.Close()
	wsURL := "ws" + strings.TrimPrefix(cdpSrv.URL, "http")

	created := rpcMustOK(t, d, ctx, "browser.tabCreate", map[string]any{
		"pageId": "cdp-1",
		"url":    "https://cdp.example",
		"cdpUrl": wsURL,
	})
	if created["cdpConnected"] != true || created["live"] != true {
		t.Fatalf("expected live cdp tab, got %v", created)
	}

	rpcMustOK(t, d, ctx, "browser.goto", map[string]any{"pageId": "cdp-1", "url": "https://cdp.example/live"})
	evRes := rpcMustOK(t, d, ctx, "browser.eval", map[string]any{"pageId": "cdp-1", "expression": "1+1"})
	if evRes["result"] != "eval-from-cdp" {
		t.Fatalf("expected eval result from WSCDPTransport, got %v", evRes)
	}
	rpcMustOK(t, d, ctx, "browser.click", map[string]any{"pageId": "cdp-1", "selector": "#btn"})
	rpcMustOK(t, d, ctx, "browser.mouseClick", map[string]any{"pageId": "cdp-1", "x": 15, "y": 25})
	rpcMustOK(t, d, ctx, "browser.keypress", map[string]any{"pageId": "cdp-1", "key": "Enter"})
	shot := rpcMustOK(t, d, ctx, "browser.screenshot", map[string]any{"pageId": "cdp-1"})
	shotBytes, _ := base64.StdEncoding.DecodeString(shot["data"].(string))
	if string(shotBytes) != "real-png-bytes" {
		t.Fatalf("expected real screenshot bytes from CDP, got %q", string(shotBytes))
	}
	pdf := rpcMustOK(t, d, ctx, "browser.pdf", map[string]any{"pageId": "cdp-1"})
	pdfBytes, _ := base64.StdEncoding.DecodeString(pdf["data"].(string))
	if string(pdfBytes) != "%PDF-1.7-real" {
		t.Fatalf("expected real PDF bytes from CDP, got %q", string(pdfBytes))
	}
	snap := rpcMustOK(t, d, ctx, "browser.snapshot", map[string]any{"pageId": "cdp-1"})
	if snap["title"] != "CDP Title" || !strings.Contains(snap["treeText"].(string), "Hello CDP") {
		t.Fatalf("expected live DOM snapshot from CDP, got %v", snap)
	}

	// Start screencast and verify live 0x62 broadcast + EventBus event.
	rpcMustOK(t, d, ctx, "browser.screencast", map[string]any{"pageId": "cdp-1", "quality": 70})

	gotBusEvent := false
	deadline := time.After(3 * time.Second)
	for !gotBusEvent {
		select {
		case ev := <-evCh:
			if ev.Topic == "browser.screencast.frame" {
				gotBusEvent = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for browser.screencast.frame EventBus event")
		}
	}

	gotUnixFrame := false
	deadline = time.After(3 * time.Second)
	for !gotUnixFrame {
		select {
		case sf, ok := <-stream.Events():
			if !ok {
				t.Fatal("unix stream closed before screencast frame")
			}
			if sf.Type == "binary" && sf.Tag == contracts.BinaryTagScreencast {
				raw, derr := base64.StdEncoding.DecodeString(sf.DataB64)
				if derr != nil {
					t.Fatalf("decode screencast frame: %v", derr)
				}
				dec, derr := screencast.DecodeFrame(raw)
				if derr == nil && string(dec.Image) == string(fakeFrame) {
					gotUnixFrame = true
				}
			}
		case <-deadline:
			t.Fatal("timed out waiting for live 0x62 frame broadcast on Unix stream")
		}
	}

	// Inbound 0x62 Ack and UpdateViewport control packets via BinaryMuxRouter.
	ackPkt := screencast.EncodeAck(9)
	if err := d.BinaryRouter().Dispatch("sc-test-1", ackPkt); err != nil {
		t.Fatalf("dispatch inbound ack: %v", err)
	}
	vpW := 1024.0
	vpH := 768.0
	vpPkt, err := screencast.EncodeUpdateViewport(screencast.ViewportUpdate{
		ViewportWidth:  &vpW,
		ViewportHeight: &vpH,
	})
	if err != nil {
		t.Fatalf("EncodeUpdateViewport: %v", err)
	}
	if err := d.BinaryRouter().Dispatch("sc-test-1", vpPkt); err != nil {
		t.Fatalf("dispatch inbound viewport update: %v", err)
	}

	s := d.browserFacade()
	s.mu.Lock()
	seq := s.tabs["cdp-1"].screencastSeq
	gotW := s.tabs["cdp-1"].viewport.Width
	s.mu.Unlock()
	if seq < 9 || gotW != 1024 {
		t.Fatalf("expected inbound control applied (seq>=9, width=1024), got seq=%d width=%d", seq, gotW)
	}

	// browser.screencast.ack forwards req.Seq and rejects overflow past uint32.
	ackRes := rpcMustOK(t, d, ctx, "browser.screencast.ack", map[string]any{"pageId": "cdp-1", "seq": 12})
	if uint64(ackRes["seq"].(float64)) != 12 {
		t.Fatalf("expected ack seq=12, got %v", ackRes)
	}
	rpcMustErrCode(t, d, ctx, "browser.screencast.ack", map[string]any{"pageId": "cdp-1", "seq": uint64(math.MaxUint32) + 1}, "invalid_params")

	cmdMu.Lock()
	seen := strings.Join(seenMethods, ",")
	vw := append([]float64(nil), viewportWidths...)
	cmdMu.Unlock()
	for _, wantMethod := range []string{"Page.navigate", "Runtime.evaluate", "Input.dispatchMouseEvent", "Input.dispatchKeyEvent", "Page.captureScreenshot", "Page.printToPDF", "Page.startScreencast", "Emulation.setDeviceMetricsOverride"} {
		if !strings.Contains(seen, wantMethod) {
			t.Errorf("expected real CDP method %q in [%s]", wantMethod, seen)
		}
	}
	found1024 := false
	for _, wv := range vw {
		if wv == 1024 {
			found1024 = true
			break
		}
	}
	if !found1024 {
		t.Errorf("expected viewport update width=1024 sent to CDP, got %v", vw)
	}

	// Closing tab closes real WSCDPTransport cleanly without holding s.mu.
	rpcMustOK(t, d, ctx, "browser.tabClose", map[string]any{"pageId": "cdp-1"})
	select {
	case <-wsClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("expected mock CDP WebSocket closed after browser.tabClose")
	}
}

func TestFacadeBrowserComputerEmulatorAndAVCC(t *testing.T) {
	d, ctx := newTestBrowserFacadeDaemon(t, 2)

	// Start a local AVCC stream server emitting config + keyframe packets.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(screencast.EncodeAvccPacket(screencast.AvccDescriptionTag, []byte{1, 2, 3}))
		_, _ = w.Write(screencast.EncodeAvccPacket(screencast.AvccKeyFrameTag, []byte{4, 5, 6, 7}))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	avail := rpcMustOK(t, d, ctx, "emulator.availability", nil)
	if int(avail["stallMs"].(float64)) != screencast.StallMs {
		t.Fatalf("expected stallMs=%d, got %v", screencast.StallMs, avail["stallMs"])
	}

	rpcMustOK(t, d, ctx, "emulator.attach", map[string]any{
		"deviceId":  "avd-1",
		"name":      "Pixel 9",
		"platform":  "android",
		"streamUrl": srv.URL,
	})
	rpcMustOK(t, d, ctx, "emulator.launch", map[string]any{
		"deviceId": "ios-1",
		"name":     "iPhone 16",
		"platform": "ios",
	})

	// Wait briefly for AVCC stream frames to be parsed.
	deadline := time.Now().Add(2 * time.Second)
	s := d.browserFacade()
	for time.Now().Before(deadline) {
		s.mu.Lock()
		fc := s.emuSessions["avd-1"].LastFrameCount
		s.mu.Unlock()
		if fc >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	s.mu.Lock()
	gotFrames := s.emuSessions["avd-1"].LastFrameCount
	s.mu.Unlock()
	if gotFrames < 2 {
		t.Fatalf("expected at least 2 decoded AVCC frames, got %d", gotFrames)
	}

	devs := rpcMustOK(t, d, ctx, "emulator.listDevices", nil)
	if len(devs["devices"].([]any)) != 1 {
		t.Fatalf("expected 1 android device, got %v", devs)
	}
	sims := rpcMustOK(t, d, ctx, "emulator.listSimulators", nil)
	if len(sims["simulators"].([]any)) != 1 {
		t.Fatalf("expected 1 ios simulator, got %v", sims)
	}

	rot := rpcMustOK(t, d, ctx, "emulator.rotate", map[string]any{"deviceId": "avd-1"})
	if rot["orientation"] != "landscape" {
		t.Fatalf("expected landscape after rotate, got %v", rot)
	}
	rpcMustOK(t, d, ctx, "emulator.exec", map[string]any{"deviceId": "avd-1", "command": "echo hi"})
	logs := rpcMustOK(t, d, ctx, "emulator.logcat", map[string]any{"deviceId": "avd-1", "clear": true})
	if len(logs["lines"].([]any)) != 1 {
		t.Fatalf("expected 1 logcat line, got %v", logs)
	}
	rpcMustOK(t, d, ctx, "emulator.shutdown", map[string]any{"deviceId": "avd-1"})
	rpcMustOK(t, d, ctx, "emulator.unregisterActive", nil)
	rpcMustOK(t, d, ctx, "emulator.kill", map[string]any{"deviceId": "avd-1"})
	rpcMustOK(t, d, ctx, "emulator.kill", map[string]any{"deviceId": "ios-1"})
}

func TestFacadeBrowserComputerEmulatorLiveContextAndShutdown(t *testing.T) {
	d, ctx := newTestBrowserFacadeDaemon(t, 2)

	evCh, unsubEv := d.Events().Subscribe(64)
	defer unsubEv()

	tok := *d.BootstrapMetadata().AuthToken
	stream, err := rpc.DialUnixStream(ctx, d.cfg.SocketPath, tok)
	if err != nil {
		t.Fatalf("DialUnixStream: %v", err)
	}
	defer stream.Close()

	sendMore := make(chan struct{})
	srvDone := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fl, _ := w.(http.Flusher)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(screencast.EncodeAvccPacket(screencast.AvccDescriptionTag, []byte{1, 2, 3}))
		if fl != nil {
			fl.Flush()
		}
		select {
		case <-sendMore:
			_, _ = w.Write(screencast.EncodeAvccPacket(screencast.AvccKeyFrameTag, []byte{9, 8, 7, 6}))
			if fl != nil {
				fl.Flush()
			}
		case <-r.Context().Done():
			select {
			case srvDone <- struct{}{}:
			default:
			}
			return
		}
		<-r.Context().Done()
		select {
		case srvDone <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()

	// Cancel the per-RPC ctx immediately after emulator.attach returns; the AVCC
	// stream MUST remain alive on Daemon.LiveContext().
	attachCtx, attachCancel := context.WithCancel(ctx)
	rpcMustOK(t, d, attachCtx, "emulator.attach", map[string]any{
		"deviceId":  "avd-live",
		"name":      "Live Pixel",
		"platform":  "android",
		"streamUrl": srv.URL,
	})
	attachCancel()

	// Wait for the initial config packet, then push a second frame AFTER attachCancel().
	s := d.browserFacade()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		fc := s.emuSessions["avd-live"].LastFrameCount
		s.mu.Unlock()
		if fc >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(sendMore)

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		fc := s.emuSessions["avd-live"].LastFrameCount
		s.mu.Unlock()
		if fc >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	s.mu.Lock()
	gotFrames := s.emuSessions["avd-live"].LastFrameCount
	s.mu.Unlock()
	if gotFrames < 2 {
		t.Fatalf("expected AVCC stream to stay alive after RPC ctx cancel (want >=2 frames, got %d)", gotFrames)
	}

	gotEmuEv := false
	evDeadline := time.After(2 * time.Second)
	for !gotEmuEv {
		select {
		case ev := <-evCh:
			if ev.Topic == "emulator.frame" {
				gotEmuEv = true
			}
		case <-evDeadline:
			t.Fatal("timed out waiting for emulator.frame event on EventBus")
		}
	}

	gotBroadcast := false
	brDeadline := time.After(2 * time.Second)
	for !gotBroadcast {
		select {
		case sf, ok := <-stream.Events():
			if !ok {
				t.Fatal("unix stream closed before emulator broadcast frame")
			}
			if sf.Type == "binary" && sf.Tag == contracts.BinaryTagScreencast {
				gotBroadcast = true
			}
		case <-brDeadline:
			t.Fatal("timed out waiting for emulator frame via BroadcastScreencastFrame")
		}
	}

	// Shutting down the emulator MUST cancel the stream promptly.
	rpcMustOK(t, d, ctx, "emulator.shutdown", map[string]any{"deviceId": "avd-live"})
	select {
	case <-srvDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expected AVCC server request cancelled after emulator.shutdown")
	}
}

func TestFacadeBrowserComputerEmulatorADBIntegration(t *testing.T) {
	fakeBin := t.TempDir()
	logFile := filepath.Join(t.TempDir(), "adb.log")
	adbScript := fmt.Sprintf(`#!/bin/sh
echo "$@" >> %q
if [ "$1" = "devices" ] && [ "$2" = "-l" ]; then
  printf 'List of devices attached\nemulator-5554\tdevice model:Pixel_Test device:emu\n'
  exit 0
fi
if [ "$1" = "-s" ] && [ "$3" = "shell" ] && [ "$4" = "echo ok" ]; then
  echo "real-adb-ok"
  exit 0
fi
if [ "$1" = "-s" ] && [ "$3" = "logcat" ] && [ "$4" = "-d" ]; then
  printf 'I/Test: hello\nI/Test: world\n'
  exit 0
fi
exit 0
`, logFile)
	adbPath := filepath.Join(fakeBin, "adb")
	if err := os.WriteFile(adbPath, []byte(adbScript), 0o755); err != nil {
		t.Fatalf("write fake adb: %v", err)
	}
	t.Setenv("PATH", fakeBin+string(os.PathListSeparator)+os.Getenv("PATH"))

	d, ctx := newTestBrowserFacadeDaemon(t, 2)

	listed := rpcMustOK(t, d, ctx, "emulator.list", nil)
	devs := listed["devices"].([]any)
	found := false
	for _, item := range devs {
		if m := item.(map[string]any); m["id"] == "emulator-5554" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected emulator-5554 discovered via adb devices -l, got %v", devs)
	}

	rpcMustOK(t, d, ctx, "emulator.attach", map[string]any{"deviceId": "emulator-5554", "platform": "android"})
	execRes := rpcMustOK(t, d, ctx, "emulator.exec", map[string]any{"deviceId": "emulator-5554", "command": "echo ok"})
	if execRes["real"] != true || !strings.Contains(execRes["output"].(string), "real-adb-ok") {
		t.Fatalf("expected real adb exec output, got %v", execRes)
	}
	logs := rpcMustOK(t, d, ctx, "emulator.logcat", map[string]any{"deviceId": "emulator-5554", "clear": true})
	if logs["real"] != true || len(logs["lines"].([]any)) != 2 {
		t.Fatalf("expected 2 real logcat lines, got %v", logs)
	}
	inst := rpcMustOK(t, d, ctx, "emulator.install", map[string]any{"deviceId": "emulator-5554", "path": "/tmp/app.apk"})
	if inst["real"] != true {
		t.Fatalf("expected real adb install, got %v", inst)
	}
	rpcMustOK(t, d, ctx, "emulator.tap", map[string]any{"deviceId": "emulator-5554", "x": 12, "y": 34})
	rpcMustOK(t, d, ctx, "emulator.type", map[string]any{"deviceId": "emulator-5554", "text": "hi there"})
	rpcMustOK(t, d, ctx, "emulator.button", map[string]any{"deviceId": "emulator-5554", "button": "home"})
	rpcMustOK(t, d, ctx, "emulator.shutdown", map[string]any{"deviceId": "emulator-5554"})

	logged, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read adb log: %v", err)
	}
	logText := string(logged)
	for _, want := range []string{
		"-s emulator-5554 shell echo ok",
		"-s emulator-5554 logcat -d -t 200",
		"-s emulator-5554 logcat -c",
		"-s emulator-5554 install -r /tmp/app.apk",
		"-s emulator-5554 shell input tap 12 34",
		"-s emulator-5554 shell input text hi%sthere",
		"-s emulator-5554 shell input keyevent KEYCODE_HOME",
		"-s emulator-5554 emu kill",
	} {
		if !strings.Contains(logText, want) {
			t.Errorf("expected adb invocation %q in log:\n%s", want, logText)
		}
	}
}

func TestFacadeBrowserComputerCleanupOnDaemonStop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	sockDir, err := os.MkdirTemp("/tmp", "orca-bc-clean-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	defer func() { _ = os.RemoveAll(sockDir) }()

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.DisableLiveBrowser = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-browser-cleanup"

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	srvConnected := make(chan struct{}, 1)
	srvClosed := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case srvConnected <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(screencast.EncodeAvccPacket(screencast.AvccDescriptionTag, []byte{1, 2}))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		<-r.Context().Done()
		select {
		case srvClosed <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()

	rpcMustOK(t, d, ctx, "browser.tabCreate", map[string]any{"pageId": "cl-1", "url": "https://cleanup.example"})
	rpcMustOK(t, d, ctx, "browser.screencast", map[string]any{"pageId": "cl-1"})
	rpcMustOK(t, d, ctx, "emulator.attach", map[string]any{"deviceId": "emu-clean", "streamUrl": srv.URL})

	select {
	case <-srvConnected:
	case <-time.After(3 * time.Second):
		t.Fatal("expected emulator AVCC stream to connect before Stop")
	}

	if _, ok := browserFacadeRegistry.Load(d); !ok {
		t.Fatal("expected daemon present in browserFacadeRegistry before Stop")
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	if err := d.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	if _, ok := browserFacadeRegistry.Load(d); ok {
		t.Fatal("expected browserFacadeRegistry entry deleted on Daemon.Stop()")
	}
	select {
	case <-srvClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("expected emulator AVCC stream cancelled on Daemon.Stop()")
	}
}

func TestFacadeBrowserComputerConcurrency(t *testing.T) {
	d, ctx := newTestBrowserFacadeDaemon(t, 8)
	rpcMustOK(t, d, ctx, "browser.tabCreate", map[string]any{"pageId": "c1", "url": "https://conc.example"})
	rpcMustOK(t, d, ctx, "emulator.attach", map[string]any{"deviceId": "emu-c", "platform": "android"})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = rpcCallRaw(d, ctx, "browser.tabList", nil)
				_ = rpcCallRaw(d, ctx, "browser.goto", map[string]any{"pageId": "c1", "url": fmt.Sprintf("https://conc.example/%d/%d", id, j)})
				_ = rpcCallRaw(d, ctx, "browser.storage.local.set", map[string]any{"pageId": "c1", "key": fmt.Sprintf("k-%d", id), "value": "v"})
				_ = rpcCallRaw(d, ctx, "browser.storage.local.get", map[string]any{"pageId": "c1"})
				_ = rpcCallRaw(d, ctx, "browser.mouseMove", map[string]any{"pageId": "c1", "x": float64(j), "y": float64(id)})
				_ = rpcCallRaw(d, ctx, "browser.snapshot", map[string]any{"pageId": "c1", "treeDiff": j%2 == 0})
				_ = rpcCallRaw(d, ctx, "browser.profileList", nil)
				_ = rpcCallRaw(d, ctx, "desktopBrowserBridge.setUnroutedStatus", map[string]any{"status": "ok"})
				_ = rpcCallRaw(d, ctx, "computer.capabilities", nil)
				_ = rpcCallRaw(d, ctx, "emulator.list", nil)
				_ = rpcCallRaw(d, ctx, "emulator.permissions", map[string]any{"deviceId": "emu-c", "permission": "camera", "state": "granted"})
			}
		}(i)
	}
	wg.Wait()

	if err := d.browserPool.CheckInvariant(); err != nil {
		t.Fatalf("browser pool invariant violated after concurrency test: %v", err)
	}
}
