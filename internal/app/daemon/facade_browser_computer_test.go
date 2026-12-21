package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/browser/screencast"
	"github.com/Code000-211/GORCA/internal/contracts"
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
	d, ctx := newTestBrowserFacadeDaemon(t, 2)
	s := d.browserFacade()
	s.desktopEnvCheck = func(string) string { return "" }

	caps := rpcMustOK(t, d, ctx, "computer.capabilities", nil)
	if caps["backend"] != "atspi" || caps["desktopSessionReady"] != false {
		t.Fatalf("unexpected capabilities: %v", caps)
	}
	perm := rpcMustOK(t, d, ctx, "computer.permissionsStatus", nil)
	if perm["status"] != "unavailable" {
		t.Fatalf("expected unavailable status without desktop env, got %v", perm)
	}

	// Blocked password manager apps are strictly refused.
	for _, app := range []string{"1Password", "Bitwarden", "LastPass"} {
		rpcMustErrCode(t, d, ctx, "computer.launchApp", map[string]any{"app": app}, "computer_blocked_app")
		rpcMustErrCode(t, d, ctx, "computer.click", map[string]any{"app": app, "x": 1, "y": 2}, "computer_blocked_app")
		rpcMustErrCode(t, d, ctx, "computer.typeText", map[string]any{"app": app, "text": "x"}, "computer_blocked_app")
	}

	// Non-blocked app on headless Linux fails closed with computer_unavailable (never not_implemented).
	rpcMustErrCode(t, d, ctx, "computer.getAppState", map[string]any{"app": "Firefox"}, "computer_unavailable")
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
