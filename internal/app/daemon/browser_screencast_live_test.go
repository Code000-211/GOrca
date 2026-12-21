package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/browser/screencast"
	"github.com/Code000-211/GORCA/internal/contracts"
)

func TestBrowserScreencastLiveNavigationAndClick(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live Chromium test in -short mode")
	}
	if _, err := screencast.DiscoverChromeBinary("", nil, nil); err != nil {
		t.Skipf("no Chrome/Chromium available: %v", err)
	}

	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(`<!doctype html><html><head><title>Live Test</title></head><body><button id="b" style="position:fixed;left:20px;top:20px;width:200px;height:80px" onclick="window.__c=(window.__c||0)+1">Click</button></body></html>`))
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	sockDir, err := os.MkdirTemp("/tmp", "orca-bclive-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := DefaultConfig(t.TempDir())
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.DisableCLITokenFallback = true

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

	call := func(method string, params any) map[string]any {
		t.Helper()
		b, _ := json.Marshal(params)
		t0 := time.Now()
		resp := d.Router().HandleRPC(ctx, contracts.RPCRequest{ID: "t-" + method, Method: method, Params: b})
		t.Logf("%s took %s ok=%v err=%+v", method, time.Since(t0), resp.OK != nil && *resp.OK, resp.Error)
		if resp.OK == nil || !*resp.OK {
			t.Fatalf("%s failed: %+v", method, resp.Error)
		}
		var out map[string]any
		_ = json.Unmarshal(resp.Result, &out)
		return out
	}

	created := call("browser.tabCreate", map[string]any{"worktree": "wt-1", "url": "about:blank"})
	pageID, _ := created["browserPageId"].(string)
	if pageID == "" {
		t.Fatalf("missing browserPageId: %+v", created)
	}

	_ = call("browser.screencast", map[string]any{
		"page":           pageID,
		"format":         "jpeg",
		"quality":        70,
		"viewportWidth":  800,
		"viewportHeight": 600,
		"frameAck":       1,
		"binaryControl":  1,
	})

	gotoRes := call("browser.goto", map[string]any{"page": pageID, "url": srv.URL})
	t.Logf("gotoRes=%+v hits=%d", gotoRes, hits)
	if gotoRes["title"] != "Live Test" {
		t.Fatalf("expected title 'Live Test', got %+v", gotoRes["title"])
	}

	// Click button via mouseMove + mouseDown + mouseUp!
	_ = call("browser.mouseMove", map[string]any{"page": pageID, "x": 80, "y": 50})
	_ = call("browser.mouseDown", map[string]any{"page": pageID, "x": 80, "y": 50, "button": "left"})
	_ = call("browser.mouseUp", map[string]any{"page": pageID, "x": 80, "y": 50, "button": "left"})

	ev := call("browser.eval", map[string]any{"page": pageID, "expression": "String(window.__c || 0)"})
	if ev["result"] != "1" {
		t.Fatalf("expected click counter '1', got %+v", ev)
	}
}
