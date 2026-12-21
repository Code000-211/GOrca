package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/app/shell"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestHeadlessCheck(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"--headless-check", "--user-data", t.TempDir()}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr=%s)", code, stderr.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "headless check ok") || !strings.Contains(out, "window_api_keys=107") {
		t.Fatalf("unexpected stdout: %q", out)
	}
}

func TestHeadlessRunReportsDesktopTagRequired(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"--user-data", t.TempDir()}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit 1, got %d", code)
	}
	if !shell.DesktopSupported {
		if !strings.Contains(stderr.String(), "-tags desktop") {
			t.Fatalf("expected actionable -tags desktop message, got %q", stderr.String())
		}
		return
	}
	if !strings.Contains(stderr.String(), "orcad daemon unavailable") {
		t.Fatalf("expected daemon-unavailable error in desktop build without orcad, got %q", stderr.String())
	}
}

func TestParseFlagsRejectsUnknownFlag(t *testing.T) {
	if _, err := parseFlags([]string{"--no-such-flag"}); err == nil {
		t.Fatal("expected parse error for unknown flag")
	}
}

func TestNormalizeSettingsResult(t *testing.T) {
	recJSON := json.RawMessage(`{"settings":[{"Key":"theme","ValueJSON":"\"dark\""},{"key":"locale","valueJson":"\"en\""}]}`)
	got, err := normalizeSettingsResult(recJSON)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got), `"theme":"dark"`) || !strings.Contains(string(got), `"locale":"en"`) {
		t.Fatalf("unexpected normalized settings: %s", string(got))
	}
}

type desktopRPCHandlerFunc func(context.Context, contracts.RPCRequest) contracts.RPCResponse

func (f desktopRPCHandlerFunc) HandleRPC(ctx context.Context, req contracts.RPCRequest) contracts.RPCResponse {
	return f(ctx, req)
}

func TestSettingsProviderAndSchemeHandlersWithRPC(t *testing.T) {
	userData := t.TempDir()
	sockPath := filepath.Join(userData, "orcad.sock")
	token, err := rpc.GenerateAuthToken()
	if err != nil {
		t.Fatal(err)
	}
	rtID := "rt-desktop-test"
	pngB64 := base64.StdEncoding.EncodeToString([]byte("PNGDATA"))

	srv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath: sockPath,
		RuntimeID:  rtID,
		AuthToken:  token,
		Handler: desktopRPCHandlerFunc(func(_ context.Context, req contracts.RPCRequest) contracts.RPCResponse {
			var res any
			switch req.Method {
			case "status.get":
				res = map[string]any{"ok": true}
			case "settings.get":
				res = map[string]any{
					"settings": []map[string]any{
						{"Key": "theme", "ValueJSON": `"dark"`},
					},
				}
			case "jira.attachmentImage":
				res = map[string]any{"mimeType": "image/png", "dataBase64": pngB64}
			case "plugins.readPanelEntry":
				res = map[string]any{"available": true, "mimeType": "image/png", "dataBase64": pngB64}
			default:
				return contracts.NewRPCFailure(req.ID, rtID, contracts.ErrMethodNotFound)
			}
			resp, err := contracts.NewRPCSuccess(req.ID, rtID, res)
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

	spawner := shell.NewAutoSpawner(shell.AutoSpawnerOptions{UserDataPath: userData})
	if _, err := spawner.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer spawner.CloseStream()

	settingsRaw, err := buildSettingsProvider(spawner)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(settingsRaw), `"theme":"dark"`) {
		t.Fatalf("expected hydrated theme=dark, got %s", string(settingsRaw))
	}

	schemes := buildSchemeHandler(spawner)
	uuid := "123e4567-e89b-12d3-a456-426614174000"
	rr := httptest.NewRecorder()
	schemes.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, shell.DefaultSchemeBase+"/orca-jira-image/attachment/"+uuid, nil))
	if rr.Code != http.StatusOK || rr.Body.String() != "PNGDATA" {
		t.Fatalf("jira scheme failed: code=%d body=%q", rr.Code, rr.Body.String())
	}

	rr = httptest.NewRecorder()
	schemes.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, shell.DefaultSchemeBase+"/orca-plugin-image/installed/acme.demo/dev/icon", nil))
	if rr.Code != http.StatusOK || rr.Body.String() != "PNGDATA" {
		t.Fatalf("plugin scheme failed: code=%d body=%q", rr.Code, rr.Body.String())
	}
}
