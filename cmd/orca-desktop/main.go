package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Code000-211/GORCA/internal/app/ownership"
	"github.com/Code000-211/GORCA/internal/app/shell"
)

type cliConfig struct {
	UserDataPath  string
	OrcadBinary   string
	SpawnOrcad    bool
	AssetsDir     string
	HeadlessCheck bool
}

func defaultUserDataPath() string {
	cfgDir, err := os.UserConfigDir()
	if err != nil {
		return filepath.Join(os.TempDir(), "orca")
	}
	return filepath.Join(cfgDir, "orca")
}

func parseFlags(args []string) (cliConfig, error) {
	fsFlags := flag.NewFlagSet("orca-desktop", flag.ContinueOnError)
	cfg := cliConfig{}
	fsFlags.StringVar(&cfg.UserDataPath, "user-data", defaultUserDataPath(), "path to orca user data directory containing orca-runtime.json")
	fsFlags.StringVar(&cfg.OrcadBinary, "orcad-bin", "", "path to orcad binary when --spawn-orcad is enabled")
	fsFlags.BoolVar(&cfg.SpawnOrcad, "spawn-orcad", false, "spawn a managed orcad subprocess when no daemon is reachable")
	fsFlags.StringVar(&cfg.AssetsDir, "assets-dir", "", "optional path to built frontend/dist directory")
	fsFlags.BoolVar(&cfg.HeadlessCheck, "headless-check", false, "initialize shell services without opening a native window and exit 0")
	if err := fsFlags.Parse(args); err != nil {
		return cliConfig{}, err
	}
	return cfg, nil
}

func resolveAssetsFS(explicitDir string) fs.FS {
	candidates := []string{}
	if explicitDir != "" {
		candidates = append(candidates, explicitDir)
	}
	if exe, err := os.Executable(); err == nil {
		candidates = append(candidates, filepath.Join(filepath.Dir(exe), "frontend", "dist"))
	}
	candidates = append(candidates, filepath.Join("frontend", "dist"))
	for _, dir := range candidates {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			return os.DirFS(dir)
		}
	}
	return nil
}

func buildSettingsProvider(spawner *shell.AutoSpawner) shell.SettingsProvider {
	return func(ctx context.Context) (json.RawMessage, error) {
		if spawner == nil || spawner.Client() == nil || spawner.Client().SocketPath() == "" {
			return nil, shell.ErrDaemonUnavailable
		}
		callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		resp, err := spawner.Client().Call(callCtx, "settings.get", json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		if resp.OK == nil || !*resp.OK || len(resp.Result) == 0 {
			return nil, shell.ErrDaemonUnavailable
		}
		return normalizeSettingsResult(resp.Result)
	}
}

// normalizeSettingsResult converts daemon settings.get envelopes into a flat
// JSON object suitable for window.__ORCA_BOOT__.settings and settings.getSync().
func normalizeSettingsResult(raw json.RawMessage) (json.RawMessage, error) {
	var envelope struct {
		Settings json.RawMessage `json:"settings"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil && len(envelope.Settings) > 0 {
		// Case 1: {"settings": [{"Key": "...", "ValueJSON": "..."}, ...]} (store.SettingRecord)
		var records []struct {
			Key       string          `json:"Key"`
			KeyLower  string          `json:"key"`
			ValueJSON string          `json:"ValueJSON"`
			ValueJL   string          `json:"valueJson"`
			ValueRaw  json.RawMessage `json:"value"`
		}
		if err := json.Unmarshal(envelope.Settings, &records); err == nil {
			flat := make(map[string]json.RawMessage, len(records))
			for _, rec := range records {
				k := rec.Key
				if k == "" {
					k = rec.KeyLower
				}
				if k == "" {
					continue
				}
				v := rec.ValueJSON
				if v == "" {
					v = rec.ValueJL
				}
				if v != "" && json.Valid([]byte(v)) {
					flat[k] = json.RawMessage(v)
				} else if len(rec.ValueRaw) > 0 && json.Valid(rec.ValueRaw) {
					flat[k] = rec.ValueRaw
				}
			}
			return json.Marshal(flat)
		}
		// Case 2: {"settings": {...}}
		if json.Valid(envelope.Settings) {
			return envelope.Settings, nil
		}
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("settings.get returned invalid JSON")
	}
	return raw, nil
}

type rpcPluginAssetReader struct {
	spawner *shell.AutoSpawner
}

func (r rpcPluginAssetReader) ReadBySHA(ctx context.Context, sha256 string) (*shell.AssetBytes, error) {
	if r.spawner == nil || r.spawner.Client() == nil || r.spawner.Client().SocketPath() == "" {
		return nil, os.ErrNotExist
	}
	params, err := json.Marshal(map[string]any{"sha256": sha256})
	if err != nil {
		return nil, err
	}
	resp, err := r.spawner.Client().Call(ctx, "plugins.readAssetBySha", params)
	if err != nil || resp.OK == nil || !*resp.OK || len(resp.Result) == 0 {
		return nil, os.ErrNotExist
	}
	var payload struct {
		Available  bool   `json:"available"`
		MIMEType   string `json:"mimeType"`
		DataBase64 string `json:"dataBase64"`
	}
	if err := json.Unmarshal(resp.Result, &payload); err != nil || !payload.Available || payload.DataBase64 == "" {
		return nil, os.ErrNotExist
	}
	data, err := base64.StdEncoding.DecodeString(payload.DataBase64)
	if err != nil {
		return nil, os.ErrNotExist
	}
	mt := payload.MIMEType
	if mt == "" {
		mt = "application/octet-stream"
	}
	return &shell.AssetBytes{Data: data, MIMEType: mt, Immutable: true}, nil
}

func (r rpcPluginAssetReader) ReadInstalled(ctx context.Context, pluginKey, contentHash, slot string, isFont bool) (*shell.AssetBytes, error) {
	if r.spawner == nil || r.spawner.Client() == nil || r.spawner.Client().SocketPath() == "" {
		return nil, os.ErrNotExist
	}
	params, err := json.Marshal(map[string]any{
		"pluginId":    pluginKey,
		"contentHash": contentHash,
		"entry":       slot,
	})
	if err != nil {
		return nil, err
	}
	resp, err := r.spawner.Client().Call(ctx, "plugins.readPanelEntry", params)
	if err != nil || resp.OK == nil || !*resp.OK || len(resp.Result) == 0 {
		return nil, os.ErrNotExist
	}
	var payload struct {
		Available  bool   `json:"available"`
		MIMEType   string `json:"mimeType"`
		DataBase64 string `json:"dataBase64"`
		Content    string `json:"content"`
	}
	if err := json.Unmarshal(resp.Result, &payload); err != nil || !payload.Available {
		return nil, os.ErrNotExist
	}
	var data []byte
	if payload.DataBase64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(payload.DataBase64)
		if err != nil {
			return nil, os.ErrNotExist
		}
		data = decoded
	} else if payload.Content != "" {
		data = []byte(payload.Content)
	} else {
		return nil, os.ErrNotExist
	}
	mt := payload.MIMEType
	if mt == "" {
		if isFont {
			mt = "font/woff2"
		} else if ext := strings.ToLower(filepath.Ext(slot)); ext != "" {
			mt = mime.TypeByExtension(ext)
		}
		if mt == "" {
			mt = "application/octet-stream"
		}
	}
	return &shell.AssetBytes{
		Data:      data,
		MIMEType:  mt,
		Immutable: contentHash != "dev",
		IsFont:    isFont,
	}, nil
}

func buildSchemeHandler(spawner *shell.AutoSpawner) *shell.SchemeHandler {
	resolver := func(ctx context.Context, host string) ([]netip.Addr, error) {
		return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	}
	httpClient := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	jiraReader := func(ctx context.Context, reference string) (*shell.AssetBytes, error) {
		if spawner == nil || spawner.Client() == nil || spawner.Client().SocketPath() == "" {
			return nil, os.ErrNotExist
		}
		params, err := json.Marshal(map[string]any{
			"url":          reference,
			"attachmentId": reference,
		})
		if err != nil {
			return nil, err
		}
		resp, err := spawner.Client().Call(ctx, "jira.attachmentImage", params)
		if err != nil || resp.OK == nil || !*resp.OK || len(resp.Result) == 0 {
			return nil, os.ErrNotExist
		}
		var payload struct {
			MIMEType   string `json:"mimeType"`
			DataBase64 string `json:"dataBase64"`
		}
		if err := json.Unmarshal(resp.Result, &payload); err != nil || payload.DataBase64 == "" {
			return nil, os.ErrNotExist
		}
		data, err := base64.StdEncoding.DecodeString(payload.DataBase64)
		if err != nil || len(data) > shell.JiraImageMaxBytes {
			return nil, os.ErrNotExist
		}
		return &shell.AssetBytes{Data: data, MIMEType: payload.MIMEType}, nil
	}

	avatarFetcher := func(ctx context.Context, targetURL string) (*shell.AssetBytes, error) {
		if spawner != nil && spawner.Client() != nil && spawner.Client().SocketPath() != "" {
			if params, err := json.Marshal(map[string]any{"botId": targetURL}); err == nil {
				if resp, err := spawner.Client().Call(ctx, "bots.avatar.read", params); err == nil && resp.OK != nil && *resp.OK && len(resp.Result) > 0 {
					var cached struct {
						Found      bool   `json:"found"`
						MIMEType   string `json:"mimeType"`
						DataBase64 string `json:"dataBase64"`
					}
					if json.Unmarshal(resp.Result, &cached) == nil && cached.Found && cached.DataBase64 != "" {
						if data, err := base64.StdEncoding.DecodeString(cached.DataBase64); err == nil && len(data) <= shell.ConnectorAvatarMaxBytes {
							return &shell.AssetBytes{Data: data, MIMEType: cached.MIMEType}, nil
						}
					}
				}
			}
		}
		current := targetURL
		for redirects := 0; redirects <= shell.MaxAvatarRedirects; redirects++ {
			if _, err := shell.ValidateConnectorAvatarURL(ctx, current, resolver); err != nil {
				return nil, err
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, current, nil)
			if err != nil {
				return nil, err
			}
			resp, err := httpClient.Do(req)
			if err != nil {
				return nil, err
			}
			if resp.StatusCode >= 300 && resp.StatusCode < 400 {
				loc := resp.Header.Get("Location")
				_ = resp.Body.Close()
				if loc == "" || redirects == shell.MaxAvatarRedirects {
					return nil, shell.ErrSSRFBlocked
				}
				base, err := url.Parse(current)
				if err != nil {
					return nil, shell.ErrSSRFBlocked
				}
				next, err := base.Parse(loc)
				if err != nil {
					return nil, shell.ErrSSRFBlocked
				}
				current = next.String()
				continue
			}
			if resp.StatusCode != http.StatusOK {
				_ = resp.Body.Close()
				return nil, os.ErrNotExist
			}
			ct := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])
			data, err := io.ReadAll(io.LimitReader(resp.Body, shell.ConnectorAvatarMaxBytes+1))
			_ = resp.Body.Close()
			if err != nil || len(data) > shell.ConnectorAvatarMaxBytes {
				return nil, os.ErrNotExist
			}
			return &shell.AssetBytes{Data: data, MIMEType: ct}, nil
		}
		return nil, shell.ErrSSRFBlocked
	}

	return shell.NewSchemeHandler(shell.SchemeHandlerOptions{
		JiraReader:    jiraReader,
		PluginReader:  rpcPluginAssetReader{spawner: spawner},
		AvatarFetcher: avatarFetcher,
		HostResolver:  resolver,
		HTTPClient:    httpClient,
	})
}

func run(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args)
	if err != nil {
		fmt.Fprintf(stderr, "orca-desktop: %v\n", err)
		return 2
	}

	own := ownership.NewContractCore(nil)
	geomPath := filepath.Join(cfg.UserDataPath, "window-geometry.json")
	spawner := shell.NewAutoSpawner(shell.AutoSpawnerOptions{
		UserDataPath:   cfg.UserDataPath,
		BinaryPath:     cfg.OrcadBinary,
		SpawnIfMissing: cfg.SpawnOrcad,
	})
	sh := shell.NewShell(shell.ShellOptions{
		Name:             "Orca",
		Runtime:          shell.NewDesktopRuntime(),
		Ownership:        own,
		Geometry:         shell.NewMemoryGeometryStore(geomPath),
		Assets:           resolveAssetsFS(cfg.AssetsDir),
		Schemes:          buildSchemeHandler(spawner),
		Spawner:          spawner,
		SettingsProvider: buildSettingsProvider(spawner),
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sh.Shutdown(shutdownCtx)
	}()

	if cfg.HeadlessCheck {
		status := sh.Bridge().GetWindowAPIStatus()
		fmt.Fprintf(stdout, "orca-desktop: headless check ok (desktop_supported=%v, window_api_keys=%d)\n", shell.DesktopSupported, status["total"])
		return 0
	}

	if !shell.DesktopSupported {
		fmt.Fprintln(stderr, "orca-desktop: built without `-tags desktop` (Wails v3 / WebKitGTK). Rebuild with `go build -tags desktop ./cmd/orca-desktop` on a host with GTK/WebKitGTK headers, or pass --headless-check for diagnostics.")
		return 1
	}

	if err := sh.Run(ctx); err != nil {
		fmt.Fprintf(stderr, "orca-desktop: %v\n", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
