package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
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
		Name:      "Orca",
		Runtime:   shell.NewDesktopRuntime(),
		Ownership: own,
		Geometry:  shell.NewMemoryGeometryStore(geomPath),
		Assets:    resolveAssetsFS(cfg.AssetsDir),
		Spawner:   spawner,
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
