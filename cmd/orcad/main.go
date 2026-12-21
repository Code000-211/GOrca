// Command orcad runs the standalone, pure-Go (CGO_ENABLED=0) headless Orca daemon.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	appdaemon "github.com/Code000-211/GORCA/internal/app/daemon"
)

const (
	exitOK             = 0
	exitBadConfig      = 2
	exitLockContention = 3
	exitFatalStartup   = 4
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	fs := flag.NewFlagSet("orcad", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	cfg := appdaemon.DefaultConfig("")
	var (
		dataRoot     string
		dataDirAlias string
		port         int
		wsPortAlias  int
		showVersion  bool
		smokeCheck   bool
		healthCheck  bool
	)

	fs.StringVar(&dataRoot, "data-root", cfg.DataRoot, "profile data directory for orcad state, lock, and socket")
	fs.StringVar(&dataDirAlias, "data-dir", "", "alias for --data-root")
	fs.StringVar(&cfg.SocketPath, "socket", "", "override Unix NDJSON RPC socket path (default <data-root>/orcad.sock)")
	fs.IntVar(&port, "port", 0, "WebSocket + E2EE v2 listener port (default 6768, or 6800 with --managed)")
	fs.IntVar(&wsPortAlias, "ws-port", 0, "alias for --port")
	fs.StringVar(&cfg.BindHost, "bind", cfg.BindHost, "bind host for WebSocket listener")
	fs.BoolVar(&cfg.AllowPublic, "allow-public", false, "explicitly allow binding WebSocket listener to a non-loopback address")
	fs.BoolVar(&cfg.RefusePublic, "refuse-public", false, "refuse non-loopback bind even if --allow-public is set")
	fs.BoolVar(&cfg.NoPairing, "no-pairing", false, "disable remote pairing authentication on WebSocket listener")
	fs.StringVar(&cfg.WebRoot, "web-root", "", "optional directory of static web-client assets served over HTTP")
	fs.StringVar(&cfg.MobileWebRoot, "mobile-web-root", "", "optional directory of built mobile-web bundle assets served over RPC (defaults to sibling ../mobile-web next to --web-root)")
	fs.BoolVar(&cfg.Managed, "managed", false, "run as a managed orcad instance (defaults WS port to 6800)")
	fs.BoolVar(&cfg.DisableWS, "disable-ws", false, "disable the WebSocket listener (Unix socket only)")
	fs.BoolVar(&cfg.DisableRelay, "disable-relay", false, "disable outbound cloud relay connections")
	fs.StringVar(&cfg.RelayBaseURL, "relay-url", "", "optional cloud relay base URL")
	fs.StringVar(&cfg.RelayHostID, "relay-host-id", "", "optional pinned relay host ID")
	fs.BoolVar(&cfg.UseMemoryKeyring, "memory-keyring", false, "use in-memory keyring (headless/CI only)")
	fs.BoolVar(&cfg.AutoImportSSHConfig, "import-ssh-config", true, "automatically seed SSH hosts from ~/.ssh/config")
	fs.BoolVar(&showVersion, "version", false, "print version and exit")
	fs.BoolVar(&smokeCheck, "smoke-check", false, "probe a running orcad via orca-runtime.json and status.get")
	fs.BoolVar(&healthCheck, "health-check", false, "alias for --smoke-check")

	if err := fs.Parse(args); err != nil {
		return exitBadConfig
	}
	if showVersion {
		fmt.Printf("orcad %s\n", appdaemon.Version)
		return exitOK
	}

	if dataDirAlias != "" {
		cfg.DataRoot = dataDirAlias
	} else {
		cfg.DataRoot = dataRoot
	}
	if wsPortAlias != 0 {
		cfg.WSPort = wsPortAlias
	} else {
		cfg.WSPort = port
	}

	if smokeCheck || healthCheck {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := appdaemon.SmokeCheck(ctx, cfg.DataRoot, cfg.SocketPath)
		if err != nil {
			logger.Error("smoke check failed", "error", err)
			return exitFatalStartup
		}
		logger.Info("smoke check ok", "runtimeId", resp.Meta)
		return exitOK
	}

	if err := cfg.Validate(); err != nil {
		logger.Error("invalid orcad configuration", "error", err)
		return exitBadConfig
	}

	d, err := appdaemon.New(cfg)
	if err != nil {
		logger.Error("failed to construct daemon", "error", err)
		return exitBadConfig
	}

	startCtx, cancelStart := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelStart()
	if err := d.Start(startCtx); err != nil {
		logger.Error("failed to start orcad", "error", err)
		if appdaemon.IsLockContentionError(err) {
			return exitLockContention
		}
		return exitFatalStartup
	}

	health := d.Health()
	logger.Info("orcad started",
		"version", health.Version,
		"runtimeId", health.RuntimeID,
		"pid", health.PID,
		"socketPath", health.SocketPath,
		"wsPort", health.WSPort,
		"sqliteVersion", health.SQLiteVersion,
		"walResetUnsafe", health.WALResetUnsafe,
		"registeredRpcs", health.RegisteredRPCs,
		"registeredNamespaces", health.RegisteredNS,
	)

	sigCtx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSig()
	select {
	case <-sigCtx.Done():
	case <-d.LiveContext().Done():
	}

	logger.Info("orcad shutting down")
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelStop()
	if err := d.Stop(stopCtx); err != nil {
		logger.Error("orcad shutdown completed with errors", "error", err)
		return exitFatalStartup
	}
	logger.Info("orcad stopped cleanly")
	return exitOK
}
