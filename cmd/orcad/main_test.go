package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	appdaemon "github.com/Code000-211/GORCA/internal/app/daemon"
)

func TestCLIExitCodesAndSmokeCheck(t *testing.T) {
	if code := run([]string{"--version"}); code != exitOK {
		t.Fatalf("expected --version exit 0, got %d", code)
	}
	if code := run([]string{"--bind", "0.0.0.0", "--data-root", t.TempDir()}); code != exitBadConfig {
		t.Fatalf("expected public bind without --allow-public exit %d, got %d", exitBadConfig, code)
	}
	if code := run([]string{"--bind", "0.0.0.0", "--allow-public", "--refuse-public", "--data-root", t.TempDir()}); code != exitBadConfig {
		t.Fatalf("expected --refuse-public exit %d, got %d", exitBadConfig, code)
	}

	emptyDir := t.TempDir()
	if code := run([]string{"--smoke-check", "--data-root", emptyDir}); code != exitFatalStartup {
		t.Fatalf("expected --smoke-check without running daemon exit %d, got %d", exitFatalStartup, code)
	}

	sockDir, err := os.MkdirTemp("/tmp", "orca-cli-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	cfg := appdaemon.DefaultConfig(emptyDir)
	cfg.SocketPath = filepath.Join(sockDir, "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.MachineID = "cli-test-machine"

	d, err := appdaemon.New(cfg)
	if err != nil {
		t.Fatalf("appdaemon.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("d.Start: %v", err)
	}
	defer func() { _ = d.Stop(context.Background()) }()

	if code := run([]string{"--smoke-check", "--data-root", emptyDir}); code != exitOK {
		t.Fatalf("expected --smoke-check against live daemon exit 0, got %d", code)
	}
	if code := run([]string{"--health-check", "--data-root", emptyDir}); code != exitOK {
		t.Fatalf("expected --health-check against live daemon exit 0, got %d", code)
	}
}
