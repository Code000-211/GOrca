package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/Code000-211/GORCA/internal/app/shell"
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
