package main

import (
	"bytes"
	"strings"
	"testing"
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
		t.Fatalf("expected exit 1 in headless build, got %d", code)
	}
	if !strings.Contains(stderr.String(), "-tags desktop") {
		t.Fatalf("expected actionable -tags desktop message, got %q", stderr.String())
	}
}

func TestParseFlagsRejectsUnknownFlag(t *testing.T) {
	if _, err := parseFlags([]string{"--no-such-flag"}); err == nil {
		t.Fatal("expected parse error for unknown flag")
	}
}
