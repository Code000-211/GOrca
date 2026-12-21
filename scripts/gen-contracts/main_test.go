package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

func TestParseAndRenderDeterministic(t *testing.T) {
	root := repoRoot(t)

	p1, err := parseAll(root)
	if err != nil {
		t.Fatalf("first parseAll failed: %v", err)
	}
	p2, err := parseAll(root)
	if err != nil {
		t.Fatalf("second parseAll failed: %v", err)
	}

	// Verify expected upstream counts (docs/INVENTORY.md & GLOSSARY.md).
	if len(p1.RPCMethods) != 1367 {
		t.Errorf("expected 1367 RPC methods (1364 + 3 without shared params), got %d", len(p1.RPCMethods))
	}
	if len(p1.Namespaces) == 0 {
		t.Errorf("expected non-zero RPC namespaces")
	}
	if len(p1.WindowKeys) != 107 {
		t.Errorf("expected 107 window.api keys, got %d", len(p1.WindowKeys))
	}
	if len(p1.MobileRoutes) < 270 {
		t.Errorf("expected at least 270 mobile allowlist routes, got %d", len(p1.MobileRoutes))
	}

	rpc1, err := renderRPCCatalog(p1)
	if err != nil {
		t.Fatalf("renderRPCCatalog(1): %v", err)
	}
	rpc2, err := renderRPCCatalog(p2)
	if err != nil {
		t.Fatalf("renderRPCCatalog(2): %v", err)
	}
	if !bytes.Equal(rpc1, rpc2) {
		t.Fatalf("rpc_catalog_gen.go output is not deterministic")
	}

	win1, err := renderWindowAPICatalog(p1)
	if err != nil {
		t.Fatalf("renderWindowAPICatalog(1): %v", err)
	}
	win2, err := renderWindowAPICatalog(p2)
	if err != nil {
		t.Fatalf("renderWindowAPICatalog(2): %v", err)
	}
	if !bytes.Equal(win1, win2) {
		t.Fatalf("window_api_catalog_gen.go output is not deterministic")
	}

	// Verify every generated file matches disk when present.
	if err := run(root, true); err != nil {
		t.Fatalf("run(--check) failed: %v", err)
	}
}

func TestStripTSCommentsPreservesQuotedSlashes(t *testing.T) {
	src := "const x = 'a//b' // line comment\n/* block */ const y = \"c/*d*/e\"\n"
	got := stripTSComments(src)
	want := "const x = 'a//b' \n const y = \"c/*d*/e\"\n"
	if got != want {
		t.Fatalf("stripTSComments mismatch:\ngot:  %q\nwant: %q", got, want)
	}
}

func TestCheckDetectsDrift(t *testing.T) {
	root := repoRoot(t)
	tmp := t.TempDir()

	// Symlink upstream/ into temp root so run writes generated files there.
	if err := os.Symlink(filepath.Join(root, "upstream"), filepath.Join(tmp, "upstream")); err != nil {
		t.Fatal(err)
	}
	if err := run(tmp, false); err != nil {
		t.Fatalf("generate into tmp failed: %v", err)
	}
	if err := run(tmp, true); err != nil {
		t.Fatalf("check in tmp failed: %v", err)
	}
	target := filepath.Join(tmp, outWindowAPICatalog)
	if err := os.WriteFile(target, []byte("// drifted\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(tmp, true); err == nil {
		t.Fatalf("expected drift error from --check, got nil")
	}
}
