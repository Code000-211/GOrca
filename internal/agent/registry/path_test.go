package registry

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func makeExecFile(t *testing.T, dir, name string, mode os.FileMode) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"), mode); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	return p
}

func TestEnrichedPATH(t *testing.T) {
	home := t.TempDir()
	localBin := filepath.Join(home, ".local", "bin")
	goBin := filepath.Join(home, "go", "bin")
	nvmOld := filepath.Join(home, ".nvm", "versions", "node", "v20.10.0", "bin")
	nvmNew := filepath.Join(home, ".nvm", "versions", "node", "v22.14.0", "bin")
	for _, d := range []string{localBin, goBin, nvmOld, nvmNew} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	base := strings.Join([]string{"/custom/first", localBin, "/custom/first"}, string(os.PathListSeparator))
	got := filepath.SplitList(EnrichedPATH(base, home))

	if len(got) < 5 {
		t.Fatalf("unexpected enriched PATH entries: %v", got)
	}
	if got[0] != "/custom/first" || got[1] != filepath.Clean(localBin) {
		t.Fatalf("expected existing order preserved at front, got %v", got)
	}
	if slices.Index(got, "/custom/first") != 0 || countString(got, "/custom/first") != 1 {
		t.Fatalf("expected duplicate /custom/first removed, got %v", got)
	}
	if countString(got, filepath.Clean(localBin)) != 1 {
		t.Fatalf("expected duplicate localBin removed, got %v", got)
	}
	if slices.Index(got, filepath.Clean(goBin)) < 0 {
		t.Fatalf("expected go/bin appended, got %v", got)
	}
	// Newest NVM version should appear before older NVM version.
	newIdx := slices.Index(got, filepath.Clean(nvmNew))
	oldIdx := slices.Index(got, filepath.Clean(nvmOld))
	if newIdx < 0 || oldIdx < 0 || newIdx >= oldIdx {
		t.Fatalf("expected newest NVM bin before older (%d vs %d), got %v", newIdx, oldIdx, got)
	}
	// Non-existent user bin dir must not be appended.
	missingCargo := filepath.Clean(filepath.Join(home, ".cargo", "bin"))
	if slices.Index(got, missingCargo) >= 0 {
		t.Fatalf("did not expect non-existent dir %q in %v", missingCargo, got)
	}
}

func TestEnrichEnvPATH(t *testing.T) {
	home := t.TempDir()
	localBin := filepath.Join(home, ".local", "bin")
	if err := os.MkdirAll(localBin, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", localBin, err)
	}

	// Updates existing PATH and preserves other entries.
	in := []string{"FOO=bar", "PATH=/custom/bin", "BAZ=qux"}
	out := EnrichEnvPATH(in, home)
	if len(out) != 3 {
		t.Fatalf("expected 3 env entries, got %d: %v", len(out), out)
	}
	if out[0] != "FOO=bar" || out[2] != "BAZ=qux" {
		t.Fatalf("non-PATH entries altered: %v", out)
	}
	parts := filepath.SplitList(strings.TrimPrefix(out[1], "PATH="))
	if parts[0] != "/custom/bin" || slices.Index(parts, filepath.Clean(localBin)) < 0 {
		t.Fatalf("PATH not enriched properly: %v", out[1])
	}
	// Original slice must not be mutated.
	if in[1] != "PATH=/custom/bin" {
		t.Fatalf("input env slice was mutated: %v", in)
	}

	// Appends PATH when absent.
	t.Setenv("PATH", "/from/env")
	outAbsent := EnrichEnvPATH([]string{"ONLY=1"}, home)
	if len(outAbsent) != 2 || !strings.HasPrefix(outAbsent[1], "PATH=") {
		t.Fatalf("expected appended PATH entry, got %v", outAbsent)
	}
	absentParts := filepath.SplitList(strings.TrimPrefix(outAbsent[1], "PATH="))
	if absentParts[0] != "/from/env" || slices.Index(absentParts, filepath.Clean(localBin)) < 0 {
		t.Fatalf("appended PATH missing expected entries: %v", outAbsent[1])
	}
}

func TestLookPathUser(t *testing.T) {
	home := t.TempDir()
	localBin := filepath.Join(home, ".local", "bin")
	pathDir := t.TempDir()
	binName := "orca-test-cli-xyz"
	userExec := makeExecFile(t, localBin, binName, 0o755)
	makeExecFile(t, localBin, "orca-nonexec-xyz", 0o644)
	if err := os.MkdirAll(filepath.Join(localBin, "orca-dir-xyz"), 0o755); err != nil {
		t.Fatalf("mkdir dir fixture: %v", err)
	}

	t.Setenv("HOME", home)
	t.Setenv("PATH", "/usr/bin")

	// Finds executable in ~/.local/bin even when PATH=/usr/bin.
	got, err := LookPathUser(binName)
	if err != nil {
		t.Fatalf("LookPathUser(%q) failed: %v", binName, err)
	}
	if got != userExec {
		t.Fatalf("LookPathUser(%q) = %q, want %q", binName, got, userExec)
	}

	// Skips non-executable files and directories.
	if _, err := LookPathUser("orca-nonexec-xyz"); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected non-executable file to be skipped, got err=%v", err)
	}
	if _, err := LookPathUser("orca-dir-xyz"); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected directory to be skipped, got err=%v", err)
	}

	// Empty name and path with separator do not fall back to user bin dirs.
	if _, err := LookPathUser("   "); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected empty name to return ErrNotFound, got %v", err)
	}
	if _, err := LookPathUser(filepath.Join("sub", binName)); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected separator path to return ErrNotFound, got %v", err)
	}

	// PATH takes precedence over user bin dirs.
	pathExec := makeExecFile(t, pathDir, binName, 0o755)
	t.Setenv("PATH", pathDir)
	got, err = LookPathUser(binName)
	if err != nil || got != pathExec {
		t.Fatalf("expected PATH precedence %q, got %q err=%v", pathExec, got, err)
	}

	// Explicit empty PATH returns ErrNotFound instead of probing HOME.
	t.Setenv("PATH", "")
	if _, err := LookPathUser(binName); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected ErrNotFound with explicit empty PATH, got %v", err)
	}
}

func TestLookPathUserAny(t *testing.T) {
	home := t.TempDir()
	localBin := filepath.Join(home, ".local", "bin")
	second := makeExecFile(t, localBin, "orca-second-cli", 0o755)

	t.Setenv("HOME", home)
	t.Setenv("PATH", "/usr/bin")

	name, path, err := LookPathUserAny("orca-missing-cli", "orca-second-cli", "orca-third-cli")
	if err != nil {
		t.Fatalf("LookPathUserAny failed: %v", err)
	}
	if name != "orca-second-cli" || path != second {
		t.Fatalf("LookPathUserAny got (%q, %q), want (%q, %q)", name, path, "orca-second-cli", second)
	}

	if _, _, err := LookPathUserAny("orca-missing-1", "orca-missing-2"); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected ErrNotFound when no candidates exist, got %v", err)
	}
	if _, _, err := LookPathUserAny(); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for empty candidate list, got %v", err)
	}
}

func countString(xs []string, target string) int {
	n := 0
	for _, x := range xs {
		if x == target {
			n++
		}
	}
	return n
}
