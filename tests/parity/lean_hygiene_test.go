package parity_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// stripLeanComments strips `-- ...` line comments and nested `/- ... -/` block comments
// while preserving newlines so line numbers stay accurate.
func stripLeanComments(src string) string {
	var out strings.Builder
	out.Grow(len(src))
	blockDepth := 0
	inLineComment := false
	inString := false

	for i := 0; i < len(src); i++ {
		ch := src[i]
		var next byte
		if i+1 < len(src) {
			next = src[i+1]
		}
		if inLineComment {
			if ch == '\n' {
				inLineComment = false
				out.WriteByte('\n')
			}
			continue
		}
		if blockDepth > 0 {
			if ch == '/' && next == '-' {
				blockDepth++
				i++
			} else if ch == '-' && next == '/' {
				blockDepth--
				i++
			} else if ch == '\n' {
				out.WriteByte('\n')
			}
			continue
		}
		if inString {
			if ch == '\\' && i+1 < len(src) {
				i++
				continue
			}
			if ch == '"' {
				inString = false
			}
			continue
		}
		if ch == '-' && next == '-' {
			inLineComment = true
			i++
			continue
		}
		if ch == '/' && next == '-' {
			blockDepth++
			i++
			continue
		}
		if ch == '"' {
			inString = true
			out.WriteString(`""`)
			continue
		}
		out.WriteByte(ch)
	}
	return out.String()
}

func TestLeanSpecsHygieneAndTheoremCount(t *testing.T) {
	root := repoRoot(t)
	formalDir := filepath.Join(root, "formal")
	entries, err := os.ReadDir(formalDir)
	if err != nil {
		t.Fatalf("read formal/: %v", err)
	}

	var modelFiles []string
	hasOracleExport := false
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".lean") {
			continue
		}
		if e.Name() == "OracleExport.lean" {
			hasOracleExport = true
			continue
		}
		modelFiles = append(modelFiles, e.Name())
	}
	sort.Strings(modelFiles)

	if len(modelFiles) != 12 {
		t.Fatalf("expected 12 formal model .lean files, found %d: %v", len(modelFiles), modelFiles)
	}
	if !hasOracleExport {
		t.Fatal("missing formal/OracleExport.lean")
	}

	forbiddenRe := regexp.MustCompile(`\b(sorry|axiom|native_decide)\b`)
	theoremRe := regexp.MustCompile(`(?m)^theorem\s+([A-Za-z0-9_']+)`)

	scanFiles := append(append([]string(nil), modelFiles...), "OracleExport.lean")
	totalTheorems := 0
	for _, name := range scanFiles {
		raw, err := os.ReadFile(filepath.Join(formalDir, name))
		if err != nil {
			t.Fatalf("read formal/%s: %v", name, err)
		}
		stripped := stripLeanComments(string(raw))
		for lineIdx, line := range strings.Split(stripped, "\n") {
			if m := forbiddenRe.FindString(line); m != "" {
				t.Errorf("formal/%s:%d contains forbidden keyword %q", name, lineIdx+1, m)
			}
		}
		if name != "OracleExport.lean" {
			matches := theoremRe.FindAllStringSubmatch(stripped, -1)
			if len(matches) == 0 {
				t.Errorf("formal/%s defines zero public theorems", name)
			}
			totalTheorems += len(matches)
		}
	}

	const wantTheorems = 108
	if totalTheorems != wantTheorems {
		t.Fatalf("public theorem count across 12 formal/*.lean = %d, want %d", totalTheorems, wantTheorems)
	}
}

func TestCorrespondenceGoPathsExist(t *testing.T) {
	root := repoRoot(t)
	corrPath := filepath.Join(root, "formal", "Correspondence.md")
	data, err := os.ReadFile(corrPath)
	if err != nil {
		t.Fatalf("read formal/Correspondence.md: %v", err)
	}

	pathRe := regexp.MustCompile(`internal/[A-Za-z0-9_./-]+\.go`)
	matches := pathRe.FindAllString(string(data), -1)
	if len(matches) == 0 {
		t.Fatal("found zero internal/*.go paths in formal/Correspondence.md")
	}

	seen := make(map[string]struct{}, len(matches))
	for _, rel := range matches {
		if _, dup := seen[rel]; dup {
			continue
		}
		seen[rel] = struct{}{}
		abs := filepath.Join(root, filepath.FromSlash(rel))
		info, err := os.Stat(abs)
		if err != nil {
			t.Errorf("formal/Correspondence.md references missing file %q: %v", rel, err)
			continue
		}
		if info.IsDir() {
			t.Errorf("formal/Correspondence.md references directory instead of file: %q", rel)
		}
	}
}

func TestProductionBinariesExcludeLeanOracle(t *testing.T) {
	root := repoRoot(t)
	args := []string{"list"}
	if info, err := os.Stat(filepath.Join(root, "vendor")); err == nil && info.IsDir() {
		args = append(args, "-mod=vendor")
	}
	args = append(args, "-deps", "./cmd/orcad", "./cmd/orca")

	cmd := exec.Command("go", args...)
	cmd.Dir = root
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("go %s failed: %v\nstderr: %s", strings.Join(args, " "), err, stderr.String())
	}

	for _, dep := range strings.Split(strings.TrimSpace(stdout.String()), "\n") {
		if strings.Contains(dep, "internal/leanoracle") {
			t.Fatalf("production binary depends on test-only package %q", dep)
		}
	}
}
