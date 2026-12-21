package skills

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/supervision"
)

func writeSkillDir(t *testing.T, root, name, desc string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	md := "---\nname: " + name + "\ndescription: " + desc + "\nversion: 1.2.3\ntags:\n  - demo\n---\n\n# " + name + "\n"
	if err := os.WriteFile(filepath.Join(dir, SkillFilename), []byte(md), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestSkillsFrontmatter(t *testing.T) {
	md := "\uFEFF---\r\nname: sample-skill\r\ndescription: A sample skill\r\nallowed-tools:\r\n  - Read\r\ncustom: yes\r\n---\r\n\r\n# Hello\r\n"
	meta, body, err := ParseFrontmatter([]byte(md))
	if err != nil {
		t.Fatalf("ParseFrontmatter: %v", err)
	}
	if meta.Name != "sample-skill" || meta.Description != "A sample skill" || len(meta.AllowedTools) != 1 || meta.AllowedTools[0] != "Read" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	if !strings.Contains(body, "# Hello") {
		t.Fatalf("unexpected body: %q", body)
	}
	if meta.Extra["custom"] != "yes" {
		t.Fatalf("expected extra field preserved: %+v", meta.Extra)
	}

	if _, _, err := ParseFrontmatter([]byte("no frontmatter here")); !errors.Is(err, ErrInvalidFrontmatter) {
		t.Fatalf("expected ErrInvalidFrontmatter, got %v", err)
	}
	if _, _, err := ParseFrontmatter([]byte("---\nname: ../evil\ndescription: bad\n---\n")); !errors.Is(err, ErrInvalidFrontmatter) {
		t.Fatalf("expected ErrInvalidFrontmatter for bad name, got %v", err)
	}
}

func TestSkillsDiscoveryAndCloudCatalog(t *testing.T) {
	root := t.TempDir()
	src := writeSkillDir(t, root, "alpha", "Alpha skill")
	recs, err := DiscoverLocal([]string{root})
	if err != nil || len(recs) != 1 || recs[0].Metadata.Name != "alpha" {
		t.Fatalf("DiscoverLocal unexpected: %+v err=%v", recs, err)
	}

	zipPath := filepath.Join(t.TempDir(), "alpha.zip")
	if err := CreateZip(src, zipPath); err != nil {
		t.Fatalf("CreateZip: %v", err)
	}
	bundled, err := DiscoverArchive(zipPath, ArchiveLimits{})
	if err != nil || len(bundled) != 1 || bundled[0].Source != "bundle" || bundled[0].Metadata.Name != "alpha" {
		t.Fatalf("DiscoverArchive unexpected: %+v err=%v", bundled, err)
	}

	calls := 0
	cc := NewCloudCatalog(time.Minute, func(ctx context.Context) ([]CloudCatalogEntry, error) {
		calls++
		return []CloudCatalogEntry{{ID: "c1", Name: "cloud-skill", Description: "Cloud", Version: "1.0.0"}}, nil
	})
	list, err := cc.List(context.Background(), false)
	if err != nil || len(list) != 1 || calls != 1 {
		t.Fatalf("CloudCatalog unexpected: %+v calls=%d err=%v", list, calls, err)
	}
}

func TestSkillsZipSlip(t *testing.T) {
	maliciousEntries := []string{
		"../evil.txt",
		"sub/../../escape.txt",
		"/etc/passwd",
		`a\b\..\c.txt`,
		"C:/windows/evil.txt",
	}

	for _, name := range maliciousEntries {
		t.Run("zip-"+name, func(t *testing.T) {
			parent := t.TempDir()
			dest := filepath.Join(parent, "dest")
			zipPath := filepath.Join(parent, "bad.zip")

			f, err := os.Create(zipPath)
			if err != nil {
				t.Fatal(err)
			}
			zw := zip.NewWriter(f)
			w, err := zw.Create(name)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = w.Write([]byte("pwned"))
			_ = zw.Close()
			_ = f.Close()

			if err := ExtractZip(zipPath, dest, ArchiveLimits{}); !errors.Is(err, ErrPathTraversal) {
				t.Fatalf("expected ErrPathTraversal for %q, got %v", name, err)
			}
			if _, err := os.Stat(filepath.Join(parent, "evil.txt")); err == nil {
				t.Fatalf("zip-slip wrote file outside destination!")
			}
		})

		t.Run("targz-"+name, func(t *testing.T) {
			parent := t.TempDir()
			dest := filepath.Join(parent, "dest")
			tgzPath := filepath.Join(parent, "bad.tar.gz")

			f, err := os.Create(tgzPath)
			if err != nil {
				t.Fatal(err)
			}
			gw := gzip.NewWriter(f)
			tw := tar.NewWriter(gw)
			_ = tw.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: 5, Typeflag: tar.TypeReg})
			_, _ = tw.Write([]byte("pwned"))
			_ = tw.Close()
			_ = gw.Close()
			_ = f.Close()

			if err := ExtractTarGz(tgzPath, dest, ArchiveLimits{}); !errors.Is(err, ErrPathTraversal) {
				t.Fatalf("expected ErrPathTraversal for tar entry %q, got %v", name, err)
			}
		})
	}

	// Symlink escape inside tar.gz.
	t.Run("targz-symlink", func(t *testing.T) {
		parent := t.TempDir()
		tgzPath := filepath.Join(parent, "sym.tar.gz")
		f, _ := os.Create(tgzPath)
		gw := gzip.NewWriter(f)
		tw := tar.NewWriter(gw)
		_ = tw.WriteHeader(&tar.Header{Name: "link", Linkname: "/etc/passwd", Typeflag: tar.TypeSymlink})
		_ = tw.Close()
		_ = gw.Close()
		_ = f.Close()
		if err := ExtractTarGz(tgzPath, filepath.Join(parent, "dest"), ArchiveLimits{}); !errors.Is(err, ErrPathTraversal) {
			t.Fatalf("expected ErrPathTraversal for symlink, got %v", err)
		}
	})

	// Zip-bomb byte limit rejection.
	t.Run("zip-bomb-limit", func(t *testing.T) {
		parent := t.TempDir()
		zipPath := filepath.Join(parent, "big.zip")
		f, _ := os.Create(zipPath)
		zw := zip.NewWriter(f)
		w, _ := zw.Create("big.txt")
		_, _ = w.Write([]byte(strings.Repeat("A", 4096)))
		_ = zw.Close()
		_ = f.Close()
		if err := ExtractZip(zipPath, filepath.Join(parent, "dest"), ArchiveLimits{MaxFileBytes: 1024}); !errors.Is(err, ErrArchiveLimitExceeded) {
			t.Fatalf("expected ErrArchiveLimitExceeded, got %v", err)
		}
	})
}

func TestSkillsJournal(t *testing.T) {
	ctx := context.Background()
	installRoot := filepath.Join(t.TempDir(), "installed")
	journalPath := filepath.Join(t.TempDir(), "pending.json")
	srcRoot := t.TempDir()
	srcDir := writeSkillDir(t, srcRoot, "builder", "Builds projects")
	agentTarget := filepath.Join(t.TempDir(), "claude-skills")

	j := supervision.NewTransactionJournal(journalPath)
	mgr := NewManager(installRoot, j, ArchiveLimits{})

	// 1. Install succeeds and clears journal.
	rec, err := mgr.Install(ctx, srcDir, false)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if rec.Metadata.Name != "builder" || j.NeedsRecovery() {
		t.Fatalf("unexpected post-install state: rec=%+v needsRecovery=%v", rec, j.NeedsRecovery())
	}

	// 2. Place / SyncTargets work cleanly.
	if err := mgr.Place(ctx, "builder", agentTarget, false); err != nil {
		t.Fatalf("Place: %v", err)
	}
	if _, err := os.Stat(filepath.Join(agentTarget, "builder", SkillFilename)); err != nil {
		t.Fatalf("placed skill missing: %v", err)
	}

	// 3. Simulate crash during journal transaction -> new process reloads pending journal.
	if err := j.BeginWithID("crash-tx", supervision.JournalInstall); err != nil {
		t.Fatalf("BeginWithID: %v", err)
	}
	reloaded := supervision.NewTransactionJournal(journalPath)
	if !reloaded.NeedsRecovery() {
		t.Fatal("expected reloaded journal to require recovery")
	}
	mgr2 := NewManager(installRoot, reloaded, ArchiveLimits{})

	// ALL mutations MUST fail closed with ErrJournalPending / ErrJournalRecoveryRequired.
	if _, err := mgr2.Install(ctx, srcDir, true); !errors.Is(err, contracts.ErrJournalRecoveryRequired) {
		t.Fatalf("expected ErrJournalRecoveryRequired on Install, got %v", err)
	}
	if err := mgr2.Place(ctx, "builder", agentTarget, true); !errors.Is(err, contracts.ErrJournalRecoveryRequired) {
		t.Fatalf("expected ErrJournalRecoveryRequired on Place, got %v", err)
	}
	if err := mgr2.Remove(ctx, "builder"); !errors.Is(err, contracts.ErrJournalRecoveryRequired) {
		t.Fatalf("expected ErrJournalRecoveryRequired on Remove, got %v", err)
	}
	if err := mgr2.Delete(ctx, "builder"); !errors.Is(err, contracts.ErrJournalRecoveryRequired) {
		t.Fatalf("expected ErrJournalRecoveryRequired on Delete, got %v", err)
	}

	// 4. Reconcile clears the crashed journal and unlocks mutations again.
	if err := mgr2.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if reloaded.NeedsRecovery() {
		t.Fatal("expected NeedsRecovery == false after Reconcile")
	}
	if err := mgr2.Remove(ctx, "builder"); err != nil {
		t.Fatalf("Remove after Reconcile failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(installRoot, "builder")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected removed skill dir gone, got %v", err)
	}

	// 5. InstallFromArchive works end-to-end under journal.
	zipPath := filepath.Join(t.TempDir(), "builder.zip")
	if err := CreateZip(srcDir, zipPath); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr2.InstallFromArchive(ctx, zipPath, false); err != nil {
		t.Fatalf("InstallFromArchive: %v", err)
	}
	if err := mgr2.SyncTargets(ctx, []string{filepath.Join(t.TempDir(), "codex-skills")}); err != nil {
		t.Fatalf("SyncTargets: %v", err)
	}
	if err := mgr2.Delete(ctx, "builder"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
}
