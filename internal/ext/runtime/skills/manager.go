package skills

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/Code000-211/GORCA/internal/ext/supervision"
)

// Manager performs crash-safe skill install, archive extraction, placement, removal,
// delete, and target-sync mutations strictly gated by T-13's supervision.TransactionJournal.
type Manager struct {
	installRoot string
	journal     *supervision.TransactionJournal
	limits      ArchiveLimits
	txCounter   atomic.Uint64
}

// NewManager creates a skills Manager storing installed skills under installRoot
// and gating every mutation through journal (creating a default persisted journal
// inside installRoot when journal is nil).
func NewManager(installRoot string, journal *supervision.TransactionJournal, limits ArchiveLimits) *Manager {
	if journal == nil {
		journal = supervision.NewTransactionJournal(filepath.Join(installRoot, ".skill-pending-tx.json"))
	}
	return &Manager{
		installRoot: installRoot,
		journal:     journal,
		limits:      limits.withDefaults(),
	}
}

// Journal returns the backing supervision.TransactionJournal.
func (m *Manager) Journal() *supervision.TransactionJournal { return m.journal }

// Reconcile clears a crashed pending journal so subsequent mutations may proceed.
func (m *Manager) Reconcile(ctx context.Context) error {
	return m.journal.Reconcile(ctx)
}

func (m *Manager) nextTxID(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, m.txCounter.Add(1))
}

// Install copies a validated skill directory (containing SKILL.md) into installRoot,
// strictly gated by TransactionJournal (JournalInstall).
func (m *Manager) Install(ctx context.Context, srcDir string, overwrite bool) (SkillRecord, error) {
	if err := ctx.Err(); err != nil {
		return SkillRecord{}, err
	}
	meta, err := readSkillMetaFromDir(srcDir)
	if err != nil {
		return SkillRecord{}, err
	}

	txID := m.nextTxID("install")
	if err := m.journal.BeginWithID(txID, supervision.JournalInstall); err != nil {
		return SkillRecord{}, err
	}

	rec, installErr := m.installLockedDir(srcDir, meta, overwrite)
	if installErr != nil {
		_ = m.journal.CommitTransaction(txID)
		return SkillRecord{}, installErr
	}
	if err := m.journal.CommitTransaction(txID); err != nil {
		return SkillRecord{}, err
	}
	return rec, nil
}

// InstallFromArchive safely extracts archivePath (zip or tar.gz) into a staging directory,
// validates SKILL.md, and installs it under installRoot gated by TransactionJournal (JournalInstall).
func (m *Manager) InstallFromArchive(ctx context.Context, archivePath string, overwrite bool) (SkillRecord, error) {
	if err := ctx.Err(); err != nil {
		return SkillRecord{}, err
	}
	txID := m.nextTxID("install-archive")
	if err := m.journal.BeginWithID(txID, supervision.JournalInstall); err != nil {
		return SkillRecord{}, err
	}

	stageDir, err := os.MkdirTemp("", "orca-skill-stage-*")
	if err != nil {
		_ = m.journal.CommitTransaction(txID)
		return SkillRecord{}, err
	}
	defer os.RemoveAll(stageDir)

	if err := extractAnyArchive(archivePath, stageDir, m.limits); err != nil {
		_ = m.journal.CommitTransaction(txID)
		return SkillRecord{}, err
	}
	recs, err := DiscoverLocal([]string{stageDir})
	if err != nil || len(recs) == 0 {
		_ = m.journal.CommitTransaction(txID)
		return SkillRecord{}, fmt.Errorf("%w: archive contains no valid %s", ErrInvalidSkill, SkillFilename)
	}
	rec, installErr := m.installLockedDir(recs[0].Path, recs[0].Metadata, overwrite)
	if installErr != nil {
		_ = m.journal.CommitTransaction(txID)
		return SkillRecord{}, installErr
	}
	if err := m.journal.CommitTransaction(txID); err != nil {
		return SkillRecord{}, err
	}
	return rec, nil
}

// Place copies an already-installed skill into targetRoot (e.g. an agent skills folder),
// strictly gated by TransactionJournal (JournalPlacement).
func (m *Manager) Place(ctx context.Context, skillName, targetRoot string, overwrite bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !ValidateSkillName(skillName) {
		return fmt.Errorf("%w: invalid skill name %q", ErrInvalidSkill, skillName)
	}
	txID := m.nextTxID("place")
	if err := m.journal.BeginWithID(txID, supervision.JournalPlacement); err != nil {
		return err
	}
	srcDir := filepath.Join(m.installRoot, skillName)
	if _, err := os.Stat(srcDir); err != nil {
		_ = m.journal.CommitTransaction(txID)
		return fmt.Errorf("%w: %s", ErrSkillNotFound, skillName)
	}
	destDir := filepath.Join(targetRoot, skillName)
	if err := atomicCopyDir(srcDir, destDir, overwrite); err != nil {
		_ = m.journal.CommitTransaction(txID)
		return err
	}
	return m.journal.CommitTransaction(txID)
}

// Remove performs managed removal of an installed skill from installRoot,
// strictly gated by TransactionJournal (JournalRemoval).
func (m *Manager) Remove(ctx context.Context, skillName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !ValidateSkillName(skillName) {
		return fmt.Errorf("%w: invalid skill name %q", ErrInvalidSkill, skillName)
	}
	txID := m.nextTxID("remove")
	if err := m.journal.BeginWithID(txID, supervision.JournalRemoval); err != nil {
		return err
	}
	target := filepath.Join(m.installRoot, skillName)
	if _, err := os.Stat(target); err != nil {
		_ = m.journal.CommitTransaction(txID)
		return fmt.Errorf("%w: %s", ErrSkillNotFound, skillName)
	}
	if err := os.RemoveAll(target); err != nil {
		_ = m.journal.CommitTransaction(txID)
		return err
	}
	return m.journal.CommitTransaction(txID)
}

// Delete deletes a skill directory inside installRoot, strictly gated by TransactionJournal (JournalDelete).
func (m *Manager) Delete(ctx context.Context, skillName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !ValidateSkillName(skillName) {
		return fmt.Errorf("%w: invalid skill name %q", ErrInvalidSkill, skillName)
	}
	txID := m.nextTxID("delete")
	if err := m.journal.BeginWithID(txID, supervision.JournalDelete); err != nil {
		return err
	}
	target := filepath.Join(m.installRoot, skillName)
	if err := os.RemoveAll(target); err != nil {
		_ = m.journal.CommitTransaction(txID)
		return err
	}
	return m.journal.CommitTransaction(txID)
}

// SyncTargets copies every installed skill from installRoot to each targetRoot,
// strictly gated by TransactionJournal (JournalPlacement).
func (m *Manager) SyncTargets(ctx context.Context, targetRoots []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	installed, err := DiscoverLocal([]string{m.installRoot})
	if err != nil {
		return err
	}
	txID := m.nextTxID("sync")
	if err := m.journal.BeginWithID(txID, supervision.JournalPlacement); err != nil {
		return err
	}
	for _, targetRoot := range targetRoots {
		for _, rec := range installed {
			destDir := filepath.Join(targetRoot, rec.Metadata.Name)
			if err := atomicCopyDir(rec.Path, destDir, true); err != nil {
				_ = m.journal.CommitTransaction(txID)
				return err
			}
		}
	}
	return m.journal.CommitTransaction(txID)
}

func (m *Manager) installLockedDir(srcDir string, meta SkillMetadata, overwrite bool) (SkillRecord, error) {
	destDir := filepath.Join(m.installRoot, meta.Name)
	if err := atomicCopyDir(srcDir, destDir, overwrite); err != nil {
		return SkillRecord{}, err
	}
	return SkillRecord{
		Metadata: meta,
		Source:   "local",
		RootDir:  m.installRoot,
		Path:     destDir,
	}, nil
}

func readSkillMetaFromDir(dir string) (SkillMetadata, error) {
	data, err := readBounded(filepath.Join(dir, SkillFilename), MaxSkillMarkdownBytes+1)
	if err != nil {
		return SkillMetadata{}, fmt.Errorf("%w: missing %s in %s", ErrInvalidSkill, SkillFilename, dir)
	}
	meta, _, err := ParseFrontmatter(data)
	if err != nil {
		return SkillMetadata{}, err
	}
	return meta, nil
}

func atomicCopyDir(srcDir, destDir string, overwrite bool) error {
	parent := filepath.Dir(destDir)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	if _, err := os.Stat(destDir); err == nil && !overwrite {
		return fmt.Errorf("%w: %s", ErrSkillAlreadyExists, destDir)
	}
	stageDir, err := os.MkdirTemp(parent, ".skill-tmp-*")
	if err != nil {
		return err
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			_ = os.RemoveAll(stageDir)
		}
	}()

	if err := copyDirContents(srcDir, stageDir); err != nil {
		return err
	}
	backupDir := ""
	if _, err := os.Stat(destDir); err == nil {
		backupDir = destDir + ".bak"
		_ = os.RemoveAll(backupDir)
		if err := os.Rename(destDir, backupDir); err != nil {
			return err
		}
	}
	if err := os.Rename(stageDir, destDir); err != nil {
		if backupDir != "" {
			_ = os.Rename(backupDir, destDir)
		}
		return err
	}
	cleanupStage = false
	if backupDir != "" {
		_ = os.RemoveAll(backupDir)
	}
	return nil
}

func copyDirContents(srcDir, destDir string) error {
	return filepath.WalkDir(srcDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: refusing symlink %q", ErrPathTraversal, path)
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		target := filepath.Join(destDir, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		_, cErr := io.Copy(out, in)
		clErr := out.Close()
		if cErr != nil {
			return cErr
		}
		return clErr
	})
}
