package skills

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// DiscoverLocal scans roots for SKILL.md files and returns parsed SkillRecords.
// Unreadable or non-existent roots are skipped gracefully; malformed SKILL.md files are skipped.
func DiscoverLocal(roots []string) ([]SkillRecord, error) {
	seen := make(map[string]struct{})
	var records []SkillRecord

	for _, root := range roots {
		if root == "" {
			continue
		}
		absRoot, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		if _, err := os.Stat(absRoot); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			continue
		}
		visitedDirs := make(map[string]struct{})
		if realRoot, err := filepath.EvalSymlinks(absRoot); err == nil {
			visitedDirs[realRoot] = struct{}{}
		}
		var scanDir func(dirPath string, depth int)
		scanDir = func(dirPath string, depth int) {
			if depth > 6 {
				return
			}
			entries, err := os.ReadDir(dirPath)
			if err != nil {
				return
			}
			for _, d := range entries {
				full := filepath.Join(dirPath, d.Name())
				if d.Name() == SkillFilename && d.Type()&os.ModeSymlink == 0 {
					data, err := readBounded(full, MaxSkillMarkdownBytes+1)
					if err != nil {
						continue
					}
					meta, _, err := ParseFrontmatter(data)
					if err != nil {
						continue
					}
					key := meta.Name + "\x00" + dirPath
					if _, dup := seen[key]; dup {
						continue
					}
					seen[key] = struct{}{}
					sum := sha256.Sum256(data)
					records = append(records, SkillRecord{
						Metadata: meta,
						Source:   "local",
						RootDir:  absRoot,
						Path:     dirPath,
						Digest:   "sha256:" + hex.EncodeToString(sum[:]),
					})
					continue
				}
				// Handle both regular subdirectories and symlinked skill directories safely.
				isDir := d.IsDir()
				if !isDir && d.Type()&os.ModeSymlink != 0 {
					if fi, statErr := os.Stat(full); statErr == nil && fi.IsDir() {
						isDir = true
					}
				}
				if !isDir {
					continue
				}
				switch d.Name() {
				case ".git", "node_modules", "vendor", ".trash":
					continue
				}
				realTarget, err := filepath.EvalSymlinks(full)
				if err != nil {
					continue
				}
				if _, seenDir := visitedDirs[realTarget]; seenDir {
					continue
				}
				visitedDirs[realTarget] = struct{}{}
				scanDir(full, depth+1)
			}
		}
		scanDir(absRoot, 0)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].Metadata.Name != records[j].Metadata.Name {
			return records[i].Metadata.Name < records[j].Metadata.Name
		}
		return records[i].Path < records[j].Path
	})
	return records, nil
}

// DiscoverArchive extracts a bundled zip or tar.gz archive to a temp directory,
// discovers all SKILL.md entries inside it, and removes the temp directory on return.
func DiscoverArchive(archivePath string, limits ArchiveLimits) ([]SkillRecord, error) {
	tmpDir, err := os.MkdirTemp("", "orca-skill-discover-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	if err := extractAnyArchive(archivePath, tmpDir, limits); err != nil {
		return nil, err
	}
	recs, err := DiscoverLocal([]string{tmpDir})
	if err != nil {
		return nil, err
	}
	for i := range recs {
		recs[i].Source = "bundle"
		recs[i].Path = filepath.Base(archivePath)
		recs[i].RootDir = ""
	}
	return recs, nil
}

func extractAnyArchive(archivePath, destDir string, limits ArchiveLimits) error {
	lower := strings.ToLower(archivePath)
	switch {
	case strings.HasSuffix(lower, ".tar.gz"), strings.HasSuffix(lower, ".tgz"):
		return ExtractTarGz(archivePath, destDir, limits)
	default:
		return ExtractZip(archivePath, destDir, limits)
	}
}

func readBounded(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for int64(len(buf)) < maxBytes {
		n, rErr := f.Read(tmp)
		if n > 0 {
			remaining := int(maxBytes) - len(buf)
			if n > remaining {
				n = remaining
			}
			buf = append(buf, tmp[:n]...)
		}
		if rErr != nil {
			break
		}
	}
	return buf, nil
}

// CloudCatalog caches remote skill catalog metadata with TTL refresh.
type CloudCatalog struct {
	mu        sync.Mutex
	ttl       time.Duration
	now       func() time.Time
	fetcher   func(ctx context.Context) ([]CloudCatalogEntry, error)
	entries   []CloudCatalogEntry
	fetchedAt time.Time
}

// NewCloudCatalog creates a CloudCatalog backed by fetcher and ttl.
func NewCloudCatalog(ttl time.Duration, fetcher func(ctx context.Context) ([]CloudCatalogEntry, error)) *CloudCatalog {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &CloudCatalog{
		ttl:     ttl,
		now:     time.Now,
		fetcher: fetcher,
	}
}

// List returns cached cloud skill entries or refreshes when stale or forceRefresh is true.
func (c *CloudCatalog) List(ctx context.Context, forceRefresh bool) ([]CloudCatalogEntry, error) {
	c.mu.Lock()
	if !forceRefresh && !c.fetchedAt.IsZero() && c.now().Sub(c.fetchedAt) < c.ttl {
		out := append([]CloudCatalogEntry(nil), c.entries...)
		c.mu.Unlock()
		return out, nil
	}
	fetcher := c.fetcher
	c.mu.Unlock()

	if fetcher == nil {
		return nil, nil
	}
	entries, err := fetcher(ctx)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.entries = append([]CloudCatalogEntry(nil), entries...)
	c.fetchedAt = c.now()
	out := append([]CloudCatalogEntry(nil), c.entries...)
	c.mu.Unlock()
	return out, nil
}
