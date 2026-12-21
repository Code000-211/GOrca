package skills

import (
	"errors"
	"regexp"
)

const (
	// SkillFilename is the canonical skill descriptor filename.
	SkillFilename = "SKILL.md"

	// MaxSkillMarkdownBytes caps SKILL.md size at 256 KiB.
	MaxSkillMarkdownBytes = 256 * 1024

	// MaxFrontmatterBytes caps YAML frontmatter size at 32 KiB.
	MaxFrontmatterBytes = 32 * 1024

	// DefaultMaxArchiveFiles caps extracted entry count against zip bombs.
	DefaultMaxArchiveFiles = 1024

	// DefaultMaxFileBytes caps a single extracted file at 16 MiB.
	DefaultMaxFileBytes = 16 * 1024 * 1024

	// DefaultMaxTotalBytes caps total extracted archive size at 64 MiB.
	DefaultMaxTotalBytes = 64 * 1024 * 1024
)

var skillNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

var (
	// ErrPathTraversal is returned on any zip-slip, absolute path, or symlink escape attempt.
	ErrPathTraversal = errors.New("skill_path_traversal")
	// ErrInvalidSkill is returned when a skill name or directory layout is invalid.
	ErrInvalidSkill = errors.New("skill_invalid")
	// ErrInvalidFrontmatter is returned when SKILL.md YAML frontmatter is missing or malformed.
	ErrInvalidFrontmatter = errors.New("skill_invalid_frontmatter")
	// ErrSkillNotFound is returned when referencing a skill that does not exist.
	ErrSkillNotFound = errors.New("skill_not_found")
	// ErrSkillAlreadyExists is returned when installing a skill whose target already exists without overwrite.
	ErrSkillAlreadyExists = errors.New("skill_already_exists")
	// ErrArchiveLimitExceeded is returned when an archive exceeds file count or byte limits.
	ErrArchiveLimitExceeded = errors.New("skill_archive_limit_exceeded")
)

// SkillMetadata captures parsed YAML frontmatter from SKILL.md.
type SkillMetadata struct {
	Name         string         `json:"name" yaml:"name"`
	Description  string         `json:"description" yaml:"description"`
	Version      string         `json:"version,omitempty" yaml:"version,omitempty"`
	Author       string         `json:"author,omitempty" yaml:"author,omitempty"`
	Tags         []string       `json:"tags,omitempty" yaml:"tags,omitempty"`
	AllowedTools []string       `json:"allowedTools,omitempty" yaml:"allowed-tools,omitempty"`
	Extra        map[string]any `json:"extra,omitempty" yaml:"-"`
}

// SkillRecord represents a discovered or installed skill.
type SkillRecord struct {
	Metadata SkillMetadata `json:"metadata"`
	Source   string        `json:"source"` // "local", "bundle", "cloud"
	RootDir  string        `json:"rootDir,omitempty"`
	Path     string        `json:"path"`
	Digest   string        `json:"digest,omitempty"`
}

// CloudCatalogEntry represents remote catalog metadata for a downloadable skill.
type CloudCatalogEntry struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Version     string   `json:"version"`
	ArchiveURL  string   `json:"archiveUrl"`
	SHA256      string   `json:"sha256,omitempty"`
	Tags        []string `json:"tags,omitempty"`
}

// ArchiveLimits bounds archive extraction against zip bombs.
type ArchiveLimits struct {
	MaxFiles      int
	MaxFileBytes  int64
	MaxTotalBytes int64
}

func (l ArchiveLimits) withDefaults() ArchiveLimits {
	if l.MaxFiles <= 0 {
		l.MaxFiles = DefaultMaxArchiveFiles
	}
	if l.MaxFileBytes <= 0 {
		l.MaxFileBytes = DefaultMaxFileBytes
	}
	if l.MaxTotalBytes <= 0 {
		l.MaxTotalBytes = DefaultMaxTotalBytes
	}
	return l
}

// ValidateSkillName verifies a skill identifier is safe and non-traversing.
func ValidateSkillName(name string) bool {
	return skillNamePattern.MatchString(name)
}
