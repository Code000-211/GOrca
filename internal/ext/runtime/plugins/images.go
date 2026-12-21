package plugins

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// PluginImageScheme matches upstream PLUGIN_IMAGE_SCHEME.
const PluginImageScheme = "orca-plugin-image"

var (
	sha256HexPattern   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	contentHashPattern = regexp.MustCompile(`^(?:[0-9a-f]{64}|[0-9a-f]{32}|dev)$`)
	imageSlotPattern   = regexp.MustCompile(`^(?:icon|cover|(?:screenshot|editor|new-file)-\d{1,2}|theme-(?:0|[1-9]\d{0,2})(?:-video)?|font-\d-\d)$`)
)

// ImageReferenceKind discriminates parsed orca-plugin-image: references.
type ImageReferenceKind string

const (
	ImageRefSHA       ImageReferenceKind = "sha"
	ImageRefInstalled ImageReferenceKind = "installed"
)

// ImageReference mirrors upstream PluginImageReference.
type ImageReference struct {
	Kind        ImageReferenceKind
	SHA256      string
	PluginKey   string
	ContentHash string
	Slot        string
}

func validImageSlot(slot string) bool {
	return imageSlotPattern.MatchString(slot)
}

// SHAImageURL builds an orca-plugin-image://sha/<sha256> URL.
func SHAImageURL(sha256Hex string) (string, error) {
	if !sha256HexPattern.MatchString(sha256Hex) {
		return "", fmt.Errorf("%w: invalid sha256 %q", contracts.ErrInvalidParams, sha256Hex)
	}
	return fmt.Sprintf("%s://sha/%s", PluginImageScheme, sha256Hex), nil
}

// InstalledImageURL builds an orca-plugin-image://installed/<pluginKey>/<contentHash>/<slot> URL.
func InstalledImageURL(pluginKey, contentHash, slot string) (string, error) {
	if pluginKey == "" || !contentHashPattern.MatchString(contentHash) || !validImageSlot(slot) {
		return "", fmt.Errorf("%w: invalid installed image reference", contracts.ErrInvalidParams)
	}
	return fmt.Sprintf("%s://installed/%s/%s/%s", PluginImageScheme, url.PathEscape(pluginKey), contentHash, slot), nil
}

// ParseImageURL strictly parses an orca-plugin-image: URL matching upstream rules.
func ParseImageURL(raw string) (ImageReference, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return ImageReference{}, fmt.Errorf("%w: invalid plugin image url: %v", contracts.ErrInvalidParams, err)
	}
	if u.Scheme != PluginImageScheme {
		return ImageReference{}, fmt.Errorf("%w: unsupported scheme %q", contracts.ErrInvalidParams, u.Scheme)
	}
	trimmed := strings.Trim(u.EscapedPath(), "/")
	if trimmed == "" {
		return ImageReference{}, fmt.Errorf("%w: empty plugin image path", contracts.ErrInvalidParams)
	}
	parts := strings.Split(trimmed, "/")
	switch u.Host {
	case "sha":
		if len(parts) != 1 || !sha256HexPattern.MatchString(parts[0]) {
			return ImageReference{}, fmt.Errorf("%w: invalid sha image reference", contracts.ErrInvalidParams)
		}
		return ImageReference{Kind: ImageRefSHA, SHA256: parts[0]}, nil
	case "installed":
		if len(parts) != 3 {
			return ImageReference{}, fmt.Errorf("%w: invalid installed image path", contracts.ErrInvalidParams)
		}
		key, err := url.PathUnescape(parts[0])
		if err != nil || key == "" || strings.Contains(key, "..") || strings.ContainsAny(key, `/\`) {
			return ImageReference{}, fmt.Errorf("%w: invalid plugin key in image url", contracts.ErrInvalidParams)
		}
		contentHash, slot := parts[1], parts[2]
		if !contentHashPattern.MatchString(contentHash) || !validImageSlot(slot) {
			return ImageReference{}, fmt.Errorf("%w: invalid content hash or slot", contracts.ErrInvalidParams)
		}
		return ImageReference{
			Kind:        ImageRefInstalled,
			PluginKey:   key,
			ContentHash: contentHash,
			Slot:        slot,
		}, nil
	default:
		return ImageReference{}, fmt.Errorf("%w: unknown plugin image host %q", contracts.ErrInvalidParams, u.Host)
	}
}

// ResolveArtifactPath resolves a relative artifact path strictly within rootDir,
// rejecting absolute paths, path traversal, and symlinks escaping rootDir.
func ResolveArtifactPath(rootDir, relPath string) (string, error) {
	if err := validateRelativeAssetPath(relPath); err != nil {
		return "", fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return "", err
	}
	realRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return "", err
	}
	candidate := filepath.Join(realRoot, filepath.Clean(relPath))
	realCandidate, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(realRoot, realCandidate)
	if err != nil {
		return "", err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", errors.New("plugin artifact escapes plugin root")
	}
	info, err := os.Stat(realCandidate)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("plugin artifact is not a regular file")
	}
	return realCandidate, nil
}
