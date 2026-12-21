// Package repoicons provides repository icon discovery, caching, and safe
// SVG/raster sanitization metadata.
package repoicons

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

// Icon captures discovered and sanitized repository icon metadata.
type Icon struct {
	RepoKey  string `json:"repoKey"`
	Path     string `json:"path"`
	MimeType string `json:"mimeType"`
	Safe     bool   `json:"safe"`
	Reason   string `json:"reason,omitempty"`
}

// Well-known repository icon candidate filenames (in priority order).
var CandidatePaths = []string{
	"logo.svg",
	"logo.png",
	"icon.svg",
	"icon.png",
	".github/logo.svg",
	".github/logo.png",
	"assets/logo.svg",
	"assets/logo.png",
	"docs/logo.svg",
	"docs/logo.png",
}

var (
	scriptTagRe  = regexp.MustCompile(`(?is)<\s*script\b`)
	foreignObjRe = regexp.MustCompile(`(?is)<\s*foreignObject\b`)
	eventAttrRe  = regexp.MustCompile(`(?is)\bon[a-z]+\s*=`)
	jsURIRegex   = regexp.MustCompile(`(?is)javascript\s*:`)
)

// ValidateSVG checks an SVG payload for unsafe scripting vectors.
func ValidateSVG(data []byte) (bool, string) {
	s := string(data)
	if scriptTagRe.MatchString(s) {
		return false, "contains <script> element"
	}
	if foreignObjRe.MatchString(s) {
		return false, "contains <foreignObject> element"
	}
	if eventAttrRe.MatchString(s) {
		return false, "contains inline event handler"
	}
	if jsURIRegex.MatchString(s) {
		return false, "contains javascript: URI"
	}
	return true, ""
}

// MimeTypeForPath maps an icon file extension to a safe MIME type.
func MimeTypeForPath(p string) (string, error) {
	switch strings.ToLower(filepath.Ext(p)) {
	case ".svg":
		return "image/svg+xml", nil
	case ".png":
		return "image/png", nil
	case ".jpg", ".jpeg":
		return "image/jpeg", nil
	case ".webp":
		return "image/webp", nil
	case ".ico":
		return "image/x-icon", nil
	default:
		return "", fmt.Errorf("unsupported icon extension: %q", filepath.Ext(p))
	}
}

// Cache is a thread-safe leaf cache of discovered repository icons.
type Cache struct {
	mu    sync.RWMutex
	items map[string]Icon
}

// NewCache creates a new repository icon cache.
func NewCache() *Cache {
	return &Cache{items: make(map[string]Icon)}
}

// Discover selects the highest-priority icon from availablePaths and caches it.
func (c *Cache) Discover(repoKey string, availablePaths []string) (Icon, bool) {
	avail := make(map[string]string, len(availablePaths))
	for _, p := range availablePaths {
		norm := strings.ToLower(strings.TrimPrefix(filepath.ToSlash(p), "/"))
		avail[norm] = p
	}
	for _, cand := range CandidatePaths {
		if actual, ok := avail[strings.ToLower(cand)]; ok {
			mime, err := MimeTypeForPath(actual)
			if err != nil {
				continue
			}
			icon := Icon{
				RepoKey:  repoKey,
				Path:     actual,
				MimeType: mime,
				Safe:     true,
			}
			c.Set(icon)
			return icon, true
		}
	}
	return Icon{}, false
}

// Set stores an icon entry in the cache.
func (c *Cache) Set(icon Icon) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items[icon.RepoKey] = icon
}

// Get retrieves a cached icon entry.
func (c *Cache) Get(repoKey string) (Icon, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	it, ok := c.items[repoKey]
	return it, ok
}

// Delete removes a cached icon entry.
func (c *Cache) Delete(repoKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.items, repoKey)
}
