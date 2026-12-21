package screencast

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

type patternCursor struct {
	pattern int
	text    int
}

func searchSegment(pattern, text []rune, cur *patternCursor, distance int) bool {
	patternStart := cur.pattern
	textStart := cur.text
	escape := false
	for {
		if cur.pattern == len(pattern) {
			if cur.text == len(text) {
				return true
			}
		} else {
			ch := pattern[cur.pattern]
			if !escape && (ch == '*' || ch == '?') {
				return true
			}
			if !escape && ch == '\\' {
				escape = true
				cur.pattern++
				continue
			}
			escape = false
			if cur.text == len(text) {
				return false
			}
			if ch == text[cur.text] {
				cur.pattern++
				cur.text++
				continue
			}
		}
		if distance == 0 {
			return false
		}
		distance--
		cur.pattern = patternStart
		textStart++
		cur.text = textStart
		escape = false
	}
}

// MatchesChromiumPattern is a direct port of Chromium's base::MatchPattern
// (`*` matches any run, `?` zero or one, `\` escapes the next character).
// Avoids regex catastrophic backtracking on inputs like `*a*a*a*a*b`.
func MatchesChromiumPattern(text, pattern string) bool {
	tr := []rune(text)
	pr := []rune(pattern)
	cur := patternCursor{}
	for {
		distance := 0
		for ; cur.pattern < len(pr); cur.pattern++ {
			switch pr[cur.pattern] {
			case '*':
				distance = -1
			case '?':
				if distance >= 0 {
					distance++
				}
			default:
				goto segment
			}
		}
	segment:
		if !searchSegment(pr, tr, &cur, distance) {
			return false
		}
		if cur.pattern >= len(pr) {
			return true
		}
	}
}

// ExtensionManifest represents the subset of Chrome manifest.json metadata used by Orca.
type ExtensionManifest struct {
	ManifestVersion int      `json:"manifest_version"`
	Name            string   `json:"name"`
	Version         string   `json:"version"`
	Description     string   `json:"description,omitempty"`
	Permissions     []string `json:"permissions,omitempty"`
	HostPermissions []string `json:"host_permissions,omitempty"`
	OptionsPage     string   `json:"options_page,omitempty"`
}

// InstalledExtension describes one registered browser extension and its state for a profile.
type InstalledExtension struct {
	ID                string   `json:"id"`
	Name              string   `json:"name"`
	Version           string   `json:"version"`
	Source            string   `json:"source"`
	Path              string   `json:"path"`
	Enabled           bool     `json:"enabled"`
	HasOptionsPage    bool     `json:"hasOptionsPage"`
	Permissions       []string `json:"permissions"`
	HostPermissions   []string `json:"hostPermissions,omitempty"`
	LoadError         string   `json:"loadError,omitempty"`
	HeldUpdateVersion string   `json:"heldUpdateVersion,omitempty"`
}

// ExtensionPermissionSummary aggregates unique API and host permissions.
type ExtensionPermissionSummary struct {
	APIPermissions  []string `json:"apiPermissions"`
	HostPermissions []string `json:"hostPermissions"`
}

// ExtensionManager manages browser extension inventory, per-profile enablement,
// permission summaries, load errors, and CDP extension target filtering (without
// Electron preload hacks).
type ExtensionManager struct {
	mu          sync.Mutex
	installed   map[string]InstalledExtension
	enabled     map[string]map[string]bool // profileID -> extID -> enabled
	loadErrors  map[string]map[string]string
	heldUpdates map[string]string
}

// NewExtensionManager creates an empty ExtensionManager.
func NewExtensionManager() *ExtensionManager {
	return &ExtensionManager{
		installed:   make(map[string]InstalledExtension),
		enabled:     make(map[string]map[string]bool),
		loadErrors:  make(map[string]map[string]string),
		heldUpdates: make(map[string]string),
	}
}

// Register installs or updates extension metadata.
func (em *ExtensionManager) Register(ext InstalledExtension) error {
	if ext.ID == "" || ext.Name == "" {
		return errors.New("screencast: extension id and name are required")
	}
	em.mu.Lock()
	em.installed[ext.ID] = ext
	em.mu.Unlock()
	return nil
}

// InstallUnpacked reads manifest.json from dir and registers the extension.
func (em *ExtensionManager) InstallUnpacked(id, dir string) (InstalledExtension, error) {
	if !filepath.IsAbs(dir) {
		return InstalledExtension{}, errors.New("screencast: unpacked extension path must be absolute")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return InstalledExtension{}, err
	}
	var m ExtensionManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return InstalledExtension{}, err
	}
	if id == "" {
		id = filepath.Base(dir)
	}
	ext := InstalledExtension{
		ID:              id,
		Name:            m.Name,
		Version:         m.Version,
		Source:          "unpacked",
		Path:            dir,
		HasOptionsPage:  m.OptionsPage != "",
		Permissions:     append([]string(nil), m.Permissions...),
		HostPermissions: append([]string(nil), m.HostPermissions...),
	}
	if err := em.Register(ext); err != nil {
		return InstalledExtension{}, err
	}
	return ext, nil
}

// Uninstall removes an extension and clears its enablement and error state across profiles.
func (em *ExtensionManager) Uninstall(extID string) bool {
	em.mu.Lock()
	defer em.mu.Unlock()
	if _, ok := em.installed[extID]; !ok {
		return false
	}
	delete(em.installed, extID)
	delete(em.heldUpdates, extID)
	for _, prof := range em.enabled {
		delete(prof, extID)
	}
	for _, prof := range em.loadErrors {
		delete(prof, extID)
	}
	return true
}

// SetEnabled enables or disables extID for profileID.
func (em *ExtensionManager) SetEnabled(profileID, extID string, on bool) error {
	em.mu.Lock()
	defer em.mu.Unlock()
	if _, ok := em.installed[extID]; !ok {
		return errors.New("screencast: extension not found")
	}
	if profileID == "" {
		profileID = "default"
	}
	prof := em.enabled[profileID]
	if prof == nil {
		prof = make(map[string]bool)
		em.enabled[profileID] = prof
	}
	if on {
		prof[extID] = true
	} else {
		delete(prof, extID)
	}
	return nil
}

// SetLoadError records or clears a load failure for an extension in a profile.
func (em *ExtensionManager) SetLoadError(profileID, extID, msg string) {
	em.mu.Lock()
	defer em.mu.Unlock()
	if profileID == "" {
		profileID = "default"
	}
	prof := em.loadErrors[profileID]
	if prof == nil {
		prof = make(map[string]string)
		em.loadErrors[profileID] = prof
	}
	if msg == "" {
		delete(prof, extID)
	} else {
		prof[extID] = msg
	}
}

// SetHeldUpdate records a staged update version for extID.
func (em *ExtensionManager) SetHeldUpdate(extID, version string) {
	em.mu.Lock()
	defer em.mu.Unlock()
	if version == "" {
		delete(em.heldUpdates, extID)
	} else {
		em.heldUpdates[extID] = version
	}
}

// ListForProfile returns all installed extensions sorted by name with profile enablement.
func (em *ExtensionManager) ListForProfile(profileID string) []InstalledExtension {
	if profileID == "" {
		profileID = "default"
	}
	em.mu.Lock()
	defer em.mu.Unlock()
	prof := em.enabled[profileID]
	errs := em.loadErrors[profileID]
	out := make([]InstalledExtension, 0, len(em.installed))
	for _, ext := range em.installed {
		ext.Enabled = prof[ext.ID]
		if ext.Enabled {
			ext.LoadError = errs[ext.ID]
		} else {
			ext.LoadError = ""
		}
		ext.HeldUpdateVersion = em.heldUpdates[ext.ID]
		out = append(out, ext)
	}
	sort.Slice(out, func(i, j int) bool {
		return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
	})
	return out
}

// SummarizePermissions returns deduplicated API and host permissions for extID.
func (em *ExtensionManager) SummarizePermissions(extID string) (ExtensionPermissionSummary, bool) {
	em.mu.Lock()
	ext, ok := em.installed[extID]
	em.mu.Unlock()
	if !ok {
		return ExtensionPermissionSummary{}, false
	}
	apiSet := make(map[string]struct{})
	hostSet := make(map[string]struct{})
	for _, p := range ext.Permissions {
		if strings.Contains(p, "://") || p == "<all_urls>" {
			hostSet[p] = struct{}{}
		} else {
			apiSet[p] = struct{}{}
		}
	}
	for _, h := range ext.HostPermissions {
		hostSet[h] = struct{}{}
	}
	toSorted := func(m map[string]struct{}) []string {
		out := make([]string, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		sort.Strings(out)
		return out
	}
	return ExtensionPermissionSummary{
		APIPermissions:  toSorted(apiSet),
		HostPermissions: toSorted(hostSet),
	}, true
}

// FilterExtensionTargets returns CDP targets belonging to chrome-extension://<extID>/.
func FilterExtensionTargets(targets []CDPTarget, extID string) []CDPTarget {
	prefix := "chrome-extension://" + extID + "/"
	var out []CDPTarget
	for _, t := range targets {
		if strings.HasPrefix(t.URL, prefix) {
			out = append(out, t)
		}
	}
	return out
}
