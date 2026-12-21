package plugins

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/runtime/jsonrpc"
)

// ErrCapabilityDenied is returned when a plugin subprocess attempts to invoke a host RPC
// method for which its manifest did not declare (and receive consent for) the required capability.
var ErrCapabilityDenied = errors.New("plugin_capability_denied")

// RPCCodeCapabilityDenied is the JSON-RPC error code returned on capability denial.
const RPCCodeCapabilityDenied = -32001

// KnownCapabilities lists the explicit host capabilities a plugin may declare.
var KnownCapabilities = map[string]struct{}{
	"fs.read":       {},
	"fs.write":      {},
	"terminal.read": {},
	"terminal.send": {},
	"panels.push":   {},
	"themes.apply":  {},
	"network.http":  {},
	"commands.exec": {},
	"storage.kv":    {},
	"mcp.bridge":    {},
	"notifications": {},
}

var (
	pluginIDPattern      = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	pluginVersionPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?$`)
	panelIDPattern       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	themeIDPattern       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
)

// PanelContribution describes a UI panel contributed by a plugin.
type PanelContribution struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Icon  string `json:"icon,omitempty"`
	Entry string `json:"entry,omitempty"`
}

// ThemeContribution describes an appearance/theme contribution declared by a plugin.
type ThemeContribution struct {
	ID         string `json:"id"`
	Label      string `json:"label"`
	Variant    string `json:"variant,omitempty"` // "light" or "dark"
	Path       string `json:"path,omitempty"`
	Background string `json:"background,omitempty"`
}

// ConsentRequirement describes an explicit user consent prompt required by the plugin.
type ConsentRequirement struct {
	Capability string `json:"capability"`
	Reason     string `json:"reason"`
	Required   bool   `json:"required"`
}

// PluginManifest defines a validated Orca plugin manifest per ADR-0006.
type PluginManifest struct {
	ID             string               `json:"id"`
	Name           string               `json:"name"`
	Version        string               `json:"version"`
	Description    string               `json:"description,omitempty"`
	Entrypoint     string               `json:"entrypoint"`
	Args           []string             `json:"args,omitempty"`
	Transport      string               `json:"transport,omitempty"` // "stdio" (default) or "unix"
	Framing        jsonrpc.Framing      `json:"framing,omitempty"`   // "ndjson" (default) or "content-length"
	Capabilities   []string             `json:"capabilities,omitempty"`
	Panels         []PanelContribution  `json:"panels,omitempty"`
	Themes         []ThemeContribution  `json:"themes,omitempty"`
	Consent        []ConsentRequirement `json:"consent,omitempty"`
	ContentHash    string               `json:"contentHash,omitempty"`
	MinOrcaVersion string               `json:"minOrcaVersion,omitempty"`
	Images         map[string]string    `json:"images,omitempty"` // slot -> relative asset path
}

// ParseManifest decodes and validates a JSON plugin manifest.
func ParseManifest(data []byte) (PluginManifest, error) {
	var m PluginManifest
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return PluginManifest{}, fmt.Errorf("%w: parse plugin manifest: %v", contracts.ErrInvalidParams, err)
	}
	if err := ValidateManifest(m); err != nil {
		return PluginManifest{}, err
	}
	return m, nil
}

// ValidateManifest enforces strict structural, capability, and path-safety checks.
func ValidateManifest(m PluginManifest) error {
	if !pluginIDPattern.MatchString(m.ID) {
		return fmt.Errorf("%w: invalid plugin id %q", contracts.ErrInvalidParams, m.ID)
	}
	if !pluginVersionPattern.MatchString(m.Version) {
		return fmt.Errorf("%w: invalid plugin version %q", contracts.ErrInvalidParams, m.Version)
	}
	if strings.TrimSpace(m.Entrypoint) == "" {
		return fmt.Errorf("%w: plugin entrypoint is required", contracts.ErrInvalidParams)
	}
	if err := validateRelativeAssetPath(m.Entrypoint); err != nil {
		return fmt.Errorf("%w: invalid entrypoint %q: %v", contracts.ErrInvalidParams, m.Entrypoint, err)
	}
	switch m.Transport {
	case "", jsonrpc.TransportStdio, jsonrpc.TransportUnix:
	default:
		return fmt.Errorf("%w: unsupported transport %q", contracts.ErrInvalidParams, m.Transport)
	}
	switch m.Framing {
	case "", jsonrpc.FramingNewline, jsonrpc.FramingContentLength:
	default:
		return fmt.Errorf("%w: unsupported framing %q", contracts.ErrInvalidParams, m.Framing)
	}

	seenCaps := make(map[string]struct{}, len(m.Capabilities))
	for _, capName := range m.Capabilities {
		if _, ok := KnownCapabilities[capName]; !ok {
			return fmt.Errorf("%w: unknown capability %q", contracts.ErrInvalidParams, capName)
		}
		if _, dup := seenCaps[capName]; dup {
			return fmt.Errorf("%w: duplicate capability %q", contracts.ErrInvalidParams, capName)
		}
		seenCaps[capName] = struct{}{}
	}

	seenPanels := make(map[string]struct{}, len(m.Panels))
	for _, p := range m.Panels {
		if !panelIDPattern.MatchString(p.ID) || strings.TrimSpace(p.Title) == "" {
			return fmt.Errorf("%w: invalid panel contribution %q", contracts.ErrInvalidParams, p.ID)
		}
		if _, dup := seenPanels[p.ID]; dup {
			return fmt.Errorf("%w: duplicate panel id %q", contracts.ErrInvalidParams, p.ID)
		}
		seenPanels[p.ID] = struct{}{}
		if p.Entry != "" {
			if err := validateRelativeAssetPath(p.Entry); err != nil {
				return fmt.Errorf("%w: invalid panel entry %q: %v", contracts.ErrInvalidParams, p.Entry, err)
			}
		}
	}

	seenThemes := make(map[string]struct{}, len(m.Themes))
	for _, t := range m.Themes {
		if !themeIDPattern.MatchString(t.ID) || strings.TrimSpace(t.Label) == "" {
			return fmt.Errorf("%w: invalid theme contribution %q", contracts.ErrInvalidParams, t.ID)
		}
		if t.Variant != "" && t.Variant != "light" && t.Variant != "dark" {
			return fmt.Errorf("%w: invalid theme variant %q", contracts.ErrInvalidParams, t.Variant)
		}
		if _, dup := seenThemes[t.ID]; dup {
			return fmt.Errorf("%w: duplicate theme id %q", contracts.ErrInvalidParams, t.ID)
		}
		seenThemes[t.ID] = struct{}{}
		if t.Path != "" {
			if err := validateRelativeAssetPath(t.Path); err != nil {
				return fmt.Errorf("%w: invalid theme path %q: %v", contracts.ErrInvalidParams, t.Path, err)
			}
		}
		if t.Background != "" {
			if err := validateRelativeAssetPath(t.Background); err != nil {
				return fmt.Errorf("%w: invalid theme background %q: %v", contracts.ErrInvalidParams, t.Background, err)
			}
		}
	}

	for _, c := range m.Consent {
		if _, ok := KnownCapabilities[c.Capability]; !ok {
			return fmt.Errorf("%w: consent references unknown capability %q", contracts.ErrInvalidParams, c.Capability)
		}
	}

	for slot, rel := range m.Images {
		if !validImageSlot(slot) {
			return fmt.Errorf("%w: invalid image slot %q", contracts.ErrInvalidParams, slot)
		}
		if err := validateRelativeAssetPath(rel); err != nil {
			return fmt.Errorf("%w: invalid image asset %q for slot %q: %v", contracts.ErrInvalidParams, rel, slot, err)
		}
	}
	return nil
}

func validateRelativeAssetPath(rel string) error {
	if strings.ContainsRune(rel, '\x00') || strings.ContainsRune(rel, '\\') {
		return errors.New("forbidden character in path")
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") {
		return errors.New("absolute path not allowed")
	}
	clean := filepath.Clean(rel)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return errors.New("path traversal not allowed")
	}
	return nil
}

// CapabilitySet holds the granted capabilities for a single plugin instance.
type CapabilitySet map[string]struct{}

// NewCapabilitySet builds a CapabilitySet from a slice of declared capability names.
func NewCapabilitySet(caps []string) CapabilitySet {
	s := make(CapabilitySet, len(caps))
	for _, c := range caps {
		s[c] = struct{}{}
	}
	return s
}

// Has reports whether capName is granted.
func (s CapabilitySet) Has(capName string) bool {
	if s == nil {
		return false
	}
	_, ok := s[capName]
	return ok
}

// CheckCapability fails closed with ErrCapabilityDenied unless capName is granted.
func (s CapabilitySet) CheckCapability(capName string) error {
	if !s.Has(capName) {
		return fmt.Errorf("%w: missing capability %q", ErrCapabilityDenied, capName)
	}
	return nil
}

// CapabilityMiddleware wraps a host RPC handler and enforces the capability required
// for each method via requiredCap. Methods not mapped to a capability fail closed
// with ErrCapabilityDenied unless allowed explicitly by returning "".
func CapabilityMiddleware(pluginID string, caps CapabilitySet, requiredCap func(method string) (string, bool), next jsonrpc.Handler) jsonrpc.Handler {
	return func(ctx context.Context, req jsonrpc.Request) (any, error) {
		capName, known := requiredCap(req.Method)
		if !known {
			return nil, &jsonrpc.Error{
				Code:    RPCCodeCapabilityDenied,
				Message: fmt.Sprintf("%s: plugin %q denied unknown host method %q", ErrCapabilityDenied.Error(), pluginID, req.Method),
			}
		}
		if capName != "" {
			if err := caps.CheckCapability(capName); err != nil {
				return nil, &jsonrpc.Error{
					Code:    RPCCodeCapabilityDenied,
					Message: fmt.Sprintf("%s: plugin %q lacks %q for %q", ErrCapabilityDenied.Error(), pluginID, capName, req.Method),
				}
			}
		}
		return next(ctx, req)
	}
}
