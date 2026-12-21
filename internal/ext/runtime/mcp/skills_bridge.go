package mcp

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

const (
	// MaxSkillMarkdownBytes matches upstream MAX_SKILL_MD_BYTES (256 KiB).
	MaxSkillMarkdownBytes = 256 * 1024
	// MaxSkillFrontmatterBytes matches upstream MAX_FRONTMATTER_BYTES (32 KiB).
	MaxSkillFrontmatterBytes = 32 * 1024
)

var (
	skillNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	digestPattern    = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// SkillResourceEntry matches upstream McpSkillResource.
type SkillResourceEntry struct {
	URI    string `json:"uri"`
	Digest string `json:"digest"`
	Size   int    `json:"size"`
}

// SkillEntry describes one skill exposed through the mcpSkills bridge.
type SkillEntry struct {
	URI         string               `json:"uri"`
	Name        string               `json:"name"`
	Description string               `json:"description"`
	Markdown    string               `json:"-"`
	Digest      string               `json:"digest"`
	Size        int                  `json:"size"`
	Resources   []SkillResourceEntry `json:"resources,omitempty"`
}

// SkillsBridge exposes installed skills as MCP resources and tools and propagates
// host-list epoch updates whenever the skill set changes.
type SkillsBridge struct {
	mu     sync.Mutex
	host   *Host
	skills map[string]SkillEntry
}

// NewSkillsBridge constructs a SkillsBridge connected to host (may be nil in standalone tests).
func NewSkillsBridge(host *Host) *SkillsBridge {
	return &SkillsBridge{
		host:   host,
		skills: make(map[string]SkillEntry),
	}
}

// SetSkills replaces the exposed skill set and advances the Host epoch when provided.
func (b *SkillsBridge) SetSkills(entries []SkillEntry) error {
	next := make(map[string]SkillEntry, len(entries))
	for _, e := range entries {
		if !skillNamePattern.MatchString(e.Name) {
			return fmt.Errorf("%w: invalid skill name %q", ErrSkillVerificationFailed, e.Name)
		}
		if e.URI == "" {
			e.URI = fmt.Sprintf("skill://%s/SKILL.md", e.Name)
		}
		raw := []byte(e.Markdown)
		if len(raw) > 0 {
			if err := VerifySkillMarkdown(e, raw); err != nil {
				return err
			}
			sum := sha256.Sum256(raw)
			e.Digest = "sha256:" + hex.EncodeToString(sum[:])
			e.Size = len(raw)
		}
		next[e.Name] = e
	}

	b.mu.Lock()
	b.skills = next
	host := b.host
	b.mu.Unlock()

	if host != nil {
		host.AdvanceEpoch()
	}
	return nil
}

// Capabilities advertises io.modelcontextprotocol/skills extension support.
func (b *SkillsBridge) Capabilities() ServerCapabilities {
	return ServerCapabilities{
		Resources: map[string]any{"listChanged": true},
		Tools:     map[string]any{"listChanged": true},
		Extensions: map[string]any{
			SkillsExtensionURI: map[string]any{"version": "1"},
		},
	}
}

// ListResources returns all exposed skills as MCP Resource descriptors.
func (b *SkillsBridge) ListResources() []Resource {
	b.mu.Lock()
	defer b.mu.Unlock()
	names := b.sortedNamesLocked()
	out := make([]Resource, 0, len(names))
	for _, name := range names {
		s := b.skills[name]
		out = append(out, Resource{
			URI:         s.URI,
			Name:        s.Name,
			Description: s.Description,
			MimeType:    "text/markdown",
		})
	}
	return out
}

// ReadResource fetches the markdown body for a skill resource URI.
func (b *SkillsBridge) ReadResource(uri string) ([]ResourceContent, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, s := range b.skills {
		if s.URI == uri {
			return []ResourceContent{{
				URI:      s.URI,
				MimeType: "text/markdown",
				Text:     s.Markdown,
			}}, nil
		}
	}
	return nil, fmt.Errorf("%w: skill resource %q not found", ErrServerNotFound, uri)
}

// ListTools returns MCP tool definitions bridging skill discovery and reading.
func (b *SkillsBridge) ListTools() []Tool {
	return []Tool{
		{
			Name:        "skills.list",
			Description: "List installed Orca skills exposed via MCP.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{}}`),
		},
		{
			Name:        "skills.read",
			Description: "Read a skill's SKILL.md markdown content by name.",
			InputSchema: json.RawMessage(`{"type":"object","required":["name"],"properties":{"name":{"type":"string"}}}`),
		},
	}
}

// CallTool executes skills.list or skills.read.
func (b *SkillsBridge) CallTool(name string, args map[string]any) (ToolCallResult, error) {
	switch name {
	case "skills.list":
		b.mu.Lock()
		names := b.sortedNamesLocked()
		items := make([]map[string]string, 0, len(names))
		for _, n := range names {
			s := b.skills[n]
			items = append(items, map[string]string{
				"name":        s.Name,
				"description": s.Description,
				"uri":         s.URI,
			})
		}
		b.mu.Unlock()
		payload, _ := json.Marshal(items)
		return ToolCallResult{
			Content: []ToolContentItem{{Type: "text", Text: string(payload)}},
		}, nil

	case "skills.read":
		target, _ := args["name"].(string)
		b.mu.Lock()
		s, ok := b.skills[target]
		b.mu.Unlock()
		if !ok {
			return ToolCallResult{IsError: true, Content: []ToolContentItem{{Type: "text", Text: "skill not found: " + target}}}, ErrToolCallFailed
		}
		return ToolCallResult{
			Content: []ToolContentItem{{Type: "text", Text: s.Markdown}},
		}, nil

	default:
		return ToolCallResult{IsError: true, Content: []ToolContentItem{{Type: "text", Text: "unknown tool: " + name}}}, ErrToolCallFailed
	}
}

// VerifySkillMarkdown validates byte size, optional SHA-256 digest & size list,
// and YAML frontmatter name/description consistency against entry.
func VerifySkillMarkdown(entry SkillEntry, raw []byte) error {
	if len(raw) > MaxSkillMarkdownBytes {
		return fmt.Errorf("%w: SKILL.md exceeds %d bytes", ErrSkillVerificationFailed, MaxSkillMarkdownBytes)
	}
	if entry.Digest != "" {
		if !digestPattern.MatchString(entry.Digest) {
			return fmt.Errorf("%w: invalid digest format %q", ErrSkillVerificationFailed, entry.Digest)
		}
		sum := sha256.Sum256(raw)
		actual := "sha256:" + hex.EncodeToString(sum[:])
		if actual != entry.Digest {
			return fmt.Errorf("%w: digest mismatch", ErrSkillVerificationFailed)
		}
	}
	if entry.Size > 0 && len(raw) != entry.Size {
		return fmt.Errorf("%w: size mismatch", ErrSkillVerificationFailed)
	}
	fm, err := extractFrontmatter(string(raw))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrSkillVerificationFailed, err)
	}
	name, _ := fm["name"].(string)
	desc, _ := fm["description"].(string)
	if strings.TrimSpace(name) != entry.Name {
		return fmt.Errorf("%w: frontmatter name %q != %q", ErrSkillVerificationFailed, name, entry.Name)
	}
	if entry.Description != "" && strings.TrimSpace(desc) != entry.Description {
		return fmt.Errorf("%w: frontmatter description mismatch", ErrSkillVerificationFailed)
	}
	return nil
}

func extractFrontmatter(md string) (map[string]any, error) {
	md = strings.TrimPrefix(md, "\uFEFF")
	md = strings.ReplaceAll(md, "\r\n", "\n")
	if !strings.HasPrefix(md, "---\n") {
		return nil, fmt.Errorf("missing YAML frontmatter opening delimiter")
	}
	rest := md[4:]
	end := strings.Index(rest, "\n---")
	if end < 0 {
		return nil, fmt.Errorf("missing YAML frontmatter closing delimiter")
	}
	body := rest[:end]
	if len(body) > MaxSkillFrontmatterBytes {
		return nil, fmt.Errorf("frontmatter exceeds %d bytes", MaxSkillFrontmatterBytes)
	}
	var out map[string]any
	if err := yaml.Unmarshal([]byte(body), &out); err != nil {
		return nil, err
	}
	if out == nil {
		return nil, fmt.Errorf("empty frontmatter")
	}
	return out, nil
}

func (b *SkillsBridge) sortedNamesLocked() []string {
	names := make([]string, 0, len(b.skills))
	for n := range b.skills {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
