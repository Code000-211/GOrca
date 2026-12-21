package skills

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

// ParseFrontmatter parses and validates YAML frontmatter from a SKILL.md byte slice.
// Returns the structured SkillMetadata and the remaining markdown body.
func ParseFrontmatter(data []byte) (SkillMetadata, string, error) {
	if len(data) > MaxSkillMarkdownBytes {
		return SkillMetadata{}, "", fmt.Errorf("%w: SKILL.md exceeds %d bytes", ErrInvalidFrontmatter, MaxSkillMarkdownBytes)
	}
	text := strings.TrimPrefix(string(data), "\uFEFF")
	text = strings.ReplaceAll(text, "\r\n", "\n")

	if !strings.HasPrefix(text, "---\n") {
		return SkillMetadata{}, "", fmt.Errorf("%w: missing opening --- delimiter", ErrInvalidFrontmatter)
	}
	rest := text[4:]
	endIdx := strings.Index(rest, "\n---")
	if endIdx < 0 {
		return SkillMetadata{}, "", fmt.Errorf("%w: missing closing --- delimiter", ErrInvalidFrontmatter)
	}
	rawYAML := rest[:endIdx]
	if len(rawYAML) > MaxFrontmatterBytes {
		return SkillMetadata{}, "", fmt.Errorf("%w: frontmatter exceeds %d bytes", ErrInvalidFrontmatter, MaxFrontmatterBytes)
	}
	afterClosing := rest[endIdx+4:]
	if len(afterClosing) > 0 && afterClosing[0] != '\n' && afterClosing[0] != ' ' && afterClosing[0] != '\t' {
		return SkillMetadata{}, "", fmt.Errorf("%w: invalid closing delimiter line", ErrInvalidFrontmatter)
	}
	body := strings.TrimPrefix(afterClosing, "\n")
	if nl := strings.IndexByte(afterClosing, '\n'); nl >= 0 {
		body = afterClosing[nl+1:]
	}

	// Guard against YAML alias bombs using yaml.Node inspection before decoding.
	var node yaml.Node
	if err := yaml.Unmarshal([]byte(rawYAML), &node); err != nil {
		return SkillMetadata{}, "", fmt.Errorf("%w: %v", ErrInvalidFrontmatter, err)
	}
	if err := checkYAMLNodeSafety(&node, 0, new(int)); err != nil {
		return SkillMetadata{}, "", fmt.Errorf("%w: %v", ErrInvalidFrontmatter, err)
	}

	var meta SkillMetadata
	if err := node.Decode(&meta); err != nil {
		return SkillMetadata{}, "", fmt.Errorf("%w: %v", ErrInvalidFrontmatter, err)
	}
	var rawMap map[string]any
	if err := node.Decode(&rawMap); err == nil && len(rawMap) > 0 {
		extra := make(map[string]any)
		for k, v := range rawMap {
			switch k {
			case "name", "description", "version", "author", "tags", "allowed-tools":
			default:
				extra[k] = v
			}
		}
		if len(extra) > 0 {
			meta.Extra = extra
		}
	}

	meta.Name = strings.TrimSpace(meta.Name)
	meta.Description = strings.TrimSpace(meta.Description)
	if !ValidateSkillName(meta.Name) {
		return SkillMetadata{}, "", fmt.Errorf("%w: invalid skill name %q", ErrInvalidFrontmatter, meta.Name)
	}
	if meta.Description == "" {
		return SkillMetadata{}, "", fmt.Errorf("%w: description is required", ErrInvalidFrontmatter)
	}
	return meta, body, nil
}

func checkYAMLNodeSafety(n *yaml.Node, depth int, aliases *int) error {
	if n == nil {
		return nil
	}
	if depth > 16 {
		return fmt.Errorf("frontmatter nesting depth exceeded")
	}
	if n.Kind == yaml.AliasNode {
		*aliases++
		if *aliases > 50 {
			return fmt.Errorf("frontmatter alias limit exceeded")
		}
	}
	for _, c := range n.Content {
		if err := checkYAMLNodeSafety(c, depth+1, aliases); err != nil {
			return err
		}
	}
	return nil
}
