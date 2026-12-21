package mcp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/BurntSushi/toml"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// KnownAgentConfigs lists the agents whose own MCP configuration Orca understands,
// matching upstream MCP_CONFIG_AGENTS.
var KnownAgentConfigs = []string{
	"claude",
	"codex",
	"opencode",
	"gemini",
	"copilot",
	"pi",
	"grok",
	"cursor",
	"droid",
	"amp",
	"antigravity",
}

// ConfigFormat distinguishes JSON and TOML agent MCP config files.
type ConfigFormat string

const (
	FormatJSON ConfigFormat = "json"
	FormatTOML ConfigFormat = "toml"
)

// AgentConfigAlias maps chat agent aliases to their backing config agent.
var AgentConfigAlias = map[string]string{
	"opencode2": "opencode",
}

// CanonicalConfigAgent resolves an agent alias to its backing config agent name.
func CanonicalConfigAgent(agent string) (string, bool) {
	if mapped, ok := AgentConfigAlias[agent]; ok {
		return mapped, true
	}
	for _, known := range KnownAgentConfigs {
		if known == agent {
			return known, true
		}
	}
	return "", false
}

// AgentConfigFormat returns the config format for agent (TOML for codex/grok, JSON otherwise).
func AgentConfigFormat(agent string) ConfigFormat {
	canonical, _ := CanonicalConfigAgent(agent)
	if canonical == "codex" || canonical == "grok" {
		return FormatTOML
	}
	return FormatJSON
}

// AgentConfigKey returns the top-level object/table key storing MCP servers for agent.
func AgentConfigKey(agent string) string {
	canonical, _ := CanonicalConfigAgent(agent)
	switch canonical {
	case "codex", "grok":
		return "mcp_servers"
	case "opencode":
		return "mcp"
	case "amp":
		return "amp.mcpServers"
	default:
		return "mcpServers"
	}
}

// ReadAgentOwnServerNames reads the server names already defined in an agent's config file
// so host-list servers do not shadow or collide with them (per agent-own-mcp-server-names.ts).
func ReadAgentOwnServerNames(agent, configPath string) ([]string, error) {
	if _, ok := CanonicalConfigAgent(agent); !ok {
		return nil, fmt.Errorf("%w: unknown agent %q", contracts.ErrInvalidParams, agent)
	}
	data, err := os.ReadFile(configPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	servers, err := parseAgentServersMap(agent, data)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(servers))
	for name := range servers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// ImportAgentConfig imports MCP ServerConfigs from an agent's JSON or TOML config file.
func ImportAgentConfig(agent, configPath string) ([]ServerConfig, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, err
	}
	rawServers, err := parseAgentServersMap(agent, data)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(rawServers))
	for name := range rawServers {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]ServerConfig, 0, len(names))
	for _, name := range names {
		entry, ok := rawServers[name].(map[string]any)
		if !ok {
			continue
		}
		cfg := ServerConfig{Name: name}
		if u, ok := entry["url"].(string); ok && u != "" {
			cfg.Transport = TransportHTTP
			cfg.URL = u
			cfg.Headers = toStringMap(entry["headers"])
		} else {
			cfg.Transport = TransportStdio
			if cmd, ok := entry["command"].(string); ok {
				cfg.Command = cmd
			}
			cfg.Args = toStringSlice(entry["args"])
			cfg.Env = toStringMap(entry["env"])
			if cwd, ok := entry["cwd"].(string); ok {
				cfg.Dir = cwd
			}
		}
		if disabled, ok := entry["disabled"].(bool); ok {
			cfg.Disabled = disabled
		}
		out = append(out, cfg)
	}
	return out, nil
}

// SyncAgentConfig writes host servers into an agent's config file atomically while refusing
// to overwrite any server name already present in ownNames (agent-own collision protection).
func SyncAgentConfig(agent, configPath string, hostServers []ServerConfig, ownNames []string) error {
	if _, ok := CanonicalConfigAgent(agent); !ok {
		return fmt.Errorf("%w: unknown agent %q", contracts.ErrInvalidParams, agent)
	}
	ownSet := make(map[string]struct{}, len(ownNames))
	for _, n := range ownNames {
		ownSet[n] = struct{}{}
	}
	for _, srv := range hostServers {
		if _, conflict := ownSet[srv.Name]; conflict {
			return fmt.Errorf("%w: server %q collides with %s own config", ErrServerNameConflict, srv.Name, agent)
		}
	}

	key := AgentConfigKey(agent)
	serversObj := make(map[string]any, len(hostServers))
	for _, srv := range hostServers {
		if srv.normalizedTransport() == TransportHTTP {
			entry := map[string]any{"url": srv.URL}
			if len(srv.Headers) > 0 {
				entry["headers"] = srv.Headers
			}
			if srv.Disabled {
				entry["disabled"] = true
			}
			serversObj[srv.Name] = entry
		} else {
			entry := map[string]any{"command": srv.Command}
			if len(srv.Args) > 0 {
				entry["args"] = srv.Args
			}
			if len(srv.Env) > 0 {
				entry["env"] = srv.Env
			}
			if srv.Dir != "" {
				entry["cwd"] = srv.Dir
			}
			if srv.Disabled {
				entry["disabled"] = true
			}
			serversObj[srv.Name] = entry
		}
	}

	var encoded []byte
	switch AgentConfigFormat(agent) {
	case FormatTOML:
		doc := map[string]any{key: serversObj}
		var buf bytes.Buffer
		if err := toml.NewEncoder(&buf).Encode(doc); err != nil {
			return fmt.Errorf("encode %s TOML config: %w", agent, err)
		}
		encoded = buf.Bytes()
	default:
		doc := make(map[string]any)
		if existing, err := os.ReadFile(configPath); err == nil {
			_ = json.Unmarshal(existing, &doc)
		}
		doc[key] = serversObj
		b, err := json.MarshalIndent(doc, "", "  ")
		if err != nil {
			return fmt.Errorf("encode %s JSON config: %w", agent, err)
		}
		encoded = append(b, '\n')
	}

	return writeFileAtomic(configPath, encoded)
}

func parseAgentServersMap(agent string, data []byte) (map[string]any, error) {
	key := AgentConfigKey(agent)
	doc := make(map[string]any)
	switch AgentConfigFormat(agent) {
	case FormatTOML:
		if err := toml.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("parse %s TOML config: %w", agent, err)
		}
	default:
		if err := json.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("parse %s JSON config: %w", agent, err)
		}
	}
	raw, ok := doc[key]
	if !ok {
		return map[string]any{}, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return map[string]any{}, nil
	}
	return m, nil
}

func toStringSlice(v any) []string {
	arr, ok := v.([]any)
	if !ok {
		if ss, ok2 := v.([]string); ok2 {
			return append([]string(nil), ss...)
		}
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func toStringMap(v any) map[string]string {
	m, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, val := range m {
		if s, ok := val.(string); ok {
			out[k] = s
		}
	}
	return out
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".mcp-cfg-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
