package mcp

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"

	"github.com/Code000-211/GORCA/internal/ext/runtime/jsonrpc"
)

const (
	// ProtocolVersion is the MCP protocol version announced during initialize.
	ProtocolVersion = "2025-03-26"

	// TransportStdio launches an isolated MCP subprocess over stdin/stdout.
	TransportStdio = "stdio"

	// TransportHTTP connects to a Streamable-HTTP MCP endpoint (JSON or SSE).
	TransportHTTP = "http"

	// SkillsExtensionURI matches upstream MCP_SKILLS_EXTENSION.
	SkillsExtensionURI = "io.modelcontextprotocol/skills"
)

var (
	// ErrServerNotFound is returned when referencing an unknown MCP server name.
	ErrServerNotFound = errors.New("mcp_server_not_found")
	// ErrServerNameConflict is returned when a server name collides with an agent's own config.
	ErrServerNameConflict = errors.New("mcp_server_name_conflict")
	// ErrUnsupportedTransport is returned for unrecognized MCP transport types.
	ErrUnsupportedTransport = errors.New("mcp_unsupported_transport")
	// ErrToolCallFailed is returned when a tool call returns isError=true.
	ErrToolCallFailed = errors.New("mcp_tool_call_failed")
	// ErrSkillVerificationFailed is returned when an MCP skill fails digest/frontmatter validation.
	ErrSkillVerificationFailed = errors.New("mcp_skill_verification_failed")
)

// ServerConfig configures one stdio or Streamable-HTTP MCP server.
type ServerConfig struct {
	Name      string            `json:"name"`
	Transport string            `json:"transport"` // "stdio" (default) or "http"
	Command   string            `json:"command,omitempty"`
	Args      []string          `json:"args,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Dir       string            `json:"dir,omitempty"`
	Framing   jsonrpc.Framing   `json:"framing,omitempty"` // "ndjson" (default) or "content-length"
	URL       string            `json:"url,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Shared    bool              `json:"shared,omitempty"` // enable shared-process reuse across identical configs
	Disabled  bool              `json:"disabled,omitempty"`
}

// ConfigDigest computes a deterministic SHA-256 key for shared MCP process reuse.
func (c ServerConfig) ConfigDigest() string {
	type canonicalKV struct {
		K string `json:"k"`
		V string `json:"v"`
	}
	mapToSorted := func(m map[string]string) []canonicalKV {
		if len(m) == 0 {
			return nil
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]canonicalKV, len(keys))
		for i, k := range keys {
			out[i] = canonicalKV{K: k, V: m[k]}
		}
		return out
	}
	payload, _ := json.Marshal(struct {
		Transport string          `json:"t"`
		Command   string          `json:"c"`
		Args      []string        `json:"a"`
		Env       []canonicalKV   `json:"e"`
		Dir       string          `json:"d"`
		Framing   jsonrpc.Framing `json:"f"`
		URL       string          `json:"u"`
		Headers   []canonicalKV   `json:"h"`
	}{
		Transport: c.normalizedTransport(),
		Command:   c.Command,
		Args:      c.Args,
		Env:       mapToSorted(c.Env),
		Dir:       c.Dir,
		Framing:   c.Framing,
		URL:       c.URL,
		Headers:   mapToSorted(c.Headers),
	})
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func (c ServerConfig) normalizedTransport() string {
	if c.Transport != "" {
		return c.Transport
	}
	if c.URL != "" {
		return TransportHTTP
	}
	return TransportStdio
}

// ServerInfo identifies an MCP server returned by initialize.
type ServerInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// ServerCapabilities describes capabilities advertised by an MCP server.
type ServerCapabilities struct {
	Tools      map[string]any `json:"tools,omitempty"`
	Resources  map[string]any `json:"resources,omitempty"`
	Prompts    map[string]any `json:"prompts,omitempty"`
	Extensions map[string]any `json:"extensions,omitempty"`
}

// InitializeResult is the response payload of MCP initialize.
type InitializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    ServerCapabilities `json:"capabilities"`
	ServerInfo      ServerInfo         `json:"serverInfo"`
}

// Tool describes an MCP tool advertised by tools/list.
type Tool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

// ToolContentItem represents one content item in a tools/call result.
type ToolContentItem struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
	Data     string `json:"data,omitempty"`
}

// ToolCallResult is the response payload of MCP tools/call.
type ToolCallResult struct {
	Content           []ToolContentItem `json:"content"`
	StructuredContent json.RawMessage   `json:"structuredContent,omitempty"`
	IsError           bool              `json:"isError,omitempty"`
}

// Resource describes an MCP resource advertised by resources/list.
type Resource struct {
	URI         string `json:"uri"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	MimeType    string `json:"mimeType,omitempty"`
}

// ResourceContent represents one entry returned by resources/read.
type ResourceContent struct {
	URI      string `json:"uri"`
	MimeType string `json:"mimeType,omitempty"`
	Text     string `json:"text,omitempty"`
	Blob     string `json:"blob,omitempty"`
}

// PromptArgument describes one argument of an MCP prompt.
type PromptArgument struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Required    bool   `json:"required,omitempty"`
}

// Prompt describes an MCP prompt advertised by prompts/list.
type Prompt struct {
	Name        string           `json:"name"`
	Description string           `json:"description,omitempty"`
	Arguments   []PromptArgument `json:"arguments,omitempty"`
}

// PromptMessage represents one message returned by prompts/get.
type PromptMessage struct {
	Role    string          `json:"role"`
	Content ToolContentItem `json:"content"`
}

// PromptResult is the response payload of prompts/get.
type PromptResult struct {
	Description string          `json:"description,omitempty"`
	Messages    []PromptMessage `json:"messages"`
}
