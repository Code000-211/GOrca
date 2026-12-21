package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/ext/runtime/jsonrpc"
)

func TestHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_MCP_HELPER") != "1" {
		return
	}
	defer os.Exit(0)

	framing := jsonrpc.FramingNewline
	if os.Getenv("GO_MCP_FRAMING") == string(jsonrpc.FramingContentLength) {
		framing = jsonrpc.FramingContentLength
	}
	rwc := jsonrpc.NewStdioReadWriteCloser(os.Stdin, os.Stdout, nil)
	peer := jsonrpc.NewPeer(rwc, jsonrpc.PeerOptions{
		Framing: framing,
		Handler: func(ctx context.Context, req jsonrpc.Request) (any, error) {
			switch req.Method {
			case "initialize":
				return InitializeResult{
					ProtocolVersion: ProtocolVersion,
					Capabilities: ServerCapabilities{
						Tools:     map[string]any{},
						Resources: map[string]any{},
						Prompts:   map[string]any{},
					},
					ServerInfo: ServerInfo{Name: "mock-stdio-mcp", Version: "1.0.0"},
				}, nil
			case "tools/list":
				return map[string]any{
					"tools": []Tool{{Name: "add", Description: "Add two numbers"}},
				}, nil
			case "tools/call":
				var p struct {
					Name string         `json:"name"`
					Args map[string]int `json:"arguments"`
				}
				_ = json.Unmarshal(req.Params, &p)
				if p.Name == "hang" {
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-time.After(10 * time.Second):
					}
				}
				return ToolCallResult{
					Content: []ToolContentItem{{Type: "text", Text: fmt.Sprintf("%d", p.Args["a"]+p.Args["b"])}},
				}, nil
			case "resources/list":
				return map[string]any{
					"resources": []Resource{{URI: "mem://doc", Name: "doc", MimeType: "text/plain"}},
				}, nil
			case "resources/read":
				return map[string]any{
					"contents": []ResourceContent{{URI: "mem://doc", MimeType: "text/plain", Text: "hello resource"}},
				}, nil
			case "prompts/list":
				return map[string]any{
					"prompts": []Prompt{{Name: "greet", Description: "Greeting prompt"}},
				}, nil
			case "prompts/get":
				return PromptResult{
					Messages: []PromptMessage{{Role: "user", Content: ToolContentItem{Type: "text", Text: "hi!"}}},
				}, nil
			default:
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: req.Method}
			}
		},
	})
	<-peer.Done()
}

func startMockHTTPMCPServer(t *testing.T, useSSE bool) *httptest.Server {
	t.Helper()
	var deleted atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			deleted.Store(true)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var env jsonrpc.Envelope
		if err := json.NewDecoder(r.Body).Decode(&env); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(env.ID) == 0 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		var result any
		switch env.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "sess-123")
			result = InitializeResult{
				ProtocolVersion: ProtocolVersion,
				Capabilities:    ServerCapabilities{Tools: map[string]any{}, Resources: map[string]any{}},
				ServerInfo:      ServerInfo{Name: "mock-http-mcp", Version: "1.0.0"},
			}
		case "tools/list":
			result = map[string]any{"tools": []Tool{{Name: "echo", Description: "Echo input"}}}
		case "tools/call":
			result = ToolCallResult{Content: []ToolContentItem{{Type: "text", Text: "http-ok"}}}
		case "resources/list":
			result = map[string]any{"resources": []Resource{{URI: "http://r/1", Name: "r1"}}}
		default:
			result = map[string]any{}
		}
		rawRes, _ := json.Marshal(result)
		respBytes, _ := json.Marshal(jsonrpc.Envelope{JSONRPC: jsonrpc.ProtocolVersion, ID: env.ID, Result: rawRes})
		if useSSE {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, "event: message\ndata: %s\n\n", respBytes)
		} else {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(respBytes)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

type hostEventSink struct {
	ch chan HostEvent
}

func (s *hostEventSink) TryEmit(ev HostEvent) bool {
	select {
	case s.ch <- ev:
		return true
	default:
		return false
	}
}

func TestMCPServerHostStdioAndHTTP(t *testing.T) {
	sink := &hostEventSink{ch: make(chan HostEvent, 32)}
	host := NewHost(HostConfig{
		ToolCallTimeout: 2 * time.Second,
		EventSink:       sink,
	})
	defer host.Close(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Stdio MCP server (with Content-Length framing compatibility).
	stdioCfg := ServerConfig{
		Name:      "calc",
		Transport: TransportStdio,
		Command:   os.Args[0],
		Args:      []string{"-test.run=TestHelperProcess"},
		Env:       map[string]string{"GO_WANT_MCP_HELPER": "1", "GO_MCP_FRAMING": string(jsonrpc.FramingContentLength)},
		Framing:   jsonrpc.FramingContentLength,
		Shared:    true,
	}
	initRes, err := host.RegisterAndStart(ctx, stdioCfg)
	if err != nil {
		t.Fatalf("RegisterAndStart(stdio): %v", err)
	}
	if initRes.ServerInfo.Name != "mock-stdio-mcp" {
		t.Fatalf("unexpected serverInfo: %+v", initRes.ServerInfo)
	}
	epoch1 := host.Epoch()
	if epoch1 == 0 {
		t.Fatal("expected epoch to advance on server add")
	}

	// Shared process reuse for identical ConfigDigest.
	stdioAlias := stdioCfg
	stdioAlias.Name = "calc-shared"
	if _, err := host.RegisterAndStart(ctx, stdioAlias); err != nil {
		t.Fatalf("RegisterAndStart(shared alias): %v", err)
	}
	if host.SharedConnectionCount() != 1 {
		t.Fatalf("expected 1 shared connection, got %d", host.SharedConnectionCount())
	}

	tools, err := host.ListTools(ctx, "calc")
	if err != nil || len(tools) != 1 || tools[0].Name != "add" {
		t.Fatalf("ListTools unexpected: %+v err=%v", tools, err)
	}
	callRes, err := host.CallTool(ctx, "calc", "add", map[string]int{"a": 2, "b": 40})
	if err != nil || len(callRes.Content) != 1 || callRes.Content[0].Text != "42" {
		t.Fatalf("CallTool(add) unexpected: %+v err=%v", callRes, err)
	}
	resources, err := host.ListResources(ctx, "calc")
	if err != nil || len(resources) != 1 {
		t.Fatalf("ListResources unexpected: %+v err=%v", resources, err)
	}
	contents, err := host.ReadResource(ctx, "calc", "mem://doc")
	if err != nil || len(contents) != 1 || contents[0].Text != "hello resource" {
		t.Fatalf("ReadResource unexpected: %+v err=%v", contents, err)
	}
	prompts, err := host.ListPrompts(ctx, "calc")
	if err != nil || len(prompts) != 1 {
		t.Fatalf("ListPrompts unexpected: %+v err=%v", prompts, err)
	}
	pRes, err := host.GetPrompt(ctx, "calc", "greet", nil)
	if err != nil || len(pRes.Messages) != 1 {
		t.Fatalf("GetPrompt unexpected: %+v err=%v", pRes, err)
	}

	// Timeout enforcement on tool call.
	tCtx, tCancel := context.WithTimeout(ctx, 80*time.Millisecond)
	defer tCancel()
	if _, err := host.CallTool(tCtx, "calc", "hang", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	// Streamable-HTTP MCP server (both JSON and SSE).
	for _, tc := range []struct {
		name string
		sse  bool
	}{
		{"http-json", false},
		{"http-sse", true},
	} {
		srv := startMockHTTPMCPServer(t, tc.sse)
		if _, err := host.RegisterAndStart(ctx, ServerConfig{
			Name:      tc.name,
			Transport: TransportHTTP,
			URL:       srv.URL,
		}); err != nil {
			t.Fatalf("RegisterAndStart(%s): %v", tc.name, err)
		}
		res, err := host.CallTool(ctx, tc.name, "echo", nil)
		if err != nil || len(res.Content) != 1 || res.Content[0].Text != "http-ok" {
			t.Fatalf("%s CallTool unexpected: %+v err=%v", tc.name, res, err)
		}
	}

	// Removing one alias keeps the shared connection alive.
	if err := host.Remove(ctx, "calc"); err != nil {
		t.Fatalf("Remove(calc): %v", err)
	}
	if host.SharedConnectionCount() != 1 {
		t.Fatalf("expected shared connection kept alive while alias exists")
	}
	if host.Epoch() <= epoch1 {
		t.Fatalf("expected epoch to increase across updates")
	}
}

func TestMCPServerHostAgentConfigAndCollisions(t *testing.T) {
	dir := t.TempDir()
	servers := []ServerConfig{
		{Name: "orca-fs", Transport: TransportStdio, Command: "/bin/echo", Args: []string{"hi"}},
		{Name: "orca-web", Transport: TransportHTTP, URL: "https://example.invalid/mcp"},
	}

	for _, tc := range []struct {
		agent string
		file  string
	}{
		{"claude", "claude.json"},
		{"cursor", "cursor.json"},
		{"codex", "config.toml"},
	} {
		path := filepath.Join(dir, tc.file)
		if err := SyncAgentConfig(tc.agent, path, servers, nil); err != nil {
			t.Fatalf("SyncAgentConfig(%s): %v", tc.agent, err)
		}
		names, err := ReadAgentOwnServerNames(tc.agent, path)
		if err != nil {
			t.Fatalf("ReadAgentOwnServerNames(%s): %v", tc.agent, err)
		}
		if len(names) != 2 || names[0] != "orca-fs" || names[1] != "orca-web" {
			t.Fatalf("%s names unexpected: %v", tc.agent, names)
		}
		imported, err := ImportAgentConfig(tc.agent, path)
		if err != nil || len(imported) != 2 {
			t.Fatalf("%s ImportAgentConfig unexpected: %+v err=%v", tc.agent, imported, err)
		}
		// Collision guard rejects overwriting agent-own server name.
		if err := SyncAgentConfig(tc.agent, path, servers, []string{"orca-fs"}); !errors.Is(err, ErrServerNameConflict) {
			t.Fatalf("%s expected ErrServerNameConflict, got %v", tc.agent, err)
		}
	}

	// Host also rejects agent-own collision on RegisterAndStart.
	host := NewHost(HostConfig{})
	if _, err := host.RegisterAndStart(context.Background(), ServerConfig{Name: "mine", Command: "true"}, "mine"); !errors.Is(err, ErrServerNameConflict) {
		t.Fatalf("expected ErrServerNameConflict from Host.RegisterAndStart, got %v", err)
	}
}

func TestMCPSkillsBridge(t *testing.T) {
	host := NewHost(HostConfig{})
	bridge := NewSkillsBridge(host)
	md := "---\nname: my-skill\ndescription: Does cool things\n---\n\n# Body\n"
	sum := sha256.Sum256([]byte(md))
	digest := "sha256:" + hex.EncodeToString(sum[:])

	ep0 := host.Epoch()
	err := bridge.SetSkills([]SkillEntry{{
		Name:        "my-skill",
		Description: "Does cool things",
		Markdown:    md,
		Digest:      digest,
		Size:        len(md),
	}})
	if err != nil {
		t.Fatalf("SetSkills: %v", err)
	}
	if host.Epoch() <= ep0 {
		t.Fatalf("expected host epoch advance on SetSkills")
	}
	caps := bridge.Capabilities()
	if caps.Extensions[SkillsExtensionURI] == nil {
		t.Fatalf("missing %s extension capability", SkillsExtensionURI)
	}
	resources := bridge.ListResources()
	if len(resources) != 1 || resources[0].URI != "skill://my-skill/SKILL.md" {
		t.Fatalf("unexpected skill resources: %+v", resources)
	}
	res, err := bridge.CallTool("skills.read", map[string]any{"name": "my-skill"})
	if err != nil || len(res.Content) != 1 || !strings.Contains(res.Content[0].Text, "# Body") {
		t.Fatalf("skills.read unexpected: %+v err=%v", res, err)
	}
	// Digest mismatch fails closed.
	err = bridge.SetSkills([]SkillEntry{{
		Name:        "my-skill",
		Description: "Does cool things",
		Markdown:    md,
		Digest:      "sha256:" + strings.Repeat("0", 64),
	}})
	if !errors.Is(err, ErrSkillVerificationFailed) {
		t.Fatalf("expected ErrSkillVerificationFailed, got %v", err)
	}
}
