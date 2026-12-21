package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/runtime/jsonrpc"
)

// Client is the unified MCP client interface implemented by stdio and Streamable-HTTP transports.
type Client interface {
	Initialize(ctx context.Context) (InitializeResult, error)
	ListTools(ctx context.Context) ([]Tool, error)
	CallTool(ctx context.Context, name string, args any) (ToolCallResult, error)
	ListResources(ctx context.Context) ([]Resource, error)
	ReadResource(ctx context.Context, uri string) ([]ResourceContent, error)
	ListPrompts(ctx context.Context) ([]Prompt, error)
	GetPrompt(ctx context.Context, name string, args map[string]string) (PromptResult, error)
	Close(ctx context.Context) error
}

// StdioClient connects to an isolated OS subprocess MCP server over stdin/stdout.
type StdioClient struct {
	proc *jsonrpc.Process
}

// DialStdio launches an MCP subprocess using jsonrpc.StartProcess and returns a StdioClient.
func DialStdio(ctx context.Context, cfg ServerConfig) (*StdioClient, error) {
	if cfg.Command == "" {
		return nil, fmt.Errorf("%w: stdio server %q missing command", contracts.ErrInvalidParams, cfg.Name)
	}
	envSlice := make([]string, 0, len(cfg.Env))
	for k, v := range cfg.Env {
		envSlice = append(envSlice, k+"="+v)
	}
	proc, err := jsonrpc.StartProcess(ctx, jsonrpc.ProcessConfig{
		Command:       cfg.Command,
		Args:          cfg.Args,
		Env:           envSlice,
		Dir:           cfg.Dir,
		Transport:     jsonrpc.TransportStdio,
		Framing:       cfg.Framing,
		ShutdownGrace: 2 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	return &StdioClient{proc: proc}, nil
}

func (c *StdioClient) Initialize(ctx context.Context) (InitializeResult, error) {
	var res InitializeResult
	err := c.proc.Peer().Call(ctx, "initialize", map[string]any{
		"protocolVersion": ProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]string{"name": "orcad", "version": "1.0.0"},
	}, &res)
	if err != nil {
		return InitializeResult{}, err
	}
	_ = c.proc.Peer().Notify("notifications/initialized", map[string]any{})
	return res, nil
}

func (c *StdioClient) ListTools(ctx context.Context) ([]Tool, error) {
	var res struct {
		Tools []Tool `json:"tools"`
	}
	if err := c.proc.Peer().Call(ctx, "tools/list", map[string]any{}, &res); err != nil {
		return nil, err
	}
	return res.Tools, nil
}

func (c *StdioClient) CallTool(ctx context.Context, name string, args any) (ToolCallResult, error) {
	var res ToolCallResult
	if err := c.proc.Peer().Call(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	}, &res); err != nil {
		return ToolCallResult{}, err
	}
	return res, nil
}

func (c *StdioClient) ListResources(ctx context.Context) ([]Resource, error) {
	var res struct {
		Resources []Resource `json:"resources"`
	}
	if err := c.proc.Peer().Call(ctx, "resources/list", map[string]any{}, &res); err != nil {
		return nil, err
	}
	return res.Resources, nil
}

func (c *StdioClient) ReadResource(ctx context.Context, uri string) ([]ResourceContent, error) {
	var res struct {
		Contents []ResourceContent `json:"contents"`
	}
	if err := c.proc.Peer().Call(ctx, "resources/read", map[string]any{"uri": uri}, &res); err != nil {
		return nil, err
	}
	return res.Contents, nil
}

func (c *StdioClient) ListPrompts(ctx context.Context) ([]Prompt, error) {
	var res struct {
		Prompts []Prompt `json:"prompts"`
	}
	if err := c.proc.Peer().Call(ctx, "prompts/list", map[string]any{}, &res); err != nil {
		return nil, err
	}
	return res.Prompts, nil
}

func (c *StdioClient) GetPrompt(ctx context.Context, name string, args map[string]string) (PromptResult, error) {
	var res PromptResult
	if err := c.proc.Peer().Call(ctx, "prompts/get", map[string]any{
		"name":      name,
		"arguments": args,
	}, &res); err != nil {
		return PromptResult{}, err
	}
	return res, nil
}

func (c *StdioClient) Close(ctx context.Context) error {
	return c.proc.Stop(ctx)
}

// HTTPClient is a Streamable-HTTP MCP client supporting both JSON and SSE responses.
type HTTPClient struct {
	endpoint   string
	headers    map[string]string
	httpClient *http.Client
	nextID     atomic.Uint64

	mu        sync.Mutex
	sessionID string
}

// DialHTTP constructs a Streamable-HTTP MCP client for cfg.URL.
func DialHTTP(cfg ServerConfig, httpClient *http.Client) (*HTTPClient, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("%w: http server %q missing url", contracts.ErrInvalidParams, cfg.Name)
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	hdrs := make(map[string]string, len(cfg.Headers))
	for k, v := range cfg.Headers {
		hdrs[k] = v
	}
	return &HTTPClient{
		endpoint:   cfg.URL,
		headers:    hdrs,
		httpClient: httpClient,
	}, nil
}

func (c *HTTPClient) call(ctx context.Context, method string, params any, result any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		rawParams = b
	}
	idNum := c.nextID.Add(1)
	env := jsonrpc.Envelope{
		JSONRPC: jsonrpc.ProtocolVersion,
		ID:      json.RawMessage(strconv.FormatUint(idNum, 10)),
		Method:  method,
		Params:  rawParams,
	}
	body, err := json.Marshal(env)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	c.mu.Lock()
	if c.sessionID != "" {
		req.Header.Set("Mcp-Session-Id", c.sessionID)
	}
	c.mu.Unlock()

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if sid := resp.Header.Get("Mcp-Session-Id"); sid != "" {
		c.mu.Lock()
		c.sessionID = sid
		c.mu.Unlock()
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("mcp http %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}

	var respEnv jsonrpc.Envelope
	contentType := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(contentType, "text/event-stream") {
		respEnv, err = parseSSEResponse(resp.Body, env.ID)
	} else {
		limited := io.LimitReader(resp.Body, jsonrpc.DefaultMaxMessageSize+1)
		raw, rErr := io.ReadAll(limited)
		if rErr != nil {
			return rErr
		}
		if len(raw) > jsonrpc.DefaultMaxMessageSize {
			return contracts.ErrMessageTooBig
		}
		err = json.Unmarshal(raw, &respEnv)
	}
	if err != nil {
		return err
	}
	if respEnv.Error != nil {
		return respEnv.Error
	}
	if result != nil && len(bytes.TrimSpace(respEnv.Result)) > 0 && !bytes.Equal(bytes.TrimSpace(respEnv.Result), []byte("null")) {
		return json.Unmarshal(respEnv.Result, result)
	}
	return nil
}

func (c *HTTPClient) notify(ctx context.Context, method string, params any) error {
	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		rawParams = b
	}
	body, err := json.Marshal(jsonrpc.Envelope{
		JSONRPC: jsonrpc.ProtocolVersion,
		Method:  method,
		Params:  rawParams,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	c.mu.Lock()
	if c.sessionID != "" {
		req.Header.Set("Mcp-Session-Id", c.sessionID)
	}
	c.mu.Unlock()
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func parseSSEResponse(r io.Reader, wantID json.RawMessage) (jsonrpc.Envelope, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 16*1024), jsonrpc.DefaultMaxMessageSize)
	want := strings.TrimSpace(string(wantID))
	var dataLines []string

	flush := func() (jsonrpc.Envelope, bool) {
		if len(dataLines) == 0 {
			return jsonrpc.Envelope{}, false
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		var env jsonrpc.Envelope
		if err := json.Unmarshal([]byte(payload), &env); err != nil {
			return jsonrpc.Envelope{}, false
		}
		if want == "" || strings.TrimSpace(string(env.ID)) == want || env.Error != nil {
			return env, true
		}
		return jsonrpc.Envelope{}, false
	}

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if env, ok := flush(); ok {
				return env, nil
			}
			continue
		}
		if strings.HasPrefix(line, "data:") {
			dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
	if err := scanner.Err(); err != nil {
		return jsonrpc.Envelope{}, err
	}
	if env, ok := flush(); ok {
		return env, nil
	}
	return jsonrpc.Envelope{}, io.EOF
}

func (c *HTTPClient) Initialize(ctx context.Context) (InitializeResult, error) {
	var res InitializeResult
	err := c.call(ctx, "initialize", map[string]any{
		"protocolVersion": ProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]string{"name": "orcad", "version": "1.0.0"},
	}, &res)
	if err != nil {
		return InitializeResult{}, err
	}
	_ = c.notify(ctx, "notifications/initialized", map[string]any{})
	return res, nil
}

func (c *HTTPClient) ListTools(ctx context.Context) ([]Tool, error) {
	var res struct {
		Tools []Tool `json:"tools"`
	}
	if err := c.call(ctx, "tools/list", map[string]any{}, &res); err != nil {
		return nil, err
	}
	return res.Tools, nil
}

func (c *HTTPClient) CallTool(ctx context.Context, name string, args any) (ToolCallResult, error) {
	var res ToolCallResult
	if err := c.call(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	}, &res); err != nil {
		return ToolCallResult{}, err
	}
	return res, nil
}

func (c *HTTPClient) ListResources(ctx context.Context) ([]Resource, error) {
	var res struct {
		Resources []Resource `json:"resources"`
	}
	if err := c.call(ctx, "resources/list", map[string]any{}, &res); err != nil {
		return nil, err
	}
	return res.Resources, nil
}

func (c *HTTPClient) ReadResource(ctx context.Context, uri string) ([]ResourceContent, error) {
	var res struct {
		Contents []ResourceContent `json:"contents"`
	}
	if err := c.call(ctx, "resources/read", map[string]any{"uri": uri}, &res); err != nil {
		return nil, err
	}
	return res.Contents, nil
}

func (c *HTTPClient) ListPrompts(ctx context.Context) ([]Prompt, error) {
	var res struct {
		Prompts []Prompt `json:"prompts"`
	}
	if err := c.call(ctx, "prompts/list", map[string]any{}, &res); err != nil {
		return nil, err
	}
	return res.Prompts, nil
}

func (c *HTTPClient) GetPrompt(ctx context.Context, name string, args map[string]string) (PromptResult, error) {
	var res PromptResult
	if err := c.call(ctx, "prompts/get", map[string]any{
		"name":      name,
		"arguments": args,
	}, &res); err != nil {
		return PromptResult{}, err
	}
	return res, nil
}

func (c *HTTPClient) Close(ctx context.Context) error {
	c.mu.Lock()
	sid := c.sessionID
	c.sessionID = ""
	c.mu.Unlock()
	if sid == "" {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Mcp-Session-Id", sid)
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}
