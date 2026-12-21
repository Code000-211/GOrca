package acp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// MaxTextTaskOutputBytes bounds both server readiness output and HTTP response bodies.
	MaxTextTaskOutputBytes = 4 * 1024 * 1024
	// DefaultTextTaskTimeout bounds an entire one-shot OpenCode text task.
	DefaultTextTaskTimeout = 60 * time.Second
	// defaultTextTaskCleanupTimeout bounds best-effort abort/delete HTTP calls during teardown.
	defaultTextTaskCleanupTimeout = 2 * time.Second
)

// OpenCodeProtocolVersion selects v1 or v2 OpenCode HTTP server routes.
type OpenCodeProtocolVersion string

const (
	OpenCodeV1 OpenCodeProtocolVersion = "v1"
	OpenCodeV2 OpenCodeProtocolVersion = "v2"
)

// ManagedTextTaskProcess abstracts an ephemeral child server process spawned by
// RunOpenCodeTextTask (real subprocess or fake process in tests).
type ManagedTextTaskProcess interface {
	Stdout() io.Reader
	CloseStdin() error
	Stop(ctx context.Context) error
	Wait() error
}

// TextTaskSpawnRequest describes the subprocess RunOpenCodeTextTask wants to launch.
type TextTaskSpawnRequest struct {
	Binary string
	Args   []string
	Dir    string
	Env    map[string]string
}

// OpenCodeTextTaskOptions configures a one-shot OpenCode text task.
type OpenCodeTextTaskOptions struct {
	Version    OpenCodeProtocolVersion // defaults to v1
	Binary     string                  // defaults to "opencode" (or "opencode2" for v2)
	PrefixArgs []string
	ServerArgs []string
	WorkDir    string // if empty, an ephemeral temp dir is created and always removed
	Env        map[string]string
	Prompt     string
	Model      string // optional "provider/model"
	Agent      string
	Username   string // defaults to "opencode"
	Password   string // auto-generated random secret when spawning a private server
	// ExistingURL skips spawning a child server and reuses an already running loopback endpoint.
	ExistingURL string
	HTTPClient  *http.Client
	Timeout     time.Duration
	// Spawn overrides subprocess creation (e.g. fake child processes in tests).
	Spawn func(ctx context.Context, req TextTaskSpawnRequest) (ManagedTextTaskProcess, error)
}

// OpenCodeTextTaskResult contains the collected text output and session metadata.
type OpenCodeTextTaskResult struct {
	SessionID string
	ServerURL string
	Text      string
	TempDir   string
}

var opencodeV1ListenPat = regexp.MustCompile(`^opencode server listening on (http://\S+)`)

// ValidateOpenCodeLoopbackURL verifies that rawURL uses http:// and targets only loopback.
func ValidateOpenCodeLoopbackURL(rawURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", fmt.Errorf("%w: invalid OpenCode server URL: %v", contracts.ErrInvalidParams, err)
	}
	if u.Scheme != "http" {
		return "", fmt.Errorf("%w: OpenCode server URL must use http scheme, got %q", contracts.ErrInvalidParams, u.Scheme)
	}
	host := u.Hostname()
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return "", fmt.Errorf("%w: OpenCode server URL must be loopback, got %q", contracts.ErrInvalidParams, host)
	}
	return u.Scheme + "://" + u.Host, nil
}

// ReadOpenCodeServerReadyURL reads child stdout until a loopback readiness URL is emitted.
func ReadOpenCodeServerReadyURL(ctx context.Context, stdout io.Reader, version OpenCodeProtocolVersion) (string, error) {
	if stdout == nil {
		return "", fmt.Errorf("%w: nil OpenCode stdout", contracts.ErrInvalidState)
	}
	type result struct {
		url string
		err error
	}
	ch := make(chan result, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), MaxTextTaskOutputBytes)
		total := 0
		for scanner.Scan() {
			line := scanner.Text()
			total += len(line) + 1
			if total > MaxTextTaskOutputBytes {
				ch <- result{err: fmt.Errorf("%w: OpenCode readiness output exceeded limit", contracts.ErrMessageTooLarge)}
				return
			}
			var candidate string
			if version == OpenCodeV2 {
				var lease struct {
					URL string `json:"url"`
				}
				if json.Unmarshal([]byte(line), &lease) == nil && lease.URL != "" {
					candidate = lease.URL
				}
			} else if m := opencodeV1ListenPat.FindStringSubmatch(line); m != nil {
				candidate = m[1]
			}
			if candidate != "" {
				origin, err := ValidateOpenCodeLoopbackURL(candidate)
				ch <- result{url: origin, err: err}
				return
			}
		}
		if err := scanner.Err(); err != nil {
			ch <- result{err: err}
			return
		}
		ch <- result{err: errors.New("opencode private server exited before readiness")}
	}()

	select {
	case res := <-ch:
		return res.url, res.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// RunOpenCodeTextTask executes a one-shot text task against either an existing
// loopback OpenCode HTTP endpoint or a newly spawned ephemeral private server.
// It guarantees temp-dir removal, best-effort session abort/delete, and child
// process teardown on every exit path including ctx cancellation and HTTP errors.
func RunOpenCodeTextTask(ctx context.Context, opts OpenCodeTextTaskOptions) (*OpenCodeTextTaskResult, error) {
	if opts.Prompt == "" {
		return nil, fmt.Errorf("%w: empty OpenCode text task prompt", contracts.ErrInvalidParams)
	}
	version := opts.Version
	if version == "" {
		version = OpenCodeV1
	}
	if version != OpenCodeV1 && version != OpenCodeV2 {
		return nil, fmt.Errorf("%w: unsupported OpenCode protocol version %q", contracts.ErrInvalidParams, version)
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTextTaskTimeout
	}
	taskCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Allocate ephemeral temp dir if caller did not provide WorkDir.
	workDir := opts.WorkDir
	var createdTempDir string
	if workDir == "" {
		td, err := os.MkdirTemp("", "orca-opencode-task-*")
		if err != nil {
			return nil, err
		}
		createdTempDir = td
		workDir = td
		defer func() {
			_ = os.RemoveAll(createdTempDir)
		}()
	}

	username := opts.Username
	if username == "" {
		username = "opencode"
	}
	password := opts.Password
	serverURL := opts.ExistingURL

	var proc ManagedTextTaskProcess
	defer func() {
		if proc != nil {
			_ = proc.CloseStdin()
			stopCtx, stopCancel := context.WithTimeout(context.Background(), DefaultShutdownGrace)
			defer stopCancel()
			_ = proc.Stop(stopCtx)
			_ = proc.Wait()
		}
	}()

	if serverURL != "" {
		validated, err := ValidateOpenCodeLoopbackURL(serverURL)
		if err != nil {
			return nil, err
		}
		serverURL = validated
	} else {
		if password == "" {
			password = randomSecret()
		}
		binary := opts.Binary
		if binary == "" {
			if version == OpenCodeV2 {
				binary = "opencode2"
			} else {
				binary = "opencode"
			}
		}
		args := append([]string{}, opts.PrefixArgs...)
		args = append(args, "serve")
		args = append(args, opts.ServerArgs...)
		if version == OpenCodeV2 {
			args = append(args, "--stdio")
		} else {
			args = append(args, "--hostname", "127.0.0.1")
		}
		args = append(args, "--port", "0")

		env := make(map[string]string, len(opts.Env)+4)
		for k, v := range opts.Env {
			env[k] = v
		}
		if version == OpenCodeV2 {
			env["OPENCODE_PASSWORD"] = password
		} else {
			env["OPENCODE_SERVER_USERNAME"] = username
			env["OPENCODE_SERVER_PASSWORD"] = password
		}
		env["OPENCODE_DISABLE_SHARE"] = "1"

		spawnFn := opts.Spawn
		if spawnFn == nil {
			spawnFn = spawnRealTextTaskProcess
		}
		var err error
		proc, err = spawnFn(taskCtx, TextTaskSpawnRequest{
			Binary: binary,
			Args:   args,
			Dir:    workDir,
			Env:    env,
		})
		if err != nil {
			return nil, err
		}
		serverURL, err = ReadOpenCodeServerReadyURL(taskCtx, proc.Stdout(), version)
		if err != nil {
			return nil, err
		}
	}

	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	basePath := "/session"
	if version == OpenCodeV2 {
		basePath = "/api/session"
	}

	var sessionID string
	completed := false
	defer func() {
		if sessionID == "" {
			return
		}
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), defaultTextTaskCleanupTimeout)
		defer cleanCancel()
		sessPath := basePath + "/" + url.PathEscape(sessionID)
		if !completed {
			abortSuffix := "/abort"
			if version == OpenCodeV2 {
				abortSuffix = "/interrupt"
			}
			_, _ = doOpenCodeJSON(cleanCtx, httpClient, http.MethodPost, serverURL+sessPath+abortSuffix, username, password, nil)
		}
		_, _ = doOpenCodeJSON(cleanCtx, httpClient, http.MethodDelete, serverURL+sessPath, username, password, nil)
	}()

	// 1. Create ephemeral session.
	createResp, err := doOpenCodeJSON(taskCtx, httpClient, http.MethodPost, serverURL+basePath, username, password, map[string]any{
		"directory": workDir,
	})
	if err != nil {
		return nil, fmt.Errorf("opencode text task session create failed: %w", err)
	}
	sessionID = extractSessionID(createResp)
	if sessionID == "" {
		return nil, errors.New("opencode text task session create returned empty id")
	}

	// 2. Submit task prompt and collect output.
	sessPath := basePath + "/" + url.PathEscape(sessionID)
	var text string
	if version == OpenCodeV2 {
		promptBody := map[string]any{
			"delivery": "steer",
			"text":     opts.Prompt,
		}
		if opts.Model != "" {
			promptBody["model"] = opts.Model
		}
		if opts.Agent != "" {
			promptBody["agent"] = opts.Agent
		}
		respRaw, err := doOpenCodeJSON(taskCtx, httpClient, http.MethodPost, serverURL+sessPath+"/prompt", username, password, promptBody)
		if err != nil {
			return nil, fmt.Errorf("opencode text task prompt failed: %w", err)
		}
		text = extractOpenCodeText(respRaw)
	} else {
		msgBody := map[string]any{
			"parts": []map[string]any{{"type": "text", "text": opts.Prompt}},
		}
		if opts.Agent != "" {
			msgBody["agent"] = opts.Agent
		}
		if opts.Model != "" {
			if prov, mod, ok := strings.Cut(opts.Model, "/"); ok {
				msgBody["model"] = map[string]string{"providerID": prov, "modelID": mod}
			}
		}
		respRaw, err := doOpenCodeJSON(taskCtx, httpClient, http.MethodPost, serverURL+sessPath+"/message", username, password, msgBody)
		if err != nil {
			return nil, fmt.Errorf("opencode text task message failed: %w", err)
		}
		text = extractOpenCodeText(respRaw)
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, errors.New("opencode text task returned empty text response")
	}
	completed = true
	return &OpenCodeTextTaskResult{
		SessionID: sessionID,
		ServerURL: serverURL,
		Text:      text,
		TempDir:   createdTempDir,
	}, nil
}

func doOpenCodeJSON(
	ctx context.Context,
	client *http.Client,
	method string,
	endpoint string,
	username string,
	password string,
	body any,
) (json.RawMessage, error) {
	var bodyReader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if password != "" {
		creds := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
		req.Header.Set("Authorization", "Basic "+creds)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	limited := io.LimitReader(resp.Body, MaxTextTaskOutputBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxTextTaskOutputBytes {
		return nil, fmt.Errorf("%w: OpenCode text task response exceeded %d bytes", contracts.ErrMessageTooLarge, MaxTextTaskOutputBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("opencode HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	// Unwrap optional { "data": ... } envelope used by v2 endpoints.
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(trimmed, &env) == nil && len(env.Data) > 0 && string(env.Data) != "null" {
		return env.Data, nil
	}
	return trimmed, nil
}

func extractSessionID(raw json.RawMessage) string {
	var obj struct {
		ID   string `json:"id"`
		Info struct {
			ID string `json:"id"`
		} `json:"info"`
	}
	if json.Unmarshal(raw, &obj) != nil {
		return ""
	}
	if obj.ID != "" {
		return obj.ID
	}
	return obj.Info.ID
}

func extractOpenCodeText(raw json.RawMessage) string {
	var obj struct {
		Text  string `json:"text"`
		Info  struct {
			Error json.RawMessage `json:"error"`
		} `json:"info"`
		Parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"parts"`
	}
	if json.Unmarshal(raw, &obj) != nil {
		return ""
	}
	if len(obj.Info.Error) > 0 && string(obj.Info.Error) != "null" {
		return ""
	}
	if obj.Text != "" {
		return obj.Text
	}
	var parts []string
	for _, p := range obj.Parts {
		if p.Type == "text" && p.Text != "" {
			parts = append(parts, p.Text)
		}
	}
	return strings.Join(parts, "\n")
}

func randomSecret() string {
	buf := make([]byte, 32)
	_, _ = rand.Read(buf)
	return base64.RawURLEncoding.EncodeToString(buf)
}

type realTextTaskProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	done   chan struct{}
	err    error
	once   sync.Once
}

func spawnRealTextTaskProcess(_ context.Context, req TextTaskSpawnRequest) (ManagedTextTaskProcess, error) {
	cmd := exec.Command(req.Binary, req.Args...)
	cmd.Dir = req.Dir
	if len(req.Env) > 0 {
		cmd.Env = envSlice(req.Env)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	// Readiness output can contain credentials; discard stderr.
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, err
	}
	p := &realTextTaskProcess{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		done:   make(chan struct{}),
	}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

func (p *realTextTaskProcess) Stdout() io.Reader { return p.stdout }
func (p *realTextTaskProcess) CloseStdin() error {
	var err error
	p.once.Do(func() { err = p.stdin.Close() })
	return err
}
func (p *realTextTaskProcess) Stop(ctx context.Context) error {
	_ = p.CloseStdin()
	select {
	case <-p.done:
		return nil
	default:
	}
	_ = signalProcessGroup(p.cmd.Process, syscall.SIGTERM)
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		_ = signalProcessGroup(p.cmd.Process, syscall.SIGKILL)
		<-p.done
		return ctx.Err()
	}
}
func (p *realTextTaskProcess) Wait() error {
	<-p.done
	_ = p.stdout.Close()
	return p.err
}
