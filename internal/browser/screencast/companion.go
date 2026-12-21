package screencast

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// DefaultStopTimeout bounds graceful SIGTERM before SIGKILL on companion shutdown.
const DefaultStopTimeout = 3 * time.Second

// CompanionErrors.
var (
	ErrChromeNotFound   = errors.New("screencast: system Chrome/Chromium binary not found")
	ErrCompanionRunning = errors.New("screencast: companion window already running")
	ErrCompanionStopped = errors.New("screencast: companion window not running")
)

// CompanionConfig configures an on-demand native Chrome/Chromium companion window.
type CompanionConfig struct {
	URL           string
	UserDataDir   string
	AppMode       bool // launch with --app=<url> instead of full browser chrome
	DebugPort     int  // 0 lets Chromium pick an ephemeral port
	ExtraArgs     []string
	BinaryPath    string // optional explicit path; otherwise discovered on Linux
	StopTimeout   time.Duration
	LookPath      func(file string) (string, error)
	Stat          func(path string) (os.FileInfo, error)
	StartProcess  func(ctx context.Context, binary string, args []string) (CompanionProcess, error)
	FetchTargets  func(ctx context.Context, debugURL string) ([]CDPTarget, error)
}

// CDPTarget describes a page target exposed by Chromium's /json/list endpoint.
type CDPTarget struct {
	ID                   string `json:"id"`
	Type                 string `json:"type"`
	Title                string `json:"title"`
	URL                  string `json:"url"`
	WebSocketDebuggerURL string `json:"webSocketDebuggerUrl"`
}

// CompanionProcess abstracts a launched companion OS process for testability.
type CompanionProcess interface {
	PID() int
	Signal(sig os.Signal) error
	Wait() error
	Kill() error
}

type osCompanionProcess struct {
	cmd *exec.Cmd
}

func (p *osCompanionProcess) PID() int {
	if p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

func (p *osCompanionProcess) Signal(sig os.Signal) error {
	if p.cmd == nil || p.cmd.Process == nil {
		return ErrCompanionStopped
	}
	return p.cmd.Process.Signal(sig)
}

func (p *osCompanionProcess) Wait() error {
	if p.cmd == nil {
		return nil
	}
	return p.cmd.Wait()
}

func (p *osCompanionProcess) Kill() error {
	if p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	return p.cmd.Process.Kill()
}

// LinuxChromeCandidates lists standard Chrome/Chromium executable names and paths on Linux.
var LinuxChromeCandidates = []string{
	"google-chrome",
	"google-chrome-stable",
	"chromium",
	"chromium-browser",
	"/usr/bin/google-chrome",
	"/usr/bin/google-chrome-stable",
	"/usr/bin/chromium",
	"/usr/bin/chromium-browser",
	"/snap/bin/chromium",
	"/opt/google/chrome/chrome",
}

// DiscoverChromeBinary locates a system Chrome/Chromium binary on Linux,
// honoring ORCA_CHROME_PATH and explicit path overrides first, and falling back
// to locally installed Playwright Chromium caches when no system binary exists.
func DiscoverChromeBinary(explicit string, lookPath func(string) (string, error), stat func(string) (os.FileInfo, error)) (string, error) {
	useDefaultFS := lookPath == nil && stat == nil
	if lookPath == nil {
		lookPath = exec.LookPath
	}
	if stat == nil {
		stat = os.Stat
	}
	check := func(candidate string) (string, bool) {
		if candidate == "" {
			return "", false
		}
		if filepath.IsAbs(candidate) {
			info, err := stat(candidate)
			if err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
				return candidate, true
			}
			return "", false
		}
		resolved, err := lookPath(candidate)
		if err == nil && resolved != "" {
			return resolved, true
		}
		return "", false
	}

	if explicit != "" {
		if p, ok := check(explicit); ok {
			return p, nil
		}
		return "", fmt.Errorf("%w: %s", ErrChromeNotFound, explicit)
	}
	if env := strings.TrimSpace(os.Getenv("ORCA_CHROME_PATH")); env != "" {
		if p, ok := check(env); ok {
			return p, nil
		}
		return "", fmt.Errorf("%w: ORCA_CHROME_PATH=%s", ErrChromeNotFound, env)
	}
	for _, c := range LinuxChromeCandidates {
		if p, ok := check(c); ok {
			return p, nil
		}
	}
	if useDefaultFS {
		for _, c := range discoverPlaywrightChromeCandidates() {
			if p, ok := check(c); ok {
				return p, nil
			}
		}
	}
	return "", ErrChromeNotFound
}

func discoverPlaywrightChromeCandidates() []string {
	var cacheRoots []string
	if env := strings.TrimSpace(os.Getenv("PLAYWRIGHT_BROWSERS_PATH")); env != "" && env != "0" {
		cacheRoots = append(cacheRoots, env)
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		cacheRoots = append(cacheRoots, filepath.Join(home, ".cache", "ms-playwright"))
	}
	cacheRoots = append(cacheRoots, "/root/.cache/ms-playwright")

	seen := make(map[string]struct{})
	var out []string
	patterns := []string{
		filepath.Join("chromium-*", "chrome-linux64", "chrome"),
		filepath.Join("chromium-*", "chrome-linux", "chrome"),
		filepath.Join("chromium_headless_shell-*", "chrome-linux", "headless_shell"),
	}
	for _, root := range cacheRoots {
		for _, pat := range patterns {
			matches, err := filepath.Glob(filepath.Join(root, pat))
			if err != nil || len(matches) == 0 {
				continue
			}
			// Reverse lexicographical sort prefers newer Playwright chromium revisions.
			sort.Sort(sort.Reverse(sort.StringSlice(matches)))
			for _, m := range matches {
				if _, dup := seen[m]; dup {
					continue
				}
				seen[m] = struct{}{}
				out = append(out, m)
			}
		}
	}
	return out
}

// BuildCompanionArgs constructs deterministic Chromium launch flags.
func BuildCompanionArgs(cfg CompanionConfig) []string {
	args := []string{
		"--no-first-run",
		"--no-default-browser-check",
		fmt.Sprintf("--remote-debugging-port=%d", cfg.DebugPort),
	}
	if cfg.UserDataDir != "" {
		args = append(args, "--user-data-dir="+cfg.UserDataDir)
	}
	args = append(args, cfg.ExtraArgs...)
	if cfg.URL != "" {
		if cfg.AppMode {
			args = append(args, "--app="+cfg.URL)
		} else {
			args = append(args, "--new-window", cfg.URL)
		}
	}
	return args
}

// CompanionWindow manages the lifecycle of an on-demand native Chrome companion window.
type CompanionWindow struct {
	mu           sync.Mutex
	cfg          CompanionConfig
	binary       string
	args         []string
	proc         CompanionProcess
	pid          int
	debugURL     string
	attachedWS   string
	waitDone     chan struct{}
	waitErr      error
}

// NewCompanionWindow constructs a CompanionWindow launcher.
func NewCompanionWindow(cfg CompanionConfig) *CompanionWindow {
	if cfg.StopTimeout <= 0 {
		cfg.StopTimeout = DefaultStopTimeout
	}
	if cfg.StartProcess == nil {
		cfg.StartProcess = func(ctx context.Context, binary string, args []string) (CompanionProcess, error) {
			cmd := exec.CommandContext(ctx, binary, args...)
			if err := cmd.Start(); err != nil {
				return nil, err
			}
			return &osCompanionProcess{cmd: cmd}, nil
		}
	}
	if cfg.FetchTargets == nil {
		cfg.FetchTargets = defaultFetchCDPTargets
	}
	return &CompanionWindow{cfg: cfg}
}

func defaultFetchCDPTargets(ctx context.Context, debugURL string) ([]CDPTarget, error) {
	endpoint := strings.TrimRight(debugURL, "/") + "/json/list"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("screencast: cdp target list returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, err
	}
	var targets []CDPTarget
	if err := json.Unmarshal(body, &targets); err != nil {
		return nil, err
	}
	return targets, nil
}

// Start discovers Chrome/Chromium and spawns the companion window process.
func (cw *CompanionWindow) Start(ctx context.Context) error {
	cw.mu.Lock()
	if cw.proc != nil {
		cw.mu.Unlock()
		return ErrCompanionRunning
	}
	cfg := cw.cfg
	cw.mu.Unlock()

	bin, err := DiscoverChromeBinary(cfg.BinaryPath, cfg.LookPath, cfg.Stat)
	if err != nil {
		return err
	}
	args := BuildCompanionArgs(cfg)
	proc, err := cfg.StartProcess(ctx, bin, args)
	if err != nil {
		return err
	}
	done := make(chan struct{})

	cw.mu.Lock()
	cw.binary = bin
	cw.args = args
	cw.proc = proc
	cw.pid = proc.PID()
	if cfg.DebugPort > 0 {
		cw.debugURL = fmt.Sprintf("http://127.0.0.1:%d", cfg.DebugPort)
	}
	cw.waitDone = done
	cw.waitErr = nil
	cw.mu.Unlock()

	go func() {
		err := proc.Wait()
		cw.mu.Lock()
		cw.waitErr = err
		if cw.proc == proc {
			cw.proc = nil
		}
		cw.mu.Unlock()
		close(done)
	}()
	return nil
}

// PID returns the launched Chromium process ID, or 0 if not running.
func (cw *CompanionWindow) PID() int {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	if cw.proc == nil {
		return 0
	}
	return cw.pid
}

// BinaryAndArgs returns the resolved binary path and launch arguments.
func (cw *CompanionWindow) BinaryAndArgs() (string, []string) {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	out := make([]string, len(cw.args))
	copy(out, cw.args)
	return cw.binary, out
}

// AttachTarget discovers and records the WebSocket debugger URL for a matching page target.
func (cw *CompanionWindow) AttachTarget(ctx context.Context, debugURL, targetURLPrefix string) (CDPTarget, error) {
	cw.mu.Lock()
	if debugURL == "" {
		debugURL = cw.debugURL
	}
	fetch := cw.cfg.FetchTargets
	cw.mu.Unlock()
	if debugURL == "" {
		return CDPTarget{}, errors.New("screencast: companion debug URL unknown")
	}
	targets, err := fetch(ctx, debugURL)
	if err != nil {
		return CDPTarget{}, err
	}
	for _, t := range targets {
		if t.Type != "page" || t.WebSocketDebuggerURL == "" {
			continue
		}
		if targetURLPrefix == "" || strings.HasPrefix(t.URL, targetURLPrefix) {
			cw.mu.Lock()
			cw.debugURL = debugURL
			cw.attachedWS = t.WebSocketDebuggerURL
			cw.mu.Unlock()
			return t, nil
		}
	}
	return CDPTarget{}, errors.New("screencast: no matching CDP page target found")
}

// CreateTarget opens a fresh page tab in the running Chromium instance via /json/new.
func (cw *CompanionWindow) CreateTarget(ctx context.Context, targetURL string) (CDPTarget, error) {
	cw.mu.Lock()
	debugURL := cw.debugURL
	cw.mu.Unlock()
	if debugURL == "" {
		return CDPTarget{}, errors.New("screencast: companion debug URL unknown")
	}
	endpoint := strings.TrimRight(debugURL, "/") + "/json/new"
	if strings.TrimSpace(targetURL) != "" {
		endpoint += "?" + url.QueryEscape(targetURL)
	}
	// Chromium >= 111 requires PUT for /json/new; fall back to GET for older builds.
	for _, method := range []string{http.MethodPut, http.MethodGet} {
		req, err := http.NewRequestWithContext(ctx, method, endpoint, nil)
		if err != nil {
			return CDPTarget{}, err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return CDPTarget{}, err
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
		_ = resp.Body.Close()
		if rerr != nil {
			return CDPTarget{}, rerr
		}
		if resp.StatusCode == http.StatusMethodNotAllowed && method == http.MethodPut {
			continue
		}
		if resp.StatusCode != http.StatusOK {
			return CDPTarget{}, fmt.Errorf("screencast: /json/new returned HTTP %d", resp.StatusCode)
		}
		var target CDPTarget
		if err := json.Unmarshal(body, &target); err != nil {
			return CDPTarget{}, err
		}
		if target.WebSocketDebuggerURL == "" {
			return CDPTarget{}, errors.New("screencast: /json/new returned empty webSocketDebuggerUrl")
		}
		return target, nil
	}
	return CDPTarget{}, errors.New("screencast: /json/new failed")
}

// CloseTarget closes an individual Chromium page target by ID via /json/close/<id>.
func (cw *CompanionWindow) CloseTarget(ctx context.Context, targetID string) error {
	if strings.TrimSpace(targetID) == "" {
		return nil
	}
	cw.mu.Lock()
	debugURL := cw.debugURL
	cw.mu.Unlock()
	if debugURL == "" {
		return nil
	}
	endpoint := strings.TrimRight(debugURL, "/") + "/json/close/" + url.PathEscape(targetID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	return nil
}

// Detach forgets the currently attached CDP target without killing the native window.
func (cw *CompanionWindow) Detach() {
	cw.mu.Lock()
	cw.attachedWS = ""
	cw.mu.Unlock()
}

// AttachedWebSocketURL returns the currently attached target WebSocket URL, if any.
func (cw *CompanionWindow) AttachedWebSocketURL() string {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.attachedWS
}

// Stop gracefully detaches and terminates the companion process (SIGTERM, then SIGKILL).
func (cw *CompanionWindow) Stop() error {
	cw.mu.Lock()
	cw.attachedWS = ""
	proc := cw.proc
	done := cw.waitDone
	timeout := cw.cfg.StopTimeout
	cw.mu.Unlock()

	if proc == nil {
		return nil
	}
	_ = proc.Signal(syscall.SIGTERM)
	select {
	case <-done:
		cw.mu.Lock()
		cw.pid = 0
		cw.mu.Unlock()
		return nil
	case <-time.After(timeout):
		err := proc.Kill()
		<-done
		cw.mu.Lock()
		cw.pid = 0
		cw.mu.Unlock()
		return err
	}
}
