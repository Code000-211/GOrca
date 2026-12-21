package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/registry"
)

const (
	// MicroPiAgentID is the first-class Orca agent ID for µPi.
	MicroPiAgentID = "micropi"
	// MicroPiExecutable is the default µPi CLI binary name.
	MicroPiExecutable = "upi"

	defaultModelProbeTimeout = 3 * time.Second
	defaultModelCacheTTL     = 60 * time.Second
	maxModelProbeLineBytes   = 4 * 1024 * 1024
)

// ModelSpec describes a model returned by µPi/Pi `models-store.json`, `models.json`,
// or the JSONL RPC `get_available_models` command.
type ModelSpec struct {
	ID               string             `json:"id"`
	Name             string             `json:"name,omitempty"`
	Provider         string             `json:"provider,omitempty"`
	ContextWindow    int64              `json:"contextWindow,omitempty"`
	Reasoning        bool               `json:"reasoning,omitempty"`
	ThinkingLevelMap map[string]*string `json:"thinkingLevelMap,omitempty"`
}

// MicroPiRuntimeMetadata returns µPi's canonical runtime capabilities, matching Pi.
func MicroPiRuntimeMetadata() RuntimeMetadata {
	meta := DefaultRuntimeMetadata()
	meta.Agent = MicroPiAgentID
	return meta
}

// DefaultMicroPiAgentDir returns ~/.micropi/agent, or "" if the user home directory cannot be resolved.
func DefaultMicroPiAgentDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".micropi", "agent")
}

// DefaultPiAgentDir returns ~/.pi/agent, or "" if the user home directory cannot be resolved.
func DefaultPiAgentDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".pi", "agent")
}

// EffectiveAgentID normalizes an agent identifier, defaulting empty values to "pi".
func EffectiveAgentID(agentID string) string {
	id := strings.ToLower(strings.TrimSpace(agentID))
	if id == "" {
		return "pi"
	}
	return id
}

// DefaultExecutableForAgent returns the default CLI binary for the given Pi-family agent ID.
func DefaultExecutableForAgent(agentID string) string {
	if EffectiveAgentID(agentID) == MicroPiAgentID {
		return MicroPiExecutable
	}
	return DefaultExecutable
}

type modelCacheKey struct {
	executable string
	agentDir   string
}

type modelCacheEntry struct {
	models    []ModelSpec
	expiresAt time.Time
}

var (
	modelCacheMu sync.Mutex
	modelCache   = make(map[modelCacheKey]modelCacheEntry)
)

// ClearModelCache empties the in-process DiscoverModels cache.
func ClearModelCache() {
	modelCacheMu.Lock()
	clear(modelCache)
	modelCacheMu.Unlock()
}

func cloneModelSpecs(in []ModelSpec) []ModelSpec {
	if len(in) == 0 {
		return nil
	}
	out := make([]ModelSpec, len(in))
	for i, m := range in {
		cp := m
		if m.ThinkingLevelMap != nil {
			cp.ThinkingLevelMap = make(map[string]*string, len(m.ThinkingLevelMap))
			for k, v := range m.ThinkingLevelMap {
				if v != nil {
					sv := *v
					cp.ThinkingLevelMap[k] = &sv
				} else {
					cp.ThinkingLevelMap[k] = nil
				}
			}
		}
		out[i] = cp
	}
	return out
}

// DiscoverModels discovers available models for µPi/Pi.
//
// It first checks a short-lived (60s) in-memory cache, then tries reading
// `models-store.json` / `models.json` from agentDir (or the default agent dir
// when executable is a bare `upi`/`micropi`/`pi` name), and finally falls back
// to probing `<executable> --mode rpc --no-session` with `get_available_models`.
func DiscoverModels(ctx context.Context, executable, agentDir string) ([]ModelSpec, error) {
	exe := strings.TrimSpace(executable)
	if exe == "" {
		exe = MicroPiExecutable
	}
	resolvedExe := resolveExecutablePath(exe)
	dir := strings.TrimSpace(agentDir)
	cacheDir := dir
	if cacheDir == "" {
		base := strings.ToLower(filepath.Base(exe))
		switch base {
		case MicroPiExecutable, MicroPiAgentID:
			cacheDir = DefaultMicroPiAgentDir()
		case DefaultExecutable:
			cacheDir = DefaultPiAgentDir()
		}
	}
	key := modelCacheKey{executable: resolvedExe, agentDir: cacheDir}

	now := time.Now()
	modelCacheMu.Lock()
	if entry, ok := modelCache[key]; ok && now.Before(entry.expiresAt) {
		cached := cloneModelSpecs(entry.models)
		modelCacheMu.Unlock()
		return cached, nil
	}
	modelCacheMu.Unlock()

	if cacheDir != "" {
		for _, fname := range []string{"models-store.json", "models.json"} {
			data, err := os.ReadFile(filepath.Join(cacheDir, fname))
			if err != nil {
				continue
			}
			if models, err := ParseModelsFile(data); err == nil && len(models) > 0 {
				storeCachedModels(key, models)
				return cloneModelSpecs(models), nil
			}
		}
	}

	// Probe via `<exe> --mode rpc --no-session`.
	models, err := probeModelsRPC(ctx, resolvedExe, dir)
	if err != nil {
		return nil, err
	}
	if len(models) > 0 {
		storeCachedModels(key, models)
	}
	return cloneModelSpecs(models), nil
}

func storeCachedModels(key modelCacheKey, models []ModelSpec) {
	modelCacheMu.Lock()
	modelCache[key] = modelCacheEntry{
		models:    cloneModelSpecs(models),
		expiresAt: time.Now().Add(defaultModelCacheTTL),
	}
	modelCacheMu.Unlock()
}

func probeModelsRPC(ctx context.Context, exe, agentDir string) ([]ModelSpec, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Verify executable exists before spawning so bare missing names fail cleanly.
	if !strings.ContainsRune(exe, os.PathSeparator) {
		p, err := registry.LookPathUser(exe)
		if err != nil {
			return nil, err
		}
		exe = p
	}
	probeCtx, cancel := context.WithTimeout(ctx, defaultModelProbeTimeout)
	defer cancel()

	cmd := exec.CommandContext(probeCtx, exe, "--mode", "rpc", "--no-session")
	cfg := LaunchConfig{
		Executable: exe,
		AgentDir:   agentDir,
	}
	if base := strings.ToLower(filepath.Base(exe)); base == MicroPiExecutable || base == MicroPiAgentID {
		cfg.AgentID = MicroPiAgentID
	}
	env := BuildEnv(os.Environ(), cfg)
	cmd.Env = registry.EnrichEnvPATH(env, "")

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("pi: model probe stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("pi: model probe stdout pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("pi: start model probe %s: %w", exe, err)
	}
	defer func() {
		cancel()
		_ = stdin.Close()
		_ = stdout.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}()

	const reqLine = `{"id":"1","type":"get_available_models"}` + "\n"
	if _, err := io.WriteString(stdin, reqLine); err != nil {
		return nil, fmt.Errorf("pi: write get_available_models: %w", err)
	}

	type probeResult struct {
		models []ModelSpec
		err    error
	}
	resCh := make(chan probeResult, 1)
	go func() {
		models, err := ParseAvailableModelsJSONL(stdout)
		resCh <- probeResult{models: models, err: err}
	}()

	select {
	case res := <-resCh:
		return res.models, res.err
	case <-probeCtx.Done():
		return nil, probeCtx.Err()
	}
}

// ParseAvailableModelsJSONL scans JSONL output from `upi`/`pi --mode rpc` until
// it finds the response frame with `type == "response"` and `id == "1"`, ignoring
// interleaved events such as `extension_ui_request`.
func ParseAvailableModelsJSONL(r io.Reader) ([]ModelSpec, error) {
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := readTranscriptLine(br, maxModelProbeLineBytes)
		if len(line) > 0 {
			var frame struct {
				ID      string          `json:"id"`
				Type    string          `json:"type"`
				Command string          `json:"command"`
				Success bool            `json:"success"`
				Error   string          `json:"error"`
				Data    json.RawMessage `json:"data"`
			}
			if jsonErr := json.Unmarshal(line, &frame); jsonErr == nil {
				if frame.Type == "response" && frame.ID == "1" {
					if !frame.Success {
						msg := strings.TrimSpace(frame.Error)
						if msg == "" {
							msg = "get_available_models failed"
						}
						return nil, errors.New("pi: " + msg)
					}
					var data struct {
						Models []ModelSpec `json:"models"`
					}
					if err := json.Unmarshal(frame.Data, &data); err != nil {
						return nil, fmt.Errorf("pi: decode get_available_models data: %w", err)
					}
					return data.Models, nil
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("pi: get_available_models response not received before EOF")
			}
			// Skip oversized non-matching lines if any; otherwise return read error.
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			return nil, err
		}
	}
}

// ParseModelsFile parses common `models-store.json` and `models.json` layouts into []ModelSpec.
// Supported layouts:
//  1. `{"models": [...]}`
//  2. `{"data": {"models": [...]}}`
//  3. `{"providers": {"<provider>": {"models": [...]}}}`
//  4. `[...]`
func ParseModelsFile(data []byte) ([]ModelSpec, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []ModelSpec
		if err := json.Unmarshal([]byte(trimmed), &list); err != nil {
			return nil, err
		}
		return filterValidModels(list), nil
	}

	var envelope struct {
		Models []ModelSpec `json:"models"`
		Data   *struct {
			Models []ModelSpec `json:"models"`
		} `json:"data"`
		Providers map[string]struct {
			Models []ModelSpec `json:"models"`
		} `json:"providers"`
	}
	if err := json.Unmarshal([]byte(trimmed), &envelope); err != nil {
		return nil, err
	}
	if len(envelope.Models) > 0 {
		return filterValidModels(envelope.Models), nil
	}
	if envelope.Data != nil && len(envelope.Data.Models) > 0 {
		return filterValidModels(envelope.Data.Models), nil
	}
	if len(envelope.Providers) > 0 {
		var out []ModelSpec
		for provName, prov := range envelope.Providers {
			for _, m := range prov.Models {
				if strings.TrimSpace(m.ID) == "" {
					continue
				}
				if m.Provider == "" {
					m.Provider = provName
				}
				out = append(out, m)
			}
		}
		return out, nil
	}
	return nil, nil
}

func filterValidModels(in []ModelSpec) []ModelSpec {
	out := make([]ModelSpec, 0, len(in))
	for _, m := range in {
		if strings.TrimSpace(m.ID) == "" {
			continue
		}
		out = append(out, m)
	}
	return out
}

func resolveExecutablePath(exe string) string {
	exe = strings.TrimSpace(exe)
	if exe == "" || strings.ContainsRune(exe, os.PathSeparator) {
		return exe
	}
	if p, err := registry.LookPathUser(exe); err == nil && p != "" {
		return p
	}
	return exe
}
