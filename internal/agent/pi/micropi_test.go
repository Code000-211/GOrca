package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestHelperMicroPiModelsProcess acts as a scripted `upi --mode rpc --no-session`
// process when GO_WANT_UPI_MODELS_HELPER=1 is set.
func TestHelperMicroPiModelsProcess(t *testing.T) {
	if os.Getenv("GO_WANT_UPI_MODELS_HELPER") != "1" {
		return
	}
	if countFile := os.Getenv("UPI_MODELS_CALL_LOG"); countFile != "" {
		f, _ := os.OpenFile(countFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if f != nil {
			_, _ = f.WriteString("call\n")
			_ = f.Close()
		}
	}
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		var req map[string]any
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			continue
		}
		if req["type"] == "get_available_models" && req["id"] == "1" {
			// Emit extension_ui_request before the RPC response to verify line skipping.
			fmt.Fprintln(os.Stdout, `{"type":"extension_ui_request","id":"ui-1","method":"setStatus","statusKey":"init","statusText":"loading"}`)
			fmt.Fprintln(os.Stdout, `{"id":"1","type":"response","command":"get_available_models","success":true,"data":{"models":[{"id":"gpt-6.1-sol","name":"GPT-6.1 Sol","provider":"openai-codex","contextWindow":272000,"reasoning":true,"thinkingLevelMap":{"off":null,"low":"low","high":"high"}}]}}`)
			break
		}
	}
	os.Exit(0)
}

func TestMicroPiRuntimeMetadataAndDriverID(t *testing.T) {
	piMeta := DefaultRuntimeMetadata()
	upiMeta := MicroPiRuntimeMetadata()
	if upiMeta.Agent != MicroPiAgentID {
		t.Fatalf("Agent = %q, want %q", upiMeta.Agent, MicroPiAgentID)
	}
	upiMeta.Agent = piMeta.Agent
	if upiMeta != piMeta {
		t.Fatalf("MicroPiRuntimeMetadata differs from Pi metadata: %+v vs %+v", upiMeta, piMeta)
	}

	drv1 := NewDriver(DriverConfig{AgentID: MicroPiAgentID})
	if drv1.ID() != "micropi" {
		t.Fatalf("drv1.ID() = %q, want micropi", drv1.ID())
	}
	drv2 := NewDriver(DriverConfig{Launch: LaunchConfig{AgentID: MicroPiAgentID}})
	if drv2.ID() != "micropi" {
		t.Fatalf("drv2.ID() = %q, want micropi", drv2.ID())
	}
	drvDefault := NewDriver(DriverConfig{})
	if drvDefault.ID() != "pi" {
		t.Fatalf("drvDefault.ID() = %q, want pi", drvDefault.ID())
	}
}

func TestMicroPiBuildArgsEnvAndCommand(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	binDir := filepath.Join(home, ".local", "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	fakeUpi := filepath.Join(binDir, MicroPiExecutable)
	if err := os.WriteFile(fakeUpi, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Non-empty PATH omitting ~/.local/bin mirrors systemd daemon environment.
	t.Setenv("PATH", "/usr/bin:/bin")

	if got := DefaultMicroPiAgentDir(); got != filepath.Join(home, ".micropi", "agent") {
		t.Fatalf("DefaultMicroPiAgentDir() = %q", got)
	}

	// Inheriting PI_CODING_AGENT_DIR=~/.pi/agent must be rewritten to ~/.micropi/agent for micropi.
	piDir := filepath.Join(home, ".pi", "agent")
	env := BuildEnv([]string{AccountHomeEnvVar + "=" + piDir}, LaunchConfig{AgentID: MicroPiAgentID})
	envMap := parseEnvSlice(env)
	if got := envMap[AccountHomeEnvVar]; got != filepath.Join(home, ".micropi", "agent") {
		t.Fatalf("micropi inherited Pi dir: %s=%q", AccountHomeEnvVar, got)
	}

	// Explicit AgentDir wins over default.
	explicit := filepath.Join(home, "custom-upi")
	envCustom := BuildEnv([]string{AccountHomeEnvVar + "=" + piDir}, LaunchConfig{
		AgentID:  MicroPiAgentID,
		AgentDir: explicit,
	})
	if got := parseEnvSlice(envCustom)[AccountHomeEnvVar]; got != explicit {
		t.Fatalf("explicit AgentDir not honored: %s=%q, want %q", AccountHomeEnvVar, got, explicit)
	}

	// BuildCommand resolves bare "upi" from ~/.local/bin and enriches cmd.Env PATH.
	cmd := BuildCommand(context.Background(), LaunchConfig{
		AgentID:   MicroPiAgentID,
		Model:     "gpt-6.1-sol",
		SessionID: "upi-sess-1",
	})
	if cmd.Path != fakeUpi {
		t.Fatalf("cmd.Path = %q, want %q", cmd.Path, fakeUpi)
	}
	joinedArgs := strings.Join(cmd.Args[1:], " ")
	for _, want := range []string{"--mode rpc", "--model gpt-6.1-sol", "--session-id upi-sess-1"} {
		if !strings.Contains(joinedArgs, want) {
			t.Fatalf("cmd args %q missing %q", joinedArgs, want)
		}
	}
	if !strings.Contains(parseEnvSlice(cmd.Env)["PATH"], binDir) {
		t.Fatalf("expected enriched PATH to include %q, got %q", binDir, parseEnvSlice(cmd.Env)["PATH"])
	}
}

func TestDiscoverModelsJSONLAndCache(t *testing.T) {
	ClearModelCache()
	t.Cleanup(ClearModelCache)

	rawJSONL := strings.Join([]string{
		`{"type":"extension_ui_request","id":"ui-0","method":"notify","message":"booting"}`,
		`not-json`,
		`{"id":"99","type":"response","command":"get_state","success":true,"data":{}}`,
		`{"id":"1","type":"response","command":"get_available_models","success":true,"data":{"models":[{"id":"claude-opus-4-6","name":"Claude Opus 4.6","provider":"anthropic","contextWindow":200000,"reasoning":true,"thinkingLevelMap":{"off":null,"high":"high","max":"max"}}]}}`,
	}, "\n") + "\n"

	parsed, err := ParseAvailableModelsJSONL(strings.NewReader(rawJSONL))
	if err != nil {
		t.Fatalf("ParseAvailableModelsJSONL: %v", err)
	}
	if len(parsed) != 1 || parsed[0].ID != "claude-opus-4-6" || parsed[0].Provider != "anthropic" || parsed[0].ContextWindow != 200000 || !parsed[0].Reasoning {
		t.Fatalf("unexpected parsed models: %+v", parsed)
	}
	if v, ok := parsed[0].ThinkingLevelMap["off"]; !ok || v != nil {
		t.Fatalf("expected thinkingLevelMap[off]=nil, got (%v, %v)", v, ok)
	}
	if v := parsed[0].ThinkingLevelMap["high"]; v == nil || *v != "high" {
		t.Fatalf("expected thinkingLevelMap[high]=high, got %v", v)
	}

	// Subprocess probe + 60s cache verification.
	tmp := t.TempDir()
	callLog := filepath.Join(tmp, "calls.log")
	wrapper := filepath.Join(tmp, "fake-upi.sh")
	script := fmt.Sprintf("#!/bin/sh\nexec %q -test.run=TestHelperMicroPiModelsProcess -- \"$@\"\n", os.Args[0])
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GO_WANT_UPI_MODELS_HELPER", "1")
	t.Setenv("UPI_MODELS_CALL_LOG", callLog)

	emptyDir := filepath.Join(tmp, "empty-agent")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	models1, err := DiscoverModels(ctx, wrapper, emptyDir)
	if err != nil {
		t.Fatalf("DiscoverModels (probe): %v", err)
	}
	if len(models1) != 1 || models1[0].ID != "gpt-6.1-sol" || models1[0].ContextWindow != 272000 {
		t.Fatalf("unexpected probed models: %+v", models1)
	}
	// Second call hits cache and does not re-spawn subprocess.
	models2, err := DiscoverModels(ctx, wrapper, emptyDir)
	if err != nil || len(models2) != 1 || models2[0].ID != "gpt-6.1-sol" {
		t.Fatalf("DiscoverModels (cached): %+v, err=%v", models2, err)
	}
	logBytes, err := os.ReadFile(callLog)
	if err != nil {
		t.Fatalf("read call log: %v", err)
	}
	if got := strings.Count(string(logBytes), "call"); got != 1 {
		t.Fatalf("expected 1 subprocess probe due to caching, got %d", got)
	}
}

func TestDiscoverModelsFileFastPath(t *testing.T) {
	ClearModelCache()
	t.Cleanup(ClearModelCache)

	storeDir := t.TempDir()
	storeJSON := `{"models":[{"id":"fast-model","name":"Fast Model","provider":"local","contextWindow":128000,"reasoning":false}]}`
	if err := os.WriteFile(filepath.Join(storeDir, "models-store.json"), []byte(storeJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := DiscoverModels(context.Background(), "/nonexistent/upi", storeDir)
	if err != nil {
		t.Fatalf("DiscoverModels(models-store.json): %v", err)
	}
	if len(got) != 1 || got[0].ID != "fast-model" || got[0].Name != "Fast Model" {
		t.Fatalf("unexpected models-store result: %+v", got)
	}

	provDir := t.TempDir()
	modelsJSON := `{"providers":{"openai":{"models":[{"id":"gpt-5","name":"GPT-5","contextWindow":200000,"reasoning":true}]}}}`
	if err := os.WriteFile(filepath.Join(provDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	got2, err := DiscoverModels(context.Background(), "/nonexistent/upi", provDir)
	if err != nil {
		t.Fatalf("DiscoverModels(models.json): %v", err)
	}
	if len(got2) != 1 || got2[0].ID != "gpt-5" || got2[0].Provider != "openai" {
		t.Fatalf("unexpected models.json result: %+v", got2)
	}
}

func TestMicroPiTranscripts(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	// Missing directory returns empty slice without error.
	if files, err := ListMicroPiTranscripts(); err != nil || len(files) != 0 {
		t.Fatalf("expected empty list for missing sessions dir, got %v, %v", files, err)
	}

	sessDir := filepath.Join(DefaultSessionsDir(MicroPiAgentID), "project-a")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatal(err)
	}
	wantDir := filepath.Join(home, ".micropi", "agent", "sessions")
	if got := DefaultSessionsDir(MicroPiAgentID); got != wantDir {
		t.Fatalf("DefaultSessionsDir(micropi) = %q, want %q", got, wantDir)
	}

	sessPath := filepath.Join(sessDir, "2026-12-21_upi-1.jsonl")
	content := strings.Join([]string{
		`{"type":"session","id":"upi-1","version":3,"cwd":"/repo"}`,
		`{"type":"message","id":"m1","message":{"role":"user","content":"hello upi"}}`,
		`{"type":"message","id":"m2","message":{"role":"assistant","content":[{"type":"text","text":"ready!"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(sessPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	files, err := ListMicroPiTranscripts()
	if err != nil || len(files) != 1 || files[0] != sessPath {
		t.Fatalf("ListMicroPiTranscripts = %v, %v (want [%s])", files, err, sessPath)
	}
	tr, err := ReadTranscript(files[0], TranscriptOptions{})
	if err != nil {
		t.Fatalf("ReadTranscript: %v", err)
	}
	if tr.Header == nil || tr.Header.ID != "upi-1" || len(tr.Messages) != 2 || tr.Messages[0].Content != "hello upi" {
		t.Fatalf("unexpected µPi transcript: %+v", tr)
	}
}

func parseEnvSlice(env []string) map[string]string {
	m := make(map[string]string, len(env))
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			m[k] = v
		}
	}
	return m
}
