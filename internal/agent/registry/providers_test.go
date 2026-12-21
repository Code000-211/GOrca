package registry

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Code000-211/GORCA/internal/pty"
)

type fakeSecretStore struct {
	has map[string]bool
	err error
}

func (f fakeSecretStore) Has(secretFile string) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	return f.has[secretFile], nil
}

func (f fakeSecretStore) Read(secretFile string) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	if f.has[secretFile] {
		return "secret-value", nil
	}
	return "", nil
}

func TestAllNineProvidersRegistered(t *testing.T) {
	expected := []string{
		"amp",
		"command-code",
		"jcode",
		"muse",
		"openclaude",
		"qoder",
		"deepseek",
		"minimax",
		"zcode",
	}

	reg := NewRegistry()
	if reg.Count() != 9 {
		t.Fatalf("expected 9 providers, got %d", reg.Count())
	}

	gotIDs := make([]string, 0, reg.Count())
	for _, spec := range reg.List() {
		gotIDs = append(gotIDs, spec.ID)
		if spec.DisplayName == "" {
			t.Errorf("provider %q missing DisplayName", spec.ID)
		}
		if spec.Binary == "" {
			t.Errorf("provider %q missing Binary", spec.ID)
		}
		if spec.Category == CategoryBYOK && spec.BYOK == nil {
			t.Errorf("BYOK provider %q missing BYOK metadata", spec.ID)
		}
		if spec.Category == CategoryPTYHook && spec.HookProtocol == HookProtocolNone {
			t.Errorf("PTY/hook provider %q missing HookProtocol", spec.ID)
		}
		if spec.Category == CategoryHybrid && (spec.BYOK == nil || spec.HookProtocol == HookProtocolNone) {
			t.Errorf("hybrid provider %q must declare both BYOK and HookProtocol", spec.ID)
		}
	}

	if !reflect.DeepEqual(gotIDs, expected) {
		t.Fatalf("registered IDs mismatch: got %v, want %v", gotIDs, expected)
	}

	// Alias resolution
	if spec, ok := reg.Get("commandcode"); !ok || spec.ID != ProviderCommandCode {
		t.Fatalf("expected alias commandcode -> command-code, got %+v ok=%v", spec, ok)
	}
	if spec, ok := reg.Get("QODER-CN"); !ok || spec.ID != ProviderQoder {
		t.Fatalf("expected alias QODER-CN -> qoder, got %+v ok=%v", spec, ok)
	}

	// Returned specs are defensive copies.
	s, _ := reg.Get(ProviderMuse)
	s.Hook.EnvAllowlist[0] = "MUTATED"
	s2, _ := reg.Get(ProviderMuse)
	if s2.Hook.EnvAllowlist[0] == "MUTATED" {
		t.Fatal("mutating returned ProviderSpec leaked into registry")
	}
}

func TestProviderKeyNormalizationAndEquality(t *testing.T) {
	a := AgentProviderKey{
		ExecutionHost:     " local ",
		WSLDistro:         " Ubuntu ",
		Agent:             " OpenClaude ",
		ProviderSessionID: " sess-1 ",
		Locator:           " /tmp/w ",
	}
	b := AgentProviderKey{
		ExecutionHost:     "local",
		WSLDistro:         "Ubuntu",
		Agent:             "openclaude",
		ProviderSessionID: "sess-1",
		Locator:           "/tmp/w",
	}
	if !SameProviderKey(a, b) {
		t.Fatalf("expected keys equal after normalization: %q vs %q", a.String(), b.String())
	}
	b.Locator = "/tmp/other"
	if SameProviderKey(a, b) {
		t.Fatal("expected keys with different locators to differ")
	}
}

func TestBYOKAvailabilityAndFailClosed(t *testing.T) {
	env := map[string]string{
		"DEEPSEEK_API_KEY": "sk-env-deepseek",
		"MINIMAX_API_KEY":  "bad\nmultiline",
	}
	secrets := fakeSecretStore{
		has: map[string]bool{
			"zcode-plan-api-key.enc": true,
		},
	}
	reg := NewRegistry(
		WithSecretStore(secrets),
		WithEnvLookup(func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		}),
	)

	// DeepSeek falls back to env when not saved.
	st, err := reg.CheckBYOKAvailability(ProviderDeepSeek)
	if err != nil {
		t.Fatalf("deepseek check failed: %v", err)
	}
	if !st.Available || st.Source != "env" {
		t.Fatalf("unexpected deepseek status: %+v", st)
	}

	// MiniMax rejects multiline env values.
	st, err = reg.CheckBYOKAvailability(ProviderMiniMax)
	if err != nil {
		t.Fatalf("minimax check failed: %v", err)
	}
	if st.Available || st.Source != "none" {
		t.Fatalf("expected minimax multiline env key rejected, got %+v", st)
	}

	// ZCode prefers saved secret.
	st, err = reg.CheckBYOKAvailability(ProviderZCode)
	if err != nil {
		t.Fatalf("zcode check failed: %v", err)
	}
	if !st.Available || st.Source != "saved" {
		t.Fatalf("unexpected zcode status: %+v", st)
	}

	// Secret store error fails closed (no silent env fallback).
	failReg := NewRegistry(
		WithSecretStore(fakeSecretStore{err: errors.New("keyring locked")}),
		WithEnvLookup(func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		}),
	)
	if _, err := failReg.CheckBYOKAvailability(ProviderDeepSeek); err == nil {
		t.Fatal("expected secret store error to fail closed")
	}

	// Non-BYOK provider rejected.
	if _, err := reg.CheckBYOKAvailability(ProviderAmp); !errors.Is(err, ErrProviderNotBYOK) {
		t.Fatalf("expected ErrProviderNotBYOK, got %v", err)
	}
}

func TestDetectCLIAndHookInstallPlan(t *testing.T) {
	reg := NewRegistry(WithBinaryFinder(func(name string) (string, error) {
		if name == "muse" || name == "qoder" {
			return "/usr/local/bin/" + name, nil
		}
		return "", errors.New("not found")
	}))

	all := reg.DetectAllCLI()
	if len(all) != 9 {
		t.Fatalf("expected 9 CLI detection results, got %d", len(all))
	}
	det, err := reg.DetectCLI(ProviderMuse)
	if err != nil || !det.Found || det.Path != "/usr/local/bin/muse" {
		t.Fatalf("unexpected muse detection: %+v err=%v", det, err)
	}
	det, err = reg.DetectCLI(ProviderAmp)
	if err != nil || det.Found {
		t.Fatalf("expected amp not found, got %+v err=%v", det, err)
	}

	plan, err := reg.PlanHookInstall(ProviderMuse, "/home/u", "/home/u/.orca/hooks", "http://127.0.0.1:9999/hook")
	if err != nil {
		t.Fatalf("PlanHookInstall(muse) failed: %v", err)
	}
	if !plan.RequiresEnvAllowlist || len(plan.EnvAllowlist) == 0 {
		t.Fatalf("expected muse env allowlist, got %+v", plan)
	}

	if _, err := reg.PlanHookInstall(ProviderDeepSeek, "/home/u", "/home/u/.orca/hooks", "http://127.0.0.1:9999/hook"); !errors.Is(err, ErrProviderNoHooks) {
		t.Fatalf("expected ErrProviderNoHooks for deepseek, got %v", err)
	}
}

func TestLaunchPTYDelegatesToMultiplexer(t *testing.T) {
	reg := NewRegistry()
	mux := pty.NewMultiplexer()
	defer func() { _ = mux.Close() }()

	inc, spec, err := reg.LaunchPTY(context.Background(), mux, LaunchRequest{
		ProviderID: ProviderOpenClaude,
		SessionID:  "pty-openclaude-1",
		PaneKey:    "tab1:leaf1",
		WorktreeID: "wt-1",
		Cols:       120,
		Rows:       40,
		HookURL:    "http://127.0.0.1:43210/hook",
		HookToken:  "tok-abc",
		ExtraArgs:  []string{"--resume"},
	})
	if err != nil {
		t.Fatalf("LaunchPTY failed: %v", err)
	}
	if inc != 1 {
		t.Fatalf("expected incarnation 1, got %d", inc)
	}
	if spec.Binary != "openclaude" || len(spec.Args) != 1 || spec.Args[0] != "--resume" {
		t.Fatalf("unexpected launch spec: %+v", spec)
	}
	if spec.Env["ORCA_AGENT_TYPE"] != ProviderOpenClaude || spec.Env["ORCA_HOOK_TOKEN"] != "tok-abc" {
		t.Fatalf("missing hook env coords in launch spec: %+v", spec.Env)
	}
}

func TestCLIDetectionJSONUsesCamelCase(t *testing.T) {
	raw, err := json.Marshal(CLIDetection{
		ProviderID: ProviderOpenClaude,
		Binary:     "openclaude",
		Path:       "/usr/local/bin/openclaude",
		Found:      true,
	})
	if err != nil {
		t.Fatalf("marshal CLIDetection: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal CLIDetection: %v", err)
	}
	for _, wantKey := range []string{"providerId", "binary", "path", "found"} {
		if _, ok := got[wantKey]; !ok {
			t.Fatalf("expected camelCase key %q in %s", wantKey, string(raw))
		}
	}
	for _, badKey := range []string{"ProviderID", "Binary", "Path", "Found"} {
		if _, ok := got[badKey]; ok {
			t.Fatalf("unexpected PascalCase key %q in %s", badKey, string(raw))
		}
	}
	if got["providerId"] != ProviderOpenClaude || got["binary"] != "openclaude" || got["path"] != "/usr/local/bin/openclaude" || got["found"] != true {
		t.Fatalf("unexpected CLIDetection JSON values: %s", string(raw))
	}
}

func TestDefaultRegistryDetectCLIUsesLookPathUser(t *testing.T) {
	home := t.TempDir()
	localBin := filepath.Join(home, ".local", "bin")
	if err := os.MkdirAll(localBin, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", localBin, err)
	}
	binPath := filepath.Join(localBin, "muse")
	if err := os.WriteFile(binPath, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatalf("write %s: %v", binPath, err)
	}

	t.Setenv("HOME", home)
	t.Setenv("PATH", "/usr/bin")

	reg := NewRegistry()
	det, err := reg.DetectCLI(ProviderMuse)
	if err != nil {
		t.Fatalf("DetectCLI(muse) failed: %v", err)
	}
	if !det.Found || det.Path != binPath {
		t.Fatalf("expected muse detected at %q via LookPathUser, got %+v", binPath, det)
	}

	// Explicit empty PATH stays isolated.
	t.Setenv("PATH", "")
	det, err = reg.DetectCLI(ProviderMuse)
	if err != nil {
		t.Fatalf("DetectCLI(muse) with empty PATH failed: %v", err)
	}
	if det.Found {
		t.Fatalf("expected muse not found when PATH is empty, got %+v", det)
	}
}
