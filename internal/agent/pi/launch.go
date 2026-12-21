// Package pi implements the structured Pi agent driver (`pi --mode rpc`),
// including launch/option resolution, runtime metadata, timeline/context/compaction/
// child-work projection, extension dialog bridging through internal/agent/approvals,
// managed Pi extension staging, and JSONL transcript reading.
package pi

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/registry"
)

// DefaultExecutable is the default Pi CLI binary name.
const DefaultExecutable = "pi"

// AccountHomeEnvVar matches PI_RPC_AGENT.accountHomeVariable upstream.
const AccountHomeEnvVar = "PI_CODING_AGENT_DIR"

// RuntimeMetadata mirrors upstream/src/main/pi/rpc-agent-definition.ts.
type RuntimeMetadata struct {
	Agent                 string `json:"agent"`
	HandleTransport       string `json:"handleTransport"`
	AccountHomeVariable   string `json:"accountHomeVariable"`
	InstructionsEachStart bool   `json:"instructionsEachStart"`
	Rewind                bool   `json:"rewind"`
	PortableRewind        bool   `json:"portableRewind"`
	Fork                  string `json:"fork"`
	Compact               bool   `json:"compact"`
	CompactInstructions   bool   `json:"compactInstructions"`
	ContextUsage          bool   `json:"contextUsage"`
	ImagePrompts          bool   `json:"imagePrompts"`
	Steering              string `json:"steering"`
	ApprovalEnforcement   string `json:"approvalEnforcement"`
}

// DefaultRuntimeMetadata returns Pi's canonical runtime capabilities.
func DefaultRuntimeMetadata() RuntimeMetadata {
	return RuntimeMetadata{
		Agent:                 "pi",
		HandleTransport:       "jsonl-rpc",
		AccountHomeVariable:   AccountHomeEnvVar,
		InstructionsEachStart: true,
		Rewind:                true,
		PortableRewind:        true,
		Fork:                  "portable",
		Compact:               true,
		CompactInstructions:   true,
		ContextUsage:          true,
		ImagePrompts:          true,
		Steering:              "inject",
		ApprovalEnforcement:   "provider",
	}
}

// LaunchConfig describes how to construct a `pi`/`upi --mode rpc` subprocess invocation.
type LaunchConfig struct {
	AgentID            string
	Executable         string
	WorktreePath       string
	Model              string
	Provider           string
	Effort             string
	SessionID          string
	SessionFile        string
	Resume             bool
	AppendSystemPrompt string
	Extensions         []string
	ExtraArgs          []string
	AgentDir           string
	Env                map[string]string
	CredentialEnv      map[string]string
}

// BuildArgs returns the CLI argument vector for `pi --mode rpc`.
func BuildArgs(cfg LaunchConfig) []string {
	args := []string{"--mode", "rpc"}
	if cfg.Provider != "" {
		args = append(args, "--provider", cfg.Provider)
	}
	if cfg.Model != "" {
		args = append(args, "--model", cfg.Model)
	}
	if cfg.Effort != "" {
		args = append(args, "--thinking", cfg.Effort)
	}
	if cfg.SessionFile != "" {
		args = append(args, "--session", cfg.SessionFile)
	} else if cfg.SessionID != "" {
		args = append(args, "--session-id", cfg.SessionID)
	} else if cfg.Resume {
		args = append(args, "--resume")
	}
	if cfg.AppendSystemPrompt != "" {
		args = append(args, "--append-system-prompt", cfg.AppendSystemPrompt)
	}
	for _, ext := range cfg.Extensions {
		if ext != "" {
			args = append(args, "--extension", ext)
		}
	}
	args = append(args, cfg.ExtraArgs...)
	return args
}

// BuildEnv merges process environment, CredentialEnv (only where unset), AgentDir,
// and explicit Env overrides.
func BuildEnv(base []string, cfg LaunchConfig) []string {
	envMap := make(map[string]string, len(base)+len(cfg.CredentialEnv)+len(cfg.Env)+1)
	order := make([]string, 0, len(base)+len(cfg.CredentialEnv)+len(cfg.Env)+1)
	set := func(k, v string) {
		if _, exists := envMap[k]; !exists {
			order = append(order, k)
		}
		envMap[k] = v
	}

	for _, kv := range base {
		for i := 0; i < len(kv); i++ {
			if kv[i] == '=' {
				set(kv[:i], kv[i+1:])
				break
			}
		}
	}
	// Stored credential env vars fill gaps without clobbering explicit base env.
	for k, v := range cfg.CredentialEnv {
		if existing, ok := envMap[k]; !ok || existing == "" {
			set(k, v)
		}
	}
	if cfg.AgentDir != "" {
		set(AccountHomeEnvVar, cfg.AgentDir)
	} else if EffectiveAgentID(cfg.AgentID) == MicroPiAgentID {
		// Never let µPi inherit PI_CODING_AGENT_DIR pointing at ~/.pi/agent.
		defaultPiDir := DefaultPiAgentDir()
		defaultMicroPiDir := DefaultMicroPiAgentDir()
		cur, hasCur := envMap[AccountHomeEnvVar]
		pointsToPi := hasCur && defaultPiDir != "" && filepath.Clean(cur) == filepath.Clean(defaultPiDir)
		if !hasCur || pointsToPi {
			if defaultMicroPiDir != "" {
				set(AccountHomeEnvVar, defaultMicroPiDir)
			} else if pointsToPi {
				delete(envMap, AccountHomeEnvVar)
			}
		}
	}
	for k, v := range cfg.Env {
		set(k, v)
	}

	out := make([]string, 0, len(order))
	for _, k := range order {
		if _, ok := envMap[k]; !ok {
			continue
		}
		out = append(out, k+"="+envMap[k])
	}
	return out
}

// BuildCommand creates an *exec.Cmd configured for `pi`/`upi --mode rpc`.
func BuildCommand(ctx context.Context, cfg LaunchConfig) *exec.Cmd {
	exe := cfg.Executable
	if exe == "" {
		exe = DefaultExecutableForAgent(cfg.AgentID)
	}
	exe = resolveExecutablePath(exe)
	args := BuildArgs(cfg)
	cmd := exec.CommandContext(ctx, exe, args...)
	if cfg.WorktreePath != "" {
		cmd.Dir = cfg.WorktreePath
	}
	cmd.Env = registry.EnrichEnvPATH(BuildEnv(os.Environ(), cfg), "")
	return cmd
}

// ExitKind mirrors upstream/src/main/pi/rpc/rpc-exit-classification.ts.
type ExitKind string

const (
	ExitClean          ExitKind = "clean"
	ExitHostFault      ExitKind = "hostFault"
	ExitSpawnAbsent    ExitKind = "spawnAbsent"
	ExitProviderExited ExitKind = "providerExited"
)

// ExitClassification summarizes how a Pi subprocess terminated.
type ExitClassification struct {
	Kind     ExitKind `json:"kind"`
	ExitCode int      `json:"exitCode,omitempty"`
	Detail   string   `json:"detail,omitempty"`
}

// ClassifyExit maps a process exit error and lifecycle flags to an ExitClassification.
func ClassifyExit(err error, spawnAbsent, outcomeLost bool) ExitClassification {
	if outcomeLost {
		detail := ""
		if err != nil {
			detail = err.Error()
		}
		return ExitClassification{Kind: ExitHostFault, Detail: detail}
	}
	if spawnAbsent || errors.Is(err, exec.ErrNotFound) {
		detail := ""
		if err != nil {
			detail = err.Error()
		}
		return ExitClassification{Kind: ExitSpawnAbsent, Detail: detail}
	}
	if err == nil {
		return ExitClassification{Kind: ExitClean}
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return ExitClassification{
			Kind:     ExitProviderExited,
			ExitCode: exitErr.ExitCode(),
			Detail:   err.Error(),
		}
	}
	return ExitClassification{
		Kind:   ExitProviderExited,
		Detail: err.Error(),
	}
}

// StopProcess terminates cmd gracefully with SIGTERM and escalates to SIGKILL
// if waitCh does not complete within grace.
func StopProcess(cmd *exec.Cmd, waitCh <-chan error, grace time.Duration) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	if grace <= 0 {
		grace = 3 * time.Second
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	timer := time.NewTimer(grace)
	defer timer.Stop()

	select {
	case err := <-waitCh:
		return err
	case <-timer.C:
		_ = cmd.Process.Kill()
		return <-waitCh
	}
}
