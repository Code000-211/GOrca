package registry

import (
	"fmt"
	"strings"
)

// Canonical provider IDs for the 9 PTY/Hook/BYOK providers consolidated by T-16.
const (
	ProviderAmp         = "amp"
	ProviderCommandCode = "command-code"
	ProviderJcode       = "jcode"
	ProviderMuse        = "muse"
	ProviderOpenClaude  = "openclaude"
	ProviderQoder       = "qoder"
	ProviderDeepSeek    = "deepseek"
	ProviderMiniMax     = "minimax"
	ProviderZCode       = "zcode"
)

// ProviderCategory classifies whether a provider integrates via PTY hooks, BYOK credentials, or both.
type ProviderCategory string

const (
	CategoryPTYHook ProviderCategory = "pty-hook"
	CategoryBYOK    ProviderCategory = "byok"
	CategoryHybrid  ProviderCategory = "hybrid"
)

// HookProtocolKind identifies the managed hook config format installed for a provider.
type HookProtocolKind string

const (
	HookProtocolNone            HookProtocolKind = "none"
	HookProtocolPlugin          HookProtocolKind = "plugin"
	HookProtocolCommandJSON     HookProtocolKind = "command-json"
	HookProtocolTOMLTable       HookProtocolKind = "toml-table"
	HookProtocolAllowlistedJSON HookProtocolKind = "allowlisted-json"
	HookProtocolClaudeShaped    HookProtocolKind = "claude-shaped"
	HookProtocolZCodeJSON       HookProtocolKind = "zcode-json"
)

// BYOKSpec describes env-var and encrypted-key-store metadata for BYOK providers.
// No secret values are ever stored in this specification.
type BYOKSpec struct {
	EnvVar              string
	SecretFile          string
	EnvelopePrefix      string
	SupportsEnvFallback bool
}

// HookInstallSpec describes declarative hook installation metadata for a provider.
type HookInstallSpec struct {
	ConfigRelPath        string
	ManagedScriptName    string
	Events               []string
	RequiresEnvAllowlist bool
	EnvAllowlist         []string
}

// ProviderSpec is the declarative specification for one AI agent provider.
type ProviderSpec struct {
	ID                  string
	DisplayName         string
	Category            ProviderCategory
	Binary              string
	DefaultArgs         []string
	Aliases             []string
	HookProtocol        HookProtocolKind
	Hook                HookInstallSpec
	BYOK                *BYOKSpec
	LaunchEnv           map[string]string
	SupportsPermissions bool
	SupportsResume      bool
}

// Clone returns a deep copy of ProviderSpec so callers cannot mutate registry state.
func (p ProviderSpec) Clone() ProviderSpec {
	cp := p
	if p.DefaultArgs != nil {
		cp.DefaultArgs = append([]string(nil), p.DefaultArgs...)
	}
	if p.Aliases != nil {
		cp.Aliases = append([]string(nil), p.Aliases...)
	}
	if p.Hook.Events != nil {
		cp.Hook.Events = append([]string(nil), p.Hook.Events...)
	}
	if p.Hook.EnvAllowlist != nil {
		cp.Hook.EnvAllowlist = append([]string(nil), p.Hook.EnvAllowlist...)
	}
	if p.BYOK != nil {
		byok := *p.BYOK
		cp.BYOK = &byok
	}
	if p.LaunchEnv != nil {
		cp.LaunchEnv = make(map[string]string, len(p.LaunchEnv))
		for k, v := range p.LaunchEnv {
			cp.LaunchEnv[k] = v
		}
	}
	return cp
}

// AllProviderIDs returns the exact canonical IDs of the 9 registered providers in deterministic order.
func AllProviderIDs() []string {
	return []string{
		ProviderAmp,
		ProviderCommandCode,
		ProviderJcode,
		ProviderMuse,
		ProviderOpenClaude,
		ProviderQoder,
		ProviderDeepSeek,
		ProviderMiniMax,
		ProviderZCode,
	}
}

var defaultProviderSpecs = []ProviderSpec{
	{
		ID:           ProviderAmp,
		DisplayName:  "Amp",
		Category:     CategoryPTYHook,
		Binary:       "amp",
		HookProtocol: HookProtocolPlugin,
		Hook: HookInstallSpec{
			ConfigRelPath:     ".config/amp/plugins/orca-agent-status.ts",
			ManagedScriptName: "orca-agent-status.ts",
			Events:            []string{"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop", "SessionEnd"},
		},
		SupportsPermissions: false,
		SupportsResume:      true,
	},
	{
		ID:           ProviderCommandCode,
		DisplayName:  "Command Code",
		Category:     CategoryPTYHook,
		Binary:       "command-code",
		Aliases:      []string{"commandcode"},
		HookProtocol: HookProtocolCommandJSON,
		Hook: HookInstallSpec{
			ConfigRelPath:     ".commandcode/settings.json",
			ManagedScriptName: "command-code-hook.sh",
			Events:            []string{"PreToolUse", "PostToolUse", "Stop"},
		},
		SupportsPermissions: false,
		SupportsResume:      true,
	},
	{
		ID:           ProviderJcode,
		DisplayName:  "jcode",
		Category:     CategoryPTYHook,
		Binary:       "jcode",
		HookProtocol: HookProtocolTOMLTable,
		Hook: HookInstallSpec{
			ConfigRelPath:     ".jcode/config.toml",
			ManagedScriptName: "jcode-hook.sh",
			Events:            []string{"session_start", "pre_tool", "post_tool", "stop", "session_end"},
		},
		SupportsPermissions: false,
		SupportsResume:      true,
	},
	{
		ID:           ProviderMuse,
		DisplayName:  "Muse",
		Category:     CategoryPTYHook,
		Binary:       "muse",
		HookProtocol: HookProtocolAllowlistedJSON,
		Hook: HookInstallSpec{
			ConfigRelPath:        ".muse/settings.json",
			ManagedScriptName:    "muse-hook.sh",
			Events:               []string{"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop", "SessionEnd"},
			RequiresEnvAllowlist: true,
			EnvAllowlist: []string{
				"ORCA_HOOK_URL",
				"ORCA_HOOK_TOKEN",
				"ORCA_PANE_KEY",
				"ORCA_AGENT_TYPE",
				"ORCA_PTY_ID",
				"ORCA_WORKTREE_ID",
			},
		},
		SupportsPermissions: true,
		SupportsResume:      true,
	},
	{
		ID:           ProviderOpenClaude,
		DisplayName:  "OpenClaude",
		Category:     CategoryPTYHook,
		Binary:       "openclaude",
		HookProtocol: HookProtocolClaudeShaped,
		Hook: HookInstallSpec{
			ConfigRelPath:     ".openclaude/settings.json",
			ManagedScriptName: "openclaude-hook.sh",
			Events: []string{
				"SessionStart", "SessionEnd", "UserPromptSubmit",
				"PreToolUse", "PostToolUse", "PostToolUseFailure",
				"PermissionRequest", "Stop", "StopFailure", "Notification", "PostCompact",
			},
		},
		SupportsPermissions: true,
		SupportsResume:      true,
	},
	{
		ID:           ProviderQoder,
		DisplayName:  "Qoder CLI",
		Category:     CategoryPTYHook,
		Binary:       "qoder",
		Aliases:      []string{"qoder-cn"},
		HookProtocol: HookProtocolClaudeShaped,
		Hook: HookInstallSpec{
			ConfigRelPath:     ".qoder/settings.json",
			ManagedScriptName: "qoder-hook.sh",
			Events: []string{
				"SessionStart", "SessionEnd", "UserPromptSubmit",
				"PreToolUse", "PostToolUse", "PostToolUseFailure",
				"PermissionRequest", "Stop", "StopFailure", "Notification", "PostCompact",
			},
		},
		SupportsPermissions: true,
		SupportsResume:      true,
	},
	{
		ID:           ProviderDeepSeek,
		DisplayName:  "DeepSeek",
		Category:     CategoryBYOK,
		Binary:       "deepseek",
		HookProtocol: HookProtocolNone,
		BYOK: &BYOKSpec{
			EnvVar:              "DEEPSEEK_API_KEY",
			SecretFile:          "deepseek-api-key.enc",
			EnvelopePrefix:      "orca-deepseek-api-key:v1:",
			SupportsEnvFallback: true,
		},
		LaunchEnv: map[string]string{
			"ORCA_BYOK_PROVIDER": "deepseek",
		},
		SupportsPermissions: false,
		SupportsResume:      false,
	},
	{
		ID:           ProviderMiniMax,
		DisplayName:  "MiniMax",
		Category:     CategoryBYOK,
		Binary:       "minimax",
		HookProtocol: HookProtocolNone,
		BYOK: &BYOKSpec{
			EnvVar:              "MINIMAX_API_KEY",
			SecretFile:          "minimax-api-key.enc",
			EnvelopePrefix:      "orca-minimax-api-key:v1:",
			SupportsEnvFallback: true,
		},
		LaunchEnv: map[string]string{
			"ORCA_BYOK_PROVIDER": "minimax",
		},
		SupportsPermissions: false,
		SupportsResume:      false,
	},
	{
		ID:           ProviderZCode,
		DisplayName:  "ZCode",
		Category:     CategoryHybrid,
		Binary:       "zcode",
		HookProtocol: HookProtocolZCodeJSON,
		Hook: HookInstallSpec{
			ConfigRelPath:     ".zcode/settings.json",
			ManagedScriptName: "zcode-hook.sh",
			Events:            []string{"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "PermissionRequest", "Stop", "SessionEnd"},
		},
		BYOK: &BYOKSpec{
			EnvVar:              "ZCODE_PLAN_API_KEY",
			SecretFile:          "zcode-plan-api-key.enc",
			EnvelopePrefix:      "orca-zcode-plan-api-key:v1:",
			SupportsEnvFallback: true,
		},
		LaunchEnv: map[string]string{
			"ORCA_BYOK_PROVIDER": "zcode",
		},
		SupportsPermissions: true,
		SupportsResume:      true,
	},
}

// AllProviderSpecs returns a deep copy of all 9 declarative ProviderSpec entries.
func AllProviderSpecs() []ProviderSpec {
	out := make([]ProviderSpec, len(defaultProviderSpecs))
	for i, spec := range defaultProviderSpecs {
		out[i] = spec.Clone()
	}
	return out
}

// AgentProviderKey identifies one provider conversation as seen from one execution host.
// Empty strings serve as the canonical "none" sentinel (matching upstream agent-provider-key.ts).
type AgentProviderKey struct {
	ExecutionHost     string `json:"executionHost"`
	WSLDistro         string `json:"wslDistro"`
	Agent             string `json:"agent"`
	ProviderSessionID string `json:"providerSessionId"`
	Locator           string `json:"locator"`
}

// NormalizeProviderKey trims whitespace and lowercases host/distro/agent identifiers.
func NormalizeProviderKey(k AgentProviderKey) AgentProviderKey {
	return AgentProviderKey{
		ExecutionHost:     strings.TrimSpace(k.ExecutionHost),
		WSLDistro:         strings.TrimSpace(k.WSLDistro),
		Agent:             strings.ToLower(strings.TrimSpace(k.Agent)),
		ProviderSessionID: strings.TrimSpace(k.ProviderSessionID),
		Locator:           strings.TrimSpace(k.Locator),
	}
}

// SameProviderKey returns true when two normalized provider keys refer to the same conversation.
func SameProviderKey(left, right AgentProviderKey) bool {
	l := NormalizeProviderKey(left)
	r := NormalizeProviderKey(right)
	return l.ProviderSessionID == r.ProviderSessionID &&
		l.Agent == r.Agent &&
		l.WSLDistro == r.WSLDistro &&
		l.Locator == r.Locator &&
		l.ExecutionHost == r.ExecutionHost
}

// String returns a deterministic composite key suitable for map indexing or logging.
func (k AgentProviderKey) String() string {
	n := NormalizeProviderKey(k)
	return fmt.Sprintf("%s|%s|%s|%s|%s", n.ExecutionHost, n.WSLDistro, n.Agent, n.ProviderSessionID, n.Locator)
}
