package main

import (
	"slices"
	"strings"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// FlagSpec describes a CLI flag for both help rendering and agent-context output.
type FlagSpec struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Description string `json:"description"`
	Default     string `json:"default,omitempty"`
}

// SubcommandSpec describes a subcommand and its Protocol v3 RPC binding.
type SubcommandSpec struct {
	Name        string     `json:"name"`
	Aliases     []string   `json:"aliases,omitempty"`
	Description string     `json:"description"`
	RPCMethod   string     `json:"rpcMethod,omitempty"`
	Flags       []FlagSpec `json:"flags,omitempty"`
}

// CommandGroup describes a top-level CLI command group.
type CommandGroup struct {
	Name        string           `json:"name"`
	Aliases     []string         `json:"aliases,omitempty"`
	Category    string           `json:"category"`
	Description string           `json:"description"`
	Subcommands []SubcommandSpec `json:"subcommands,omitempty"`
	Flags       []FlagSpec       `json:"flags,omitempty"`
}

// AgentContextSchema is the deterministic machine-readable schema emitted by
// `orca agent-context [--json]`.
type AgentContextSchema struct {
	SchemaVersion   int            `json:"schemaVersion"`
	CLI             string         `json:"cli"`
	Version         string         `json:"version"`
	ProtocolVersion int            `json:"protocolVersion"`
	Transports      []string       `json:"transports"`
	Capabilities    []string       `json:"capabilities"`
	GlobalFlags     []FlagSpec     `json:"globalFlags"`
	ExitCodes       map[string]int `json:"exitCodes"`
	Commands        []CommandGroup `json:"commands"`
	RPCMethodCount  int            `json:"rpcMethodCount"`
	RPCNamespaces   int            `json:"rpcNamespaceCount"`
}

// GlobalFlags returns the shared CLI flags accepted before any command.
func GlobalFlags() []FlagSpec {
	return []FlagSpec{
		{Name: "--json", Type: "bool", Description: "emit deterministic JSON output on stdout"},
		{Name: "--data-root", Type: "string", Description: "override profile data root for orca-runtime.json discovery"},
		{Name: "--data-dir", Type: "string", Description: "alias for --data-root"},
		{Name: "--profile", Type: "string", Description: "profile name under the Orca data directory"},
		{Name: "--socket", Type: "string", Description: "override local Unix NDJSON socket path"},
		{Name: "--remote", Type: "string", Description: "remote WebSocket URL (ws:// or wss://) using E2EE v2"},
		{Name: "--host", Type: "string", Description: "alias for --remote"},
		{Name: "--pairing-code", Type: "string", Description: "remote pairing code / URI (env: ORCA_PAIRING_CODE)"},
		{Name: "--environment", Type: "string", Description: "named remote environment (env: ORCA_ENV_<NAME>)"},
		{Name: "--auth-token", Type: "string", Description: "override local/remote auth token"},
		{Name: "--timeout", Type: "duration", Description: "RPC request timeout", Default: "30s"},
	}
}

// Registry returns every top-level command group in deterministic order.
// This is the single source of truth shared by CLI dispatch, help text, and
// `orca agent-context`.
func Registry() []CommandGroup {
	return []CommandGroup{
		// Core & daemon
		{
			Name:        "status",
			Category:    "core",
			Description: "Inspect daemon readiness, protocol version, and capabilities",
			Subcommands: []SubcommandSpec{
				{Name: "get", Description: "Query status.get", RPCMethod: "status.get"},
				{Name: "probe", Description: "Lightweight runtime probe", RPCMethod: "status.get"},
			},
		},
		{
			Name:        "serve",
			Category:    "core",
			Description: "Run or supervise the headless orcad daemon",
			Flags: []FlagSpec{
				{Name: "--port", Type: "int", Description: "WebSocket + E2EE v2 listener port (default 6768, or 6800 with --managed)"},
				{Name: "--ws-port", Type: "int", Description: "alias for --port"},
				{Name: "--bind", Type: "string", Description: "bind host for WebSocket listener", Default: "127.0.0.1"},
				{Name: "--data-root", Type: "string", Description: "profile data directory"},
				{Name: "--data-dir", Type: "string", Description: "alias for --data-root"},
				{Name: "--socket", Type: "string", Description: "override Unix NDJSON socket path"},
				{Name: "--allow-public", Type: "bool", Description: "allow binding WebSocket listener to a non-loopback address"},
				{Name: "--refuse-public", Type: "bool", Description: "refuse non-loopback bind even if --allow-public is set"},
				{Name: "--no-pairing", Type: "bool", Description: "disable remote pairing authentication on WebSocket listener"},
				{Name: "--web-root", Type: "string", Description: "static web-client asset directory"},
				{Name: "--managed", Type: "bool", Description: "run as managed orcad instance (default port 6800)"},
				{Name: "--foreground", Type: "bool", Description: "run daemon in the foreground"},
				{Name: "--supervise", Type: "bool", Description: "supervise daemon with automatic restart/backoff"},
				{Name: "--stop", Type: "bool", Description: "request managed stop for the running daemon"},
				{Name: "--status", Type: "bool", Description: "report running daemon status"},
				{Name: "--disable-ws", Type: "bool", Description: "disable WebSocket listener (Unix socket only)"},
				{Name: "--disable-relay", Type: "bool", Description: "disable outbound cloud relay connections"},
				{Name: "--relay-url", Type: "string", Description: "cloud relay base URL"},
				{Name: "--relay-host-id", Type: "string", Description: "pinned relay host ID"},
				{Name: "--memory-keyring", Type: "bool", Description: "use in-memory keyring (headless/CI only)"},
			},
			Subcommands: []SubcommandSpec{
				{Name: "reset-identity", Description: "Reset persisted E2EE v2 latch identity"},
				{Name: "status", Description: "Report running daemon status", RPCMethod: "managedServer.status"},
				{Name: "stop", Description: "Stop a managed daemon via receipt arbitration", RPCMethod: "managedServer.stop"},
			},
		},
		{
			Name:        "server",
			Category:    "core",
			Description: "Manage managed server lifecycle and stop receipts",
			Subcommands: []SubcommandSpec{
				{Name: "status", Description: "Inspect managed server status", RPCMethod: "managedServer.status"},
				{Name: "stop", Description: "Commit a managed stop receipt", RPCMethod: "managedServer.stop"},
				{Name: "cancel-stop", Description: "Cancel a managed stop receipt", RPCMethod: "managedServer.cancelStop"},
			},
		},
		{
			Name:        "runtime",
			Category:    "core",
			Description: "Runtime introspection and client capability updates",
			Subcommands: []SubcommandSpec{
				{Name: "status", Description: "Query automatic work status", RPCMethod: "runtime.automaticWork.status"},
				{Name: "capabilities", Description: "Update client capabilities", RPCMethod: "runtime.clientCapabilities.update"},
				{Name: "stats", Description: "Summarize daemon metrics", RPCMethod: "stats.summary"},
				{Name: "terminal-census", Description: "Inspect orcad terminal census", RPCMethod: "orcad.terminalCensus"},
			},
		},
		{
			Name:        "host",
			Aliases:     []string{"hosts"},
			Category:    "core",
			Description: "Inspect host platform, shells, WSL, and peer desktops",
			Subcommands: []SubcommandSpec{
				{Name: "platform", Description: "Return host platform", RPCMethod: "host.platform"},
				{Name: "pwsh", Description: "Check PowerShell availability", RPCMethod: "host.pwsh.isAvailable"},
				{Name: "git-bash", Description: "Check Git Bash availability", RPCMethod: "host.gitBash.isAvailable"},
				{Name: "wsl", Description: "Check WSL availability", RPCMethod: "host.wsl.isAvailable"},
				{Name: "wsl-distros", Description: "List WSL distributions", RPCMethod: "host.wsl.listDistros"},
				{Name: "peers", Description: "List peer desktops", RPCMethod: "host.peerDesktops"},
			},
		},
		{
			Name:        "profile",
			Aliases:     []string{"profiles"},
			Category:    "core",
			Description: "Manage Orca CLI profiles and settings",
			Subcommands: []SubcommandSpec{
				{Name: "settings", Description: "Read profile settings", RPCMethod: "settings.get"},
				{Name: "set", Description: "Update profile settings", RPCMethod: "settings.update"},
			},
		},
		{
			Name:        "environment",
			Category:    "core",
			Description: "Inspect runtime environment health and recipe VMs",
			Subcommands: []SubcommandSpec{
				{Name: "list", Aliases: []string{"doctor"}, Description: "Run runtime environment doctor check", RPCMethod: "environment.doctor"},
				{Name: "show", Aliases: []string{"wake"}, Description: "Wake runtime environment recipe VM", RPCMethod: "runtimeEnvironment.wakeRecipeVm"},
			},
		},
		{
			Name:        "diagnostics",
			Category:    "core",
			Description: "Collect runtime diagnostics and migration catalog state",
			Subcommands: []SubcommandSpec{
				{Name: "summary", Description: "Return daemon memory diagnostics summary", RPCMethod: "diagnostics.memory"},
				{Name: "status", Description: "Query status.get", RPCMethod: "status.get"},
				{Name: "migration", Description: "Query migration catalog state", RPCMethod: "orcad.migration.catalogState"},
			},
		},
		{
			Name:        "agent-context",
			Category:    "core",
			Description: "Emit deterministic machine-readable CLI schema JSON for coding agents",
		},
		{
			Name:        "version",
			Category:    "core",
			Description: "Print orca CLI and protocol version information",
		},
		{
			Name:        "call",
			Category:    "core",
			Description: "Invoke any Protocol v3 RPC method directly with optional JSON params",
		},

		// Workspace & terminals
		{
			Name:        "repo",
			Aliases:     []string{"repos"},
			Category:    "workspace",
			Description: "Manage tracked Git repositories",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List repositories", RPCMethod: "repo.list"},
				{Name: "add", Description: "Add a repository record", RPCMethod: "repo.add"},
				{Name: "create", Description: "Create a repository record", RPCMethod: "repo.create"},
				{Name: "show", Description: "Show a repository record", RPCMethod: "repo.show"},
				{Name: "update", Description: "Update a repository record", RPCMethod: "repo.update"},
				{Name: "rm", Description: "Remove a repository record", RPCMethod: "repo.rm"},
			},
		},
		{
			Name:        "project",
			Aliases:     []string{"projects"},
			Category:    "workspace",
			Description: "Manage Orca projects",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List projects", RPCMethod: "project.list"},
				{Name: "update", Description: "Update a project", RPCMethod: "project.update"},
			},
		},
		{
			Name:        "worktree",
			Aliases:     []string{"workspaces"},
			Category:    "workspace",
			Description: "Manage Git worktrees and workspaces",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List worktrees", RPCMethod: "worktree.list"},
				{Name: "show", Description: "Show a worktree", RPCMethod: "worktree.show"},
				{Name: "create", Description: "Create a worktree", RPCMethod: "worktree.create"},
				{Name: "archive", Description: "Archive a worktree", RPCMethod: "worktree.archive"},
				{Name: "restore", Description: "Restore an archived worktree", RPCMethod: "worktree.restore"},
				{Name: "rm", Description: "Remove a worktree", RPCMethod: "worktree.rm"},
				{Name: "activate", Description: "Activate a worktree", RPCMethod: "worktree.activate"},
			},
		},
		{
			Name:        "file",
			Aliases:     []string{"files"},
			Category:    "workspace",
			Description: "Read, stat, and list files inside workspaces",
			Subcommands: []SubcommandSpec{
				{Name: "read", Description: "Read file contents", RPCMethod: "files.read"},
				{Name: "stat", Description: "Stat a path", RPCMethod: "files.stat"},
				{Name: "list", Description: "List directory entries", RPCMethod: "files.list"},
			},
		},
		{
			Name:        "ports",
			Aliases:     []string{"workspace-ports"},
			Category:    "workspace",
			Description: "Scan and manage workspace listening ports",
			Subcommands: []SubcommandSpec{
				{Name: "scan", Description: "Scan listening workspace ports", RPCMethod: "workspacePorts.scan"},
			},
		},
		{
			Name:        "terminal",
			Aliases:     []string{"terminals"},
			Category:    "workspace",
			Description: "Create, list, inspect, send input to, and stop PTY terminals",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List terminals", RPCMethod: "terminal.list"},
				{Name: "create", Description: "Create a terminal", RPCMethod: "terminal.create"},
				{Name: "send", Description: "Send text to a terminal", RPCMethod: "terminal.send"},
				{Name: "read", Description: "Read buffered terminal output", RPCMethod: "terminal.read"},
				{Name: "attach", Description: "Stream live terminal output until EOF or Ctrl-C", RPCMethod: "terminal.read"},
				{Name: "focus", Description: "Focus a terminal", RPCMethod: "terminal.focus"},
				{Name: "resize", Description: "Resize a terminal for client", RPCMethod: "terminal.resizeForClient"},
				{Name: "stop", Description: "Stop a terminal", RPCMethod: "terminal.stop"},
				{Name: "close", Description: "Close a terminal", RPCMethod: "terminal.close"},
				{Name: "close-all", Description: "Close all terminals", RPCMethod: "terminal.closeAll"},
				{Name: "agent-status", Description: "Inspect terminal agent status", RPCMethod: "terminal.agentStatus"},
			},
		},
		{
			Name:        "window",
			Aliases:     []string{"windows"},
			Category:    "workspace",
			Description: "Manage desktop window ownership and tab moves",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List windows", RPCMethod: "window.list"},
				{Name: "destinations", Description: "List move destinations", RPCMethod: "window.destinations"},
				{Name: "claim", Description: "Claim window ownership", RPCMethod: "window.claim"},
				{Name: "release", Description: "Release window ownership", RPCMethod: "window.release"},
				{Name: "move-tabs", Description: "Move tabs between windows", RPCMethod: "window.moveTabs"},
			},
		},
		{
			Name:        "screenshot",
			Aliases:     []string{"screenshots"},
			Category:    "workspace",
			Description: "Capture and inspect workspace screenshots",
			Subcommands: []SubcommandSpec{
				{Name: "capture", Description: "Capture a screenshot", RPCMethod: "browser.screenshot"},
			},
		},
		{
			Name:        "references",
			Category:    "workspace",
			Description: "Manage workspace references",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List references", RPCMethod: "reference.list"},
			},
		},
		{
			Name:        "tab-reference",
			Category:    "workspace",
			Description: "Resolve and inspect tab references",
			Subcommands: []SubcommandSpec{
				{Name: "resolve", Description: "Find matching tab references", RPCMethod: "reference.find"},
			},
		},
		{
			Name:        "workspace-selection",
			Category:    "workspace",
			Description: "Inspect or update active workspace selection",
			Subcommands: []SubcommandSpec{
				{Name: "get", Description: "Get cached workspace analysis", RPCMethod: "workspaceSpace.getCachedAnalysis"},
			},
		},

		// Agents, chat & orchestration
		{
			Name:        "agent",
			Aliases:     []string{"agents"},
			Category:    "agents",
			Description: "List, inspect, and preflight coding agents",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List agents", RPCMethod: "agent.list"},
				{Name: "show", Description: "Show agent details", RPCMethod: "agent.show"},
				{Name: "activity", Description: "List agent activity marks", RPCMethod: "agentActivity.marks"},
				{Name: "detect", Description: "Detect available agents", RPCMethod: "preflight.detectAgents"},
				{Name: "installed", Description: "List installed agents", RPCMethod: "preflight.installedAgents"},
				{Name: "preflight", Description: "Run agent preflight check", RPCMethod: "preflight.check"},
			},
		},
		{
			Name:        "chat",
			Category:    "agents",
			Description: "Inspect native chat sessions and usage",
			Subcommands: []SubcommandSpec{
				{Name: "read-session", Description: "Read a native chat session", RPCMethod: "nativeChat.readSession"},
				{Name: "usage", Description: "Query usage data", RPCMethod: "usage.call"},
			},
		},
		{
			Name:        "dispatch",
			Category:    "agents",
			Description: "Dispatch tasks into the orchestration coordinator",
			Subcommands: []SubcommandSpec{
				{Name: "send", Description: "Dispatch a task", RPCMethod: "orchestration.dispatch"},
			},
		},
		{
			Name:        "orchestration",
			Category:    "agents",
			Description: "Manage orchestration coordinator, dispatches, and approval holds",
			Subcommands: []SubcommandSpec{
				{Name: "check", Description: "Check orchestration health", RPCMethod: "orchestration.check"},
				{Name: "reset", Description: "Reset orchestration state", RPCMethod: "orchestration.reset"},
				{Name: "dispatch", Description: "Dispatch a task", RPCMethod: "orchestration.dispatch"},
				{Name: "approval-answer", Description: "Answer a pending approval hold", RPCMethod: "orchestration.approvalAnswer"},
			},
		},
		{
			Name:        "automations",
			Aliases:     []string{"automation"},
			Category:    "agents",
			Description: "Manage scheduled automations and runs",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List automations", RPCMethod: "automation.list"},
				{Name: "create", Description: "Create an automation", RPCMethod: "automation.create"},
				{Name: "show", Description: "Show an automation", RPCMethod: "automation.show"},
				{Name: "update", Description: "Update an automation", RPCMethod: "automation.update"},
				{Name: "delete", Description: "Delete an automation", RPCMethod: "automation.delete"},
				{Name: "runs", Description: "List automation runs", RPCMethod: "automation.runs"},
			},
		},
		{
			Name:        "bot",
			Aliases:     []string{"bots"},
			Category:    "agents",
			Description: "Manage bots",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List bots", RPCMethod: "bots.list"},
				{Name: "create", Description: "Create a bot", RPCMethod: "bots.create"},
				{Name: "delete", Description: "Delete a bot", RPCMethod: "bots.delete"},
			},
		},
		{
			Name:        "search",
			Aliases:     []string{"session-search"},
			Category:    "agents",
			Description: "Search indexed AI vault sessions",
			Subcommands: []SubcommandSpec{
				{Name: "sessions", Description: "Search sessions", RPCMethod: "aiVault.searchSessions"},
				{Name: "status", Description: "Show search index status", RPCMethod: "aiVault.searchStatus"},
			},
		},
		{
			Name:        "artifacts",
			Category:    "agents",
			Description: "List and inspect stored artifacts",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List artifacts", RPCMethod: "artifacts.list"},
			},
		},
		{
			Name:        "specs",
			Category:    "agents",
			Description: "Inspect specification documents",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "Read markdown specification tab", RPCMethod: "markdown.readTab"},
			},
		},
		{
			Name:        "speech",
			Category:    "agents",
			Description: "Speech transcription and voice commands",
			Subcommands: []SubcommandSpec{
				{Name: "status", Description: "Check speech OpenAI key status", RPCMethod: "speech.openAiKey.status"},
			},
		},

		// Browser, computer-use & emulator
		{
			Name:        "browser",
			Category:    "automation",
			Description: "Manage CDP browser tabs",
			Subcommands: []SubcommandSpec{
				{Name: "tab-list", Description: "List browser tabs", RPCMethod: "browser.tabList"},
				{Name: "tab-create", Description: "Create a browser tab", RPCMethod: "browser.tabCreate"},
				{Name: "tab-close", Description: "Close a browser tab", RPCMethod: "browser.tabClose"},
			},
		},
		{
			Name:        "computer",
			Category:    "automation",
			Description: "Computer-use automation actions",
			Subcommands: []SubcommandSpec{
				{Name: "status", Description: "Check computer-use permissions status", RPCMethod: "computer.permissionsStatus"},
			},
		},
		{
			Name:        "emulator",
			Category:    "automation",
			Description: "Mobile emulator management",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List emulators", RPCMethod: "emulator.list"},
			},
		},

		// Extensibility & connectors
		{
			Name:        "account",
			Aliases:     []string{"accounts"},
			Category:    "extensibility",
			Description: "Manage provider accounts and device pairings",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List accounts", RPCMethod: "accounts.list"},
				{Name: "revoke-device", Description: "Revoke a paired device", RPCMethod: "pairing.revokeDevice"},
			},
		},
		{
			Name:        "plugin",
			Aliases:     []string{"plugins"},
			Category:    "extensibility",
			Description: "Manage plugins and invoke plugin commands",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List plugins", RPCMethod: "plugins.list"},
				{Name: "restart", Description: "Restart a plugin", RPCMethod: "plugins.restart"},
				{Name: "invoke", Description: "Invoke a plugin command", RPCMethod: "plugins.invokeCommand"},
			},
		},
		{
			Name:        "mcp",
			Category:    "extensibility",
			Description: "Manage MCP server registrations",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List MCP servers", RPCMethod: "mcpServers.list"},
				{Name: "add", Description: "Add an MCP server", RPCMethod: "mcpServers.add"},
				{Name: "remove", Description: "Remove an MCP server", RPCMethod: "mcpServers.remove"},
			},
		},
		{
			Name:        "skills",
			Category:    "extensibility",
			Description: "Manage installed skills",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List managed skill installs", RPCMethod: "skills.listManagedInstalls"},
				{Name: "delete", Description: "Delete a skill", RPCMethod: "skills.delete"},
				{Name: "remove-install", Description: "Remove a skill install", RPCMethod: "skills.removeInstall"},
			},
		},
		{
			Name:        "google",
			Category:    "connectors",
			Description: "Google connector commands",
			Subcommands: []SubcommandSpec{
				{Name: "status", Description: "Check Google connector status", RPCMethod: "google.status"},
			},
		},
		{
			Name:        "jira",
			Category:    "connectors",
			Description: "Jira connector commands",
			Subcommands: []SubcommandSpec{
				{Name: "status", Description: "Check Jira connector status", RPCMethod: "jira.status"},
			},
		},
		{
			Name:        "linear",
			Category:    "connectors",
			Description: "Linear connector commands",
			Subcommands: []SubcommandSpec{
				{Name: "status", Description: "Check Linear connector status", RPCMethod: "linear.status"},
			},
		},
		{
			Name:        "slack",
			Category:    "connectors",
			Description: "Slack connector commands",
			Subcommands: []SubcommandSpec{
				{Name: "status", Description: "Check Slack mirror connector status", RPCMethod: "connector.slackMirror.status"},
			},
		},
		{
			Name:        "webhooks",
			Category:    "connectors",
			Description: "Manage inbound/outbound webhooks",
			Subcommands: []SubcommandSpec{
				{Name: "list", Description: "List webhooks", RPCMethod: "webhooks.list"},
			},
		},
	}
}

func findGroup(name string) (CommandGroup, bool) {
	key := strings.ToLower(strings.TrimSpace(name))
	for _, g := range Registry() {
		if g.Name == key || slices.Contains(g.Aliases, key) {
			return g, true
		}
	}
	return CommandGroup{}, false
}

func findSubcommand(g CommandGroup, name string) (SubcommandSpec, bool) {
	key := strings.ToLower(strings.TrimSpace(name))
	for _, sub := range g.Subcommands {
		if sub.Name == key || slices.Contains(sub.Aliases, key) {
			return sub, true
		}
	}
	return SubcommandSpec{}, false
}

// BuildAgentContext constructs the deterministic machine-readable schema for `orca agent-context`.
func BuildAgentContext(version string) AgentContextSchema {
	return AgentContextSchema{
		SchemaVersion:   1,
		CLI:             "orca",
		Version:         version,
		ProtocolVersion: contracts.RuntimeProtocolVersion,
		Transports:      []string{"unix-ndjson", "ws-e2ee-v2"},
		Capabilities:    slices.Clone(DefaultClientCapabilities),
		GlobalFlags:     GlobalFlags(),
		ExitCodes: map[string]int{
			"auth":              ExitAuth,
			"downgrade_refused": ExitDowngradeRefused,
			"error":             ExitError,
			"lock_contention":   ExitLockContention,
			"ok":                ExitOK,
			"unavailable":       ExitUnavailable,
			"usage":             ExitUsage,
		},
		Commands:       Registry(),
		RPCMethodCount: contracts.RPCMethodCount,
		RPCNamespaces:  contracts.RPCNamespaceCount,
	}
}
