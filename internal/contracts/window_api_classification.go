package contracts

// WindowAPIClassification categorizes each of the 107 upstream window.api keys
// per docs/SLIM_ARCHITECTURE.md.
type WindowAPIClassification string

const (
	WindowAPIActive       WindowAPIClassification = "active"
	WindowAPIConsolidated WindowAPIClassification = "consolidated"
	WindowAPIDropBackend  WindowAPIClassification = "drop_backend"
	WindowAPIDrop         WindowAPIClassification = "drop"
)

// WindowAPIKeyEntry classifies one top-level PreloadApi key.
type WindowAPIKeyEntry struct {
	Key            string
	Classification WindowAPIClassification
	TargetService  string // Go service facade name (e.g. "usage", "accounts", or same as Key).
	Reason         string
}

// WindowAPIClassifications classifies all 107 upstream window.api keys:
//   - 62 Active Go service facades
//   - 15 Consolidated (5 -> usage, 10 -> accounts)
//   - 19 DropBackend (1-line TS stubs in Wails adapter)
//   - 11 Drop (no-op stubs; zero Go services)
var WindowAPIClassifications = []WindowAPIKeyEntry{
	// --- Active (62 keys) ---
	{Key: "app", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "orcaProfiles", Classification: WindowAPIActive, TargetService: "store"},
	{Key: "platform", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "repos", Classification: WindowAPIActive, TargetService: "store"},
	{Key: "projects", Classification: WindowAPIActive, TargetService: "store"},
	{Key: "projectGroups", Classification: WindowAPIActive, TargetService: "store"},
	{Key: "folderWorkspaces", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "sparsePresets", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "worktrees", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "workspaceCleanup", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "workspaceSpace", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "workspacePorts", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "linkPreview", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "pty", Classification: WindowAPIActive, TargetService: "pty"},
	{Key: "export", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "gh", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "hostedReview", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "gl", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "bitbucket", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "linear", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "jira", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "settings", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "agentAwake", Classification: WindowAPIActive, TargetService: "agent"},
	{Key: "localhostWorktreeLabels", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "keybindings", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "preflight", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "notifications", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "onboarding", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "dashboard", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "terminalPreview", Classification: WindowAPIActive, TargetService: "pty"},
	{Key: "shell", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "botChanges", Classification: WindowAPIActive, TargetService: "bots"},
	{Key: "googleSetup", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "slackHandOff", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "sharedBotHosts", Classification: WindowAPIActive, TargetService: "bots"},
	{Key: "avatarGeneration", Classification: WindowAPIActive, TargetService: "integrations"},
	{Key: "skills", Classification: WindowAPIActive, TargetService: "ext"},
	{Key: "pet", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "appIcon", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "browser", Classification: WindowAPIActive, TargetService: "browser"},
	{Key: "browserPasswords", Classification: WindowAPIActive, TargetService: "browser"},
	{Key: "emulator", Classification: WindowAPIActive, TargetService: "browser"},
	{Key: "hooks", Classification: WindowAPIActive, TargetService: "agent"},
	{Key: "ephemeralVm", Classification: WindowAPIActive, TargetService: "remote"},
	{Key: "cache", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "session", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "notebook", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "docPreview", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "aiVault", Classification: WindowAPIActive, TargetService: "chat"},
	{Key: "nativeChat", Classification: WindowAPIActive, TargetService: "chat"},
	{Key: "fs", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "git", Classification: WindowAPIActive, TargetService: "workspace"},
	{Key: "ui", Classification: WindowAPIActive, TargetService: "app"},
	{Key: "runtime", Classification: WindowAPIActive, TargetService: "rpc"},
	{Key: "runtimeEnvironments", Classification: WindowAPIActive, TargetService: "rpc"},
	{Key: "ssh", Classification: WindowAPIActive, TargetService: "remote"},
	{Key: "ownership", Classification: WindowAPIActive, TargetService: "app/ownership"},
	{Key: "automations", Classification: WindowAPIActive, TargetService: "bots"},
	{Key: "plugins", Classification: WindowAPIActive, TargetService: "ext"},
	{Key: "agentStatus", Classification: WindowAPIActive, TargetService: "agent"},
	{Key: "mobile", Classification: WindowAPIActive, TargetService: "rpc"},
	{Key: "speech", Classification: WindowAPIActive, TargetService: "chat"},

	// --- Consolidated (15 keys -> 2 Go services: usage, accounts) ---
	{Key: "claudeUsage", Classification: WindowAPIConsolidated, TargetService: "usage"},
	{Key: "codexUsage", Classification: WindowAPIConsolidated, TargetService: "usage"},
	{Key: "openCodeUsage", Classification: WindowAPIConsolidated, TargetService: "usage"},
	{Key: "museUsage", Classification: WindowAPIConsolidated, TargetService: "usage"},
	{Key: "rateLimits", Classification: WindowAPIConsolidated, TargetService: "usage"},
	{Key: "codexAccounts", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "claudeAccounts", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "antigravityAccounts", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "opencodeGoCredentials", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "minimaxCredentials", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "zcodePlanCredentials", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "deepseekCredentials", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "grokAccounts", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "cursorAccounts", Classification: WindowAPIConsolidated, TargetService: "accounts"},
	{Key: "copilotAccounts", Classification: WindowAPIConsolidated, TargetService: "accounts"},

	// --- DropBackend (19 keys: 1-line TS stubs in Wails adapter) ---
	{Key: "legacyRelayBridge", Classification: WindowAPIDropBackend, Reason: "legacy Electron relay bridge"},
	{Key: "backgroundWorker", Classification: WindowAPIDropBackend, Reason: "Node worker-thread fallback"},
	{Key: "plainSsh", Classification: WindowAPIDropBackend, Reason: "desktop-only unmanaged ssh login"},
	{Key: "oauthLoopback", Classification: WindowAPIDropBackend, Reason: "desktop-only loopback relay"},
	{Key: "wslMove", Classification: WindowAPIDropBackend, Reason: "legacy WSL migration"},
	{Key: "wslDriveProject", Classification: WindowAPIDropBackend, Reason: "Windows WSL drive bridge"},
	{Key: "wslDriveUnc", Classification: WindowAPIDropBackend, Reason: "Windows WSL UNC conversion"},
	{Key: "pwsh", Classification: WindowAPIDropBackend, Reason: "Windows PowerShell host"},
	{Key: "gitBash", Classification: WindowAPIDropBackend, Reason: "Windows Git Bash host"},
	{Key: "memory", Classification: WindowAPIDropBackend, Reason: "Electron/Node heap diagnostics"},
	{Key: "orcaUninstall", Classification: WindowAPIDropBackend, Reason: "Electron uninstaller"},
	{Key: "agentCliAutoUpdate", Classification: WindowAPIDropBackend, Reason: "deferred auto-update stub"},
	{Key: "updater", Classification: WindowAPIDropBackend, Reason: "Electron autoUpdater"},
	{Key: "cli", Classification: WindowAPIDropBackend, Reason: "desktop CLI shim installer"},
	{Key: "codexConfigSync", Classification: WindowAPIDropBackend, Reason: "deferred host config sync"},
	{Key: "macosTccPrompts", Classification: WindowAPIDropBackend, Reason: "macOS-only TCC prompts"},
	{Key: "developerPermissions", Classification: WindowAPIDropBackend, Reason: "macOS-only developer perms"},
	{Key: "computerUsePermissions", Classification: WindowAPIDropBackend, Reason: "macOS-only permission prompts"},
	{Key: "wsl", Classification: WindowAPIDropBackend, Reason: "Windows WSL host (Linux first)"},

	// --- Drop (11 keys: no-op TS stubs, zero Go services) ---
	{Key: "e2e", Classification: WindowAPIDrop, Reason: "Electron E2E harness"},
	{Key: "starNag", Classification: WindowAPIDrop, Reason: "telemetry/nag"},
	{Key: "telemetryTrack", Classification: WindowAPIDrop, Reason: "telemetry"},
	{Key: "telemetrySetOptIn", Classification: WindowAPIDrop, Reason: "telemetry"},
	{Key: "telemetryGetConsentState", Classification: WindowAPIDrop, Reason: "telemetry"},
	{Key: "telemetryAssignBrowserExtensionsBanner", Classification: WindowAPIDrop, Reason: "telemetry"},
	{Key: "telemetryAcknowledgeBanner", Classification: WindowAPIDrop, Reason: "telemetry"},
	{Key: "diagnostics", Classification: WindowAPIDrop, Reason: "telemetry/diagnostics"},
	{Key: "crashReports", Classification: WindowAPIDrop, Reason: "telemetry/crash-reporting"},
	{Key: "feedback", Classification: WindowAPIDrop, Reason: "telemetry/feedback"},
	{Key: "stats", Classification: WindowAPIDrop, Reason: "telemetry/stats"},
}

// ClassifyWindowAPIKey returns the classification entry for a top-level PreloadApi key.
func ClassifyWindowAPIKey(key string) (WindowAPIKeyEntry, bool) {
	for _, entry := range WindowAPIClassifications {
		if entry.Key == key {
			return entry, true
		}
	}
	return WindowAPIKeyEntry{}, false
}
