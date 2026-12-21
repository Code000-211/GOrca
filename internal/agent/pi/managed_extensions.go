package pi

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Managed extension filenames emitted per session without legacy OMP overlay migration.
const (
	AgentStatusExtensionFile = "orca-agent-status.ts"
	PrefillExtensionFile     = "orca-prefill.ts"
	TitlebarExtensionFile    = "orca-titlebar.ts"
)

// ManagedExtensionOptions selects which managed Pi extension files to stage.
type ManagedExtensionOptions struct {
	IncludeAgentStatus bool
	IncludePrefill     bool
	IncludeTitlebar    bool
}

// DefaultManagedExtensionOptions enables all three managed Pi extensions.
func DefaultManagedExtensionOptions() ManagedExtensionOptions {
	return ManagedExtensionOptions{
		IncludeAgentStatus: true,
		IncludePrefill:     true,
		IncludeTitlebar:    true,
	}
}

// StagedExtensions tracks the per-session directory and files emitted by StageManagedExtensions.
type StagedExtensions struct {
	Dir   string
	Files []string
}

// Args returns `--extension <file>` pairs for passing to `pi --mode rpc`.
func (s *StagedExtensions) Args() []string {
	if s == nil {
		return nil
	}
	args := make([]string, 0, len(s.Files)*2)
	for _, f := range s.Files {
		args = append(args, "--extension", f)
	}
	return args
}

// Cleanup removes the staged per-session directory and all emitted extension files.
func (s *StagedExtensions) Cleanup() error {
	if s == nil || s.Dir == "" {
		return nil
	}
	return os.RemoveAll(s.Dir)
}

// StageManagedExtensions creates a per-session directory (under baseDir, or os.TempDir()
// when baseDir is empty) and writes the selected managed Pi extension files.
func StageManagedExtensions(baseDir string, opts ManagedExtensionOptions) (*StagedExtensions, error) {
	dir, err := os.MkdirTemp(baseDir, "orca-pi-ext-*")
	if err != nil {
		return nil, fmt.Errorf("pi: create managed extension dir: %w", err)
	}
	staged := &StagedExtensions{Dir: dir}

	write := func(name, source string) error {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return fmt.Errorf("pi: write extension %s: %w", name, err)
		}
		staged.Files = append(staged.Files, path)
		return nil
	}

	if opts.IncludeAgentStatus {
		if err := write(AgentStatusExtensionFile, AgentStatusExtensionSource()); err != nil {
			return nil, err
		}
	}
	if opts.IncludePrefill {
		if err := write(PrefillExtensionFile, PrefillExtensionSource()); err != nil {
			return nil, err
		}
	}
	if opts.IncludeTitlebar {
		if err := write(TitlebarExtensionFile, TitlebarExtensionSource()); err != nil {
			return nil, err
		}
	}
	return staged, nil
}

// AgentStatusExtensionSource renders the self-contained Pi agent-status extension
// reporting subagent and background-command rosters via setStatus.
func AgentStatusExtensionSource() string {
	return strings.Join([]string{
		"// Managed by orcad — do not edit manually.",
		"export default function (pi: any) {",
		"  const SUBAGENTS_KEY = '" + SubagentsStatusKey + "';",
		"  const COMMANDS_KEY = '" + BackgroundCommandsStatusKey + "';",
		"  pi.on('session_start', (_event: any, ctx: any) => {",
		"    try {",
		"      ctx?.ui?.setStatus?.(SUBAGENTS_KEY, JSON.stringify({ subagents: [] }));",
		"      ctx?.ui?.setStatus?.(COMMANDS_KEY, JSON.stringify({ commands: [] }));",
		"    } catch {}",
		"  });",
		"  pi.on('session_shutdown', (_event: any, ctx: any) => {",
		"    try {",
		"      ctx?.ui?.setStatus?.(SUBAGENTS_KEY, '');",
		"      ctx?.ui?.setStatus?.(COMMANDS_KEY, '');",
		"    } catch {}",
		"  });",
		"}",
		"",
	}, "\n")
}

// PrefillExtensionSource renders the Pi prefill extension matching
// upstream/src/main/pi/managed-extensions/prefill-extension-source.ts.
func PrefillExtensionSource() string {
	return strings.Join([]string{
		"// Managed by orcad — do not edit manually.",
		"export default function (pi: any) {",
		"  pi.on('session_start', async (event: any, ctx: any) => {",
		"    if (!process.env.ORCA_PANE_KEY || ctx?.hasUI === false) return;",
		"    if (event?.reason !== 'startup') return;",
		"    const prefill = process.env.ORCA_PI_PREFILL;",
		"    if (!prefill || typeof ctx?.ui?.setEditorText !== 'function') return;",
		"    delete process.env.ORCA_PI_PREFILL;",
		"    try {",
		"      ctx.ui.setEditorText(prefill);",
		"    } catch {}",
		"  });",
		"}",
		"",
	}, "\n")
}

// TitlebarExtensionSource renders the Pi titlebar extension with process-realm
// lifetime ownership cleanup matching titlebar-extension-lifetime-source.ts.
func TitlebarExtensionSource() string {
	return strings.Join([]string{
		"// Managed by orcad — do not edit manually.",
		"export default function (pi: any) {",
		"  const ownersKey = Symbol.for('orca.pi.titlebar.owners');",
		"  const owners: Map<string | undefined, () => void> = (globalThis as any)[ownersKey] ??= new Map();",
		"  const paneKey = process.env.ORCA_PANE_KEY;",
		"  let disposed = false;",
		"  function dispose() {",
		"    disposed = true;",
		"    if (owners.get(paneKey) === dispose) owners.delete(paneKey);",
		"  }",
		"  if (!owners.has(paneKey)) owners.set(paneKey, dispose);",
		"  function claimTitle(event: any) {",
		"    const owner = owners.get(paneKey);",
		"    if (owner === dispose) return;",
		"    if (owner && event?.reason === 'startup') {",
		"      disposed = true;",
		"      return;",
		"    }",
		"    owner?.();",
		"    owners.set(paneKey, dispose);",
		"  }",
		"  function on(name: string, handler: (event: any, ctx: any) => any) {",
		"    pi.on(name, (event: any, ctx: any) => {",
		"      if (name === 'session_start' && !disposed) claimTitle(event);",
		"      if (!disposed) return handler(event, ctx);",
		"    });",
		"  }",
		"  on('session_shutdown', () => dispose());",
		"}",
		"",
	}, "\n")
}
