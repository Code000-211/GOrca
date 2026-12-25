---
name: orca-places-things
description: >-
  Manage GORCA's Lean-verified Places, Things, and Roles hierarchy via the `orca` CLI
  (`orca places`, `orca things`, `orca roles`). Use when inspecting inherited project/worktree
  context, reading or writing local session documents/runbooks, creating local overrides
  (`things override`) or disabling inherited skills/MCP/defaults locally (`things disable`),
  syncing GORCA resources (`places sync`), or checking session-agent permission boundaries
  (`roles check`).
---

# Orca Places, Things & Roles

GORCA organizes workspace context into a hierarchical tree of **Places** containing typed **Things**, governed by a Lean-4-verified **Roles & Capability Ticks** model.

## Resolve the CLI executable

Choose the CLI executable once and reuse it with `--json`:

1. If `$ORCA_CLI_COMMAND` is set, use it.
2. Otherwise, if `/root/orca-go/bin/orca` exists on this host, use `/root/orca-go/bin/orca`.
3. Otherwise, use `orca` (when inside an Orca-managed terminal).

When targeting the live daemon on this machine, pass `--data-root "$ORCA_DATA_ROOT"` if set (or `--data-root /root/.local/share/gorca-live` when connecting to the live host daemon outside a managed terminal).

## Place Hierarchy & Inheritance

```text
Global (place:global)
 └─ Project (place:project:<repoId>)
     └─ Worktree (place:worktree:<worktreeId>)
         └─ Session (place:session:<sessionId>)
```

- **Inheritable Thing kinds** flow down from parent Places to child Places:
  `instructions`, `skill`, `mcpServer`, `sshHost`, `providerAccount`, `secret`, `sessionDefaults`, `pluginThing`
- **Local-only Thing kind**: `document` (stays in its own Place and does not inherit downward).
- **Private Places** (`--private true`) form a hard boundary: ancestor role grants and inherited Things do not leak across a Private Place.

## Core Workflow Commands

### 1. Discover Places and resolve effective context
```bash
ORCA --json places tree
ORCA --json places sync
ORCA --json things resolve --place place:worktree:<id>
ORCA --json things resolve --place place:session:<id> --kind instructions
```

### 2. Store local notes, runbooks, or session instructions
```bash
ORCA --json things create \
  --place place:session:<id> \
  --kind document \
  --name "Investigation Notes" \
  --markdown "# Findings\n- Root cause verified..."
```

### 3. Override or disable an inherited Thing locally (NEVER mutate Global/Parent!)
Instead of modifying a Global or Project Thing directly, apply a non-destructive local override or disable switch in your Worktree or Session:

```bash
# Override a field locally (e.g. model or env) while keeping the Global Thing untouched
ORCA --json things override \
  --id thing:defaults:global \
  --place place:session:<id> \
  --payload '{"model":"claude-opus-4"}'

# Remove your local override later
ORCA --json things clear-override --id thing:defaults:global --place place:session:<id>

# Disable an inherited Skill/MCP/Thing for this Place only
ORCA --json things disable --id thing:skill:<name> --place place:session:<id>
ORCA --json things enable  --id thing:skill:<name> --place place:session:<id>
```

### 4. Inspect Roles and verify Agent Boundaries
A **Session Agent** running in `place:session:<id>` has:
- `Editor` inside its own Session (`read`, `use`, `write`, `hide`)
- Capped at `Participant` + local `hide` on ancestor Things (`read`, `use`, `hide` allowed; `write` & `admin` strictly denied!)
- `None` on sibling Sessions, unrelated Projects, or across `Private` boundaries.

```bash
ORCA --json roles list --place place:global
ORCA --json roles check \
  --place place:session:<id> \
  --thing thing:defaults:global \
  --caller-agent place:session:<id>
```

## Rules of Thumb
- Always check `things resolve` before guessing project instructions, SSH hosts, MCP servers, or defaults.
- Never overwrite or delete Global/Project Things on behalf of a single task — use `things override` or `things disable` scoped to your Worktree or Session.
- Store ephemeral scratchpads and runbooks as `--kind document` in your current Place so they stay tidy and do not pollute descendant Places.
