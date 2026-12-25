---
name: orca-places-things
description: >-
  Manage GORCA's Lean-verified Places, Things, Roles hierarchy AND live UI Widgets via the
  `orca` CLI (`orca places`, `orca things`, `orca roles`, `orca widget`). Use when inspecting
  inherited project/worktree context, reading or writing local session documents/runbooks,
  creating local overrides (`things override`) or disabling inherited skills/MCP/defaults
  locally (`things disable`), syncing GORCA resources (`places sync`), checking session-agent
  permission boundaries (`roles check`), or creating/updating live UI widgets directly inside
  Orca (e.g. "put a calendar in the top-right", dashboards, timers, checklists, status panels).
---

# Orca Places, Things, Roles & Live UI Widgets

GORCA organizes workspace context into a hierarchical tree of **Places** containing typed **Things**, governed by a Lean-4-verified **Roles & Capability Ticks** model — and renders `widget` Things **live inside Orca's UI without rebuild or restart**.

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

## Live UI Widgets (`orca widget`)

When the user asks to add a live UI widget to Orca (for example: *"mach mir oben rechts einen Kalender"*, *"add a Pomodoro timer bottom-right"*, *"put a deploy checklist panel in this project"*), create a self-contained HTML/CSS/JS widget and publish it with `orca widget create`. It appears **immediately** in Orca over WebSocket (`things.subscribe`) with zero rebuild or restart.

### Available Slots
- `top-right` (default — e.g. *"oben rechts"*)
- `top-left` (*"oben links"*)
- `bottom-right` (*"unten rechts"*)
- `bottom-left` (*"unten links"*)
- `panel` (tall docked drawer on the right for larger dashboards/boards)

### Create or update a live Widget (idempotent upsert)
```bash
# Write a clean self-contained HTML widget (uses injected Orca dark/light CSS variables & window.orcaWidget bridge)
cat <<'EOF' > /tmp/calendar-widget.html
<div style="padding:12px">
  <h3 style="margin:0 0 8px">Kalender</h3>
  <div id="events"></div>
  <button id="add">+ Termin</button>
</div>
<script>
  async function render() {
    const state = await window.orcaWidget.getState();
    const events = Array.isArray(state.events) ? state.events : [];
    document.getElementById('events').innerHTML =
      events.map(e => `<div>${e.date}: ${e.title}</div>`).join('') || '<div style="color:var(--orca-muted)">Keine Termine</div>';
    window.orcaWidget.setBadge(events.length ? String(events.length) : '');
  }
  window.orcaWidget.onStateChange(render);
  document.getElementById('add').onclick = async () => {
    const state = await window.orcaWidget.getState();
    const events = Array.isArray(state.events) ? state.events : [];
    events.push({ date: new Date().toISOString().slice(0, 10), title: 'Neuer Termin' });
    await window.orcaWidget.setState({ ...state, events });
    render();
  };
  render();
</script>
EOF

ORCA --json widget create \
  --id calendar \
  --name "Kalender" \
  --slot top-right \
  --icon "📅" \
  --width 340 \
  --height 400 \
  --default-open true \
  --place place:global \
  --html-file /tmp/calendar-widget.html
```

Re-running `orca widget create --id calendar ...` updates the existing widget **live in place**.

### `window.orcaWidget` Bridge API (injected into every widget iframe)
- `await window.orcaWidget.getState()` → loads persistent JSON state from SQLite (`thing:widget-data:<widgetId>`).
- `await window.orcaWidget.setState(obj)` → persists JSON state to SQLite so it survives reloads and can be read/edited by agents.
- `window.orcaWidget.onStateChange((state) => ...)` → live callback when an agent updates the widget state via CLI.
- `await window.orcaWidget.setBadge(text)` → updates the badge pill on the widget launcher chip in Orca.
- `await window.orcaWidget.listThings(kind?)` → reads non-secret Things in the current Place.
- Injected theme CSS variables matching Orca's live dark/light mode:
  `--orca-bg`, `--orca-surface`, `--orca-surface-hover`, `--orca-border`, `--orca-fg`, `--orca-muted`, `--orca-accent`, `--orca-accent-fg`, `--orca-danger`, `--orca-radius`.

### Read/Write Widget Data from the Agent & Manage Widgets
```bash
# List active widgets in Global or a specific Worktree/Project
ORCA --json widget list --place place:global

# Read or update a widget's persistent state (live-pushed into the open widget!)
ORCA --json widget state get --id calendar
ORCA --json widget state set --id calendar --data '{"events":[{"date":"2026-12-26","title":"Team Sync 14:00"}]}'

# Remove a widget
ORCA --json widget remove --id calendar
```

## Core Places / Things / Roles Commands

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
```bash
ORCA --json things override \
  --id thing:defaults:global \
  --place place:session:<id> \
  --payload '{"model":"claude-opus-4"}'

ORCA --json things clear-override --id thing:defaults:global --place place:session:<id>
ORCA --json things disable --id thing:skill:<name> --place place:session:<id>
ORCA --json things enable  --id thing:skill:<name> --place place:session:<id>
```

### 4. Inspect Roles and verify Agent Boundaries
```bash
ORCA --json roles list --place place:global
ORCA --json roles check \
  --place place:session:<id> \
  --thing thing:defaults:global \
  --caller-agent place:session:<id>
```

## Rules of Thumb
- Always use `--orca-bg`, `--orca-surface`, `--orca-border`, `--orca-fg`, `--orca-muted`, `--orca-accent` in widgets so they look native to Orca in both dark and light themes.
- Store interactive widget data via `window.orcaWidget.setState(...)` (never only `localStorage`), so both the user in the UI and any agent via `orca widget state get/set` share one live SQLite-backed source of truth.
- Never load untrusted external CDN scripts inside widgets — write clean vanilla HTML/CSS/JS so widgets work offline and instantaneously.
- Scope project-specific widgets to `--place place:project:<repoId>` and personal workspace-wide widgets (like a Calendar or Clock) to `--place place:global`.
