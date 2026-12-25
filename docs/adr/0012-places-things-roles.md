# ADR-0012: Hierarchical Places, Things, and Roles (Access & Inheritance Model)

- **Status:** Accepted
- **Datum:** 2026-12-25

## Context

GORCA previously stored configuration, credentials, instructions, skills, MCP servers, SSH hosts, and session defaults in flat global settings or ad-hoc per-worktree structures. This created three structural limitations:

1. **No unified inheritance:** Setting an instruction (`AGENTS.md`), skill, MCP server, SSH host (`iks`), secret, or model default at `Global` and overriding or disabling it selectively in one `Project`, `Worktree`, or `Session` required bespoke logic per feature.
2. **No formal agent capability boundary:** Agents running inside a session had no principled, formally verified boundary separating what they may edit (their own session) from what they may only read/use from parent workspaces.
3. **No extensible typed item store:** Adding Markdown documents, notes, or plugin-defined data types required new custom tables and RPC contracts each time.

Inspired by Pi Roam's *Places / Things / Roles* model (`earendil-works/pi`), we introduce a single, slim, formally verified Go core package (`internal/things`) backed by SQLite WAL and verified by a 13th Lean 4 specification (`formal/PlacesThingsRoles.lean`).

## Decision

1. **Places (Acyclic Workspace Tree):** Every place has a unique `id`, optional `parentId` rooted at `Global` (`id = 0`), a `kind` (`global | project | worktree | session | custom`), and a `private` flag that stops role inheritance from ancestor places. Moving a place into itself or any descendant is strictly rejected (`cycleDetected`).
2. **Things (Typed Items in a Place):** Every managed resource or configuration item is a typed `Thing` living in a `Place` (`instructions`, `skill`, `mcp_server`, `ssh_host`, `provider_account`, `secret`, `session_defaults`, `document`, `plugin_thing`). Configuration things inherit down the place tree and support non-destructive local **Override here** and **Disable here** switches without mutating parent things.
3. **Roles & Ticks (Zero-Leak Access Control):**
   - Ordered role lattice: `none < viewer < participant < editor < admin`.
   - Principals: `owner`, `person`, `group`, `device`, and `sessionAgent(sessionPlaceId)`.
   - **Thing-Rung Cap:** When a non-owner accesses a thing inherited from a strict ancestor place, their inherited role on that thing is capped at `participant` (preventing downward places from mutating parent things), while their local `editor`/`admin` role at the viewing place grants local `hide`/`override` ticks.
   - **Session-Agent Ceiling:** Agents belonging to session `s` automatically hold `editor` on `s`, at most `participant` on strict ancestors of `s` (respecting `private` fences), and `none` on unrelated branches.
   - **Uniform Refusal:** Every mutation checks caller authorization first; unauthorized callers receive `accessDenied` without learning whether the target exists.
4. **Formal Verification & Differential Fuzzing:** `formal/PlacesThingsRoles.lean` proves tree acyclicity, root immutability, `private` boundary isolation, `thing-rung` participant cap, session-agent write exclusion on parent things, uniform refusal, and non-destructive `disableHere` with `0 sorry` and `0 axiom`, fuzz-tested against Go via `//go:build leanoracle`.
5. **100% Protocol v3 Compatibility:** `internal/things` runs additively alongside existing GORCA subsystems, auto-projecting `Global`, `Projects`, `Worktrees`, `Sessions`, `SSH hosts`, `Skills`, `MCP servers`, and `Accounts`, while exposing clean `places.*`, `things.*`, and `roles.*` RPCs, `orca` CLI commands, and a Web UI panel.

## Consequences

- One formally verified authorization and inheritance engine governs all 4 resource families (Skills/MCP/Instructions, SSH/Accounts/Secrets, Session Defaults/Agent Boundaries, Documents/Plugin Things).
- Production binaries (`orcad`, `orca`, `orca-desktop`) remain 100% pure Go (`CGO_ENABLED=0`) with zero Node/Bun runtime overhead.
