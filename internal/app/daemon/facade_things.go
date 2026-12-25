package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/runtime/skills"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/things"
)

const placesThingsRolesSettingKey = "places.things.roles.v1"

// Things returns the daemon's Places/Things/Roles manager (nil if stopped).
func (d *Daemon) Things() *things.Manager {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.thingsMgr
}

type thingsStoreAdapter struct {
	d *Daemon
}

func newThingsStoreAdapter(d *Daemon) *thingsStoreAdapter {
	return &thingsStoreAdapter{d: d}
}

func (a *thingsStoreAdapter) Load(ctx context.Context) ([]byte, error) {
	st := a.d.getStore()
	if st == nil {
		return nil, nil
	}
	rec, ok, err := st.GetSetting(ctx, placesThingsRolesSettingKey)
	if err != nil || !ok || strings.TrimSpace(rec.ValueJSON) == "" {
		return nil, err
	}
	return []byte(rec.ValueJSON), nil
}

func (a *thingsStoreAdapter) Save(_ context.Context, data []byte) error {
	st := a.d.getStore()
	if st == nil {
		return nil
	}
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return st.SetSetting(wctx, placesThingsRolesSettingKey, string(data))
}

func mapThingsError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, things.ErrAccessDenied):
		// Never return code "unauthorized" here: Orca Web treats "unauthorized" as a
		// revoked device pairing token and disconnects the browser session!
		return contracts.NewCodedError("access_denied", err.Error(), nil, things.ErrAccessDenied)
	case errors.Is(err, things.ErrPlaceNotFound),
		errors.Is(err, things.ErrParentNotFound),
		errors.Is(err, things.ErrThingNotFound):
		return fmt.Errorf("%w: %v", contracts.ErrInvalidState, err)
	case errors.Is(err, things.ErrDuplicatePlaceID),
		errors.Is(err, things.ErrDuplicateThingID),
		errors.Is(err, things.ErrRootImmutable),
		errors.Is(err, things.ErrCycleDetected),
		errors.Is(err, things.ErrInvalidPlaceID):
		return fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
	default:
		return err
	}
}

type rpcCallerParam struct {
	Kind           string `json:"kind,omitempty"`
	PersonID       string `json:"personId,omitempty"`
	SessionPlaceID string `json:"sessionPlaceId,omitempty"`
}

func decodeCaller(p *rpcCallerParam) things.Caller {
	if p == nil || strings.TrimSpace(p.Kind) == "" {
		return things.OwnerCaller()
	}
	switch things.PrincipalKind(strings.TrimSpace(p.Kind)) {
	case things.PrincipalOwner:
		return things.OwnerCaller()
	case things.PrincipalPerson:
		return things.PersonCaller(p.PersonID)
	case things.PrincipalSessionAgent:
		return things.SessionAgentCaller(p.SessionPlaceID)
	default:
		return things.Caller{Kind: things.PrincipalKind(strings.TrimSpace(p.Kind))}
	}
}

// ProjectPlaceID returns the deterministic Place ID for a GORCA repository.
func ProjectPlaceID(repoID string) string { return "place:project:" + strings.TrimSpace(repoID) }

// WorktreePlaceID returns the deterministic Place ID for a GORCA worktree.
func WorktreePlaceID(worktreeID string) string {
	return "place:worktree:" + strings.TrimSpace(worktreeID)
}

// SessionPlaceID returns the deterministic Place ID for a GORCA agent/terminal session.
func SessionPlaceID(sessionID string) string {
	return "place:session:" + strings.TrimSpace(sessionID)
}

// syncProjectedPlacesAndThings idempotently projects GORCA's live resources
// (Repos -> Projects, Worktrees -> Worktrees, SSH Hosts, MCP Servers, Skills,
// Provider Accounts, Session Defaults, and AGENTS.md instructions) into the
// Places/Things/Roles hierarchy without clobbering user Overrides or DisabledInPlaces.
func (d *Daemon) syncProjectedPlacesAndThings(ctx context.Context) map[string]int {
	mgr := d.Things()
	counts := map[string]int{"places": 0, "things": 0}
	if mgr == nil {
		return counts
	}

	// 1. Project Global Session Defaults (if not yet present, seed clean default).
	if _, err := mgr.GetThing(things.OwnerCaller(), "thing:defaults:global", things.GlobalPlaceID); err != nil {
		defaultAgent := "codex"
		defaultModel := ""
		if d.store != nil {
			if rec, ok, err := d.store.GetSetting(ctx, "settings.defaultAgent"); err == nil && ok {
				var s string
				if json.Unmarshal([]byte(rec.ValueJSON), &s) == nil && strings.TrimSpace(s) != "" {
					defaultAgent = strings.TrimSpace(s)
				}
			}
		}
		if _, err := mgr.UpsertProjectedThing(ctx, things.CreateThingInput{
			ID:          "thing:defaults:global",
			PlaceID:     things.GlobalPlaceID,
			Kind:        things.KindSessionDefaults,
			Name:        "Global Session Defaults",
			Description: "Default agent, model, and permission mode inherited by all Projects, Worktrees, and Sessions.",
			Payload: map[string]any{
				"agent":          defaultAgent,
				"model":          defaultModel,
				"permissionMode": "ask",
			},
			SourceRef: "gorca:settings:defaults",
		}); err == nil {
			counts["things"]++
		}
	}

	// 2. Project SSH Hosts (including iks) into Global.
	if d.store != nil {
		sshMap, err := loadExtJSON(ctx, d, extKeySSHTargets, map[string]sshTargetRecord{})
		if err == nil {
			for id, rec := range sshMap {
				label := strings.TrimSpace(rec.Label)
				if label == "" {
					label = id
				}
				if _, err := mgr.UpsertProjectedThing(ctx, things.CreateThingInput{
					ID:          "thing:ssh:" + id,
					PlaceID:     things.GlobalPlaceID,
					Kind:        things.KindSSHHost,
					Name:        label,
					Description: fmt.Sprintf("SSH Host %s@%s:%d", rec.Username, rec.Host, max(rec.Port, 22)),
					Payload: map[string]any{
						"targetId": id,
						"label":    label,
						"host":     rec.Host,
						"port":     max(rec.Port, 22),
						"username": rec.Username,
					},
					SourceRef: "gorca:ssh:" + id,
				}); err == nil {
					counts["things"]++
				}
			}
		}

		// 3. Project MCP Servers into Global.
		mcpMap, err := loadExtJSON(ctx, d, extKeyMCPServers, map[string]any{})
		if err == nil {
			for id, rawCfg := range mcpMap {
				payload := map[string]any{"serverId": id}
				if m, ok := rawCfg.(map[string]any); ok {
					for k, v := range m {
						payload[k] = v
					}
				}
				name := id
				if s, ok := payload["name"].(string); ok && strings.TrimSpace(s) != "" {
					name = strings.TrimSpace(s)
				}
				if _, err := mgr.UpsertProjectedThing(ctx, things.CreateThingInput{
					ID:          "thing:mcp:" + id,
					PlaceID:     things.GlobalPlaceID,
					Kind:        things.KindMCPServer,
					Name:        name,
					Description: "Managed MCP server configuration",
					Payload:     payload,
					SourceRef:   "gorca:mcp:" + id,
				}); err == nil {
					counts["things"]++
				}
			}
		}

		// 4. Project Managed & Local/Agent-Home Skills into Global.
		skillsMap, err := loadExtJSON(ctx, d, extKeySkillsManaged, map[string]any{})
		if err == nil {
			for id, rawSkill := range skillsMap {
				payload := map[string]any{"skillId": id}
				if m, ok := rawSkill.(map[string]any); ok {
					for k, v := range m {
						payload[k] = v
					}
				}
				name := id
				if s, ok := payload["name"].(string); ok && strings.TrimSpace(s) != "" {
					name = strings.TrimSpace(s)
				}
				if _, err := mgr.UpsertProjectedThing(ctx, things.CreateThingInput{
					ID:          "thing:skill:" + id,
					PlaceID:     things.GlobalPlaceID,
					Kind:        things.KindSkill,
					Name:        name,
					Description: "Installed Agent Skill",
					Payload:     payload,
					SourceRef:   "gorca:skill:" + id,
				}); err == nil {
					counts["things"]++
				}
			}
		}
		scanRoots := append([]string{filepath.Join(d.cfg.DataRoot, "skills")}, agentSkillTargetRoots()...)
		if localSkills, derr := skills.DiscoverLocal(scanRoots); derr == nil {
			seenSkill := make(map[string]struct{}, len(localSkills))
			for _, rec := range localSkills {
				sname := strings.TrimSpace(rec.Metadata.Name)
				if sname == "" {
					continue
				}
				if _, dup := seenSkill[sname]; dup {
					continue
				}
				seenSkill[sname] = struct{}{}
				desc := strings.TrimSpace(rec.Metadata.Description)
				if desc == "" {
					desc = "Discovered Agent Skill"
				}
				if _, err := mgr.UpsertProjectedThing(ctx, things.CreateThingInput{
					ID:          "thing:skill:" + sname,
					PlaceID:     things.GlobalPlaceID,
					Kind:        things.KindSkill,
					Name:        sname,
					Description: desc,
					Payload: map[string]any{
						"skillId":  sname,
						"path":     rec.Path,
						"rootDir":  rec.RootDir,
						"digest":   rec.Digest,
						"source":   rec.Source,
					},
					SourceRef: "file://" + filepath.Join(rec.Path, skills.SkillFilename),
				}); err == nil {
					counts["things"]++
				}
			}
		}
	}

	// 5. Project Provider Accounts (metadata only — never secrets!) into Global.
	if d.accounts != nil {
		for _, prov := range auth.AllAccountProviders() {
			accs, err := d.accounts.List(prov)
			if err != nil {
				continue
			}
			for _, acc := range accs {
				label := strings.TrimSpace(acc.DisplayName)
				if label == "" {
					label = strings.TrimSpace(acc.Email)
				}
				if label == "" {
					label = acc.ID
				}
				if _, err := mgr.UpsertProjectedThing(ctx, things.CreateThingInput{
					ID:          fmt.Sprintf("thing:account:%s:%s", prov, acc.ID),
					PlaceID:     things.GlobalPlaceID,
					Kind:        things.KindProviderAccount,
					Name:        fmt.Sprintf("%s (%s)", label, prov),
					Description: fmt.Sprintf("Model provider account (%s)", prov),
					Payload: map[string]any{
						"provider":  string(prov),
						"accountId": acc.ID,
						"label":     label,
						"email":     acc.Email,
					},
					SourceRef: fmt.Sprintf("gorca:account:%s:%s", prov, acc.ID),
				}); err == nil {
					counts["things"]++
				}
			}
		}
	}

	// 6. Project Repos -> Project Places & Worktrees -> Worktree Places (+ local AGENTS.md / CLAUDE.md).
	if d.store != nil {
		repos, err := d.store.ListRepos(ctx)
		if err == nil {
			for _, repo := range repos {
				pid := ProjectPlaceID(repo.ID)
				name := strings.TrimSpace(repo.Name)
				if name == "" {
					name = filepath.Base(repo.Path)
				}
				if _, err := mgr.UpsertProjectedPlace(ctx, things.CreatePlaceInput{
					ID:          pid,
					ParentID:    things.GlobalPlaceID,
					Kind:        things.PlaceProject,
					Name:        name,
					Description: repo.Path,
					SourceRef:   "gorca:repo:" + repo.ID,
				}); err == nil {
					counts["places"]++
				}
				d.projectAgentsMarkdown(ctx, mgr, pid, repo.Path, "repo:"+repo.ID, counts)
			}
		}
		wts, err := d.store.ListWorktrees(ctx, "")
		if err == nil {
			for _, wt := range wts {
				parentID := things.GlobalPlaceID
				if wt.RepoID != "" {
					if _, err := mgr.GetPlace(things.OwnerCaller(), ProjectPlaceID(wt.RepoID)); err == nil {
						parentID = ProjectPlaceID(wt.RepoID)
					}
				}
				wid := WorktreePlaceID(wt.ID)
				name := strings.TrimSpace(wt.Branch)
				if name == "" {
					name = filepath.Base(wt.Path)
				}
				if _, err := mgr.UpsertProjectedPlace(ctx, things.CreatePlaceInput{
					ID:          wid,
					ParentID:    parentID,
					Kind:        things.PlaceWorktree,
					Name:        name,
					Description: wt.Path,
					SourceRef:   "gorca:worktree:" + wt.ID,
				}); err == nil {
					counts["places"]++
				}
				d.projectAgentsMarkdown(ctx, mgr, wid, wt.Path, "worktree:"+wt.ID, counts)
			}
		}
	}

	return counts
}

func (d *Daemon) projectAgentsMarkdown(ctx context.Context, mgr *things.Manager, placeID, dirPath, scopeKey string, counts map[string]int) {
	if strings.TrimSpace(dirPath) == "" {
		return
	}
	for _, fname := range []string{"AGENTS.md", "CLAUDE.md"} {
		full := filepath.Join(dirPath, fname)
		raw, err := os.ReadFile(full)
		if err != nil {
			continue
		}
		content := string(raw)
		if len(content) > 64*1024 {
			content = content[:64*1024] + "\n...[truncated]"
		}
		if _, err := mgr.UpsertProjectedThing(ctx, things.CreateThingInput{
			ID:          fmt.Sprintf("thing:instructions:%s:%s", scopeKey, strings.ToLower(fname)),
			PlaceID:     placeID,
			Kind:        things.KindInstructions,
			Name:        fname,
			Description: fmt.Sprintf("Project instructions loaded from %s", full),
			Payload: map[string]any{
				"path":     full,
				"filename": fname,
				"markdown": content,
			},
			SourceRef: "file://" + full,
		}); err == nil {
			counts["things"]++
		}
	}
}

// ResolveSessionThings ensures a Session Place exists under worktreeID (or Global)
// and resolves all effective Things visible to the session's agent under the
// Lean-verified SessionAgent boundary (Editor inside session, max Participant above).
func (d *Daemon) ResolveSessionThings(ctx context.Context, sessionID, worktreeID string) ([]things.ResolvedThing, error) {
	mgr := d.Things()
	if mgr == nil {
		return nil, fmt.Errorf("places/things/roles manager unavailable")
	}
	parentID := things.GlobalPlaceID
	if strings.TrimSpace(worktreeID) != "" {
		wid := WorktreePlaceID(worktreeID)
		if _, err := mgr.GetPlace(things.OwnerCaller(), wid); err == nil {
			parentID = wid
		}
	}
	sid := SessionPlaceID(sessionID)
	if _, err := mgr.UpsertProjectedPlace(ctx, things.CreatePlaceInput{
		ID:        sid,
		ParentID:  parentID,
		Kind:      things.PlaceSession,
		Name:      "Session " + sessionID,
		SourceRef: "gorca:session:" + sessionID,
	}); err != nil {
		return nil, err
	}
	return mgr.Resolve(things.SessionAgentCaller(sid), sid, things.ResolveOptions{})
}

func (d *Daemon) emitPlacesEvent(topic string, payload map[string]any) {
	if ev := d.getEvents(); ev != nil {
		ev.Publish(topic, payload)
	}
}

func (d *Daemon) registerPlacesThingsRolesFacades(r *rpc.Router) {
	// --- places.* ---
	r.Register("places.list", func(_ context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			Caller *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		mgr := d.Things()
		if mgr == nil {
			return map[string]any{"places": []things.PlaceRecord{}}, nil
		}
		return map[string]any{"places": mgr.ListPlaces(decodeCaller(p.Caller))}, nil
	})

	r.Register("places.tree", func(_ context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			Caller *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		mgr := d.Things()
		if mgr == nil {
			return map[string]any{"tree": []*things.PlaceTreeNode{}}, nil
		}
		return map[string]any{"tree": mgr.PlaceTree(decodeCaller(p.Caller))}, nil
	})

	r.Register("places.get", func(_ context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID     string          `json:"id"`
			Caller *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().GetPlace(decodeCaller(p.Caller), p.ID)
		if err != nil {
			return nil, mapThingsError(err)
		}
		return map[string]any{"place": rec}, nil
	})

	r.Register("places.create", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID          string          `json:"id,omitempty"`
			ParentID    string          `json:"parentId,omitempty"`
			Kind        string          `json:"kind,omitempty"`
			Name        string          `json:"name"`
			Description string          `json:"description,omitempty"`
			IsPrivate   bool            `json:"isPrivate,omitempty"`
			Caller      *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().CreatePlace(ctx, decodeCaller(p.Caller), things.CreatePlaceInput{
			ID:          p.ID,
			ParentID:    p.ParentID,
			Kind:        things.PlaceKind(p.Kind),
			Name:        p.Name,
			Description: p.Description,
			IsPrivate:   p.IsPrivate,
		})
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("places.changed", map[string]any{"action": "created", "placeId": rec.ID})
		return map[string]any{"place": rec}, nil
	})

	r.Register("places.update", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID          string          `json:"id"`
			Name        *string         `json:"name,omitempty"`
			Description *string         `json:"description,omitempty"`
			IsPrivate   *bool           `json:"isPrivate,omitempty"`
			Caller      *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().UpdatePlace(ctx, decodeCaller(p.Caller), p.ID, p.Name, p.Description, p.IsPrivate)
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("places.changed", map[string]any{"action": "updated", "placeId": rec.ID})
		return map[string]any{"place": rec}, nil
	})

	r.Register("places.move", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID          string          `json:"id"`
			NewParentID string          `json:"newParentId"`
			Caller      *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().MovePlace(ctx, decodeCaller(p.Caller), p.ID, p.NewParentID)
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("places.changed", map[string]any{"action": "moved", "placeId": rec.ID, "parentId": rec.ParentID})
		return map[string]any{"place": rec}, nil
	})

	r.Register("places.delete", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID     string          `json:"id"`
			Caller *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		if err := d.Things().DeletePlace(ctx, decodeCaller(p.Caller), p.ID); err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("places.changed", map[string]any{"action": "deleted", "placeId": p.ID})
		return map[string]any{"ok": true}, nil
	})

	r.Register("places.sync", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		counts := d.syncProjectedPlacesAndThings(ctx)
		d.emitPlacesEvent("places.changed", map[string]any{"action": "synced", "counts": counts})
		return map[string]any{"ok": true, "synced": counts}, nil
	})

	// --- things.* ---
	r.Register("things.list", func(_ context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			PlaceID         string          `json:"placeId,omitempty"`
			Kind            string          `json:"kind,omitempty"`
			IncludeDisabled bool            `json:"includeDisabled,omitempty"`
			LocalOnly       bool            `json:"localOnly,omitempty"`
			Caller          *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		items, err := d.Things().Resolve(decodeCaller(p.Caller), p.PlaceID, things.ResolveOptions{
			Kind:            things.ThingKind(p.Kind),
			IncludeDisabled: p.IncludeDisabled,
			LocalOnly:       p.LocalOnly,
		})
		if err != nil {
			return nil, mapThingsError(err)
		}
		return map[string]any{"things": items}, nil
	})

	r.Register("things.resolve", func(_ context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			PlaceID         string          `json:"placeId,omitempty"`
			Kind            string          `json:"kind,omitempty"`
			IncludeDisabled bool            `json:"includeDisabled,omitempty"`
			LocalOnly       bool            `json:"localOnly,omitempty"`
			Caller          *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		items, err := d.Things().Resolve(decodeCaller(p.Caller), p.PlaceID, things.ResolveOptions{
			Kind:            things.ThingKind(p.Kind),
			IncludeDisabled: p.IncludeDisabled,
			LocalOnly:       p.LocalOnly,
		})
		if err != nil {
			return nil, mapThingsError(err)
		}
		return map[string]any{"placeId": p.PlaceID, "things": items}, nil
	})

	r.Register("things.get", func(_ context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID          string          `json:"id"`
			ViewPlaceID string          `json:"viewPlaceId,omitempty"`
			Caller      *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().GetThing(decodeCaller(p.Caller), p.ID, p.ViewPlaceID)
		if err != nil {
			return nil, mapThingsError(err)
		}
		return map[string]any{"thing": rec}, nil
	})

	r.Register("things.create", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID          string          `json:"id,omitempty"`
			PlaceID     string          `json:"placeId,omitempty"`
			Kind        string          `json:"kind"`
			Name        string          `json:"name"`
			Description string          `json:"description,omitempty"`
			Payload     map[string]any  `json:"payload,omitempty"`
			Caller      *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		kind := things.ThingKind(strings.TrimSpace(p.Kind))
		payload := p.Payload
		if strings.EqualFold(string(kind), "widget") {
			kind = things.KindPluginThing
			if payload == nil {
				payload = map[string]any{}
			}
			if _, ok := payload["type"]; !ok {
				payload["type"] = "widget"
			}
		}
		rec, err := d.Things().CreateThing(ctx, decodeCaller(p.Caller), things.CreateThingInput{
			ID:          p.ID,
			PlaceID:     p.PlaceID,
			Kind:        kind,
			Name:        p.Name,
			Description: p.Description,
			Payload:     payload,
		})
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("things.changed", map[string]any{"action": "created", "thingId": rec.ID, "placeId": rec.PlaceID})
		return map[string]any{"thing": rec}, nil
	})

	r.Register("things.update", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID          string          `json:"id"`
			ViewPlaceID string          `json:"viewPlaceId,omitempty"`
			Name        *string         `json:"name,omitempty"`
			Description *string         `json:"description,omitempty"`
			Payload     map[string]any  `json:"payload,omitempty"`
			Caller      *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().UpdateThing(ctx, decodeCaller(p.Caller), p.ID, p.ViewPlaceID, p.Name, p.Description, p.Payload)
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("things.changed", map[string]any{"action": "updated", "thingId": rec.ID, "placeId": rec.PlaceID})
		return map[string]any{"thing": rec}, nil
	})

	r.Register("things.move", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID            string          `json:"id"`
			TargetPlaceID string          `json:"targetPlaceId"`
			Caller        *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().MoveThing(ctx, decodeCaller(p.Caller), p.ID, p.TargetPlaceID)
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("things.changed", map[string]any{"action": "moved", "thingId": rec.ID, "placeId": rec.PlaceID})
		return map[string]any{"thing": rec}, nil
	})

	r.Register("things.delete", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID     string          `json:"id"`
			Caller *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		if err := d.Things().DeleteThing(ctx, decodeCaller(p.Caller), p.ID); err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("things.changed", map[string]any{"action": "deleted", "thingId": p.ID})
		return map[string]any{"ok": true}, nil
	})

	r.Register("things.overrideHere", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID      string          `json:"id"`
			PlaceID string          `json:"placeId"`
			Payload map[string]any  `json:"payload"`
			Caller  *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		if p.Payload == nil {
			p.Payload = map[string]any{}
		}
		rec, err := d.Things().OverrideThingHere(ctx, decodeCaller(p.Caller), p.ID, p.PlaceID, p.Payload)
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("things.changed", map[string]any{"action": "overridden", "thingId": rec.ID, "placeId": p.PlaceID})
		return map[string]any{"thing": rec}, nil
	})

	r.Register("things.clearOverrideHere", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID      string          `json:"id"`
			PlaceID string          `json:"placeId"`
			Caller  *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().ClearOverrideHere(ctx, decodeCaller(p.Caller), p.ID, p.PlaceID)
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("things.changed", map[string]any{"action": "overrideCleared", "thingId": rec.ID, "placeId": p.PlaceID})
		return map[string]any{"thing": rec}, nil
	})

	r.Register("things.disableHere", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID      string          `json:"id"`
			PlaceID string          `json:"placeId"`
			Caller  *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().SetThingDisabledInPlace(ctx, decodeCaller(p.Caller), p.ID, p.PlaceID, true)
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("things.changed", map[string]any{"action": "disabled", "thingId": rec.ID, "placeId": p.PlaceID})
		return map[string]any{"thing": rec}, nil
	})

	r.Register("things.enableHere", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			ID      string          `json:"id"`
			PlaceID string          `json:"placeId"`
			Caller  *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		rec, err := d.Things().SetThingDisabledInPlace(ctx, decodeCaller(p.Caller), p.ID, p.PlaceID, false)
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("things.changed", map[string]any{"action": "enabled", "thingId": rec.ID, "placeId": p.PlaceID})
		return map[string]any{"thing": rec}, nil
	})

	r.Register("things.subscribe", func(_ context.Context, call rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			PlaceID         string          `json:"placeId,omitempty"`
			Kind            string          `json:"kind,omitempty"`
			IncludeDisabled bool            `json:"includeDisabled,omitempty"`
			LocalOnly       bool            `json:"localOnly,omitempty"`
			Caller          *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		caller := decodeCaller(p.Caller)
		placeID := strings.TrimSpace(p.PlaceID)
		if placeID == "" {
			placeID = things.GlobalPlaceID
		}
		kind := things.ThingKind(strings.TrimSpace(p.Kind))
		if strings.EqualFold(string(kind), "widget") {
			kind = things.KindPluginThing
		}
		resolveOpts := things.ResolveOptions{
			Kind:            kind,
			IncludeDisabled: p.IncludeDisabled,
			LocalOnly:       p.LocalOnly,
		}
		resolveSafe := func() []things.ResolvedThing {
			items, err := d.Things().Resolve(caller, placeID, resolveOpts)
			if err != nil && placeID != things.GlobalPlaceID {
				items, _ = d.Things().Resolve(caller, things.GlobalPlaceID, resolveOpts)
			}
			if items == nil {
				return []things.ResolvedThing{}
			}
			return items
		}
		initial := resolveSafe()
		if evBus := d.getEvents(); call.Emit != nil && evBus != nil {
			evCh, unsub := evBus.Subscribe(64)
			liveCtx := d.LiveContext()
			emit := call.Emit
			go func() {
				defer unsub()
				for {
					select {
					case <-liveCtx.Done():
						return
					case ev, ok := <-evCh:
						if !ok {
							return
						}
						if ev.Topic != "things.changed" && ev.Topic != "places.changed" {
							continue
						}
						frame := map[string]any{
							"type":    "snapshot",
							"placeId": placeID,
							"things":  resolveSafe(),
							"event":   ev.Topic,
						}
						if !emit(frame) {
							return
						}
					}
				}
			}()
		}
		return map[string]any{
			"type":    "snapshot",
			"placeId": placeID,
			"things":  initial,
		}, nil
	})

	// --- roles.* ---
	r.Register("roles.list", func(_ context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			PlaceID string          `json:"placeId,omitempty"`
			ThingID string          `json:"thingId,omitempty"`
			Caller  *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		pg, tg := d.Things().ListGrants(decodeCaller(p.Caller), p.PlaceID, p.ThingID)
		if pg == nil {
			pg = []things.PlaceGrantRecord{}
		}
		if tg == nil {
			tg = []things.ThingGrantRecord{}
		}
		return map[string]any{"placeGrants": pg, "thingGrants": tg}, nil
	})

	r.Register("roles.grant", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			PlaceID  string          `json:"placeId,omitempty"`
			ThingID  string          `json:"thingId,omitempty"`
			PersonID string          `json:"personId"`
			Role     string          `json:"role"`
			Caller   *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		role := things.Role(strings.TrimSpace(p.Role))
		var err error
		if strings.TrimSpace(p.ThingID) != "" {
			err = d.Things().GrantThingRole(ctx, decodeCaller(p.Caller), p.ThingID, p.PersonID, role)
		} else {
			err = d.Things().GrantPlaceRole(ctx, decodeCaller(p.Caller), p.PlaceID, p.PersonID, role)
		}
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("roles.changed", map[string]any{"action": "granted", "placeId": p.PlaceID, "thingId": p.ThingID, "personId": p.PersonID, "role": role})
		return map[string]any{"ok": true}, nil
	})

	r.Register("roles.revoke", func(ctx context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			PlaceID  string          `json:"placeId,omitempty"`
			ThingID  string          `json:"thingId,omitempty"`
			PersonID string          `json:"personId"`
			Caller   *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		var err error
		if strings.TrimSpace(p.ThingID) != "" {
			err = d.Things().GrantThingRole(ctx, decodeCaller(p.Caller), p.ThingID, p.PersonID, things.RoleNone)
		} else {
			err = d.Things().GrantPlaceRole(ctx, decodeCaller(p.Caller), p.PlaceID, p.PersonID, things.RoleNone)
		}
		if err != nil {
			return nil, mapThingsError(err)
		}
		d.emitPlacesEvent("roles.changed", map[string]any{"action": "revoked", "placeId": p.PlaceID, "thingId": p.ThingID, "personId": p.PersonID})
		return map[string]any{"ok": true}, nil
	})

	r.Register("roles.check", func(_ context.Context, _ rpc.CallContext, raw json.RawMessage) (any, error) {
		var p struct {
			PlaceID string          `json:"placeId,omitempty"`
			ThingID string          `json:"thingId,omitempty"`
			Tick    string          `json:"tick,omitempty"`
			Caller  *rpcCallerParam `json:"caller,omitempty"`
		}
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		ans := d.Things().CheckAccess(decodeCaller(p.Caller), p.PlaceID, p.ThingID, things.Tick(strings.TrimSpace(p.Tick)))
		return ans, nil
	})
}
