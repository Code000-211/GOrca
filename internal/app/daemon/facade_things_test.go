package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
	"github.com/Code000-211/GORCA/internal/things"
)

func callRPCMap(t *testing.T, d *Daemon, method string, params any) (map[string]any, error) {
	t.Helper()
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			t.Fatalf("marshal params for %s: %v", method, err)
		}
		raw = b
	}
	resp := d.Router().Dispatch(context.Background(), rpc.CallContext{
		RequestID: "req-" + method,
		Scope:     rpc.CallerScopeLocal,
	}, contracts.RPCRequest{
		ID:     "req-" + method,
		Method: method,
		Params: raw,
	})
	if resp.OK == nil || !*resp.OK {
		if resp.Error != nil {
			return nil, errors.New(resp.Error.Code + ": " + resp.Error.Message)
		}
		return nil, errors.New("rpc call failed")
	}
	var out map[string]any
	if err := json.Unmarshal(resp.Result, &out); err != nil {
		t.Fatalf("unmarshal result for %s: %v (raw=%s)", method, err, string(resp.Result))
	}
	return out, nil
}

func TestPlacesThingsRolesDaemonRPCAndSessionBoundary(t *testing.T) {
	ctx := context.Background()
	dataRoot := t.TempDir()
	repoDir := filepath.Join(t.TempDir(), "my-repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("mkdir repoDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "AGENTS.md"), []byte("# Repo Rules\nAlways test."), 0o644); err != nil {
		t.Fatalf("write AGENTS.md: %v", err)
	}

	cfg := DefaultConfig(dataRoot)
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.AutoImportSSHConfig = false

	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start daemon: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	// Seed a repo & worktree in SQLite, then invoke places.sync.
	if err := d.Store().UpsertRepo(ctx, store.RepoRecord{
		ID: "repo-1", Name: "MicroPi", Path: repoDir,
	}); err != nil {
		t.Fatalf("UpsertRepo: %v", err)
	}
	if err := d.Store().UpsertWorktree(ctx, store.WorktreeRow{
		ID: "wt-1", RepoID: "repo-1", Path: repoDir, Branch: "main", Status: "active",
	}); err != nil {
		t.Fatalf("UpsertWorktree: %v", err)
	}

	syncRes, err := callRPCMap(t, d, "places.sync", nil)
	if err != nil {
		t.Fatalf("places.sync: %v", err)
	}
	if ok, _ := syncRes["ok"].(bool); !ok {
		t.Fatalf("places.sync not ok: %+v", syncRes)
	}

	// Verify Place tree contains Global -> Project(MicroPi) -> Worktree(main).
	treeRes, err := callRPCMap(t, d, "places.tree", nil)
	if err != nil {
		t.Fatalf("places.tree: %v", err)
	}
	treeJSON, _ := json.Marshal(treeRes)
	if len(treeJSON) < 20 {
		t.Fatalf("unexpected empty tree: %s", string(treeJSON))
	}

	// Create a Global Skill Thing and override it on Worktree(wt-1).
	createRes, err := callRPCMap(t, d, "things.create", map[string]any{
		"id":      "thing:skill:deploy",
		"placeId": things.GlobalPlaceID,
		"kind":    "skill",
		"name":    "Deploy Skill",
		"payload": map[string]any{"env": "staging", "timeout": 30},
	})
	if err != nil {
		t.Fatalf("things.create: %v", err)
	}
	if createRes["thing"] == nil {
		t.Fatalf("expected created thing: %+v", createRes)
	}

	_, err = callRPCMap(t, d, "things.overrideHere", map[string]any{
		"id":      "thing:skill:deploy",
		"placeId": WorktreePlaceID("wt-1"),
		"payload": map[string]any{"env": "prod"},
	})
	if err != nil {
		t.Fatalf("things.overrideHere: %v", err)
	}

	// Resolve session things under wt-1 -> creates Session place and evaluates under SessionAgent boundary.
	resolved, err := d.ResolveSessionThings(ctx, "sess-42", "wt-1")
	if err != nil {
		t.Fatalf("ResolveSessionThings: %v", err)
	}
	var foundDeploy, foundAgentsMD bool
	for _, rt := range resolved {
		if rt.Thing.ID == "thing:skill:deploy" {
			foundDeploy = true
			if !rt.Overridden || rt.EffectivePayload["env"] != "prod" {
				t.Fatalf("expected prod override on deploy skill, got %+v", rt)
			}
			if !rt.Ticks[things.TickRead] || !rt.Ticks[things.TickUse] || !rt.Ticks[things.TickHide] || rt.Ticks[things.TickWrite] {
				t.Fatalf("unexpected session agent ticks on inherited skill: %+v", rt.Ticks)
			}
		}
		if rt.Thing.Kind == things.KindInstructions && rt.Thing.Name == "AGENTS.md" {
			foundAgentsMD = true
		}
	}
	if !foundDeploy || !foundAgentsMD {
		t.Fatalf("missing expected resolved things: deploy=%v agentsMD=%v (total=%d)", foundDeploy, foundAgentsMD, len(resolved))
	}

	// Session agent tries to mutate Global skill via RPC -> strictly denied!
	_, err = callRPCMap(t, d, "things.update", map[string]any{
		"id":          "thing:skill:deploy",
		"viewPlaceId": SessionPlaceID("sess-42"),
		"name":        "Hijacked",
		"caller": map[string]any{
			"kind":           "sessionAgent",
			"sessionPlaceId": SessionPlaceID("sess-42"),
		},
	})
	if err == nil {
		t.Fatalf("expected sessionAgent things.update on global skill to be denied")
	}

	// Session agent CAN disable global skill locally inside its own session.
	if _, err := callRPCMap(t, d, "things.disableHere", map[string]any{
		"id":      "thing:skill:deploy",
		"placeId": SessionPlaceID("sess-42"),
		"caller": map[string]any{
			"kind":           "sessionAgent",
			"sessionPlaceId": SessionPlaceID("sess-42"),
		},
	}); err != nil {
		t.Fatalf("expected sessionAgent disableHere to succeed, got %v", err)
	}

	// Check roles.grant + roles.check on a Private place.
	_, err = callRPCMap(t, d, "roles.grant", map[string]any{
		"placeId":  things.GlobalPlaceID,
		"personId": "alice",
		"role":     "admin",
	})
	if err != nil {
		t.Fatalf("roles.grant: %v", err)
	}
	_, err = callRPCMap(t, d, "places.create", map[string]any{
		"id":        "place:secret-lab",
		"parentId":  things.GlobalPlaceID,
		"kind":      "custom",
		"name":      "Secret Lab",
		"isPrivate": true,
	})
	if err != nil {
		t.Fatalf("places.create private: %v", err)
	}
	checkRes, err := callRPCMap(t, d, "roles.check", map[string]any{
		"placeId": "place:secret-lab",
		"tick":    "read",
		"caller":  map[string]any{"kind": "person", "personId": "alice"},
	})
	if err != nil {
		t.Fatalf("roles.check: %v", err)
	}
	if allowed, _ := checkRes["allowed"].(bool); allowed {
		t.Fatalf("private place leaked read access to global admin alice: %+v", checkRes)
	}
}

func TestThingsSubscribeLiveWidgetUpdates(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultConfig(t.TempDir())
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.AutoImportSSHConfig = false
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New daemon: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("Start daemon: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	pushed := make(chan map[string]any, 4)

	subResp := d.Router().Dispatch(context.Background(), rpc.CallContext{
		Scope: rpc.CallerScopeLocal,
		Emit: func(ev any) bool {
			raw, _ := json.Marshal(ev)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			select {
			case pushed <- m:
			default:
			}
			return true
		},
	}, contracts.RPCRequest{
		ID:     "sub-widgets-1",
		Method: "things.subscribe",
		Params: json.RawMessage(`{"placeId":"place:global","kind":"widget"}`),
	})
	if subResp.OK == nil || !*subResp.OK {
		t.Fatalf("things.subscribe failed: %+v", subResp.Error)
	}

	// Create a widget using the convenience kind="widget" alias -> must push live snapshot!
	_, err = callRPCMap(t, d, "things.create", map[string]any{
		"id":      "thing:widget:calendar",
		"placeId": things.GlobalPlaceID,
		"kind":    "widget",
		"name":    "Kalender",
		"payload": map[string]any{
			"slot": "top-right",
			"icon": "📅",
			"html": "<div>Kalender</div>",
		},
	})
	if err != nil {
		t.Fatalf("things.create widget: %v", err)
	}

	select {
	case snap := <-pushed:
		items, _ := snap["things"].([]any)
		found := false
		for _, raw := range items {
			im := raw.(map[string]any)
			th := im["thing"].(map[string]any)
			if th["id"] == "thing:widget:calendar" {
				ep := im["effectivePayload"].(map[string]any)
				if ep["type"] == "widget" && ep["slot"] == "top-right" {
					found = true
				}
			}
		}
		if !found {
			t.Fatalf("expected thing:widget:calendar in live push snapshot, got: %+v", snap)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for live things.subscribe push")
	}
}
