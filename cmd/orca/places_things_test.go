package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	appdaemon "github.com/Code000-211/GORCA/internal/app/daemon"
)

func TestPlacesThingsRolesCLIEndToEnd(t *testing.T) {
	ctx := context.Background()
	dataRoot := t.TempDir()

	cfg := appdaemon.DefaultConfig(dataRoot)
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.AutoImportSSHConfig = false

	d, err := appdaemon.New(cfg)
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	t.Cleanup(func() { _ = d.Stop(context.Background()) })

	execCLI := func(args ...string) (int, string, string) {
		var stdout, stderr bytes.Buffer
		full := append([]string{"--json", "--data-root", dataRoot}, args...)
		code := run(full, strings.NewReader(""), &stdout, &stderr)
		return code, stdout.String(), stderr.String()
	}

	// 1. Create Project and Session places via CLI.
	if code, _, errOut := execCLI("places", "create", "--id", "place:project:cli", "--name", "CLI Project", "--kind", "project"); code != ExitOK {
		t.Fatalf("places create project failed (%d): %s", code, errOut)
	}
	if code, _, errOut := execCLI("places", "create", "--id", "place:session:cli1", "--parent", "place:project:cli", "--name", "CLI Session", "--kind", "session"); code != ExitOK {
		t.Fatalf("places create session failed (%d): %s", code, errOut)
	}

	// 2. Create a Global Skill Thing and override it on CLI Project.
	if code, _, errOut := execCLI("things", "create", "--id", "thing:skill:lint", "--kind", "skill", "--name", "Lint", "--payload", `{"strict":false}`); code != ExitOK {
		t.Fatalf("things create failed (%d): %s", code, errOut)
	}
	if code, _, errOut := execCLI("things", "override", "--id", "thing:skill:lint", "--place", "place:project:cli", "--payload", `{"strict":true}`); code != ExitOK {
		t.Fatalf("things override failed (%d): %s", code, errOut)
	}

	// 3. Resolve in session as SessionAgent -> sees strict=true and write=false!
	code, outStr, errOut := execCLI("things", "resolve", "--place", "place:session:cli1", "--caller-agent", "place:session:cli1")
	if code != ExitOK {
		t.Fatalf("things resolve failed (%d): %s", code, errOut)
	}
	if !strings.Contains(outStr, `"strict": true`) || !strings.Contains(outStr, `"overridden": true`) {
		t.Fatalf("expected overridden strict=true in CLI output, got: %s", outStr)
	}

	// 4. Roles check for SessionAgent write on Global skill -> allowed: false!
	code, outStr, errOut = execCLI("roles", "check", "--place", "place:session:cli1", "--thing", "thing:skill:lint", "--tick", "write", "--caller-agent", "place:session:cli1")
	if code != ExitOK {
		t.Fatalf("roles check failed (%d): %s", code, errOut)
	}
	var ans map[string]any
	if err := json.Unmarshal([]byte(outStr), &ans); err != nil {
		t.Fatalf("parse roles check JSON: %v (%s)", err, outStr)
	}
	if allowed, _ := ans["allowed"].(bool); allowed {
		t.Fatalf("expected sessionAgent write tick to be denied, got: %+v", ans)
	}

	// 5. Widget CLI lifecycle: create (idempotent upsert), list, state set/get, remove!
	if code, _, errOut := execCLI("widget", "create", "--id", "calendar", "--name", "Kalender", "--slot", "top-right", "--icon", "📅", "--html", "<div>Cal</div>"); code != ExitOK {
		t.Fatalf("widget create failed (%d): %s", code, errOut)
	}
	// Upsert again with updated HTML
	if code, _, errOut := execCLI("widget", "create", "--id", "calendar", "--name", "Kalender v2", "--slot", "top-right", "--html", "<div>Cal v2</div>"); code != ExitOK {
		t.Fatalf("widget upsert failed (%d): %s", code, errOut)
	}
	code, outStr, errOut = execCLI("widget", "list")
	if code != ExitOK || !strings.Contains(outStr, "Kalender v2") {
		t.Fatalf("widget list failed (%d): out=%s err=%s", code, outStr, errOut)
	}
	if code, _, errOut := execCLI("widget", "state", "set", "--id", "calendar", "--data", `{"events":[{"date":"2026-12-26","title":"Sync"}]}`); code != ExitOK {
		t.Fatalf("widget state set failed (%d): %s", code, errOut)
	}
	code, outStr, errOut = execCLI("widget", "state", "get", "--id", "calendar")
	if code != ExitOK || !strings.Contains(outStr, `"title": "Sync"`) {
		t.Fatalf("widget state get failed (%d): out=%s err=%s", code, outStr, errOut)
	}
	if code, _, errOut := execCLI("widget", "remove", "--id", "calendar"); code != ExitOK {
		t.Fatalf("widget remove failed (%d): %s", code, errOut)
	}
}
