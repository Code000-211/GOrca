package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/agent/pi/jsonlrpc"
)

// TestHelperPiProcess acts as a scripted `pi --mode rpc` child process when
// invoked with GO_WANT_PI_HELPER=1.
func TestHelperPiProcess(t *testing.T) {
	if os.Getenv("GO_WANT_PI_HELPER") != "1" {
		return
	}
	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = fmt.Fprintf(os.Stdout, "%s\n", b)
	}

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		var req map[string]any
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			continue
		}
		cmd, _ := req["type"].(string)
		id, _ := req["id"].(string)
		switch cmd {
		case "prompt":
			writeJSON(map[string]any{
				"type":    "response",
				"id":      id,
				"command": "prompt",
				"success": true,
				"data":    map[string]any{"disposition": "started"},
			})
			writeJSON(map[string]any{
				"type": "message_update",
				"usage": map[string]any{
					"input":      120,
					"output":     30,
					"cacheRead":  10,
					"cacheWrite": 5,
				},
			})
			writeJSON(map[string]any{
				"type":      "extension_ui_request",
				"method":    "setStatus",
				"statusKey": SubagentsStatusKey,
				"statusText": `{"subagents":[{"id":"sub-1","agentType":"worker","description":"run tests"}]}`,
			})
			writeJSON(map[string]any{
				"type":    "extension_ui_request",
				"id":      "dlg-confirm-1",
				"method":  "confirm",
				"title":   "Run rm -rf?",
				"message": "Dangerous command",
			})
		case "extension_ui_response":
			writeJSON(map[string]any{
				"type":      "dialog_echo",
				"id":        req["id"],
				"confirmed": req["confirmed"],
				"cancelled": req["cancelled"],
				"value":     req["value"],
			})
		case "compact":
			if req["customInstructions"] == "noop" {
				writeJSON(map[string]any{
					"type":    "response",
					"id":      id,
					"command": "compact",
					"success": false,
					"error":   "Nothing to compact (session too small)",
				})
				continue
			}
			writeJSON(map[string]any{"type": "compaction_start"})
			writeJSON(map[string]any{
				"type": "compaction_end",
				"result": map[string]any{
					"tokensBefore":         500,
					"estimatedTokensAfter": 120,
				},
			})
			writeJSON(map[string]any{
				"type":    "response",
				"id":      id,
				"command": "compact",
				"success": true,
			})
		case "get_state":
			writeJSON(map[string]any{
				"type":    "response",
				"id":      id,
				"command": "get_state",
				"success": true,
				"data": map[string]any{
					"sessionFile":         "/tmp/session.jsonl",
					"sessionId":           "sess-1",
					"isStreaming":         false,
					"isCompacting":        false,
					"pendingMessageCount": 0,
					"contextUsage": map[string]any{
						"tokens":        nil,
						"contextWindow": 200000,
					},
				},
			})
		}
	}
	os.Exit(0)
}

func TestBuildArgsAndEnv(t *testing.T) {
	args := BuildArgs(LaunchConfig{
		Provider:           "anthropic",
		Model:              "claude-sonnet-4",
		Effort:             "high",
		SessionID:          "s-123",
		AppendSystemPrompt: "be concise",
		Extensions:         []string{"/ext/a.ts"},
		ExtraArgs:          []string{"--debug"},
	})
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"--mode rpc",
		"--provider anthropic",
		"--model claude-sonnet-4",
		"--thinking high",
		"--session-id s-123",
		"--append-system-prompt be concise",
		"--extension /ext/a.ts",
		"--debug",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("args %q missing %q", joined, want)
		}
	}

	env := BuildEnv([]string{"EXISTING=keep"}, LaunchConfig{
		AgentDir:      "/tmp/pi-agent",
		CredentialEnv: map[string]string{"EXISTING": "override-ignored", "NEW_KEY": "secret"},
		Env:           map[string]string{"EXPLICIT": "yes"},
	})
	envMap := make(map[string]string)
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if ok {
			envMap[k] = v
		}
	}
	if envMap["EXISTING"] != "keep" {
		t.Fatalf("CredentialEnv clobbered EXISTING: got %q", envMap["EXISTING"])
	}
	if envMap["NEW_KEY"] != "secret" {
		t.Fatalf("NEW_KEY = %q, want secret", envMap["NEW_KEY"])
	}
	if envMap[AccountHomeEnvVar] != "/tmp/pi-agent" {
		t.Fatalf("%s = %q", AccountHomeEnvVar, envMap[AccountHomeEnvVar])
	}
	if envMap["EXPLICIT"] != "yes" {
		t.Fatalf("EXPLICIT = %q, want yes", envMap["EXPLICIT"])
	}
}

func TestClassifyExit(t *testing.T) {
	if c := ClassifyExit(nil, false, false); c.Kind != ExitClean {
		t.Fatalf("got %v, want clean", c.Kind)
	}
	if c := ClassifyExit(errors.New("lost"), false, true); c.Kind != ExitHostFault {
		t.Fatalf("got %v, want hostFault", c.Kind)
	}
	if c := ClassifyExit(exec.ErrNotFound, false, false); c.Kind != ExitSpawnAbsent {
		t.Fatalf("got %v, want spawnAbsent", c.Kind)
	}
	if c := ClassifyExit(errors.New("boom"), false, false); c.Kind != ExitProviderExited {
		t.Fatalf("got %v, want providerExited", c.Kind)
	}
}

func TestDriverScriptedLifecycle(t *testing.T) {
	var mu sync.Mutex
	var events []Event
	dialogCh := make(chan DialogRequest, 1)
	echoCh := make(chan jsonlrpc.Record, 1)
	childCh := make(chan []ChildWorkEvidence, 1)

	book := approvals.NewApprovalBook()
	wrapper := filepath.Join(t.TempDir(), "fake-pi.sh")
	script := fmt.Sprintf("#!/bin/sh\nexec %q -test.run=TestHelperPiProcess -- \"$@\"\n", os.Args[0])
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake pi wrapper: %v", err)
	}
	drv := NewDriver(DriverConfig{
		Launch: LaunchConfig{
			Executable: wrapper,
			Env:        map[string]string{"GO_WANT_PI_HELPER": "1"},
		},
		Approvals:       book,
		WorkerKey:       "worker-pi-1",
		IncarnationID:   7,
		StageExtensions: true,
		OnEvent: func(ev Event) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
			switch ev.Kind {
			case EventDialog:
				if ev.Dialog != nil {
					select {
					case dialogCh <- *ev.Dialog:
					default:
					}
				}
			case EventChildWork:
				select {
				case childCh <- ev.ChildWork:
				default:
				}
			case EventRecord:
				if ev.Record.Type() == "dialog_echo" {
					select {
					case echoCh <- ev.Record:
					default:
					}
				}
			}
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if drv.ID() != "pi" {
		t.Fatalf("ID() = %q, want pi", drv.ID())
	}
	if err := drv.Start(ctx, t.TempDir(), nil); err != nil {
		t.Fatalf("Start: %v", err)
	}

	drv.mu.Lock()
	stagedDir := drv.staged.Dir
	drv.mu.Unlock()
	if _, err := os.Stat(stagedDir); err != nil {
		t.Fatalf("staged extension dir missing: %v", err)
	}

	// Send prompt -> triggers live usage, subagent roster, and confirm dialog.
	if err := drv.Send(ctx, json.RawMessage(`{"message":"hello"}`)); err != nil {
		t.Fatalf("Send: %v", err)
	}

	select {
	case evs := <-childCh:
		if len(evs) != 1 || evs[0].ID != "sub-1" || evs[0].Type != "live" {
			t.Fatalf("unexpected child-work evidence: %#v", evs)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for child-work roster event")
	}

	var dlg DialogRequest
	select {
	case dlg = <-dialogCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for confirm dialog")
	}
	if dlg.Method != "confirm" || dlg.HoldID == "" || dlg.IncarnationID != 7 {
		t.Fatalf("unexpected dialog request: %#v", dlg)
	}

	// Wrong incarnation must fail closed with ErrBindingStale.
	if err := drv.Dialogs().Respond(dlg.Key, DialogAnswer{Confirmed: true, IncarnationID: 999}); !errors.Is(err, approvals.ErrBindingStale) {
		t.Fatalf("expected ErrBindingStale for stale incarnation, got %v", err)
	}
	// Matching incarnation settles through ApprovalBook.
	if err := drv.Dialogs().Respond(dlg.Key, DialogAnswer{Confirmed: true, IncarnationID: 7}); err != nil {
		t.Fatalf("Respond(confirm): %v", err)
	}
	if h, ok := book.Get(dlg.HoldID); !ok || h.EffectiveDecision() != approvals.VerdictAllow {
		t.Fatalf("approval hold did not settle allow: ok=%v", ok)
	}

	select {
	case echo := <-echoCh:
		if echo["confirmed"] != true {
			t.Fatalf("unexpected dialog_echo: %#v", echo)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for dialog_echo")
	}

	// Benign noop compaction succeeds.
	if err := drv.Compact(ctx, "noop"); err != nil {
		t.Fatalf("Compact(noop) failed: %v", err)
	}
	// Real compaction updates post-compaction token estimate.
	if err := drv.Compact(ctx, "summarize"); err != nil {
		t.Fatalf("Compact(summarize) failed: %v", err)
	}

	// Idle check returns idle state and picks up compacted token estimate (120).
	st, idle, err := drv.CheckIdle(ctx)
	if err != nil {
		t.Fatalf("CheckIdle: %v", err)
	}
	if !idle || st.SessionID != "sess-1" {
		t.Fatalf("unexpected idle state: idle=%v state=%#v", idle, st)
	}
	snap := drv.ContextUsage()
	if snap.UsedTokens != 120 || !snap.Estimated || snap.WindowTokens != 200000 {
		t.Fatalf("unexpected post-compaction context usage: %#v", snap)
	}

	// Stop cleans up staged extensions directory.
	if err := drv.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if _, err := os.Stat(stagedDir); !os.IsNotExist(err) {
		t.Fatalf("staged extension dir leaked after Stop: %s", stagedDir)
	}
}

func TestDialogManagerDisconnectSettlesHoldFailClosed(t *testing.T) {
	book := approvals.NewApprovalBook()
	var sent []jsonlrpc.Record
	dm := NewDialogManager(DialogManagerConfig{
		Book:        book,
		WorkerKey:   "w1",
		Incarnation: 3,
		Send: func(rec jsonlrpc.Record) error {
			sent = append(sent, rec)
			return nil
		},
	})

	var gotReq DialogRequest
	dm.onDialog = func(r DialogRequest) { gotReq = r }

	if err := dm.Receive(jsonlrpc.Record{
		"type":   "extension_ui_request",
		"id":     "c1",
		"method": "confirm",
		"title":  "Approve?",
	}); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if gotReq.HoldID == "" {
		t.Fatal("expected HoldID to be assigned")
	}

	// Disconnect cancels all dialogs and settles holds fail-closed via HookGone.
	dm.CancelAll(false)

	h, ok := book.Get(gotReq.HoldID)
	if !ok {
		t.Fatal("approval hold missing after CancelAll")
	}
	if h.Status().Kind != approvals.HoldHookGone || h.EffectiveDecision() != approvals.VerdictDeny {
		t.Fatalf("expected hookGone/deny, got status=%v decision=%v", h.Status().Kind, h.EffectiveDecision())
	}
	if len(sent) != 1 || sent[0]["cancelled"] != true {
		t.Fatalf("expected cancel frame sent, got %#v", sent)
	}
}

func TestDialogManagerSelectAndInputAndCap(t *testing.T) {
	var sent []jsonlrpc.Record
	dm := NewDialogManager(DialogManagerConfig{
		Send: func(rec jsonlrpc.Record) error {
			sent = append(sent, rec)
			return nil
		},
	})

	_ = dm.Receive(jsonlrpc.Record{
		"type":    "extension_ui_request",
		"id":      "sel1",
		"method":  "select",
		"title":   "Pick",
		"options": []any{"alpha", "beta"},
	})
	if err := dm.Respond("sel1", DialogAnswer{Value: "invalid"}); !errors.Is(err, ErrInvalidDialogReply) {
		t.Fatalf("expected ErrInvalidDialogReply, got %v", err)
	}
	if err := dm.Respond("sel1", DialogAnswer{Value: "beta"}); err != nil {
		t.Fatalf("Respond(select): %v", err)
	}

	// Saturate MaxPendingDialogs (32).
	for i := 0; i < MaxPendingDialogs; i++ {
		if err := dm.Receive(jsonlrpc.Record{
			"type":   "extension_ui_request",
			"id":     fmt.Sprintf("inp-%d", i),
			"method": "input",
			"title":  "Enter",
		}); err != nil {
			t.Fatalf("Receive(%d): %v", i, err)
		}
	}
	if err := dm.Receive(jsonlrpc.Record{
		"type":   "extension_ui_request",
		"id":     "overflow",
		"method": "input",
		"title":  "Overflow",
	}); !errors.Is(err, ErrDialogCapacity) {
		t.Fatalf("expected ErrDialogCapacity, got %v", err)
	}
	dm.CancelAll(false)
	if len(sent) == 0 {
		t.Fatal("expected cancel frames to be sent")
	}
}

func TestManagedExtensionsStageAndCleanup(t *testing.T) {
	staged, err := StageManagedExtensions(t.TempDir(), DefaultManagedExtensionOptions())
	if err != nil {
		t.Fatalf("StageManagedExtensions: %v", err)
	}
	if len(staged.Files) != 3 {
		t.Fatalf("got %d files, want 3", len(staged.Files))
	}
	if len(staged.Args()) != 6 {
		t.Fatalf("got %d args, want 6", len(staged.Args()))
	}
	for _, f := range staged.Files {
		b, err := os.ReadFile(f)
		if err != nil || len(b) == 0 {
			t.Fatalf("failed reading staged file %s: %v", f, err)
		}
	}
	if err := staged.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if _, err := os.Stat(staged.Dir); !os.IsNotExist(err) {
		t.Fatalf("expected staged dir removed")
	}
}

func TestTranscriptHeaderAndNormalization(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "2026-12-21_sess-abc.jsonl")
	content := strings.Join([]string{
		`{"type":"session","id":"sess-abc","version":3,"timestamp":"2026-12-21T00:00:00Z","cwd":"/repo"}`,
		`not valid json at all`,
		`{"type":"message","id":"m1","message":{"role":"user","content":"hello pi","timestamp":1700000001}}`,
		`{"type":"message","id":"m2","message":{"role":"assistant","content":[{"type":"text","text":"hi!"},{"type":"thinking","thinking":"hmm"}]}}`,
	}, "\n") + "\n"

	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	hdr, err := ReadSessionHeader(path)
	if err != nil {
		t.Fatalf("ReadSessionHeader: %v", err)
	}
	if hdr.ID != "sess-abc" || hdr.Cwd != "/repo" {
		t.Fatalf("unexpected header: %#v", hdr)
	}

	tr, err := ReadTranscript(path, TranscriptOptions{IncludeRaw: true})
	if err != nil {
		t.Fatalf("ReadTranscript: %v", err)
	}
	if tr.SkippedLines != 1 {
		t.Fatalf("SkippedLines = %d, want 1", tr.SkippedLines)
	}
	if len(tr.Messages) != 2 {
		t.Fatalf("Messages len = %d, want 2", len(tr.Messages))
	}
	if tr.Messages[0].Role != "user" || tr.Messages[0].Content != "hello pi" {
		t.Fatalf("unexpected msg[0]: %#v", tr.Messages[0])
	}
	if tr.Messages[1].Role != "assistant" || tr.Messages[1].Content != "hi!\nhmm" {
		t.Fatalf("unexpected msg[1]: %#v", tr.Messages[1])
	}

	files, err := ListTranscripts(dir)
	if err != nil || len(files) != 1 || files[0] != path {
		t.Fatalf("ListTranscripts = %v, %v", files, err)
	}
}
