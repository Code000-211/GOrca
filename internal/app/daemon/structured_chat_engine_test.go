package daemon

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestStructuredChatMicroPiWireAndStreamingLifecycle(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)
	d.registerChatAuthDomainFacades(r)

	// Build a tiny fake `upi` binary that speaks real `--mode rpc` JSONL over stdin/stdout!
	fakeBinDir := t.TempDir()
	fakeUPI := filepath.Join(fakeBinDir, "upi")
	script := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"type":"prompt"'*)
      printf '%s\n' '{"type":"agent_start"}'
      printf '%s\n' '{"type":"turn_start"}'
      printf '%s\n' '{"type":"message_start","message":{"role":"assistant"}}'
      printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","delta":"Checking README first..."}}'
      printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"thinking_end"}}'
      printf '%s\n' '{"type":"tool_execution_start","toolCallId":"tc-1","toolName":"read","args":{"path":"README.md"}}'
      printf '%s\n' '{"type":"tool_execution_update","toolCallId":"tc-1","partialResult":"# GORCA"}'
      printf '%s\n' '{"type":"tool_execution_end","toolCallId":"tc-1","toolName":"read","result":{"content":[{"type":"text","text":"# GORCA\nFast pure-Go Orca"}]},"isError":false}'
      printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Done! "}}'
      printf '%s\n' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"README says GORCA."}}'
      printf '%s\n' '{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"Done! README says GORCA."}]}}'
      printf '%s\n' '{"type":"turn_end"}'
      printf '%s\n' '{"type":"agent_end"}'
      ;;
  esac
done
`
	if err := os.WriteFile(fakeUPI, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake upi: %v", err)
	}

	// 1. Create a structured µPi session using the exact Upstream envelope shape.
	createRes := aoCallOK(t, ctx, r, "agentSession.create", map[string]any{
		"envelope": map[string]any{
			"sessionId":            "upi-chat-1",
			"clientOperationId":    "1798158000000-00000000000000000000000000000001",
			"expectedRuntimeFence": nil,
			"payloadFingerprint":   "fp-create-1",
		},
		"worktree": "wt-upi",
		"agent":    "micropi",
		"binary":   fakeUPI,
		"cwd":      t.TempDir(),
		"tabId":    "structured-agent-session-upi-chat-1",
		"options":  map[string]string{"model": "gpt-6.3-astra", "effort": "medium"},
	})
	if ok, _ := createRes["ok"].(bool); !ok {
		t.Fatalf("expected ok=true on create, got %+v", createRes)
	}
	val, _ := createRes["value"].(map[string]any)
	if val == nil || val["sessionId"] != "upi-chat-1" || val["tabId"] != "structured-agent-session-upi-chat-1" {
		t.Fatalf("unexpected AgentSessionAttachResult value: %+v", createRes)
	}

	// 2. Subscribe to live session frames & status feed.
	var (
		framesMu sync.Mutex
		frames   []map[string]any
		statuses []map[string]any
		doneCh   = make(chan struct{}, 1)
	)
	subResp := r.Dispatch(ctx, rpc.CallContext{
		RequestID: "sub-1",
		Scope:     rpc.CallerScopeLocal,
		Emit: func(ev any) bool {
			raw, _ := json.Marshal(ev)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			framesMu.Lock()
			frames = append(frames, m)
			if lt, ok := m["latestTurn"].(map[string]any); ok {
				if turn, ok := lt["turn"].(map[string]any); ok && turn["state"] == "completed" {
					select {
					case doneCh <- struct{}{}:
					default:
					}
				}
			}
			framesMu.Unlock()
			return true
		},
	}, contracts.RPCRequest{
		ID:     "sub-1",
		Method: "agentSession.subscribe",
		Params: json.RawMessage(`{"sessionId":"upi-chat-1"}`),
	})
	if subResp.OK == nil || !*subResp.OK {
		t.Fatalf("subscribe failed: %+v", subResp.Error)
	}

	statusResp := r.Dispatch(ctx, rpc.CallContext{
		RequestID: "st-sub-1",
		Scope:     rpc.CallerScopeLocal,
		Emit: func(ev any) bool {
			raw, _ := json.Marshal(ev)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			framesMu.Lock()
			statuses = append(statuses, m)
			framesMu.Unlock()
			return true
		},
	}, contracts.RPCRequest{
		ID:     "st-sub-1",
		Method: "agentSession.subscribeStatus",
		Params: json.RawMessage(`{}`),
	})
	if statusResp.OK == nil || !*statusResp.OK {
		t.Fatalf("subscribeStatus failed: %+v", statusResp.Error)
	}

	// 2c. Acquire keep-alive lease via agentSession.hold with holderId (as NativeChatView does on mount);
	// this must NOT block or queue agentSession.send!
	aoCallOK(t, ctx, r, "agentSession.hold", map[string]any{
		"sessionId": "upi-chat-1",
		"holderId":  "desktop-chat:1",
	})

	// 3. Send a message using Upstream envelope + body.blocks -> spawns real fake `upi --mode rpc`!
	sendRes := aoCallOK(t, ctx, r, "agentSession.send", map[string]any{
		"envelope": map[string]any{
			"sessionId":            "upi-chat-1",
			"clientOperationId":    "1798158000001-00000000000000000000000000000002",
			"expectedRuntimeFence": 1,
			"payloadFingerprint":   "fp-send-1",
		},
		"clientMessageId": "cmsg-1",
		"body": map[string]any{
			"kind":   "message",
			"role":   "user",
			"blocks": []map[string]any{{"type": "text", "text": "Inspect README.md"}},
		},
	})
	if queued, _ := sendRes["queued"].(bool); queued {
		t.Fatalf("keep-alive holderId hold must not queue send: %+v", sendRes)
	}
	sendVal, _ := sendRes["value"].(map[string]any)
	if sendVal == nil || sendVal["clientMessageId"] != "cmsg-1" {
		t.Fatalf("unexpected send result: %+v", sendRes)
	}

	// Wait for the live subprocess turn to complete.
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		framesMu.Lock()
		t.Fatalf("timed out waiting for completed turn from fake upi; frames=%d", len(frames))
	}

	// 4. Inspect history page and verify User + Reasoning + ToolCall + Assistant + Completed Turn!
	histRes := aoCallOK(t, ctx, r, "agentSession.history", map[string]any{
		"sessionId": "upi-chat-1",
		"direction": "tail",
	})
	page, _ := histRes["page"].(map[string]any)
	items, _ := page["items"].([]any)
	var hasUser, hasReasoning, hasTool, hasAssistant, hasCompletedTurn bool
	for _, raw := range items {
		it := raw.(map[string]any)
		body := it["body"].(map[string]any)
		switch body["kind"] {
		case "message":
			role := body["role"]
			blocks := body["blocks"].([]any)
			txt := blocks[0].(map[string]any)["text"].(string)
			if role == "user" && txt == "Inspect README.md" {
				hasUser = true
			}
			if role == "reasoning" && txt == "Checking README first..." && body["state"] == "completed" {
				hasReasoning = true
			}
			if role == "assistant" && txt == "Done! README says GORCA." {
				hasAssistant = true
			}
		case "tool-call":
			if body["name"] == "read" && body["state"] == "completed" {
				out := body["output"].(map[string]any)
				if out["head"] == "# GORCA\nFast pure-Go Orca" {
					hasTool = true
				}
			}
		case "turn":
			if body["state"] == "completed" {
				hasCompletedTurn = true
			}
		}
	}
	if !hasUser || !hasReasoning || !hasTool || !hasAssistant || !hasCompletedTurn {
		t.Fatalf("missing structured chat items: user=%v reasoning=%v tool=%v assistant=%v turn=%v (items=%+v)",
			hasUser, hasReasoning, hasTool, hasAssistant, hasCompletedTurn, items)
	}

	// 5. Verify nativeChat.readSession parses a real µPi JSONL transcript cleanly.
	trPath := filepath.Join(t.TempDir(), "upi-session.jsonl")
	trContent := `{"type":"session","version":3,"id":"sess-jsonl-1","timestamp":"2026-12-25T00:00:00Z","cwd":"/tmp"}` + "\n" +
		`{"type":"message","id":"m1","timestamp":"2026-12-25T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"Hallo uPi"}]}}` + "\n" +
		`{"type":"message","id":"m2","timestamp":"2026-12-25T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"Hallo! Wie kann ich helfen?"}]}}` + "\n"
	if err := os.WriteFile(trPath, []byte(trContent), 0o644); err != nil {
		t.Fatalf("write transcript: %v", err)
	}
	ncRes := aoCallOK(t, ctx, r, "nativeChat.readSession", map[string]any{
		"agent":          "micropi",
		"sessionId":      "sess-jsonl-1",
		"transcriptPath": trPath,
	})
	ncMsgs, _ := ncRes["messages"].([]any)
	if len(ncMsgs) != 2 {
		t.Fatalf("expected 2 nativeChat messages from µPi JSONL, got %+v", ncRes)
	}
}

func TestBotChatPartyLocationRevealAndAgentTab(t *testing.T) {
	d, r, ctx := newTestAgentsOrchDaemon(t)
	d.registerBotsAutoDomainFacades(r)
	d.registerTerminalUIDomainFacades(r)

	// 1. Create a µPi bot and open its Home Chat.
	botRes := aoCallOK(t, ctx, r, "bots.create", map[string]any{
		"name":  "Paco",
		"agent": "micropi",
	})
	botID, _ := botRes["id"].(string)
	if botID == "" {
		t.Fatalf("expected bot id, got %+v", botRes)
	}
	openRes := aoCallOK(t, ctx, r, "bots.chat.open", map[string]any{"botId": botID})
	chatSID, _ := openRes["sessionId"].(string)
	if chatSID == "" {
		t.Fatalf("expected sessionId from bots.chat.open, got %+v", openRes)
	}

	// Re-calling bots.chat.open without chatId reuses the bot's Home chatSessionId.
	openRes2 := aoCallOK(t, ctx, r, "bots.chat.open", map[string]any{"botId": botID})
	if openRes2["sessionId"] != chatSID {
		t.Fatalf("expected bots.chat.open to reuse %q, got %+v", chatSID, openRes2)
	}

	// 2. Unknown party MUST return { location: null }, NEVER an RPC error ("party not found").
	missingLoc := aoCallOK(t, ctx, r, "orchestration.partyLocation", map[string]any{
		"address": "orca_session_id:does-not-exist",
	})
	if missingLoc["location"] != nil {
		t.Fatalf("expected location=nil for unknown party, got %+v", missingLoc)
	}

	// 3. Known bot chat resolves to { location: { kind: "chat", sessionId, worktreeId } }.
	partyLoc := aoCallOK(t, ctx, r, "orchestration.partyLocation", map[string]any{
		"address": "orca_session_id:" + chatSID,
	})
	loc, _ := partyLoc["location"].(map[string]any)
	if loc == nil || loc["kind"] != "chat" || loc["sessionId"] != chatSID || loc["worktreeId"] == "" {
		t.Fatalf("expected chat location for bot chat, got %+v", partyLoc)
	}

	// 4. agentSession.reveal returns ok=true with workspaceId & agent and ensures the agent-session tab.
	revealRes := aoCallOK(t, ctx, r, "agentSession.reveal", map[string]any{
		"sessionId": chatSID,
	})
	if ok, _ := revealRes["ok"].(bool); !ok || revealRes["workspaceId"] != loc["worktreeId"] || revealRes["agent"] != "micropi" {
		t.Fatalf("unexpected agentSession.reveal reply: %+v", revealRes)
	}

	// 5. session.tabs.list exposes the materialized agent-session tab and session.tabs.activate works.
	tabsRes := aoCallOK(t, ctx, r, "session.tabs.list", map[string]any{
		"worktreeId": loc["worktreeId"],
	})
	tabs, _ := tabsRes["tabs"].([]any)
	foundTab := false
	for _, raw := range tabs {
		tab, _ := raw.(map[string]any)
		if tab["type"] == "agent-session" && tab["sessionId"] == chatSID && tab["id"] == "agent-session:"+chatSID {
			foundTab = true
			break
		}
	}
	if !foundTab {
		t.Fatalf("expected agent-session tab with id agent-session:%s in session.tabs.list, got %+v", chatSID, tabsRes)
	}
	aoCallOK(t, ctx, r, "session.tabs.activate", map[string]any{
		"worktree": "id:" + loc["worktreeId"].(string),
		"tabId":    "agent-session:" + chatSID,
	})

	// 6. agentSession.handoffStatus reports owner="native" so Orca mounts the native chat view.
	hsRes := aoCallOK(t, ctx, r, "agentSession.handoffStatus", map[string]any{
		"sessionId": chatSID,
	})
	if hsRes["owner"] != "native" || hsRes["phase"] != "idle" {
		t.Fatalf("expected owner=native & phase=idle from agentSession.handoffStatus, got %+v", hsRes)
	}

	// 7. session.tabs.subscribe returns an initial type="snapshot" frame with the agent-session tab.
	subRes := aoCallOK(t, ctx, r, "session.tabs.subscribe", map[string]any{
		"worktree": "id:" + loc["worktreeId"].(string),
	})
	if subRes["type"] != "snapshot" {
		t.Fatalf("expected type=snapshot from session.tabs.subscribe, got %+v", subRes)
	}
	subTabs, _ := subRes["tabs"].([]any)
	if len(subTabs) == 0 {
		t.Fatalf("expected tabs in session.tabs.subscribe snapshot, got %+v", subRes)
	}

	// 8. bots.items.owner.list includes seenEventId so Bot Home items finish loading cleanly.
	itemsRes := aoCallOK(t, ctx, r, "bots.items.owner.list", map[string]any{"botId": botID, "summary": true})
	if _, ok := itemsRes["seenEventId"].(string); !ok {
		t.Fatalf("expected string seenEventId in bots.items.owner.list, got %+v", itemsRes)
	}

	// 9. agentSession.delete removes the bot chat, clears its agent-session tab, and returns outcome="deleted".
	sideRes := aoCallOK(t, ctx, r, "bots.chat.open", map[string]any{
		"botId":  botID,
		"chatId": "bchat-side-delete-me",
		"title":  "Side Chat",
	})
	sideSID, _ := sideRes["sessionId"].(string)
	if sideSID != "bchat-side-delete-me" {
		t.Fatalf("unexpected side chat id: %+v", sideRes)
	}
	delRes := aoCallOK(t, ctx, r, "agentSession.delete", map[string]any{
		"sessionId": sideSID,
	})
	if delRes["outcome"] != "deleted" {
		t.Fatalf("expected outcome=deleted from agentSession.delete, got %+v", delRes)
	}
	chatsAfter := aoCallOK(t, ctx, r, "bots.chats", map[string]any{"botId": botID})
	for _, raw := range chatsAfter["chats"].([]any) {
		c, _ := raw.(map[string]any)
		if c["id"] == sideSID {
			t.Fatalf("deleted bot chat %q still present in bots.chats: %+v", sideSID, chatsAfter)
		}
	}
	tabsAfter := aoCallOK(t, ctx, r, "session.tabs.list", map[string]any{"worktreeId": loc["worktreeId"]})
	for _, raw := range tabsAfter["tabs"].([]any) {
		tab, _ := raw.(map[string]any)
		if tab["sessionId"] == sideSID {
			t.Fatalf("deleted bot chat tab %q still present in session.tabs.list: %+v", sideSID, tabsAfter)
		}
	}
}

func TestStructuredChatEngineFormatsPiProviderError(t *testing.T) {
	eng := newStructuredChatEngine()
	eng.EnsureSession("s-err", "folder:bot-1", "micropi", "agent-session:s-err", "google/gemini-4-neon", "low")
	eng.RecordUserTurn("s-err", "folder:bot-1", "micropi", "c-1", "fp-1", "hallo", []map[string]any{{"type": "text", "text": "hallo"}})

	nestedErr := `{"error":{"message":"{\"error\":{\"code\":429,\"message\":\"You exceeded your current quota\",\"status\":\"RESOURCE_EXHAUSTED\"}}","code":429,"status":"Too Many Requests"}}`
	eng.HandlePiRecord("s-err", map[string]any{"type": "agent_start"})
	eng.HandlePiRecord("s-err", map[string]any{
		"type": "message_end",
		"message": map[string]any{
			"role":         "assistant",
			"content":      []any{},
			"stopReason":   "error",
			"errorMessage": nestedErr,
		},
	})
	eng.HandlePiRecord("s-err", map[string]any{"type": "agent_end"})

	page := eng.HistoryPage("s-err", "tail")
	items, _ := page["items"].([]structuredRenderItem)
	var sawQuotaErr, sawFailedTurn, sawRawAgentEnd bool
	for _, it := range items {
		switch it.Body["kind"] {
		case "status":
			txt, _ := it.Body["text"].(string)
			if txt == "agent_end" {
				sawRawAgentEnd = true
			}
			if txt != "" && txt != "agent_end" && len(txt) > 10 && txt[:6] == "Fehler" {
				sawQuotaErr = true
			}
		case "turn":
			if it.Body["state"] == "failed" {
				sawFailedTurn = true
			}
		}
	}
	if !sawQuotaErr || !sawFailedTurn || sawRawAgentEnd {
		t.Fatalf("unexpected error turn rendering: sawQuotaErr=%v sawFailedTurn=%v sawRawAgentEnd=%v items=%+v",
			sawQuotaErr, sawFailedTurn, sawRawAgentEnd, items)
	}
}
