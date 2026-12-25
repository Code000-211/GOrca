package daemon

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

const maxStructuredToolOutputHeadBytes = 32 * 1024

// structuredChatEngine maintains upstream-compatible AgentSession render-item
// journals, live streaming batch subscriptions, and session status projections
// for Orca's NativeChatView (especially µPi / Pi JSONL RPC, Claude, Codex, ACP).
type structuredChatEngine struct {
	mu         sync.Mutex
	sessions   map[string]*structuredSession
	statusSubs map[string]*structuredSubscriber
	subSeq     uint64
}

type structuredSubscriber struct {
	id        string
	sessionID string
	emit      func(any) bool
}

type structuredRenderItem struct {
	ItemID        string         `json:"itemId"`
	Revision      int            `json:"revision"`
	Body          map[string]any `json:"body"`
	Sequence      int            `json:"sequence"`
	SequenceIndex int            `json:"sequenceIndex"`
	ObservedAt    int64          `json:"observedAt"`
	TurnScope     map[string]any `json:"turnScope,omitempty"`
}

type structuredSubmission struct {
	ClientMessageID    string  `json:"clientMessageId"`
	Fence              int     `json:"fence"`
	PayloadFingerprint string  `json:"payloadFingerprint"`
	DispatchState      string  `json:"dispatchState"`
	ProviderItemID     *string `json:"providerItemId"`
	Reason             *string `json:"reason"`
	SubmittedAt        int64   `json:"submittedAt"`
	ResolvedAt         *int64  `json:"resolvedAt"`
	SubmittedSequence  int     `json:"submittedSequence,omitempty"`
}

type structuredLatestTurn struct {
	ItemID     string         `json:"itemId"`
	ObservedAt int64          `json:"observedAt"`
	Turn       map[string]any `json:"turn"`
}

type structuredSession struct {
	sessionID   string
	workspaceID string
	agent       string
	tabID       string
	model       string
	effort      string
	epoch       string
	fence       int
	seq         int
	itemCounter int
	turnCounter int

	items       []structuredRenderItem
	itemIndex   map[string]int
	submissions []structuredSubmission

	activeTurnID          string
	activeTurnItemID      string
	activeTurnUserItemID  string
	activeTurnStartedAt   int64
	activeTurnRequestedAt int64
	activeAssistantItemID string
	activeAssistantText   strings.Builder
	activeAssistantDeltas bool
	activeReasoningItemID string
	activeReasoningText   strings.Builder
	activeReasoningDeltas bool
	activeToolItems       map[string]string // toolCallId -> itemId
	lastToolName          string
	lastToolInput         string
	latestPrompt          string
	lastAssistantMessage  string
	lastTurnError         string
	status                string // "" | "working" | "idle" | "attention"
	statusStartedAt       int64
	updatedAt             int64

	subs map[string]*structuredSubscriber
}

func newStructuredChatEngine() *structuredChatEngine {
	return &structuredChatEngine{
		sessions:   make(map[string]*structuredSession),
		statusSubs: make(map[string]*structuredSubscriber),
	}
}

func randomHexToken(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func boundedPayload(text string) map[string]any {
	sum := sha256.Sum256([]byte(text))
	truncated := false
	head := text
	if len(head) > maxStructuredToolOutputHeadBytes {
		head = head[:maxStructuredToolOutputHeadBytes]
		truncated = true
	}
	return map[string]any{
		"head":       head,
		"byteLength": len(text),
		"digest":     hex.EncodeToString(sum[:]),
		"truncated":  truncated,
	}
}

func cloneStructuredItem(it structuredRenderItem) structuredRenderItem {
	raw, err := json.Marshal(it)
	if err != nil {
		return it
	}
	var cp structuredRenderItem
	if err := json.Unmarshal(raw, &cp); err != nil {
		return it
	}
	return cp
}

func (e *structuredChatEngine) ensureSessionLocked(sessionID, workspaceID, agent, tabID, model, effort string) *structuredSession {
	if s, ok := e.sessions[sessionID]; ok {
		if workspaceID != "" && s.workspaceID == "" {
			s.workspaceID = workspaceID
		}
		if agent != "" && s.agent == "" {
			s.agent = agent
		}
		if tabID != "" {
			s.tabID = tabID
		}
		if model != "" {
			s.model = model
		}
		if effort != "" {
			s.effort = effort
		}
		return s
	}
	now := time.Now().UnixMilli()
	s := &structuredSession{
		sessionID:       sessionID,
		workspaceID:     workspaceID,
		agent:           agent,
		tabID:           tabID,
		model:           model,
		effort:          effort,
		epoch:           "ep-" + randomHexToken(8),
		fence:           1,
		itemIndex:       make(map[string]int),
		activeToolItems: make(map[string]string),
		updatedAt:       now,
		subs:            make(map[string]*structuredSubscriber),
	}
	e.sessions[sessionID] = s
	return s
}

func (e *structuredChatEngine) EnsureSession(sessionID, workspaceID, agent, tabID, model, effort string) (int, map[string]any, map[string]any) {
	e.mu.Lock()
	s := e.ensureSessionLocked(sessionID, workspaceID, agent, tabID, model, effort)
	fence := s.fence
	cursor := s.cursorLocked()
	page := s.buildPageLocked("tail")
	e.mu.Unlock()
	return fence, cursor, page
}

func (e *structuredChatEngine) SetSessionOptions(sessionID, model, effort string) {
	e.mu.Lock()
	s := e.sessions[sessionID]
	if s == nil {
		e.mu.Unlock()
		return
	}
	if model != "" {
		s.model = model
	}
	if effort != "" {
		s.effort = effort
	}
	s.updatedAt = time.Now().UnixMilli()
	summary := s.buildStatusSummaryLocked()
	statusSubs := e.snapshotStatusSubsLocked()
	e.mu.Unlock()
	e.emitStatus(statusSubs, summary)
}

func (s *structuredSession) cursorLocked() map[string]any {
	return map[string]any{
		"epoch":    s.epoch,
		"sequence": s.seq,
	}
}

func (s *structuredSession) latestTurnLocked() *structuredLatestTurn {
	for i := len(s.items) - 1; i >= 0; i-- {
		if kind, _ := s.items[i].Body["kind"].(string); kind == "turn" {
			turnCopy := make(map[string]any, len(s.items[i].Body))
			for k, v := range s.items[i].Body {
				if k != "kind" {
					turnCopy[k] = v
				}
			}
			return &structuredLatestTurn{
				ItemID:     s.items[i].ItemID,
				ObservedAt: s.items[i].ObservedAt,
				Turn:       turnCopy,
			}
		}
	}
	return nil
}

func (s *structuredSession) buildPageLocked(direction string) map[string]any {
	if direction == "" {
		direction = "tail"
	}
	items := make([]structuredRenderItem, len(s.items))
	for i, it := range s.items {
		items[i] = cloneStructuredItem(it)
	}
	subs := make([]structuredSubmission, len(s.submissions))
	copy(subs, s.submissions)

	var oldest, newest any
	if len(items) > 0 {
		oldest = map[string]any{"epoch": s.epoch, "sequence": items[0].Sequence}
		newest = map[string]any{"epoch": s.epoch, "sequence": items[len(items)-1].Sequence}
	}
	cur := s.cursorLocked()
	page := map[string]any{
		"sessionId":           s.sessionID,
		"epoch":               s.epoch,
		"fence":               s.fence,
		"direction":           direction,
		"items":               items,
		"removedItemIds":      []string{},
		"submissions":         subs,
		"window":              map[string]any{"oldest": oldest, "newest": newest, "nextCursor": cur},
		"liveCursor":          cur,
		"hasOlder":            false,
		"hasNewer":            false,
		"queuedMessages":      []any{},
		"queuePause":          nil,
		"nextQueuedMessageId": nil,
		"hostNow":             time.Now().UnixMilli(),
	}
	if lt := s.latestTurnLocked(); lt != nil {
		page["latestTurn"] = lt
	} else {
		page["latestTurn"] = nil
	}
	return page
}

func (s *structuredSession) buildStatusSummaryLocked() map[string]any {
	var stVal any
	if s.status != "" {
		stVal = s.status
	}
	out := map[string]any{
		"sessionId":          s.sessionID,
		"workspaceId":        s.workspaceID,
		"agent":              s.agent,
		"status":             stVal,
		"hostExecutionOwned": true,
		"hostExecutionPhase": "ready",
		"latestPrompt":       s.latestPrompt,
		"updatedAt":          s.updatedAt,
		"hostProgram":        true,
	}
	if s.statusStartedAt > 0 {
		out["statusStartedAt"] = s.statusStartedAt
	}
	if s.model != "" {
		out["model"] = s.model
		out["reportedModel"] = s.model
	}
	if s.effort != "" {
		out["effort"] = s.effort
	}
	if s.status == "working" && s.lastToolName != "" {
		out["toolName"] = s.lastToolName
		if s.lastToolInput != "" {
			out["toolInput"] = s.lastToolInput
		}
	}
	if s.lastAssistantMessage != "" {
		out["lastAssistantMessage"] = truncateStr(s.lastAssistantMessage, 240)
	}
	return out
}

func (s *structuredSession) appendItemLocked(itemID string, turnScope map[string]any, body map[string]any) structuredRenderItem {
	s.seq++
	now := time.Now().UnixMilli()
	if itemID == "" {
		s.itemCounter++
		itemID = fmt.Sprintf("item-%s-%d", s.sessionID, s.itemCounter)
	}
	it := structuredRenderItem{
		ItemID:        itemID,
		Revision:      1,
		Body:          body,
		Sequence:      s.seq,
		SequenceIndex: 0,
		ObservedAt:    now,
		TurnScope:     turnScope,
	}
	s.itemIndex[itemID] = len(s.items)
	s.items = append(s.items, it)
	s.updatedAt = now
	return cloneStructuredItem(it)
}

func (s *structuredSession) reviseItemLocked(itemID string, mutate func(body map[string]any)) (structuredRenderItem, bool) {
	idx, ok := s.itemIndex[itemID]
	if !ok || idx < 0 || idx >= len(s.items) {
		return structuredRenderItem{}, false
	}
	s.seq++
	s.items[idx].Revision++
	s.items[idx].Sequence = s.seq
	mutate(s.items[idx].Body)
	s.updatedAt = time.Now().UnixMilli()
	return cloneStructuredItem(s.items[idx]), true
}

func (s *structuredSession) currentTurnScopeLocked() map[string]any {
	if s.activeTurnItemID != "" {
		return map[string]any{"kind": "turn", "turnItemId": s.activeTurnItemID}
	}
	return map[string]any{"kind": "thread"}
}

func (e *structuredChatEngine) snapshotSessionSubsLocked(s *structuredSession) []*structuredSubscriber {
	out := make([]*structuredSubscriber, 0, len(s.subs))
	for _, sub := range s.subs {
		out = append(out, sub)
	}
	return out
}

func (e *structuredChatEngine) snapshotStatusSubsLocked() []*structuredSubscriber {
	out := make([]*structuredSubscriber, 0, len(e.statusSubs))
	for _, sub := range e.statusSubs {
		out = append(out, sub)
	}
	return out
}

func (e *structuredChatEngine) emitBatch(subs []*structuredSubscriber, sessionID string, frame map[string]any) {
	var dead []string
	for _, sub := range subs {
		if sub.emit == nil {
			continue
		}
		if !sub.emit(frame) {
			dead = append(dead, sub.id)
		}
	}
	if len(dead) > 0 {
		e.mu.Lock()
		if s := e.sessions[sessionID]; s != nil {
			for _, id := range dead {
				delete(s.subs, id)
			}
		}
		e.mu.Unlock()
	}
}

func (e *structuredChatEngine) emitStatus(subs []*structuredSubscriber, summary map[string]any) {
	if len(subs) == 0 {
		return
	}
	frame := map[string]any{
		"type":    "status",
		"session": summary,
	}
	var dead []string
	for _, sub := range subs {
		if sub.emit == nil {
			continue
		}
		if !sub.emit(frame) {
			dead = append(dead, sub.id)
		}
	}
	if len(dead) > 0 {
		e.mu.Lock()
		for _, id := range dead {
			delete(e.statusSubs, id)
		}
		e.mu.Unlock()
	}
}

func (e *structuredChatEngine) buildBatchFrameLocked(s *structuredSession, changed []structuredRenderItem) map[string]any {
	subs := make([]structuredSubmission, len(s.submissions))
	copy(subs, s.submissions)
	frame := map[string]any{
		"type":      "batch",
		"sessionId": s.sessionID,
		"fence":     s.fence,
		"batch": map[string]any{
			"cursor":         s.cursorLocked(),
			"items":          changed,
			"removedItemIds": []string{},
			"submissions":    subs,
		},
	}
	if lt := s.latestTurnLocked(); lt != nil {
		frame["latestTurn"] = lt
	}
	return frame
}

// RecordUserTurn appends the user message + opens a running turn + records the
// accepted submission, emitting live batch and working status frames.
func (e *structuredChatEngine) RecordUserTurn(
	sessionID, workspaceID, agent, clientMessageID, fingerprint, text string,
	blocks []map[string]any,
) (int, map[string]any, structuredSubmission) {
	e.mu.Lock()
	s := e.ensureSessionLocked(sessionID, workspaceID, agent, "", "", "")
	now := time.Now().UnixMilli()
	if clientMessageID == "" {
		clientMessageID = "cmsg-" + randomHexToken(6)
	}
	if len(blocks) == 0 {
		blocks = []map[string]any{{"type": "text", "text": text}}
	}

	// Open turn item first so user message carries turnScope pointing to it.
	s.turnCounter++
	turnID := fmt.Sprintf("turn-%s-%d", s.sessionID, s.turnCounter)
	turnItemID := fmt.Sprintf("turn-item-%s-%d", s.sessionID, s.turnCounter)
	userItemID := fmt.Sprintf("user-item-%s-%d", s.sessionID, s.turnCounter)

	userItem := s.appendItemLocked(userItemID, map[string]any{"kind": "turn", "turnItemId": turnItemID}, map[string]any{
		"kind":   "message",
		"role":   "user",
		"blocks": blocks,
	})
	turnItem := s.appendItemLocked(turnItemID, map[string]any{"kind": "turn", "turnItemId": turnItemID}, map[string]any{
		"kind":        "turn",
		"turnId":      turnID,
		"state":       "running",
		"userItemId":  userItem.ItemID,
		"startedAt":   now,
		"requestedAt": now,
	})

	s.activeTurnID = turnID
	s.activeTurnItemID = turnItemID
	s.activeTurnUserItemID = userItem.ItemID
	s.activeTurnStartedAt = now
	s.activeTurnRequestedAt = now
	s.activeAssistantItemID = ""
	s.activeAssistantText.Reset()
	s.activeAssistantDeltas = false
	s.activeReasoningItemID = ""
	s.activeReasoningText.Reset()
	s.activeReasoningDeltas = false
	clear(s.activeToolItems)
	s.lastToolName = ""
	s.lastToolInput = ""
	s.latestPrompt = truncateStr(strings.TrimSpace(text), 200)
	s.status = "working"
	s.statusStartedAt = now

	provID := userItem.ItemID
	resolvedAt := now
	sub := structuredSubmission{
		ClientMessageID:    clientMessageID,
		Fence:              s.fence,
		PayloadFingerprint: fingerprint,
		DispatchState:      "accepted",
		ProviderItemID:     &provID,
		Reason:             nil,
		SubmittedAt:        now,
		ResolvedAt:         &resolvedAt,
		SubmittedSequence:  userItem.Sequence,
	}
	s.submissions = append(s.submissions, sub)

	fence := s.fence
	cursor := s.cursorLocked()
	batchFrame := e.buildBatchFrameLocked(s, []structuredRenderItem{userItem, turnItem})
	sessSubs := e.snapshotSessionSubsLocked(s)
	summary := s.buildStatusSummaryLocked()
	statusSubs := e.snapshotStatusSubsLocked()
	e.mu.Unlock()

	e.emitBatch(sessSubs, sessionID, batchFrame)
	e.emitStatus(statusSubs, summary)
	return fence, cursor, sub
}

// HandlePiRecord translates live JSONL RPC events from `upi --mode rpc` / `pi --mode rpc`
// into Orca NativeChatView live batch updates (text streaming, thinking blocks, tool calls, turns).
func (e *structuredChatEngine) HandlePiRecord(sessionID string, rec map[string]any) {
	evType, _ := rec["type"].(string)
	if evType == "" {
		return
	}

	e.mu.Lock()
	s := e.sessions[sessionID]
	if s == nil {
		e.mu.Unlock()
		return
	}

	var changed []structuredRenderItem
	statusChanged := false

	switch evType {
	case "agent_start", "turn_start":
		if s.activeTurnItemID == "" {
			now := time.Now().UnixMilli()
			s.turnCounter++
			turnID := fmt.Sprintf("turn-%s-%d", s.sessionID, s.turnCounter)
			turnItemID := fmt.Sprintf("turn-item-%s-%d", s.sessionID, s.turnCounter)
			it := s.appendItemLocked(turnItemID, map[string]any{"kind": "turn", "turnItemId": turnItemID}, map[string]any{
				"kind":      "turn",
				"turnId":    turnID,
				"state":     "running",
				"startedAt": now,
			})
			s.activeTurnID = turnID
			s.activeTurnItemID = turnItemID
			s.activeTurnStartedAt = now
			changed = append(changed, it)
		}
		if s.status != "working" {
			s.status = "working"
			s.statusStartedAt = time.Now().UnixMilli()
			statusChanged = true
		}

	case "message_start":
		if msg, ok := rec["message"].(map[string]any); ok {
			if role, _ := msg["role"].(string); role == "assistant" {
				s.activeAssistantItemID = ""
				s.activeAssistantText.Reset()
				s.activeAssistantDeltas = false
				s.activeReasoningItemID = ""
				s.activeReasoningText.Reset()
				s.activeReasoningDeltas = false
			}
		}

	case "message_update":
		ame, _ := rec["assistantMessageEvent"].(map[string]any)
		if ame == nil {
			break
		}
		ameType, _ := ame["type"].(string)
		switch ameType {
		case "thinking_delta":
			if delta, _ := ame["delta"].(string); delta != "" {
				s.activeReasoningDeltas = true
				s.activeReasoningText.WriteString(delta)
				full := s.activeReasoningText.String()
				if s.activeReasoningItemID == "" {
					it := s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
						"kind":   "message",
						"role":   "reasoning",
						"state":  "running",
						"blocks": []map[string]any{{"type": "text", "text": full}},
					})
					s.activeReasoningItemID = it.ItemID
					changed = append(changed, it)
				} else if it, ok := s.reviseItemLocked(s.activeReasoningItemID, func(body map[string]any) {
					body["blocks"] = []map[string]any{{"type": "text", "text": full}}
				}); ok {
					changed = append(changed, it)
				}
			}
		case "thinking_end":
			if s.activeReasoningItemID != "" {
				now := time.Now().UnixMilli()
				if it, ok := s.reviseItemLocked(s.activeReasoningItemID, func(body map[string]any) {
					body["state"] = "completed"
					body["completedAt"] = now
				}); ok {
					changed = append(changed, it)
				}
			}
		case "text_delta":
			if delta, _ := ame["delta"].(string); delta != "" {
				// Close active reasoning block once assistant prose starts streaming.
				if s.activeReasoningItemID != "" {
					now := time.Now().UnixMilli()
					if it, ok := s.reviseItemLocked(s.activeReasoningItemID, func(body map[string]any) {
						if body["state"] == "running" {
							body["state"] = "completed"
							body["completedAt"] = now
						}
					}); ok {
						changed = append(changed, it)
					}
				}
				s.activeAssistantDeltas = true
				s.activeAssistantText.WriteString(delta)
				full := s.activeAssistantText.String()
				s.lastAssistantMessage = full
				if s.activeAssistantItemID == "" {
					it := s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
						"kind":   "message",
						"role":   "assistant",
						"blocks": []map[string]any{{"type": "text", "text": full}},
					})
					s.activeAssistantItemID = it.ItemID
					changed = append(changed, it)
				} else if it, ok := s.reviseItemLocked(s.activeAssistantItemID, func(body map[string]any) {
					body["blocks"] = []map[string]any{{"type": "text", "text": full}}
				}); ok {
					changed = append(changed, it)
				}
			}
		case "text_end":
			if content, _ := ame["content"].(string); content != "" && !s.activeAssistantDeltas {
				s.activeAssistantText.Reset()
				s.activeAssistantText.WriteString(content)
				s.lastAssistantMessage = content
				if s.activeAssistantItemID == "" {
					it := s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
						"kind":   "message",
						"role":   "assistant",
						"blocks": []map[string]any{{"type": "text", "text": content}},
					})
					s.activeAssistantItemID = it.ItemID
					changed = append(changed, it)
				} else if it, ok := s.reviseItemLocked(s.activeAssistantItemID, func(body map[string]any) {
					body["blocks"] = []map[string]any{{"type": "text", "text": content}}
				}); ok {
					changed = append(changed, it)
				}
			}
		}

	case "message_end":
		msg, _ := rec["message"].(map[string]any)
		role, _ := msg["role"].(string)
		if role != "assistant" {
			break
		}
		if s.activeReasoningItemID != "" {
			now := time.Now().UnixMilli()
			if it, ok := s.reviseItemLocked(s.activeReasoningItemID, func(body map[string]any) {
				body["state"] = "completed"
				body["completedAt"] = now
			}); ok {
				changed = append(changed, it)
			}
		}
		// Extract full assistant text / thinking if no deltas arrived.
		fullText, fullThinking := extractPiMessageBlocks(msg)
		if fullThinking != "" && !s.activeReasoningDeltas && s.activeReasoningItemID == "" {
			now := time.Now().UnixMilli()
			it := s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
				"kind":        "message",
				"role":        "reasoning",
				"state":       "completed",
				"completedAt": now,
				"blocks":      []map[string]any{{"type": "text", "text": fullThinking}},
			})
			s.activeReasoningItemID = it.ItemID
			changed = append(changed, it)
		}
		if fullText != "" {
			s.lastAssistantMessage = fullText
			if s.activeAssistantItemID == "" {
				it := s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
					"kind":   "message",
					"role":   "assistant",
					"blocks": []map[string]any{{"type": "text", "text": fullText}},
				})
				s.activeAssistantItemID = it.ItemID
				changed = append(changed, it)
			} else if !s.activeAssistantDeltas {
				if it, ok := s.reviseItemLocked(s.activeAssistantItemID, func(body map[string]any) {
					body["blocks"] = []map[string]any{{"type": "text", "text": fullText}}
				}); ok {
					changed = append(changed, it)
				}
			}
		}
		// Surface provider/API errors (e.g. 429 quota exceeded) cleanly instead of silently finishing empty.
		stopReason, _ := msg["stopReason"].(string)
		rawErrMsg, _ := msg["errorMessage"].(string)
		if (stopReason == "error" || strings.TrimSpace(rawErrMsg) != "") && s.lastTurnError == "" {
			cleanErr := formatPiErrorMessage(rawErrMsg)
			if cleanErr == "" {
				cleanErr = "Agent request failed"
			}
			s.lastTurnError = cleanErr
			s.lastAssistantMessage = cleanErr
			changed = append(changed, s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
				"kind": "status",
				"text": cleanErr,
			}))
		}
		// Prepare for possible subsequent assistant message after tool execution.
		s.activeAssistantItemID = ""
		s.activeAssistantText.Reset()
		s.activeAssistantDeltas = false
		s.activeReasoningItemID = ""
		s.activeReasoningText.Reset()
		s.activeReasoningDeltas = false

	case "turn_end":
		msg, _ := rec["message"].(map[string]any)
		if msg != nil && s.lastTurnError == "" {
			stopReason, _ := msg["stopReason"].(string)
			rawErrMsg, _ := msg["errorMessage"].(string)
			if stopReason == "error" || strings.TrimSpace(rawErrMsg) != "" {
				cleanErr := formatPiErrorMessage(rawErrMsg)
				if cleanErr == "" {
					cleanErr = "Agent request failed"
				}
				s.lastTurnError = cleanErr
				s.lastAssistantMessage = cleanErr
				changed = append(changed, s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
					"kind": "status",
					"text": cleanErr,
				}))
			}
		}

	case "tool_execution_start":
		callID, _ := rec["toolCallId"].(string)
		toolName, _ := rec["toolName"].(string)
		if toolName == "" {
			toolName = "tool"
		}
		args := rec["args"]
		if args == nil {
			args = map[string]any{}
		}
		body := map[string]any{
			"kind":  "tool-call",
			"name":  toolName,
			"input": args,
			"state": "running",
		}
		if callID != "" {
			body["callId"] = callID
		}
		it := s.appendItemLocked("", s.currentTurnScopeLocked(), body)
		if callID != "" {
			s.activeToolItems[callID] = it.ItemID
		}
		s.lastToolName = toolName
		if rawArgs, err := json.Marshal(args); err == nil {
			s.lastToolInput = truncateStr(string(rawArgs), 120)
		}
		statusChanged = true
		changed = append(changed, it)

	case "tool_execution_update":
		callID, _ := rec["toolCallId"].(string)
		if itemID, ok := s.activeToolItems[callID]; ok {
			outText := formatPiToolResult(rec["partialResult"])
			if outText != "" {
				if it, ok := s.reviseItemLocked(itemID, func(body map[string]any) {
					body["output"] = boundedPayload(outText)
				}); ok {
					changed = append(changed, it)
				}
			}
		}

	case "tool_execution_end":
		callID, _ := rec["toolCallId"].(string)
		toolName, _ := rec["toolName"].(string)
		isErr, _ := rec["isError"].(bool)
		outText := formatPiToolResult(rec["result"])
		state := "completed"
		if isErr {
			state = "failed"
		}
		if itemID, ok := s.activeToolItems[callID]; ok {
			if it, ok := s.reviseItemLocked(itemID, func(body map[string]any) {
				body["state"] = state
				if outText != "" {
					body["output"] = boundedPayload(outText)
				}
			}); ok {
				changed = append(changed, it)
			}
		} else {
			if toolName == "" {
				toolName = "tool"
			}
			body := map[string]any{
				"kind":  "tool-call",
				"name":  toolName,
				"input": map[string]any{},
				"state": state,
			}
			if callID != "" {
				body["callId"] = callID
			}
			if outText != "" {
				body["output"] = boundedPayload(outText)
			}
			changed = append(changed, s.appendItemLocked("", s.currentTurnScopeLocked(), body))
		}

	case "agent_end", "agent_settled":
		// Mark turn completed (or failed if provider returned an error) when the run finishes.
		turnState := "completed"
		if s.lastTurnError != "" {
			turnState = "failed"
			s.lastTurnError = ""
		}
		changed = append(changed, s.completeActiveTurnLocked(turnState, "")...)
		s.status = "idle"
		s.statusStartedAt = time.Now().UnixMilli()
		s.lastToolName = ""
		s.lastToolInput = ""
		statusChanged = true
	}

	var batchFrame map[string]any
	var sessSubs []*structuredSubscriber
	if len(changed) > 0 {
		batchFrame = e.buildBatchFrameLocked(s, changed)
		sessSubs = e.snapshotSessionSubsLocked(s)
	}
	var summary map[string]any
	var statusSubs []*structuredSubscriber
	if statusChanged {
		summary = s.buildStatusSummaryLocked()
		statusSubs = e.snapshotStatusSubsLocked()
	}
	e.mu.Unlock()

	if len(changed) > 0 {
		e.emitBatch(sessSubs, sessionID, batchFrame)
	}
	if statusChanged {
		e.emitStatus(statusSubs, summary)
	}
}

// AppendAssistantText appends or streams assistant text for non-Pi drivers (Claude, Codex, ACP).
func (e *structuredChatEngine) AppendAssistantText(sessionID, text string, appendDelta bool) {
	if text == "" {
		return
	}
	e.mu.Lock()
	s := e.sessions[sessionID]
	if s == nil {
		e.mu.Unlock()
		return
	}
	var changed []structuredRenderItem
	if appendDelta {
		s.activeAssistantText.WriteString(text)
	} else {
		if s.activeAssistantText.Len() > 0 {
			s.activeAssistantText.WriteString("\n")
		}
		s.activeAssistantText.WriteString(text)
	}
	full := s.activeAssistantText.String()
	s.lastAssistantMessage = full
	if s.activeAssistantItemID == "" {
		it := s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
			"kind":   "message",
			"role":   "assistant",
			"blocks": []map[string]any{{"type": "text", "text": full}},
		})
		s.activeAssistantItemID = it.ItemID
		changed = append(changed, it)
	} else if it, ok := s.reviseItemLocked(s.activeAssistantItemID, func(body map[string]any) {
		body["blocks"] = []map[string]any{{"type": "text", "text": full}}
	}); ok {
		changed = append(changed, it)
	}
	batchFrame := e.buildBatchFrameLocked(s, changed)
	sessSubs := e.snapshotSessionSubsLocked(s)
	e.mu.Unlock()
	e.emitBatch(sessSubs, sessionID, batchFrame)
}

// DeleteSession removes in-memory state for a deleted structured chat session.
func (e *structuredChatEngine) DeleteSession(sessionID string) {
	e.mu.Lock()
	delete(e.sessions, sessionID)
	e.mu.Unlock()
}

// formatPiErrorMessage unwraps nested JSON error payloads (e.g. Google/OpenAI 429 JSON)
// into a concise, human-readable single-paragraph message.
func formatPiErrorMessage(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var code float64
	var status string
	for depth := 0; depth < 3; depth++ {
		if !strings.HasPrefix(s, "{") {
			break
		}
		var obj map[string]any
		if json.Unmarshal([]byte(s), &obj) != nil {
			break
		}
		errObj, _ := obj["error"].(map[string]any)
		if errObj == nil {
			errObj = obj
		}
		if c, ok := errObj["code"].(float64); ok && c > 0 {
			code = c
		}
		if st, ok := errObj["status"].(string); ok && strings.TrimSpace(st) != "" {
			status = strings.TrimSpace(st)
		}
		if msg, ok := errObj["message"].(string); ok && strings.TrimSpace(msg) != "" {
			s = strings.TrimSpace(msg)
			continue
		}
		break
	}
	// Keep the message concise (first 2 non-empty lines, max 320 chars).
	var lines []string
	for _, line := range strings.Split(s, "\n") {
		t := strings.TrimSpace(line)
		if t != "" {
			lines = append(lines, t)
			if len(lines) >= 2 {
				break
			}
		}
	}
	out := strings.Join(lines, " ")
	if len(out) > 320 {
		out = out[:317] + "..."
	}
	if code > 0 && status != "" {
		return fmt.Sprintf("Fehler (%d %s): %s", int(code), status, out)
	}
	if code > 0 {
		return fmt.Sprintf("Fehler (%d): %s", int(code), out)
	}
	return "Fehler: " + out
}

// FinishTurn transitions any running turn to completed/interrupted and emits status=idle.
func (e *structuredChatEngine) FinishTurn(sessionID, turnState, errDetail string) {
	e.mu.Lock()
	s := e.sessions[sessionID]
	if s == nil {
		e.mu.Unlock()
		return
	}
	changed := s.completeActiveTurnLocked(turnState, errDetail)
	s.status = "idle"
	s.statusStartedAt = time.Now().UnixMilli()
	s.lastToolName = ""
	s.lastToolInput = ""

	var batchFrame map[string]any
	var sessSubs []*structuredSubscriber
	if len(changed) > 0 {
		batchFrame = e.buildBatchFrameLocked(s, changed)
		sessSubs = e.snapshotSessionSubsLocked(s)
	}
	summary := s.buildStatusSummaryLocked()
	statusSubs := e.snapshotStatusSubsLocked()
	e.mu.Unlock()

	if len(changed) > 0 {
		e.emitBatch(sessSubs, sessionID, batchFrame)
	}
	e.emitStatus(statusSubs, summary)
}

func (s *structuredSession) completeActiveTurnLocked(turnState, errDetail string) []structuredRenderItem {
	var changed []structuredRenderItem
	now := time.Now().UnixMilli()
	if s.activeReasoningItemID != "" {
		if it, ok := s.reviseItemLocked(s.activeReasoningItemID, func(body map[string]any) {
			if body["state"] == "running" {
				body["state"] = "completed"
				body["completedAt"] = now
			}
		}); ok {
			changed = append(changed, it)
		}
	}
	if errDetail != "" && turnState == "completed" && s.activeAssistantItemID == "" && s.lastAssistantMessage == "" {
		it := s.appendItemLocked("", s.currentTurnScopeLocked(), map[string]any{
			"kind": "status",
			"text": errDetail,
		})
		changed = append(changed, it)
	}
	if s.activeTurnItemID != "" {
		if turnState == "" {
			turnState = "completed"
		}
		dur := max(now-s.activeTurnStartedAt, 0)
		if it, ok := s.reviseItemLocked(s.activeTurnItemID, func(body map[string]any) {
			body["state"] = turnState
			body["completedAt"] = now
			body["durationMs"] = dur
		}); ok {
			changed = append(changed, it)
		}
	}
	s.activeTurnID = ""
	s.activeTurnItemID = ""
	s.activeAssistantItemID = ""
	s.activeAssistantText.Reset()
	s.activeAssistantDeltas = false
	s.activeReasoningItemID = ""
	s.activeReasoningText.Reset()
	s.activeReasoningDeltas = false
	return changed
}

// SubscribeSession attaches a live subscriber to sessionID and immediately emits a snapshot frame.
func (e *structuredChatEngine) SubscribeSession(sessionID, workspaceID, agent string, commands []map[string]any, emit func(any) bool) (string, map[string]any) {
	e.mu.Lock()
	s := e.ensureSessionLocked(sessionID, workspaceID, agent, "", "", "")
	e.subSeq++
	subID := fmt.Sprintf("ssub-%d", e.subSeq)
	sub := &structuredSubscriber{id: subID, sessionID: sessionID, emit: emit}
	s.subs[subID] = sub
	snap := map[string]any{
		"type":      "snapshot",
		"sessionId": sessionID,
		"page":      s.buildPageLocked("tail"),
		"fence":     s.fence,
		"commands":  commands,
	}
	e.mu.Unlock()
	if emit != nil {
		emit(snap)
	}
	return subID, snap
}

// SubscribeStatus attaches a live status subscriber and immediately emits a snapshot of all sessions.
func (e *structuredChatEngine) SubscribeStatus(emit func(any) bool) (string, map[string]any) {
	e.mu.Lock()
	e.subSeq++
	subID := fmt.Sprintf("stsub-%d", e.subSeq)
	sub := &structuredSubscriber{id: subID, emit: emit}
	e.statusSubs[subID] = sub
	summaries := make([]map[string]any, 0, len(e.sessions))
	for _, s := range e.sessions {
		summaries = append(summaries, s.buildStatusSummaryLocked())
	}
	snap := map[string]any{
		"type":     "snapshot",
		"sessions": summaries,
	}
	e.mu.Unlock()
	if emit != nil {
		emit(snap)
	}
	return subID, snap
}

func (e *structuredChatEngine) Unsubscribe(subID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.statusSubs[subID]; ok {
		delete(e.statusSubs, subID)
		return true
	}
	for _, s := range e.sessions {
		if _, ok := s.subs[subID]; ok {
			delete(s.subs, subID)
			return true
		}
	}
	return false
}

func (e *structuredChatEngine) HistoryPage(sessionID, direction string) map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.ensureSessionLocked(sessionID, "", "", "", "", "")
	return s.buildPageLocked(direction)
}

func extractPiMessageBlocks(msg map[string]any) (text string, thinking string) {
	if msg == nil {
		return "", ""
	}
	if s, ok := msg["content"].(string); ok {
		return s, ""
	}
	arr, ok := msg["content"].([]any)
	if !ok {
		return "", ""
	}
	var texts, thinks []string
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		typ, _ := m["type"].(string)
		switch typ {
		case "text":
			if t, _ := m["text"].(string); t != "" {
				texts = append(texts, t)
			}
		case "thinking":
			if t, _ := m["thinking"].(string); t != "" {
				thinks = append(thinks, t)
			} else if t, _ := m["text"].(string); t != "" {
				thinks = append(thinks, t)
			}
		}
	}
	return strings.Join(texts, ""), strings.Join(thinks, "\n")
}

func formatPiToolResult(res any) string {
	if res == nil {
		return ""
	}
	if s, ok := res.(string); ok {
		return s
	}
	if m, ok := res.(map[string]any); ok {
		if arr, ok := m["content"].([]any); ok {
			var parts []string
			for _, item := range arr {
				if cm, ok := item.(map[string]any); ok {
					if t, ok := cm["text"].(string); ok && t != "" {
						parts = append(parts, t)
					}
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n")
			}
		}
		if t, ok := m["output"].(string); ok && t != "" {
			return t
		}
		if t, ok := m["text"].(string); ok && t != "" {
			return t
		}
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return ""
	}
	return string(raw)
}
