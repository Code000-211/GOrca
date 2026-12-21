package codex

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

const (
	// RelayItemCutMethod is Orca's internal marker indicating an earlier attach cut an item.
	RelayItemCutMethod = "orca/relayItemCut"
	// RelayContinuationRetiredMethod marks retirement of a continuation row when an item ends.
	RelayContinuationRetiredMethod = "orca/relayContinuationRetired"
	// MaxOpenRelayItems caps tracked open items so the ack floor cannot grow unbounded.
	MaxOpenRelayItems = 256
)

var relayTextItemTypes = map[string]struct{}{
	"agentMessage": {},
	"reasoning":    {},
	"plan":         {},
}

var relayHeldItemTypes = map[string]struct{}{
	"agentMessage":     {},
	"reasoning":        {},
	"plan":             {},
	"commandExecution": {},
}

var relayTextDeltaMethods = map[string]struct{}{
	"item/agentMessage/delta":           {},
	"item/reasoning/textDelta":          {},
	"item/reasoning/summaryTextDelta":   {},
	"item/reasoning/summaryPartAdded":   {},
	"item/plan/delta":                   {},
}

const relayCommandDeltaMethod = "item/commandExecution/outputDelta"

var continuedItemIDPattern = regexp.MustCompile(`^relay:[^:]+:\d+:(.+)$`)

// ContinuedItemID extracts the underlying item id from `<relay>:<id>:<seq>:<item id>`,
// returning "" for any non-continuation id.
func ContinuedItemID(id string) string {
	m := continuedItemIDPattern.FindStringSubmatch(id)
	if len(m) != 2 {
		return ""
	}
	return m[1]
}

type trackedRelayItem struct {
	key          string
	seq          uint64
	threadID     string
	turnID       string
	itemID       string
	outlivesTurn bool
	endsNeedles  [2]string
}

type endingRelayItem struct {
	startSeq uint64
	endSeq   uint64
}

// RelayAckFloor tracks open streamed Codex items to compute a safe ack floor
// for downstream replay without duplicating internal/remote/relay cursor state.
type RelayAckFloor struct {
	openOrder []string
	open      map[string]trackedRelayItem
	ending    map[string]endingRelayItem
	cut       map[string]trackedRelayItem
	cutEnding map[string]uint64
	unnamed   bool
}

// NewRelayAckFloor creates an empty RelayAckFloor tracker.
func NewRelayAckFloor() *RelayAckFloor {
	return &RelayAckFloor{
		open:      make(map[string]trackedRelayItem),
		ending:    make(map[string]endingRelayItem),
		cut:       make(map[string]trackedRelayItem),
		cutEnding: make(map[string]uint64),
	}
}

func makeRelayItemKey(threadID, itemID string) string {
	b, _ := json.Marshal([]string{threadID, itemID})
	return string(b)
}

func spooledRelayKey(key string) string {
	var parts []string
	if err := json.Unmarshal([]byte(key), &parts); err != nil || len(parts) != 2 {
		return key
	}
	if cont := ContinuedItemID(parts[1]); cont != "" {
		return makeRelayItemKey(parts[0], cont)
	}
	return key
}

// Observe inspects one JSONL line at sequence number seq and updates open/cut state.
func (f *RelayAckFloor) Observe(seq uint64, line string) {
	if f == nil || line == "" {
		return
	}
	var env struct {
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal([]byte(line), &env); err != nil || env.Method == "" {
		return
	}

	switch env.Method {
	case RelayItemCutMethod:
		item, ok := parseRelayItemLine(env.Params, seq)
		if !ok {
			return
		}
		if _, isOpen := f.open[item.key]; !isOpen && len(f.cut) < MaxOpenRelayItems {
			// A cut marker carries no command source, so keep it until explicit end or thread close.
			item.outlivesTurn = true
			f.cut[item.key] = item
		}

	case "turn/completed", "thread/closed":
		var p map[string]any
		if err := json.Unmarshal(env.Params, &p); err != nil {
			return
		}
		threadID := ReadThreadID(p)
		if threadID == "" {
			return
		}
		turnID := ReadTurnID(p)
		keys := f.allTrackedKeys()
		for _, key := range keys {
			item, ok := f.lookupTracked(key)
			if !ok || item.threadID != threadID {
				continue
			}
			if env.Method == "thread/closed" ||
				(!item.outlivesTurn && (item.turnID == "" || item.turnID == turnID)) {
				f.endItem(key, seq)
			}
		}

	case "item/started":
		item, running, ok := parseRelayStartItem(env.Params, seq)
		if !ok {
			return
		}
		f.uncut(item.key)
		f.forget(item.key)
		if running && len(f.open) < MaxOpenRelayItems {
			f.open[item.key] = item
			f.openOrder = append(f.openOrder, item.key)
		}

	case "item/completed":
		key := f.completedKey(line)
		if key != "" {
			f.endItem(key, seq)
		}
	}
}

// Floor returns the lowest sequence number that must remain retained for replay
// given the reader's durable through seq and released seq. Returns (0, false)
// when no open or ending items hold the floor.
func (f *RelayAckFloor) Floor(through uint64, hasThrough bool, released uint64) (uint64, bool) {
	if f == nil {
		return 0, false
	}
	if hasThrough {
		for key, endSeq := range f.cutEnding {
			if endSeq <= through {
				f.uncut(key)
			}
		}
	}
	for len(f.openOrder) > 0 {
		headKey := f.openOrder[0]
		item, ok := f.open[headKey]
		if !ok {
			f.openOrder = f.openOrder[1:]
			continue
		}
		if item.seq <= released {
			f.forget(headKey)
			continue
		}
		break
	}
	var floor uint64
	hasFloor := false
	for _, key := range f.openOrder {
		if item, ok := f.open[key]; ok {
			floor = item.seq
			hasFloor = true
			break
		}
	}
	for key, end := range f.ending {
		if (hasThrough && end.endSeq <= through) || end.startSeq <= released {
			delete(f.ending, key)
			continue
		}
		if !hasFloor || end.startSeq < floor {
			floor = end.startSeq
			hasFloor = true
		}
	}
	return floor, hasFloor
}

// Released marks every open item started at or before seq as cut.
func (f *RelayAckFloor) Released(seq uint64) {
	if f == nil {
		return
	}
	var toRelease []string
	for _, key := range f.openOrder {
		item, ok := f.open[key]
		if !ok {
			continue
		}
		if item.seq > seq {
			break
		}
		toRelease = append(toRelease, key)
	}
	for _, key := range toRelease {
		item := f.open[key]
		if len(f.cut) < MaxOpenRelayItems {
			f.cut[key] = item
		}
		f.forget(key)
	}
}

// CutKeys returns deduplicated spooled item keys currently cut (plus any open
// items started at or before through when hasThrough is true).
func (f *RelayAckFloor) CutKeys(through uint64, hasThrough bool) []string {
	if f == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(f.cut))
	for key := range f.cut {
		seen[spooledRelayKey(key)] = struct{}{}
	}
	if hasThrough {
		for key, item := range f.open {
			if item.seq <= through {
				seen[spooledRelayKey(key)] = struct{}{}
			}
		}
	}
	if len(seen) == 0 {
		f.unnamed = false
		return nil
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// NamesEveryAck reports whether every subsequent ack must carry cut keys
// (including one final empty list right after the last cut item ends).
func (f *RelayAckFloor) NamesEveryAck() bool {
	if f == nil {
		return false
	}
	return len(f.cut) > 0 || f.unnamed
}

func (f *RelayAckFloor) forget(key string) {
	delete(f.open, key)
}

func (f *RelayAckFloor) uncut(key string) {
	delete(f.cutEnding, key)
	if _, ok := f.cut[key]; ok {
		delete(f.cut, key)
		if len(f.cut) == 0 {
			f.unnamed = true
		}
	}
}

func (f *RelayAckFloor) endItem(key string, seq uint64) {
	if _, isCut := f.cut[key]; isCut {
		if _, already := f.cutEnding[key]; !already {
			f.cutEnding[key] = seq
		}
	}
	if item, isOpen := f.open[key]; isOpen {
		f.forget(key)
		if len(f.ending) < MaxOpenRelayItems {
			f.ending[key] = endingRelayItem{startSeq: item.seq, endSeq: seq}
		}
	}
}

func (f *RelayAckFloor) lookupTracked(key string) (trackedRelayItem, bool) {
	if item, ok := f.open[key]; ok {
		return item, true
	}
	item, ok := f.cut[key]
	return item, ok
}

func (f *RelayAckFloor) allTrackedKeys() []string {
	seen := make(map[string]struct{}, len(f.open)+len(f.cut))
	for k := range f.open {
		seen[k] = struct{}{}
	}
	for k := range f.cut {
		seen[k] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	return out
}

func (f *RelayAckFloor) completedKey(line string) string {
	for _, key := range f.allTrackedKeys() {
		item, ok := f.lookupTracked(key)
		if !ok {
			continue
		}
		if strings.Contains(line, item.endsNeedles[0]) && strings.Contains(line, item.endsNeedles[1]) {
			return key
		}
	}
	return ""
}

func parseRelayItemLine(rawParams json.RawMessage, seq uint64) (trackedRelayItem, bool) {
	item, _, ok := parseRelayStartItem(rawParams, seq)
	return item, ok
}

func parseRelayStartItem(rawParams json.RawMessage, seq uint64) (trackedRelayItem, bool, bool) {
	var p map[string]any
	if err := json.Unmarshal(rawParams, &p); err != nil {
		return trackedRelayItem{}, false, false
	}
	threadID, _ := p["threadId"].(string)
	if threadID == "" {
		return trackedRelayItem{}, false, false
	}
	itemObj, hasItemObj := p["item"].(map[string]any)
	var itemID string
	var status string
	var outlivesTurn bool
	if hasItemObj {
		typ, _ := itemObj["type"].(string)
		if _, held := relayHeldItemTypes[typ]; !held {
			return trackedRelayItem{}, false, false
		}
		itemID, _ = itemObj["id"].(string)
		status, _ = itemObj["status"].(string)
		src, _ := itemObj["source"].(string)
		if typ == "commandExecution" && src != "" && src != "agent" {
			outlivesTurn = true
		}
	} else {
		itemID, _ = p["itemId"].(string)
	}
	if itemID == "" {
		return trackedRelayItem{}, false, false
	}
	idJSON, _ := json.Marshal(itemID)
	threadJSON, _ := json.Marshal(threadID)
	running := status == "" || status == "inProgress"
	return trackedRelayItem{
		key:          makeRelayItemKey(threadID, itemID),
		seq:          seq,
		threadID:     threadID,
		turnID:       ReadTurnID(p),
		itemID:       itemID,
		outlivesTurn: outlivesTurn,
		endsNeedles: [2]string{
			`"id":` + string(idJSON),
			`"threadId":` + string(threadJSON),
		},
	}, running, true
}

// RelayItemRef describes a streamed item discovered on a relay line.
type RelayItemRef struct {
	Key     string
	Start   bool
	End     bool
	InPlace bool
}

// ClassifyRelayItem inspects a JSONL line and returns continuation metadata
// for streamed text items and command executions.
func ClassifyRelayItem(line string) (RelayItemRef, bool) {
	msg, isCmd, ok := parseStreamedItemLine(line)
	if !ok {
		return RelayItemRef{}, false
	}
	return RelayItemRef{
		Key:     makeRelayItemKey(msg.threadID, msg.itemID),
		Start:   msg.method == "item/started",
		End:     msg.method == "item/completed",
		InPlace: isCmd,
	}, true
}

// MakeRelayCutMarker emits Orca's synthetic cut marker for a streamed item line.
func MakeRelayCutMarker(line string) string {
	msg, _, ok := parseStreamedItemLine(line)
	params := map[string]any{
		"threadId": nil,
		"itemId":   nil,
	}
	if ok {
		params["threadId"] = msg.threadID
		params["itemId"] = msg.itemID
	}
	b, _ := json.Marshal(map[string]any{
		"method": RelayItemCutMethod,
		"params": params,
	})
	return string(b)
}

// MakeRelayContinuationStart emits an item/started marker for a continuation row.
func MakeRelayContinuationStart(line, tag string) string {
	msg, isCmd, ok := parseStreamedItemLine(line)
	var threadID any
	id := tag
	if ok && !isCmd {
		threadID = msg.threadID
		id = fmt.Sprintf("%s:%s", tag, msg.itemID)
	}
	b, _ := json.Marshal(map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": threadID,
			"item": map[string]any{
				"type":   "agentMessage",
				"id":     id,
				"status": "inProgress",
			},
		},
	})
	return string(b)
}

// RekeyRelayTextItem rewrites a streamed text item's id to `<tag>:<itemId>`.
// Non-text or command lines are returned unchanged.
func RekeyRelayTextItem(line, tag string) string {
	msg, isCmd, ok := parseStreamedItemLine(line)
	if !ok || isCmd {
		return line
	}
	newID := fmt.Sprintf("%s:%s", tag, msg.itemID)
	if itemObj, has := msg.params["item"].(map[string]any); has {
		itemObj["id"] = newID
		msg.params["item"] = itemObj
	} else {
		msg.params["itemId"] = newID
	}
	msg.root["params"] = msg.params
	b, err := json.Marshal(msg.root)
	if err != nil {
		return line
	}
	return string(b)
}

// FinishRelayTextItem expands a completed text item into:
// [rekeyed completion, continuation-retired marker, original completion].
func FinishRelayTextItem(line, tag string) []string {
	msg, isCmd, ok := parseStreamedItemLine(line)
	if !ok || isCmd {
		return []string{line}
	}
	retired, _ := json.Marshal(map[string]any{
		"method": RelayContinuationRetiredMethod,
		"params": map[string]any{
			"threadId": msg.threadID,
			"itemId":   fmt.Sprintf("%s:%s", tag, msg.itemID),
		},
	})
	return []string{
		RekeyRelayTextItem(line, tag),
		string(retired),
		line,
	}
}

// SettlesRelayTurnGroup returns the JSON-encoded `[threadId]` key if line ends a turn or thread.
func SettlesRelayTurnGroup(line string) (string, bool) {
	if !strings.Contains(line, `"turn/completed"`) && !strings.Contains(line, `"thread/closed"`) {
		return "", false
	}
	var env struct {
		Method string `json:"method"`
		Params struct {
			ThreadID string `json:"threadId"`
		} `json:"params"`
	}
	if err := json.Unmarshal([]byte(line), &env); err != nil {
		return "", false
	}
	if (env.Method == "turn/completed" || env.Method == "thread/closed") && env.Params.ThreadID != "" {
		b, _ := json.Marshal([]string{env.Params.ThreadID})
		return string(b), true
	}
	return "", false
}

type parsedStreamedLine struct {
	root     map[string]any
	method   string
	params   map[string]any
	threadID string
	itemID   string
}

func parseStreamedItemLine(line string) (parsedStreamedLine, bool, bool) {
	var root map[string]any
	if err := json.Unmarshal([]byte(line), &root); err != nil {
		return parsedStreamedLine{}, false, false
	}
	method, _ := root["method"].(string)
	_, isTextDelta := relayTextDeltaMethods[method]
	isCmdDelta := method == relayCommandDeltaMethod
	if method != "item/started" && method != "item/completed" && !isTextDelta && !isCmdDelta {
		return parsedStreamedLine{}, false, false
	}
	params, _ := root["params"].(map[string]any)
	threadID, _ := params["threadId"].(string)
	if threadID == "" {
		return parsedStreamedLine{}, false, false
	}
	if isTextDelta || isCmdDelta {
		itemID, _ := params["itemId"].(string)
		if itemID == "" {
			return parsedStreamedLine{}, false, false
		}
		return parsedStreamedLine{root: root, method: method, params: params, threadID: threadID, itemID: itemID}, isCmdDelta, true
	}
	itemObj, _ := params["item"].(map[string]any)
	typ, _ := itemObj["type"].(string)
	itemID, _ := itemObj["id"].(string)
	_, isTextType := relayTextItemTypes[typ]
	isCmdType := typ == "commandExecution"
	if itemID == "" || (!isTextType && !isCmdType) {
		return parsedStreamedLine{}, false, false
	}
	return parsedStreamedLine{root: root, method: method, params: params, threadID: threadID, itemID: itemID}, isCmdType, true
}
