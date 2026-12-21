package changes

import (
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

// NoticeKind classifies a bot change notice.
type NoticeKind string

const (
	NoticeBotCreated  NoticeKind = "bot_created"
	NoticeBotUpdated  NoticeKind = "bot_updated"
	NoticeBotDeleted  NoticeKind = "bot_deleted"
	NoticeSettings    NoticeKind = "settings_changed"
	NoticeDispatch    NoticeKind = "dispatch_changed"
	NoticeConnector   NoticeKind = "connector_changed"
)

// ChangeNotice is a single immutable change record in the ledger.
type ChangeNotice struct {
	Seq       uint64            `json:"seq"`
	BotID     string            `json:"botId"`
	Kind      NoticeKind        `json:"kind"`
	Source    string            `json:"source,omitempty"`
	Fields    []string          `json:"fields,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

// DispatchDiff describes changed fields between two bot dispatch configurations.
type DispatchDiff struct {
	BotID   string   `json:"botId"`
	Changed []string `json:"changed"`
}

// DiffDispatch returns the sorted-order field names that differ between prev and next.
func DiffDispatch(botID string, prev, next map[string]any) DispatchDiff {
	var changed []string
	seen := make(map[string]struct{}, len(prev)+len(next))
	for k, pv := range prev {
		seen[k] = struct{}{}
		if nv, ok := next[k]; !ok || !reflect.DeepEqual(pv, nv) {
			changed = append(changed, k)
		}
	}
	for k := range next {
		if _, ok := seen[k]; !ok {
			changed = append(changed, k)
		}
	}
	return DispatchDiff{BotID: botID, Changed: changed}
}

type subscriber struct {
	ch      chan ChangeNotice
	dropped atomic.Uint64
}

// Ledger records bot change notices and publishes view-change events to
// subscribers using non-blocking sends so slow readers never block writers.
type Ledger struct {
	mu      sync.RWMutex
	maxLen  int
	nextSeq uint64
	notices []ChangeNotice
	subs    map[uint64]*subscriber
	nextSub uint64
}

// NewLedger constructs a Ledger keeping up to maxLen recent notices.
func NewLedger(maxLen int) *Ledger {
	if maxLen <= 0 {
		maxLen = 256
	}
	return &Ledger{
		maxLen: maxLen,
		subs:   make(map[uint64]*subscriber),
	}
}

// Record appends a change notice and fans it out non-blockingly to all subscribers.
func (l *Ledger) Record(botID string, kind NoticeKind, source string, fields []string, meta map[string]string) ChangeNotice {
	l.mu.Lock()
	l.nextSeq++
	notice := ChangeNotice{
		Seq:       l.nextSeq,
		BotID:     botID,
		Kind:      kind,
		Source:    source,
		Fields:    append([]string(nil), fields...),
		Timestamp: time.Now().UTC(),
		Metadata:  cloneMeta(meta),
	}
	l.notices = append(l.notices, notice)
	if len(l.notices) > l.maxLen {
		l.notices = append([]ChangeNotice(nil), l.notices[len(l.notices)-l.maxLen:]...)
	}
	subs := make([]*subscriber, 0, len(l.subs))
	for _, s := range l.subs {
		subs = append(subs, s)
	}
	l.mu.Unlock()

	for _, s := range subs {
		select {
		case s.ch <- notice:
		default:
			s.dropped.Add(1)
		}
	}
	return notice
}

// Since returns all retained notices with Seq > afterSeq.
func (l *Ledger) Since(afterSeq uint64) []ChangeNotice {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var out []ChangeNotice
	for _, n := range l.notices {
		if n.Seq > afterSeq {
			out = append(out, n)
		}
	}
	return out
}

// Subscribe registers a buffered non-blocking subscriber channel.
// Call the returned cancel function to unsubscribe and close the channel.
func (l *Ledger) Subscribe(bufferSize int) (ch <-chan ChangeNotice, dropped func() uint64, cancel func()) {
	if bufferSize <= 0 {
		bufferSize = 16
	}
	sub := &subscriber{ch: make(chan ChangeNotice, bufferSize)}

	l.mu.Lock()
	l.nextSub++
	id := l.nextSub
	l.subs[id] = sub
	l.mu.Unlock()

	var once sync.Once
	cancel = func() {
		once.Do(func() {
			l.mu.Lock()
			delete(l.subs, id)
			l.mu.Unlock()
		})
	}
	return sub.ch, sub.dropped.Load, cancel
}

func cloneMeta(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
