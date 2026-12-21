package slack

import (
	"crypto/rand"
	"encoding/hex"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/bots"
)

// HandOffToken is a single-use token authorizing a slackHandOff session transfer.
type HandOffToken struct {
	Token     string    `json:"token"`
	BotID     string    `json:"botId"`
	ChannelID string    `json:"channelId"`
	UserID    string    `json:"userId"`
	IssuedAt  time.Time `json:"issuedAt"`
	ExpiresAt time.Time `json:"expiresAt"`
	Redeemed  bool      `json:"redeemed"`
}

// DrainItem represents a queued Slack item awaiting drain and confirmation.
type DrainItem struct {
	ID        string    `json:"id"`
	ChannelID string    `json:"channelId"`
	ThreadTS  string    `json:"threadTs"`
	Text      string    `json:"text"`
	Intent    string    `json:"intent"`
	Seq       int       `json:"seq"`
	Confirmed bool      `json:"confirmed"`
	CreatedAt time.Time `json:"createdAt"`
}

// HandOffManager coordinates single-use slackHandOff token redemption,
// idempotent item drain/confirm handshakes, question ordering, and icon caching.
type HandOffManager struct {
	ttl time.Duration
	now func() time.Time

	mu        sync.Mutex
	tokens    map[string]*HandOffToken
	items     map[string]*DrainItem
	iconCache map[string]string
}

// NewHandOffManager constructs a HandOffManager with the given token TTL.
func NewHandOffManager(ttl time.Duration) *HandOffManager {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &HandOffManager{
		ttl:       ttl,
		now:       func() time.Time { return time.Now().UTC() },
		tokens:    make(map[string]*HandOffToken),
		items:     make(map[string]*DrainItem),
		iconCache: make(map[string]string),
	}
}

// IssueToken creates a fresh single-use slackHandOff token.
func (m *HandOffManager) IssueToken(botID, channelID, userID string) (HandOffToken, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return HandOffToken{}, err
	}
	tokStr := "sho_" + hex.EncodeToString(buf)
	now := m.now()
	tok := &HandOffToken{
		Token:     tokStr,
		BotID:     botID,
		ChannelID: channelID,
		UserID:    userID,
		IssuedAt:  now,
		ExpiresAt: now.Add(m.ttl),
	}
	m.mu.Lock()
	m.tokens[tokStr] = tok
	m.mu.Unlock()
	return *tok, nil
}

// RedeemToken atomically validates and consumes a slackHandOff token.
// Rejects unknown, expired, and already-redeemed (replayed) tokens.
func (m *HandOffManager) RedeemToken(tokenStr string) (HandOffToken, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tok, ok := m.tokens[tokenStr]
	if !ok {
		return HandOffToken{}, bots.ErrInvalidToken
	}
	if tok.Redeemed {
		return HandOffToken{}, bots.ErrTokenReplayed
	}
	if !m.now().Before(tok.ExpiresAt) {
		return HandOffToken{}, bots.ErrTokenExpired
	}
	tok.Redeemed = true
	return *tok, nil
}

// ExtractIntent classifies a Slack message into a coarse action intent.
func ExtractIntent(text string) string {
	lower := strings.ToLower(strings.TrimSpace(text))
	switch {
	case strings.HasPrefix(lower, "/approve") || lower == "approve" || lower == "yes":
		return "approve"
	case strings.HasPrefix(lower, "/deny") || lower == "deny" || lower == "no":
		return "deny"
	case strings.HasPrefix(lower, "/stop") || strings.HasPrefix(lower, "stop"):
		return "stop"
	case strings.HasPrefix(lower, "/status"):
		return "status"
	case strings.ContainsRune(lower, '?'):
		return "question"
	case strings.HasPrefix(lower, "status"):
		return "status"
	default:
		return "message"
	}
}

// EnqueueDrain adds an item to the drain queue. Idempotent by item.ID.
func (m *HandOffManager) EnqueueDrain(item DrainItem) DrainItem {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.items[item.ID]; ok {
		return *existing
	}
	if item.Intent == "" {
		item.Intent = ExtractIntent(item.Text)
	}
	if item.CreatedAt.IsZero() {
		item.CreatedAt = m.now()
	}
	copyItem := item
	m.items[item.ID] = &copyItem
	return copyItem
}

// ConfirmDrain marks an item confirmed (idempotent). Returns false if not found.
func (m *HandOffManager) ConfirmDrain(itemID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	item, ok := m.items[itemID]
	if !ok {
		return false
	}
	item.Confirmed = true
	return true
}

// PendingQuestions returns unconfirmed question items in deterministic Seq order.
func (m *HandOffManager) PendingQuestions() []DrainItem {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []DrainItem
	for _, it := range m.items {
		if !it.Confirmed && it.Intent == "question" {
			out = append(out, *it)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Seq != out[j].Seq {
			return out[i].Seq < out[j].Seq
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out
}

// DrainUnconfirmed invokes fn for each unconfirmed item and confirms it on nil error.
func (m *HandOffManager) DrainUnconfirmed(fn func(DrainItem) error) int {
	m.mu.Lock()
	var pending []DrainItem
	for _, it := range m.items {
		if !it.Confirmed {
			pending = append(pending, *it)
		}
	}
	m.mu.Unlock()

	sort.Slice(pending, func(i, j int) bool { return pending[i].Seq < pending[j].Seq })

	confirmed := 0
	for _, it := range pending {
		if fn != nil {
			if err := fn(it); err != nil {
				continue
			}
		}
		if m.ConfirmDrain(it.ID) {
			confirmed++
		}
	}
	return confirmed
}

// CacheIcon stores a Slack bot/user icon URL in memory.
func (m *HandOffManager) CacheIcon(key, url string) {
	m.mu.Lock()
	m.iconCache[key] = url
	m.mu.Unlock()
}

// LookupIcon returns a cached Slack icon URL.
func (m *HandOffManager) LookupIcon(key string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.iconCache[key]
	return v, ok
}
