package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/bots"
)

const defaultBaseURL = "https://api.telegram.org"

// Compile-time check that Adapter satisfies bots.MessengerAdapter.
var _ bots.MessengerAdapter = (*Adapter)(nil)

// Config configures the Telegram Bot API adapter.
type Config struct {
	BotToken   string
	BaseURL    string       // Optional override (e.g., httptest.Server URL)
	HTTPClient *http.Client // Optional custom client
}

// Adapter implements bots.MessengerAdapter for the Telegram Bot API.
type Adapter struct {
	token   string
	baseURL string
	client  *http.Client

	mu       sync.Mutex
	closed   bool
	offset   int64
	handlers []bots.MessageHandler
}

// New constructs a Telegram Adapter.
func New(cfg Config) (*Adapter, error) {
	if strings.TrimSpace(cfg.BotToken) == "" {
		return nil, fmt.Errorf("%w: telegram bot token is required", bots.ErrInvalidToken)
	}
	base := strings.TrimRight(cfg.BaseURL, "/")
	if base == "" {
		base = defaultBaseURL
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 15 * time.Second}
	}
	return &Adapter{
		token:   cfg.BotToken,
		baseURL: base,
		client:  hc,
	}, nil
}

// Platform implements bots.MessengerAdapter.
func (a *Adapter) Platform() bots.Platform { return bots.PlatformTelegram }

// Send implements bots.MessengerAdapter via sendMessage.
func (a *Adapter) Send(ctx context.Context, msg bots.OutboundMessage) (bots.MessageReceipt, error) {
	if err := a.checkOpen(); err != nil {
		return bots.MessageReceipt{}, err
	}
	if strings.TrimSpace(msg.Text) == "" {
		return bots.MessageReceipt{}, bots.ErrEmptyMessage
	}
	body := map[string]any{
		"chat_id": msg.ChatID,
		"text":    msg.Text,
	}
	if msg.ParseMode == "markdownv2" {
		body["parse_mode"] = "MarkdownV2"
		body["text"] = EscapeMarkdownV2(msg.Text)
	} else if msg.ParseMode == "markdown" {
		body["parse_mode"] = "Markdown"
	}
	if msg.ThreadID != "" {
		if tid, err := strconv.Atoi(msg.ThreadID); err == nil {
			body["message_thread_id"] = tid
		}
	}
	if msg.ReplyToID != "" {
		if rid, err := strconv.Atoi(msg.ReplyToID); err == nil {
			body["reply_to_message_id"] = rid
		}
	}

	var resp struct {
		OK     bool `json:"ok"`
		Result struct {
			MessageID int64 `json:"message_id"`
			Date      int64 `json:"date"`
			Chat      struct {
				ID int64 `json:"id"`
			} `json:"chat"`
		} `json:"result"`
		Description string `json:"description"`
	}
	if err := a.call(ctx, "sendMessage", body, &resp); err != nil {
		return bots.MessageReceipt{}, err
	}
	sentAt := time.Now().UTC()
	if resp.Result.Date > 0 {
		sentAt = time.Unix(resp.Result.Date, 0).UTC()
	}
	return bots.MessageReceipt{
		Platform:  bots.PlatformTelegram,
		MessageID: strconv.FormatInt(resp.Result.MessageID, 10),
		ChatID:    msg.ChatID,
		SentAt:    sentAt,
	}, nil
}

// Edit implements bots.MessengerAdapter via editMessageText.
func (a *Adapter) Edit(ctx context.Context, chatID, messageID, text string) error {
	if err := a.checkOpen(); err != nil {
		return err
	}
	mid, err := strconv.Atoi(messageID)
	if err != nil {
		return fmt.Errorf("%w: invalid messageID %q", bots.ErrEmptyMessage, messageID)
	}
	return a.call(ctx, "editMessageText", map[string]any{
		"chat_id":    chatID,
		"message_id": mid,
		"text":       text,
	}, nil)
}

// Ack implements bots.MessengerAdapter via answerCallbackQuery.
func (a *Adapter) Ack(ctx context.Context, _ string, callbackQueryID string) error {
	if err := a.checkOpen(); err != nil {
		return err
	}
	return a.call(ctx, "answerCallbackQuery", map[string]any{
		"callback_query_id": callbackQueryID,
	}, nil)
}

// Subscribe registers an inbound message handler.
func (a *Adapter) Subscribe(_ context.Context, handler bots.MessageHandler) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return bots.ErrAdapterClosed
	}
	if handler != nil {
		a.handlers = append(a.handlers, handler)
	}
	return nil
}

// Close marks the adapter closed.
func (a *Adapter) Close() error {
	a.mu.Lock()
	a.closed = true
	a.handlers = nil
	a.mu.Unlock()
	return nil
}

// Update represents a minimal Telegram Bot API Update payload.
type Update struct {
	UpdateID int64 `json:"update_id"`
	Message  *struct {
		MessageID int64 `json:"message_id"`
		Date      int64 `json:"date"`
		Text      string `json:"text"`
		Chat      struct {
			ID int64 `json:"id"`
		} `json:"chat"`
		From *struct {
			ID        int64  `json:"id"`
			FirstName string `json:"first_name"`
			Username  string `json:"username"`
		} `json:"from"`
		MessageThreadID int64 `json:"message_thread_id"`
	} `json:"message"`
}

// PollOnce fetches pending updates via getUpdates and dispatches them to subscribers.
func (a *Adapter) PollOnce(ctx context.Context) (int, error) {
	if err := a.checkOpen(); err != nil {
		return 0, err
	}
	a.mu.Lock()
	offset := a.offset
	a.mu.Unlock()

	var resp struct {
		OK     bool     `json:"ok"`
		Result []Update `json:"result"`
	}
	if err := a.call(ctx, "getUpdates", map[string]any{
		"offset":  offset,
		"timeout": 0,
	}, &resp); err != nil {
		return 0, err
	}

	delivered := 0
	for _, u := range resp.Result {
		if u.UpdateID >= offset {
			offset = u.UpdateID + 1
		}
		if err := a.HandleUpdate(ctx, u); err != nil {
			return delivered, err
		}
		delivered++
	}
	a.mu.Lock()
	if offset > a.offset {
		a.offset = offset
	}
	a.mu.Unlock()
	return delivered, nil
}

// HandleUpdate normalizes a webhook or polled Update and delivers it to subscribers.
func (a *Adapter) HandleUpdate(ctx context.Context, u Update) error {
	if u.Message == nil {
		return nil
	}
	msg := bots.InboundMessage{
		Platform:  bots.PlatformTelegram,
		MessageID: strconv.FormatInt(u.Message.MessageID, 10),
		ChatID:    strconv.FormatInt(u.Message.Chat.ID, 10),
		Text:      u.Message.Text,
		Timestamp: time.Unix(u.Message.Date, 0).UTC(),
	}
	if u.Message.MessageThreadID != 0 {
		msg.ThreadID = strconv.FormatInt(u.Message.MessageThreadID, 10)
	}
	if u.Message.From != nil {
		msg.SenderID = strconv.FormatInt(u.Message.From.ID, 10)
		if u.Message.From.Username != "" {
			msg.SenderName = u.Message.From.Username
		} else {
			msg.SenderName = u.Message.From.FirstName
		}
	}

	a.mu.Lock()
	handlers := append([]bots.MessageHandler(nil), a.handlers...)
	a.mu.Unlock()

	for _, h := range handlers {
		if err := h(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}

// GetFileURL fetches file metadata via getFile and returns a download URL.
func (a *Adapter) GetFileURL(ctx context.Context, fileID string) (string, error) {
	if err := a.checkOpen(); err != nil {
		return "", err
	}
	var resp struct {
		OK     bool `json:"ok"`
		Result struct {
			FilePath string `json:"file_path"`
		} `json:"result"`
	}
	if err := a.call(ctx, "getFile", map[string]any{"file_id": fileID}, &resp); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/file/bot%s/%s", a.baseURL, a.token, resp.Result.FilePath), nil
}

func (a *Adapter) checkOpen() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return bots.ErrAdapterClosed
	}
	return nil
}

func (a *Adapter) call(ctx context.Context, method string, body any, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	endpoint := fmt.Sprintf("%s/bot%s/%s", a.baseURL, a.token, method)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	res, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return err
	}
	if res.StatusCode == http.StatusTooManyRequests {
		return fmt.Errorf("%w: telegram HTTP 429", bots.ErrRateLimited)
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("telegram %s failed: HTTP %d: %s", method, res.StatusCode, strings.TrimSpace(string(raw)))
	}
	var envelope struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return err
	}
	if !envelope.OK {
		return fmt.Errorf("telegram %s error: %s", method, envelope.Description)
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// EscapeMarkdownV2 escapes special characters per Telegram MarkdownV2 specification.
func EscapeMarkdownV2(s string) string {
	const special = `_*[]()~` + "`" + `>#+-=|{}.!`
	var b strings.Builder
	b.Grow(len(s) + 8)
	for _, r := range s {
		if strings.ContainsRune(special, r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}
