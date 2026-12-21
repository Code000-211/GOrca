package lark

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/bots"
)

// Region selects Feishu (China) or Lark (international), mirroring connector-bot-lark-contract.ts.
type Region string

const (
	RegionFeishu Region = "feishu"
	RegionLark   Region = "lark"
)

// AppIDPattern matches the Lark SDK requirement: ^cli_[0-9a-fA-F]{16}$.
var AppIDPattern = regexp.MustCompile(`^cli_[0-9a-fA-F]{16}$`)

// Endpoints holds region-specific Lark/Feishu base URLs.
type Endpoints struct {
	Region          Region
	OpenAPIBaseURL  string
	AccountsBaseURL string
	ConsoleURL      string
	AdminConsoleURL string
}

// RegionEndpoints returns the canonical endpoints for region.
func RegionEndpoints(region Region) Endpoints {
	if region == RegionFeishu {
		return Endpoints{
			Region:          RegionFeishu,
			OpenAPIBaseURL:  "https://open.feishu.cn",
			AccountsBaseURL: "https://accounts.feishu.cn",
			ConsoleURL:      "https://open.feishu.cn/app",
			AdminConsoleURL: "https://feishu.cn/admin",
		}
	}
	return Endpoints{
		Region:          RegionLark,
		OpenAPIBaseURL:  "https://open.larksuite.com",
		AccountsBaseURL: "https://accounts.larksuite.com",
		ConsoleURL:      "https://open.larksuite.com/app",
		AdminConsoleURL: "https://www.larksuite.com/admin",
	}
}

// BaseTenantScopes mirrors LARK_BASE_TENANT_SCOPES.
var BaseTenantScopes = []string{
	"im:message:send_as_bot",
	"im:message:update",
	"im:message.p2p_msg:readonly",
	"im:message.group_at_msg:readonly",
	"im:message:readonly",
	"im:message.reactions:write_only",
	"im:resource",
	"im:chat:read",
	"im:chat.members:read",
	"im:chat.members:bot_access",
}

// TenantEvents mirrors LARK_TENANT_EVENTS.
var TenantEvents = []string{
	"im.message.receive_v1",
	"im.chat.member.bot.added_v1",
	"im.chat.member.bot.deleted_v1",
}

// Callbacks mirrors LARK_CALLBACKS.
var Callbacks = []string{"card.action.trigger"}

// Compile-time check that Adapter satisfies bots.MessengerAdapter.
var _ bots.MessengerAdapter = (*Adapter)(nil)

// Config configures the Lark/Feishu adapter.
type Config struct {
	AppID      string
	AppSecret  string
	Region     Region
	EncryptKey string       // Used for webhook signature verification
	BaseURL    string       // Optional override for httptest
	HTTPClient *http.Client // Optional custom client
}

// Adapter implements bots.MessengerAdapter for Lark/Feishu.
type Adapter struct {
	appID      string
	appSecret  string
	region     Region
	encryptKey string
	baseURL    string
	client     *http.Client

	mu          sync.Mutex
	closed      bool
	tenantToken string
	tokenExpiry time.Time
	handlers    []bots.MessageHandler
}

// New constructs a Lark/Feishu Adapter.
func New(cfg Config) (*Adapter, error) {
	if !AppIDPattern.MatchString(cfg.AppID) {
		return nil, fmt.Errorf("%w: appId %q does not match cli_[0-9a-fA-F]{16}", bots.ErrInvalidToken, cfg.AppID)
	}
	if strings.TrimSpace(cfg.AppSecret) == "" {
		return nil, fmt.Errorf("%w: appSecret is required", bots.ErrInvalidToken)
	}
	region := cfg.Region
	if region == "" {
		region = RegionLark
	}
	base := strings.TrimRight(cfg.BaseURL, "/")
	if base == "" {
		base = RegionEndpoints(region).OpenAPIBaseURL
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 15 * time.Second}
	}
	return &Adapter{
		appID:      cfg.AppID,
		appSecret:  cfg.AppSecret,
		region:     region,
		encryptKey: cfg.EncryptKey,
		baseURL:    base,
		client:     hc,
	}, nil
}

// Platform implements bots.MessengerAdapter.
func (a *Adapter) Platform() bots.Platform {
	if a.region == RegionFeishu {
		return bots.PlatformFeishu
	}
	return bots.PlatformLark
}

// TenantAccessToken returns a cached or freshly fetched tenant_access_token.
func (a *Adapter) TenantAccessToken(ctx context.Context) (string, error) {
	a.mu.Lock()
	if a.tenantToken != "" && time.Now().Before(a.tokenExpiry) {
		tok := a.tenantToken
		a.mu.Unlock()
		return tok, nil
	}
	a.mu.Unlock()

	payload, _ := json.Marshal(map[string]string{
		"app_id":     a.appID,
		"app_secret": a.appSecret,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/open-apis/auth/v3/tenant_access_token/internal", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := a.client.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return "", err
	}
	var resp struct {
		Code              int    `json:"code"`
		Msg               string `json:"msg"`
		TenantAccessToken string `json:"tenant_access_token"`
		Expire            int    `json:"expire"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return "", err
	}
	if resp.Code != 0 || resp.TenantAccessToken == "" {
		return "", fmt.Errorf("lark tenant token error (code %d): %s", resp.Code, resp.Msg)
	}
	ttl := time.Duration(resp.Expire-60) * time.Second
	if ttl < 10*time.Second {
		ttl = 10 * time.Second
	}
	a.mu.Lock()
	a.tenantToken = resp.TenantAccessToken
	a.tokenExpiry = time.Now().Add(ttl)
	a.mu.Unlock()
	return resp.TenantAccessToken, nil
}

// VerifyWebhookSignature verifies X-Lark-Signature = SHA256(timestamp + nonce + encryptKey + body).
func VerifyWebhookSignature(timestamp, nonce, encryptKey string, body []byte, signature string) bool {
	if encryptKey == "" || signature == "" {
		return false
	}
	h := sha256.New()
	h.Write([]byte(timestamp))
	h.Write([]byte(nonce))
	h.Write([]byte(encryptKey))
	h.Write(body)
	expected := hex.EncodeToString(h.Sum(nil))
	return subtle.ConstantTimeCompare([]byte(expected), []byte(strings.ToLower(signature))) == 1
}

// Send implements bots.MessengerAdapter.
func (a *Adapter) Send(ctx context.Context, msg bots.OutboundMessage) (bots.MessageReceipt, error) {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return bots.MessageReceipt{}, bots.ErrAdapterClosed
	}
	a.mu.Unlock()

	if strings.TrimSpace(msg.Text) == "" {
		return bots.MessageReceipt{}, bots.ErrEmptyMessage
	}
	tok, err := a.TenantAccessToken(ctx)
	if err != nil {
		return bots.MessageReceipt{}, err
	}

	msgType := "text"
	contentJSON := ""
	if msg.ParseMode == "card" {
		msgType = "interactive"
		contentJSON = BuildTextCard(msg.Metadata["title"], msg.Text)
	} else {
		cb, _ := json.Marshal(map[string]string{"text": msg.Text})
		contentJSON = string(cb)
	}

	endpoint := a.baseURL + "/open-apis/im/v1/messages?receive_id_type=chat_id"
	bodyMap := map[string]any{
		"receive_id": msg.ChatID,
		"msg_type":   msgType,
		"content":    contentJSON,
	}
	if msg.ReplyToID != "" {
		endpoint = a.baseURL + "/open-apis/im/v1/messages/" + msg.ReplyToID + "/reply"
		bodyMap = map[string]any{
			"msg_type":        msgType,
			"content":         contentJSON,
			"reply_in_thread": msg.ThreadID != "",
		}
	}

	raw, _ := json.Marshal(bodyMap)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return bots.MessageReceipt{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)

	res, err := a.client.Do(req)
	if err != nil {
		return bots.MessageReceipt{}, err
	}
	defer res.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return bots.MessageReceipt{}, err
	}
	var resp struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
		Data struct {
			MessageID string `json:"message_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBytes, &resp); err != nil {
		return bots.MessageReceipt{}, err
	}
	if resp.Code != 0 {
		return bots.MessageReceipt{}, fmt.Errorf("lark send error (code %d): %s", resp.Code, resp.Msg)
	}
	return bots.MessageReceipt{
		Platform:  a.Platform(),
		MessageID: resp.Data.MessageID,
		ChatID:    msg.ChatID,
		SentAt:    time.Now().UTC(),
	}, nil
}

// Edit implements bots.MessengerAdapter via PATCH /open-apis/im/v1/messages/:id.
func (a *Adapter) Edit(ctx context.Context, _, messageID, text string) error {
	tok, err := a.TenantAccessToken(ctx)
	if err != nil {
		return err
	}
	cb, _ := json.Marshal(map[string]string{"text": text})
	raw, _ := json.Marshal(map[string]string{"content": string(cb)})
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, a.baseURL+"/open-apis/im/v1/messages/"+messageID, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)
	res, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("lark edit failed: HTTP %d", res.StatusCode)
	}
	return nil
}

// Ack implements bots.MessengerAdapter (no-op acknowledgement for Lark).
func (a *Adapter) Ack(_ context.Context, _, _ string) error { return nil }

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

// Close closes the adapter.
func (a *Adapter) Close() error {
	a.mu.Lock()
	a.closed = true
	a.handlers = nil
	a.mu.Unlock()
	return nil
}

// BuildTextCard constructs a minimal Lark interactive card JSON string.
func BuildTextCard(title, body string) string {
	card := map[string]any{
		"elements": []map[string]any{
			{
				"tag": "div",
				"text": map[string]string{
					"tag":     "lark_md",
					"content": body,
				},
			},
		},
	}
	if title != "" {
		card["header"] = map[string]any{
			"title": map[string]string{
				"tag":     "plain_text",
				"content": title,
			},
		}
	}
	b, _ := json.Marshal(card)
	return string(b)
}
