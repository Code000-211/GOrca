package bots

import (
	"context"
	"errors"
	"time"
)

// Shared sentinel errors for the bots domain.
var (
	ErrPlatformUnsupported = errors.New("platform_unsupported")
	ErrInvalidCron         = errors.New("invalid_cron_expression")
	ErrInvalidBundle       = errors.New("invalid_bot_bundle")
	ErrInvalidSignature    = errors.New("invalid_signature")
	ErrInvalidToken        = errors.New("invalid_token")
	ErrTokenExpired        = errors.New("token_expired")
	ErrTokenReplayed       = errors.New("token_replayed")
	ErrHostRevoked         = errors.New("host_revoked")
	ErrHostNotFound        = errors.New("host_not_found")
	ErrNotFound            = errors.New("not_found")
	ErrAlreadyExists       = errors.New("already_exists")
	ErrRateLimited         = errors.New("rate_limited")
	ErrAdapterClosed       = errors.New("adapter_closed")
	ErrEmptyMessage        = errors.New("empty_message")
)

// Platform identifies a messaging transport platform.
type Platform string

const (
	PlatformTelegram Platform = "telegram"
	PlatformLark     Platform = "lark"
	PlatformFeishu   Platform = "feishu"
	PlatformIMessage Platform = "imessage"
	PlatformSlack    Platform = "slack"
)

// Attachment represents metadata for a media item attached to a message.
type Attachment struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"` // "image", "file", "audio", "video"
	FileName    string `json:"fileName,omitempty"`
	MimeType    string `json:"mimeType,omitempty"`
	SizeBytes   int64  `json:"sizeBytes,omitempty"`
	DownloadURL string `json:"downloadUrl,omitempty"`
}

// InboundMessage is a normalized message received from any messaging platform.
type InboundMessage struct {
	Platform    Platform          `json:"platform"`
	MessageID   string            `json:"messageId"`
	ChatID      string            `json:"chatId"`
	ThreadID    string            `json:"threadId,omitempty"`
	SenderID    string            `json:"senderId"`
	SenderName  string            `json:"senderName,omitempty"`
	Text        string            `json:"text"`
	Timestamp   time.Time         `json:"timestamp"`
	Attachments []Attachment      `json:"attachments,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// OutboundMessage is a normalized message sent through any messaging platform.
type OutboundMessage struct {
	ChatID      string            `json:"chatId"`
	ThreadID    string            `json:"threadId,omitempty"`
	ReplyToID   string            `json:"replyToId,omitempty"`
	Text        string            `json:"text"`
	ParseMode   string            `json:"parseMode,omitempty"` // "plain", "markdown", "markdownv2", "card"
	Attachments []Attachment      `json:"attachments,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// MessageReceipt is returned after sending or editing a message.
type MessageReceipt struct {
	Platform  Platform  `json:"platform"`
	MessageID string    `json:"messageId"`
	ChatID    string    `json:"chatId"`
	SentAt    time.Time `json:"sentAt"`
}

// MessageHandler processes an inbound message delivered by a MessengerAdapter.
type MessageHandler func(ctx context.Context, msg InboundMessage) error

// MessengerAdapter is the unified transport interface implemented by Telegram,
// Lark/Feishu, and iMessage adapters.
type MessengerAdapter interface {
	Platform() Platform
	Send(ctx context.Context, msg OutboundMessage) (MessageReceipt, error)
	Edit(ctx context.Context, chatID, messageID, text string) error
	Ack(ctx context.Context, chatID, messageID string) error
	Subscribe(ctx context.Context, handler MessageHandler) error
	Close() error
}

// MessagingAdapter is an alias for MessengerAdapter.
type MessagingAdapter = MessengerAdapter
