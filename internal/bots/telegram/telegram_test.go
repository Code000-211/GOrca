package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Code000-211/GORCA/internal/bots"
)

func TestTelegramAdapterHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/sendMessage"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":     true,
				"result": map[string]any{"message_id": 101, "date": 1700000000, "chat": map[string]any{"id": 55}},
			})
		case strings.HasSuffix(r.URL.Path, "/editMessageText"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case strings.HasSuffix(r.URL.Path, "/answerCallbackQuery"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case strings.HasSuffix(r.URL.Path, "/getFile"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"file_path": "docs/a.png"}})
		case strings.HasSuffix(r.URL.Path, "/getUpdates"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"result": []map[string]any{
					{
						"update_id": 7,
						"message": map[string]any{
							"message_id": 202,
							"date":       1700000001,
							"text":       "hi bot",
							"chat":       map[string]any{"id": 55},
							"from":       map[string]any{"id": 9, "username": "alice"},
						},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	defer srv.Close()

	a, err := New(Config{BotToken: "123:abc", BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer a.Close()

	var got []bots.InboundMessage
	_ = a.Subscribe(context.Background(), func(_ context.Context, m bots.InboundMessage) error {
		got = append(got, m)
		return nil
	})
	rec, err := a.Send(context.Background(), bots.OutboundMessage{ChatID: "55", Text: "hello_world", ParseMode: "markdownv2"})
	if err != nil || rec.MessageID != "101" {
		t.Fatalf("Send: %+v err=%v", rec, err)
	}
	if err := a.Edit(context.Background(), "55", "101", "edited"); err != nil {
		t.Fatalf("Edit: %v", err)
	}
	if err := a.Ack(context.Background(), "55", "cb-1"); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	url, err := a.GetFileURL(context.Background(), "f1")
	if err != nil || !strings.Contains(url, "docs/a.png") {
		t.Fatalf("GetFileURL: %q err=%v", url, err)
	}
	n, err := a.PollOnce(context.Background())
	if err != nil || n != 1 || len(got) != 1 || got[0].SenderName != "alice" {
		t.Fatalf("PollOnce: n=%d got=%+v err=%v", n, got, err)
	}
	if err := a.call(context.Background(), "rateLimitTest", map[string]any{}, nil); !errors.Is(err, bots.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}
	if gotEsc := EscapeMarkdownV2("a_b*c!"); gotEsc != `a\_b\*c\!` {
		t.Fatalf("EscapeMarkdownV2: %q", gotEsc)
	}
}
