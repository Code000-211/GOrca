package lark

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Code000-211/GORCA/internal/bots"
)

func TestLarkAdapterAndSignature(t *testing.T) {
	var tokenCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "tenant_access_token"):
			tokenCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code":                0,
				"tenant_access_token": "t-123",
				"expire":              7200,
			})
		case strings.Contains(r.URL.Path, "/messages"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{"message_id": "om_1"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	a, err := New(Config{
		AppID:      "cli_0123456789abcdef",
		AppSecret:  "secret",
		Region:     RegionFeishu,
		EncryptKey: "enc-key",
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer a.Close()

	if a.Platform() != bots.PlatformFeishu {
		t.Fatalf("expected feishu platform")
	}
	rec, err := a.Send(context.Background(), bots.OutboundMessage{ChatID: "oc_1", Text: "hello"})
	if err != nil || rec.MessageID != "om_1" {
		t.Fatalf("Send: %+v err=%v", rec, err)
	}
	// Second send reuses cached tenant token.
	_, err = a.Send(context.Background(), bots.OutboundMessage{ChatID: "oc_1", ReplyToID: "om_1", ThreadID: "t1", Text: "card body", ParseMode: "card"})
	if err != nil {
		t.Fatalf("Send card reply: %v", err)
	}
	if tokenCalls.Load() != 1 {
		t.Fatalf("expected tenant token cached (1 call), got %d", tokenCalls.Load())
	}

	// Verify webhook signature.
	body := []byte(`{"event":"im.message.receive_v1"}`)
	h := sha256.New()
	h.Write([]byte("1700000000" + "nonce1" + "enc-key"))
	h.Write(body)
	sig := hex.EncodeToString(h.Sum(nil))
	if !VerifyWebhookSignature("1700000000", "nonce1", "enc-key", body, sig) {
		t.Fatalf("expected valid webhook signature")
	}
	if VerifyWebhookSignature("1700000000", "nonce1", "enc-key", body, "bad") {
		t.Fatalf("expected invalid webhook signature rejected")
	}
}
