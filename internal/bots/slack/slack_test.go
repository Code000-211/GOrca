package slack

import (
	"errors"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/bots"
)

func TestSlackHandOffTokenAndDrain(t *testing.T) {
	m := NewHandOffManager(time.Minute)
	tok, err := m.IssueToken("bot-1", "C123", "U123")
	if err != nil {
		t.Fatalf("IssueToken: %v", err)
	}
	if _, err := m.RedeemToken(tok.Token); err != nil {
		t.Fatalf("RedeemToken: %v", err)
	}
	if _, err := m.RedeemToken(tok.Token); !errors.Is(err, bots.ErrTokenReplayed) {
		t.Fatalf("expected ErrTokenReplayed, got %v", err)
	}
	if _, err := m.RedeemToken("unknown"); !errors.Is(err, bots.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken, got %v", err)
	}

	// Idempotent drain and ordered questions.
	m.EnqueueDrain(DrainItem{ID: "i2", Text: "What next?", Seq: 2})
	m.EnqueueDrain(DrainItem{ID: "i1", Text: "Status?", Seq: 1})
	m.EnqueueDrain(DrainItem{ID: "i1", Text: "duplicate", Seq: 1})

	qs := m.PendingQuestions()
	if len(qs) != 2 || qs[0].ID != "i1" || qs[1].ID != "i2" {
		t.Fatalf("unexpected question ordering: %+v", qs)
	}
	if n := m.DrainUnconfirmed(nil); n != 2 {
		t.Fatalf("expected 2 drained, got %d", n)
	}
	if n := m.DrainUnconfirmed(nil); n != 0 {
		t.Fatalf("expected 0 drained on second pass, got %d", n)
	}
	m.CacheIcon("bot-1", "https://example.com/icon.png")
	if u, ok := m.LookupIcon("bot-1"); !ok || u == "" {
		t.Fatalf("expected cached icon")
	}
}
