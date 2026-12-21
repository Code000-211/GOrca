package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Code000-211/GORCA/internal/bots"
	"github.com/Code000-211/GORCA/internal/bots/changes"
	"github.com/Code000-211/GORCA/internal/contracts"
)

func TestBotLifecycleAndBundle(t *testing.T) {
	ledger := changes.NewLedger(32)
	ch, _, cancel := ledger.Subscribe(8)
	defer cancel()

	eng := New(
		WithChangeLedger(ledger),
		WithExecutor(func(_ context.Context, _ Bot, input string, _ contracts.DispatchToken) (string, error) {
			return input, nil
		}),
	)

	b, err := eng.Create(context.Background(), Bot{
		ID:           "bot-1",
		Name:         "Reviewer",
		Agent:        "claude",
		QuietResults: true,
		Settings: map[string]string{
			"theme":     "dark",
			"api_token": "super-secret",
		},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if b.MemoryAnchor == "" {
		t.Fatalf("expected default memory anchor")
	}
	n := <-ch
	if n.Kind != changes.NoticeBotCreated || n.BotID != "bot-1" {
		t.Fatalf("unexpected notice: %+v", n)
	}

	// Quiet result filtering.
	out, err := eng.RunTask(context.Background(), "bot-1", "task-1", 1, "no_change")
	if err != nil || out != "" {
		t.Fatalf("expected quiet result suppressed, got %q err=%v", out, err)
	}
	out, err = eng.RunTask(context.Background(), "bot-1", "task-2", 2, "found 2 bugs")
	if err != nil || out != "found 2 bugs" {
		t.Fatalf("expected non-quiet output, got %q err=%v", out, err)
	}

	// Bundle export strips secrets and imports cleanly into a fresh engine.
	raw, err := eng.ExportBundle("bot-1")
	if err != nil {
		t.Fatalf("ExportBundle: %v", err)
	}
	if strings.Contains(string(raw), "super-secret") {
		t.Fatalf("bundle leaked secret: %s", string(raw))
	}
	eng2 := New()
	imported, err := eng2.ImportBundle(context.Background(), raw)
	if err != nil {
		t.Fatalf("ImportBundle: %v", err)
	}
	if imported.ID != "bot-1" || imported.Settings["theme"] != "dark" {
		t.Fatalf("unexpected imported bot: %+v", imported)
	}
	if _, err := eng2.ImportBundle(context.Background(), []byte(`{"schemaVersion":99}`)); !errors.Is(err, bots.ErrInvalidBundle) {
		t.Fatalf("expected ErrInvalidBundle, got %v", err)
	}
}

func TestBotChangesNonBlockingFanOut(t *testing.T) {
	ledger := changes.NewLedger(10)
	_, dropped, cancel := ledger.Subscribe(2)
	defer cancel()

	for i := 0; i < 10; i++ {
		ledger.Record("bot-x", changes.NoticeSettings, "ui", []string{"name"}, nil)
	}
	if dropped() == 0 {
		t.Fatalf("expected slow subscriber to drop events instead of blocking writer")
	}
	if len(ledger.Since(5)) != 5 {
		t.Fatalf("expected 5 notices after seq 5, got %d", len(ledger.Since(5)))
	}
}
