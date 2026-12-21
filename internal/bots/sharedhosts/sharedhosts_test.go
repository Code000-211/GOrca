package sharedhosts

import (
	"crypto/ed25519"
	"errors"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/bots"
)

func TestSharedBotHostLifecycleAndBackoff(t *testing.T) {
	key, priv, err := GenerateHostKey("host-1")
	if err != nil {
		t.Fatalf("GenerateHostKey: %v", err)
	}
	reg := NewRegistry(10*time.Millisecond, 100*time.Millisecond)

	link, err := reg.Pair(key)
	if err != nil || link.Status != LinkPending {
		t.Fatalf("Pair: %+v err=%v", link, err)
	}
	if err := reg.Hold("host-1", HeldItem{ID: "h1", Kind: HeldSend, Payload: []byte("hello")}); err != nil {
		t.Fatalf("Hold: %v", err)
	}

	// Bad signature triggers exponential backoff.
	if _, _, err := reg.Accept("host-1", []byte("challenge"), make([]byte, ed25519.SignatureSize)); !errors.Is(err, bots.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}
	afterFail, _ := reg.Get("host-1")
	if afterFail.AcceptAttempts != 1 || afterFail.NextRetryAt.IsZero() {
		t.Fatalf("expected backoff scheduled, got %+v", afterFail)
	}

	// Valid signature activates link and releases held items.
	challenge := []byte("challenge-ok")
	sig := ed25519.Sign(priv, challenge)
	active, held, err := reg.Accept("host-1", challenge, sig)
	if err != nil || active.Status != LinkActive || len(held) != 1 {
		t.Fatalf("Accept failed: status=%v held=%d err=%v", active.Status, len(held), err)
	}

	// Answer routing.
	waiter := reg.RegisterAnswerWaiter("call-1")
	if !reg.RouteAnswer(Answer{CallID: "call-1", HostID: "host-1", Payload: []byte("pong")}) {
		t.Fatalf("expected RouteAnswer to deliver")
	}
	ans := <-waiter
	if string(ans.Payload) != "pong" {
		t.Fatalf("unexpected answer: %q", string(ans.Payload))
	}

	// Revocation blocks future holds and accepts.
	if err := reg.Revoke("host-1"); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if err := reg.Hold("host-1", HeldItem{ID: "h2", Kind: HeldCall}); !errors.Is(err, bots.ErrHostRevoked) {
		t.Fatalf("expected ErrHostRevoked, got %v", err)
	}
}
