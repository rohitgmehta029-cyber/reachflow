package channel

import (
	"context"
	"errors"
	"testing"

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/nudge"
)

func TestFakeRetriesAndDedupe(t *testing.T) {
	f := NewFake(nudge.SMS, nil)
	f.FailNext(1)
	m := Message{IdempotencyKey: "k1", Channel: nudge.SMS, UserID: "u1"}
	if err := f.Send(context.Background(), m); !errors.Is(err, ErrTransient) {
		t.Fatalf("first send: %v", err)
	}
	if err := f.Send(context.Background(), m); err != nil {
		t.Fatalf("second send: %v", err)
	}
	if err := f.Send(context.Background(), m); err != nil {
		t.Fatalf("duplicate send: %v", err)
	}
	if got := len(f.Sent()); got != 1 {
		t.Fatalf("sent %d messages, want 1", got)
	}
	if f.Attempts() != 3 {
		t.Fatalf("attempts %d, want 3", f.Attempts())
	}
}

func TestRouterUnknownChannel(t *testing.T) {
	r, _ := FakeRouter(nil)
	if err := r.Send(context.Background(), Message{Channel: "fax"}); err == nil {
		t.Fatal("expected error for unknown channel")
	}
}
