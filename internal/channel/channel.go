// Package channel delivers a rendered reminder over email, SMS or WhatsApp.
//
// The senders here are fakes: they log, record what they sent and can be told
// to fail, which is all the orchestrator needs to show retries and fallback.
// A real deployment swaps in provider clients behind the same interface.
package channel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/rohitgmehta029-cyber/reachflow/internal/reminder"
)

// Message is one reminder ready to send.
type Message struct {
	IdempotencyKey string           `json:"idempotency_key"`
	UserID         string           `json:"user_id"`
	Channel        reminder.Channel `json:"channel"`
	To             string           `json:"to"`
	Body           string           `json:"body"`
}

// Sender delivers a message. Implementations must treat a repeated
// IdempotencyKey as already sent, because retries can repeat a delivery that
// succeeded but whose acknowledgement was lost.
type Sender interface {
	Send(ctx context.Context, m Message) error
}

// ErrTransient marks a failure worth retrying (timeouts, 5xx, rate limits).
var ErrTransient = errors.New("transient delivery failure")

// ErrPermanent marks a failure that retrying cannot fix (bad key, invalid
// number, unapproved template). The activity stops retrying on it.
var ErrPermanent = errors.New("permanent delivery failure")

// Fake is an in-memory sender with optional scripted failures.
type Fake struct {
	Channel reminder.Channel
	Log     *slog.Logger

	mu        sync.Mutex
	sent      map[string]Message
	failNext  int
	attempts  int
	permanent bool
	rejectAll bool
}

// NewFake returns a fake sender for ch.
func NewFake(ch reminder.Channel, log *slog.Logger) *Fake {
	if log == nil {
		log = slog.Default()
	}
	return &Fake{Channel: ch, Log: log, sent: map[string]Message{}}
}

// FailNext makes the next n sends fail with ErrTransient.
func (f *Fake) FailNext(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNext = n
}

// FailAlways makes every send fail, as if the channel were down.
func (f *Fake) FailAlways() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.permanent = true
}

// RejectAll makes every send fail with ErrPermanent, as a provider does for
// a bad key or an unapproved template.
func (f *Fake) RejectAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rejectAll = true
}

// Send implements Sender.
func (f *Fake) Send(_ context.Context, m Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts++
	if _, dup := f.sent[m.IdempotencyKey]; dup {
		return nil // already delivered: retries must not double-send
	}
	if f.rejectAll {
		return fmt.Errorf("%s: rejected: %w", f.Channel, ErrPermanent)
	}
	if f.permanent || f.failNext > 0 {
		if f.failNext > 0 {
			f.failNext--
		}
		return fmt.Errorf("%s: %w", f.Channel, ErrTransient)
	}
	f.sent[m.IdempotencyKey] = m
	f.Log.Info("reminder sent", "channel", f.Channel, "user", m.UserID, "to", m.To, "key", m.IdempotencyKey)
	return nil
}

// Sent returns a copy of the delivered messages.
func (f *Fake) Sent() []Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Message, 0, len(f.sent))
	for _, m := range f.sent {
		out = append(out, m)
	}
	return out
}

// Attempts returns how many sends were tried, including failures and dups.
func (f *Fake) Attempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts
}

// Router picks the sender for a message's channel.
type Router map[reminder.Channel]Sender

// Send routes m to the sender for its channel.
func (r Router) Send(ctx context.Context, m Message) error {
	s, ok := r[m.Channel]
	if !ok {
		return fmt.Errorf("no sender for channel %q", m.Channel)
	}
	return s.Send(ctx, m)
}

// FakeRouter builds a router of fake senders for every channel.
func FakeRouter(log *slog.Logger) (Router, map[reminder.Channel]*Fake) {
	fakes := map[reminder.Channel]*Fake{
		reminder.Email:    NewFake(reminder.Email, log),
		reminder.SMS:      NewFake(reminder.SMS, log),
		reminder.WhatsApp: NewFake(reminder.WhatsApp, log),
		reminder.Voice:    NewFake(reminder.Voice, log),
	}
	r := Router{}
	for ch, f := range fakes {
		r[ch] = f
	}
	return r, fakes
}
