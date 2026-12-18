package ingest

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// Consumer reads stage events from Kafka with at-least-once semantics: an
// offset is committed only after the event has been handled.
type Consumer struct {
	Reader  *kafka.Reader
	Handler *Handler
	Log     *slog.Logger
}

// Run consumes until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	for {
		msg, err := c.Reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		c.handle(ctx, msg)
		if err := c.Reader.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			c.Log.Error("commit failed", "offset", msg.Offset, "error", err)
		}
	}
}

// handle retries transient failures with backoff and skips invalid events.
// Workflow IDs make the retries safe.
func (c *Consumer) handle(ctx context.Context, msg kafka.Message) {
	e, err := Decode(msg.Value)
	if err != nil {
		c.Log.Warn("skipping invalid event", "offset", msg.Offset, "error", err)
		return
	}
	backoff := 200 * time.Millisecond
	for {
		err := c.Handler.Handle(ctx, e)
		if err == nil || errors.Is(err, ErrInvalid) {
			if err != nil {
				c.Log.Warn("skipping invalid event", "id", e.ID, "error", err)
			}
			return
		}
		c.Log.Error("handle failed, retrying", "id", e.ID, "error", err, "backoff", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}
