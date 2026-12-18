package workflow

import (
	"context"
	"errors"
	"fmt"

	"go.temporal.io/sdk/temporal"

	"github.com/rohitgmehta029-cyber/reachflow/internal/channel"
	"github.com/rohitgmehta029-cyber/reachflow/internal/reminder"
)

// SendInput is the activity's argument.
type SendInput struct {
	Request Request          `json:"request"`
	Index   int              `json:"index"`
	Channel reminder.Channel `json:"channel"`
	To      string           `json:"to"`
}

// Activities holds the dependencies activities need. Keep them here, not in
// the workflow, so the workflow stays deterministic.
type Activities struct {
	Sender channel.Sender
}

// SendReminder renders and delivers one reminder. The idempotency key is stable per
// workflow and reminder index, so a Temporal retry after a lost acknowledgement
// cannot make the provider send twice.
func (a *Activities) SendReminder(ctx context.Context, in SendInput) error {
	msg := channel.Message{
		IdempotencyKey: fmt.Sprintf("%s#%d", in.Request.ID(), in.Index),
		UserID:         in.Request.UserID,
		Channel:        in.Channel,
		To:             in.To,
		Body:           Render(in.Request, in.Index),
	}
	err := a.Sender.Send(ctx, msg)
	if errors.Is(err, channel.ErrPermanent) {
		// Don't burn the retry budget on errors that will never succeed.
		return temporal.NewNonRetryableApplicationError(err.Error(), "PermanentDeliveryFailure", err)
	}
	return err
}

// Render builds the message text. Real copy would come from templates.
func Render(r Request, index int) string {
	if index == 0 {
		return fmt.Sprintf("You're one step away: finish %q to continue your %s.", r.Task, r.Flow)
	}
	return fmt.Sprintf("Reminder: %q is still waiting for you in your %s.", r.Task, r.Flow)
}
