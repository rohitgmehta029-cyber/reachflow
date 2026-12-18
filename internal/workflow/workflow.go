package workflow

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	_ "time/tzdata" // time zones must load the same way on every worker
)

// ReminderWorkflow waits for each reminder's slot, sends it on the next channel in
// the rotation, and stops as soon as the task-completed signal arrives.
//
// Determinism: all time comes from workflow.Now and timers, all I/O happens in
// the SendReminder activity, and the schedule is computed by the pure functions
// in package reminder.
func ReminderWorkflow(ctx workflow.Context, req Request) (Status, error) {
	if err := req.Policy.Validate(); err != nil {
		return Status{}, temporal.NewNonRetryableApplicationError("invalid policy", "InvalidPolicy", err)
	}
	loc, err := time.LoadLocation(req.TimeZone)
	if err != nil {
		return Status{}, temporal.NewNonRetryableApplicationError("invalid time zone", "InvalidTimeZone", err)
	}
	logger := workflow.GetLogger(ctx)

	status := Status{Outcome: OutcomeRunning}
	if err := workflow.SetQueryHandler(ctx, QueryStatus, func() (Status, error) { return status, nil }); err != nil {
		return status, err
	}

	completed := false
	done := workflow.GetSignalChannel(ctx, SignalTaskCompleted)

	// waitUntil sleeps until t unless the completion signal arrives first.
	waitUntil := func(t time.Time) {
		d := t.Sub(workflow.Now(ctx))
		if d <= 0 {
			// Drain a signal that is already waiting.
			if done.ReceiveAsync(nil) {
				completed = true
			}
			return
		}
		timerCtx, cancel := workflow.WithCancel(ctx)
		defer cancel()
		sel := workflow.NewSelector(ctx)
		sel.AddFuture(workflow.NewTimer(timerCtx, d), func(workflow.Future) {})
		sel.AddReceive(done, func(c workflow.ReceiveChannel, _ bool) {
			c.Receive(ctx, nil)
			completed = true
		})
		sel.Select(ctx)
	}

	start := req.EnteredAt
	if start.IsZero() {
		start = workflow.Now(ctx)
	}

	var prevSend time.Time
	for i := 0; i < req.Policy.MaxReminders; i++ {
		_, sendAt := req.Policy.Next(start, prevSend, i, loc)
		prevSend = sendAt // planned time, so retries don't shift the schedule
		waitUntil(sendAt)
		if completed {
			break
		}

		ch := req.Policy.ChannelFor(i)
		attempt := Attempt{Index: i, Channel: ch, SentAt: workflow.Now(ctx)}
		to := req.Contact.Address(ch)
		if to == "" {
			attempt.Skipped = "no address for channel"
			status.Attempts = append(status.Attempts, attempt)
			continue
		}

		actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    5 * time.Second,
				BackoffCoefficient: 2,
				MaximumInterval:    5 * time.Minute,
				MaximumAttempts:    req.Policy.MaxSendAttempts,
			},
			Priority: temporal.Priority{PriorityKey: req.Priority.Key()},
		})
		err := workflow.ExecuteActivity(actx, (*Activities).SendReminder, SendInput{
			Request: req, Index: i, Channel: ch, To: to,
		}).Get(ctx, nil)
		if err != nil {
			// Retries are exhausted for this channel. Record it and move on:
			// the next reminder rotates to another channel, which is the fallback.
			var cancelled *temporal.CanceledError
			if errors.As(err, &cancelled) {
				return status, err
			}
			attempt.Error = err.Error()
			logger.Warn("reminder failed after retries", "index", i, "channel", ch, "error", err)
		} else {
			attempt.Sent = true
			status.Sent++
		}
		status.Attempts = append(status.Attempts, attempt)
	}

	// A completion that arrives during the last send still counts.
	if !completed && done.ReceiveAsync(nil) {
		completed = true
	}
	if completed {
		status.Outcome = OutcomeCompleted
	} else {
		status.Outcome = OutcomeExhausted
	}
	logger.Info("reminder workflow finished", "outcome", status.Outcome, "sent", status.Sent)
	return status, nil
}

// Describe is a short human summary used in logs and the CLI.
func Describe(s Status) string {
	return fmt.Sprintf("%s after %d sent of %d scheduled", s.Outcome, s.Sent, len(s.Attempts))
}
