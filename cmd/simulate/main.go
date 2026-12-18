// Command simulate runs the real ReminderWorkflow end to end in Temporal's
// in-memory test environment, with a scripted scenario and a fast-forwarded
// clock, and prints the timeline. It needs no server, Kafka or keys:
//
//	go run ./cmd/simulate
package main

import (
	"fmt"
	"log/slog"
	"os"
	"time"

	"go.temporal.io/sdk/testsuite"

	"github.com/rohitgmehta029-cyber/reachflow/internal/channel"
	"github.com/rohitgmehta029-cyber/reachflow/internal/reminder"
	"github.com/rohitgmehta029-cyber/reachflow/internal/workflow"
)

func main() {
	loc, _ := time.LoadLocation("Asia/Kolkata")
	entered := time.Date(2026, 3, 2, 20, 15, 0, 0, loc)

	policy := reminder.Policy{
		FirstDelay:      30 * time.Minute,
		Interval:        4 * time.Hour,
		MaxReminders:    4,
		MaxSendAttempts: 3,
		Channels:        []reminder.Channel{reminder.WhatsApp, reminder.SMS, reminder.Email, reminder.Voice},
		QuietStart:      21,
		QuietEnd:        9,
	}
	req := workflow.Request{
		UserID: "u_42", Flow: "onboarding", Task: "complete_profile",
		EnteredAt: entered, TimeZone: loc.String(), Priority: reminder.High,
		Contact: workflow.Contact{Email: "user42@example.com", Phone: "+919800000000"},
		Policy:  policy,
	}

	quiet := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	router, fakes := channel.FakeRouter(quiet)
	fakes[reminder.WhatsApp].FailNext(2) // provider blips twice, third try works
	fakes[reminder.SMS].RejectAll()      // e.g. number not SMS-capable: no retries

	var ts testsuite.WorkflowTestSuite
	ts.SetLogger(newNopLogger())
	env := ts.NewTestWorkflowEnvironment()
	env.SetStartTime(entered)
	env.RegisterWorkflow(workflow.ReminderWorkflow)
	env.RegisterActivity(&workflow.Activities{Sender: router})

	completeAfter := 17 * time.Hour // user pays the next afternoon
	completedAt := entered.Add(completeAfter)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(workflow.SignalTaskCompleted, nil)
	}, completeAfter)

	fmt.Printf("Scenario: %s/%s for %s, time zone %s, quiet hours %02d:00-%02d:00\n",
		req.Flow, req.Task, req.UserID, req.TimeZone, policy.QuietStart, policy.QuietEnd)
	fmt.Println("Planned (if the user never completes):")
	for _, s := range reminder.Plan(policy, entered, loc) {
		note := ""
		if s.Deferred {
			note = fmt.Sprintf("  (due %s, moved out of quiet hours)", s.Due.In(loc).Format("15:04"))
		}
		fmt.Printf("  #%d %-8s %s%s\n", s.Index+1, s.Channel, stamp(s.SendAt, loc), note)
	}
	fmt.Println()
	fmt.Printf("%s  task_assigned -> start workflow %s\n", stamp(entered, loc), req.ID())

	env.ExecuteWorkflow(workflow.ReminderWorkflow, req)
	if err := env.GetWorkflowError(); err != nil {
		fmt.Println("workflow error:", err)
		os.Exit(1)
	}
	var st workflow.Status
	_ = env.GetWorkflowResult(&st)

	printedCompletion := false
	printCompletion := func() {
		fmt.Printf("%s  user completes the task -> signal %s, remaining reminders cancelled\n",
			stamp(completedAt, loc), workflow.SignalTaskCompleted)
		printedCompletion = true
	}
	for _, a := range st.Attempts {
		if !printedCompletion && st.Outcome == workflow.OutcomeCompleted && completedAt.Before(a.SentAt) {
			printCompletion()
		}
		tries := fakes[a.Channel].Attempts()
		switch {
		case a.Sent:
			fmt.Printf("%s  reminder #%d via %-8s sent (provider calls: %d)\n", stamp(a.SentAt, loc), a.Index+1, a.Channel, tries)
		case a.Skipped != "":
			fmt.Printf("%s  reminder #%d via %-8s skipped: %s\n", stamp(a.SentAt, loc), a.Index+1, a.Channel, a.Skipped)
		default:
			fmt.Printf("%s  reminder #%d via %-8s failed, not retried further (provider calls: %d)\n", stamp(a.SentAt, loc), a.Index+1, a.Channel, tries)
		}
	}
	if !printedCompletion && st.Outcome == workflow.OutcomeCompleted {
		printCompletion()
	}
	fmt.Printf("\nResult: %s\n", workflow.Describe(st))
}

func stamp(t time.Time, loc *time.Location) string {
	return t.In(loc).Format("Mon 15:04")
}
