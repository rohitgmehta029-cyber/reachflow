// Command simulate runs the real NudgeWorkflow end to end in Temporal's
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

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/channel"
	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/nudge"
	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/workflow"
)

func main() {
	loc, _ := time.LoadLocation("Asia/Kolkata")
	entered := time.Date(2026, 3, 2, 20, 15, 0, 0, loc)

	policy := nudge.Policy{
		FirstDelay:      30 * time.Minute,
		Interval:        4 * time.Hour,
		MaxNudges:       4,
		MaxSendAttempts: 3,
		Channels:        []nudge.Channel{nudge.WhatsApp, nudge.SMS, nudge.Email, nudge.Voice},
		QuietStart:      21,
		QuietEnd:        9,
	}
	req := workflow.Request{
		UserID: "u_42", Journey: "checkout", Stage: "payment_pending",
		EnteredAt: entered, TimeZone: loc.String(), Priority: nudge.High,
		Contact: workflow.Contact{Email: "user42@example.com", Phone: "+919800000000"},
		Policy:  policy,
	}

	quiet := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	router, fakes := channel.FakeRouter(quiet)
	fakes[nudge.WhatsApp].FailNext(2) // provider blips twice, third try works
	fakes[nudge.SMS].RejectAll()      // e.g. number not SMS-capable: no retries

	var ts testsuite.WorkflowTestSuite
	ts.SetLogger(newNopLogger())
	env := ts.NewTestWorkflowEnvironment()
	env.SetStartTime(entered)
	env.RegisterWorkflow(workflow.NudgeWorkflow)
	env.RegisterActivity(&workflow.Activities{Sender: router})

	completeAfter := 17 * time.Hour // user pays the next afternoon
	completedAt := entered.Add(completeAfter)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(workflow.SignalStageCompleted, nil)
	}, completeAfter)

	fmt.Printf("Scenario: %s/%s for %s, time zone %s, quiet hours %02d:00-%02d:00\n",
		req.Journey, req.Stage, req.UserID, req.TimeZone, policy.QuietStart, policy.QuietEnd)
	fmt.Println("Planned (if the user never completes):")
	for _, s := range nudge.Plan(policy, entered, loc) {
		note := ""
		if s.Deferred {
			note = fmt.Sprintf("  (due %s, moved out of quiet hours)", s.Due.In(loc).Format("15:04"))
		}
		fmt.Printf("  #%d %-8s %s%s\n", s.Index+1, s.Channel, stamp(s.SendAt, loc), note)
	}
	fmt.Println()
	fmt.Printf("%s  stage_entered -> start workflow %s\n", stamp(entered, loc), req.ID())

	env.ExecuteWorkflow(workflow.NudgeWorkflow, req)
	if err := env.GetWorkflowError(); err != nil {
		fmt.Println("workflow error:", err)
		os.Exit(1)
	}
	var st workflow.Status
	_ = env.GetWorkflowResult(&st)

	printedCompletion := false
	printCompletion := func() {
		fmt.Printf("%s  user completes the stage -> signal %s, remaining nudges cancelled\n",
			stamp(completedAt, loc), workflow.SignalStageCompleted)
		printedCompletion = true
	}
	for _, a := range st.Attempts {
		if !printedCompletion && st.Outcome == workflow.OutcomeCompleted && completedAt.Before(a.SentAt) {
			printCompletion()
		}
		tries := fakes[a.Channel].Attempts()
		switch {
		case a.Sent:
			fmt.Printf("%s  nudge #%d via %-8s sent (provider calls: %d)\n", stamp(a.SentAt, loc), a.Index+1, a.Channel, tries)
		case a.Skipped != "":
			fmt.Printf("%s  nudge #%d via %-8s skipped: %s\n", stamp(a.SentAt, loc), a.Index+1, a.Channel, a.Skipped)
		default:
			fmt.Printf("%s  nudge #%d via %-8s failed, not retried further (provider calls: %d)\n", stamp(a.SentAt, loc), a.Index+1, a.Channel, tries)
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
