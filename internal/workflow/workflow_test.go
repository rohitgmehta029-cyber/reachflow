package workflow

import (
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/channel"
	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/nudge"
)

var start = time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)

func request() Request {
	p := nudge.DefaultPolicy() // 1h, then daily, 4 max, quiet 21-9
	return Request{
		UserID:    "u_42",
		Journey:   "onboarding",
		Stage:     "verify_email",
		EnteredAt: start,
		TimeZone:  "UTC",
		Priority:  nudge.High,
		Contact:   Contact{Email: "a@example.com", Phone: "+15550100"},
		Policy:    p,
	}
}

type harness struct {
	env   *testsuite.TestWorkflowEnvironment
	fakes map[nudge.Channel]*channel.Fake
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.SetStartTime(start)
	router, fakes := channel.FakeRouter(nil)
	env.RegisterWorkflow(NudgeWorkflow)
	env.RegisterActivity(&Activities{Sender: router})
	return &harness{env: env, fakes: fakes}
}

func (h *harness) run(t *testing.T, req Request) Status {
	t.Helper()
	h.env.ExecuteWorkflow(NudgeWorkflow, req)
	if !h.env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := h.env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var s Status
	if err := h.env.GetWorkflowResult(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestExhaustsCapAndRotatesChannels(t *testing.T) {
	h := newHarness(t)
	s := h.run(t, request())
	if s.Outcome != OutcomeExhausted || s.Sent != 4 {
		t.Fatalf("got %s, want exhausted after 4 sent", Describe(s))
	}
	want := []nudge.Channel{nudge.WhatsApp, nudge.Email, nudge.SMS, nudge.WhatsApp}
	for i, a := range s.Attempts {
		if a.Channel != want[i] {
			t.Errorf("nudge %d on %s, want %s", i, a.Channel, want[i])
		}
	}
	if got := len(h.fakes[nudge.WhatsApp].Sent()); got != 2 {
		t.Errorf("whatsapp sent %d, want 2", got)
	}
}

func TestSendTimesMatchPlanAndRespectQuietHours(t *testing.T) {
	h := newHarness(t)
	req := request()
	req.TimeZone = "Asia/Kolkata"
	// 15:00 UTC is 20:30 in Kolkata, so the first nudge (due 21:30) waits for 09:00.
	req.EnteredAt = time.Date(2026, 3, 2, 15, 0, 0, 0, time.UTC)
	h.env.SetStartTime(req.EnteredAt)
	s := h.run(t, req)

	loc, _ := time.LoadLocation(req.TimeZone)
	plan := nudge.Plan(req.Policy, req.EnteredAt, loc)
	for i, a := range s.Attempts {
		if !a.SentAt.Equal(plan[i].SendAt) {
			t.Errorf("nudge %d sent at %v, plan says %v", i, a.SentAt, plan[i].SendAt)
		}
		if req.Policy.InQuietHours(a.SentAt, loc) {
			t.Errorf("nudge %d sent in quiet hours: %v", i, a.SentAt.In(loc))
		}
	}
	if got := s.Attempts[0].SentAt.In(loc).Hour(); got != 9 {
		t.Errorf("first nudge at %02d:00 local, want 09:00", got)
	}
}

func TestCompletionSignalStopsNudges(t *testing.T) {
	h := newHarness(t)
	// First nudge goes at +1h; the user finishes at +2h, before the second.
	h.env.RegisterDelayedCallback(func() {
		h.env.SignalWorkflow(SignalStageCompleted, nil)
	}, 2*time.Hour)
	s := h.run(t, request())
	if s.Outcome != OutcomeCompleted || s.Sent != 1 {
		t.Fatalf("got %s, want completed after 1 sent", Describe(s))
	}
}

func TestCompletionBeforeFirstNudgeSendsNothing(t *testing.T) {
	h := newHarness(t)
	h.env.RegisterDelayedCallback(func() {
		h.env.SignalWorkflow(SignalStageCompleted, nil)
	}, 10*time.Minute)
	s := h.run(t, request())
	if s.Outcome != OutcomeCompleted || s.Sent != 0 || len(s.Attempts) != 0 {
		t.Fatalf("got %+v, want completed with nothing sent", s)
	}
}

func TestTransientFailuresAreRetried(t *testing.T) {
	h := newHarness(t)
	h.fakes[nudge.WhatsApp].FailNext(2) // MaxSendAttempts is 3
	req := request()
	req.Policy.MaxNudges = 1
	s := h.run(t, req)
	if s.Sent != 1 || !s.Attempts[0].Sent {
		t.Fatalf("got %+v, want the first nudge delivered on the third try", s)
	}
	if got := h.fakes[nudge.WhatsApp].Attempts(); got != 3 {
		t.Fatalf("whatsapp attempts %d, want 3", got)
	}
}

func TestRetryCapThenFallbackToNextChannel(t *testing.T) {
	h := newHarness(t)
	h.fakes[nudge.WhatsApp].FailAlways()
	req := request()
	req.Policy.MaxNudges = 2
	s := h.run(t, req)
	if s.Attempts[0].Sent || s.Attempts[0].Error == "" {
		t.Fatalf("whatsapp nudge should fail after retries: %+v", s.Attempts[0])
	}
	if got := h.fakes[nudge.WhatsApp].Attempts(); got != int(req.Policy.MaxSendAttempts) {
		t.Fatalf("whatsapp attempts %d, want cap of %d", got, req.Policy.MaxSendAttempts)
	}
	if !s.Attempts[1].Sent || s.Attempts[1].Channel != nudge.Email {
		t.Fatalf("second nudge should fall back to email: %+v", s.Attempts[1])
	}
	if s.Outcome != OutcomeExhausted || s.Sent != 1 {
		t.Fatalf("got %s", Describe(s))
	}
}

func TestMissingAddressIsSkipped(t *testing.T) {
	h := newHarness(t)
	req := request()
	req.Contact.Phone = ""
	req.Policy.MaxNudges = 2
	s := h.run(t, req)
	if s.Attempts[0].Skipped == "" || s.Attempts[0].Sent {
		t.Fatalf("whatsapp without a phone should be skipped: %+v", s.Attempts[0])
	}
	if !s.Attempts[1].Sent {
		t.Fatalf("email should still go: %+v", s.Attempts[1])
	}
}

func TestInvalidInputFailsFast(t *testing.T) {
	h := newHarness(t)
	req := request()
	req.TimeZone = "Not/AZone"
	h.env.ExecuteWorkflow(NudgeWorkflow, req)
	if h.env.GetWorkflowError() == nil {
		t.Fatal("expected an error for a bad time zone")
	}
}

func TestStatusQuery(t *testing.T) {
	h := newHarness(t)
	h.env.RegisterDelayedCallback(func() {
		v, err := h.env.QueryWorkflow(QueryStatus)
		if err != nil {
			t.Errorf("query: %v", err)
			return
		}
		var s Status
		if err := v.Get(&s); err != nil {
			t.Errorf("decode: %v", err)
			return
		}
		if s.Outcome != OutcomeRunning || s.Sent != 1 {
			t.Errorf("mid-run status %+v, want running with 1 sent", s)
		}
	}, 2*time.Hour)
	h.run(t, request())
}

func TestPermanentFailureIsNotRetried(t *testing.T) {
	h := newHarness(t)
	h.fakes[nudge.WhatsApp].RejectAll()
	req := request()
	req.Policy.MaxNudges = 2
	s := h.run(t, req)
	if got := h.fakes[nudge.WhatsApp].Attempts(); got != 1 {
		t.Fatalf("whatsapp attempts %d, want 1 (no retries on a permanent error)", got)
	}
	if s.Attempts[0].Sent || !s.Attempts[1].Sent {
		t.Fatalf("want whatsapp failed and email sent: %+v", s.Attempts)
	}
}
