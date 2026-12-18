// Package workflow contains the Temporal workflow and activity that nudge a
// user through one journey stage until they complete it or the cap is hit.
package workflow

import (
	"fmt"
	"time"

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/nudge"
)

const (
	// TaskQueue is where workers poll for nudge work.
	TaskQueue = "nudges"
	// SignalStageCompleted tells a running workflow the user finished the step.
	SignalStageCompleted = "stage-completed"
	// QueryStatus returns the workflow's current Status.
	QueryStatus = "status"
)

// Contact holds where a user can be reached.
type Contact struct {
	Email string `json:"email,omitempty"`
	Phone string `json:"phone,omitempty"`
}

// Address returns the destination for ch, or "" if the user has none.
func (c Contact) Address(ch nudge.Channel) string {
	switch ch {
	case nudge.Email:
		return c.Email
	case nudge.SMS, nudge.WhatsApp, nudge.Voice:
		return c.Phone
	}
	return ""
}

// Request starts a nudge workflow for one user and one stage.
type Request struct {
	UserID    string         `json:"user_id"`
	Journey   string         `json:"journey"`
	Stage     string         `json:"stage"`
	EnteredAt time.Time      `json:"entered_at"`
	TimeZone  string         `json:"time_zone"`
	Priority  nudge.Priority `json:"priority"`
	Contact   Contact        `json:"contact"`
	Policy    nudge.Policy   `json:"policy"`
}

// ID is the workflow ID. It is derived from the event, so a redelivered
// "stage entered" event maps onto the workflow that already exists instead
// of starting a second one.
func (r Request) ID() string {
	return fmt.Sprintf("nudge/%s/%s/%s", r.Journey, r.Stage, r.UserID)
}

// Outcome is how a workflow ended.
type Outcome string

const (
	OutcomeCompleted Outcome = "completed" // user finished the stage
	OutcomeExhausted Outcome = "exhausted" // cap reached without completion
	OutcomeRunning   Outcome = "running"
)

// Attempt records one scheduled nudge.
type Attempt struct {
	Index   int           `json:"index"`
	Channel nudge.Channel `json:"channel"`
	SentAt  time.Time     `json:"sent_at"`
	Sent    bool          `json:"sent"`
	Skipped string        `json:"skipped,omitempty"`
	Error   string        `json:"error,omitempty"`
}

// Status is the workflow's result, also served by the status query.
type Status struct {
	Outcome  Outcome   `json:"outcome"`
	Attempts []Attempt `json:"attempts"`
	Sent     int       `json:"sent"`
}
