// Package workflow contains the Temporal workflow and activity that reminder a
// user through one flow task until they complete it or the cap is hit.
package workflow

import (
	"fmt"
	"time"

	"github.com/rohitgmehta029-cyber/reachflow/internal/reminder"
)

const (
	// TaskQueue is where workers poll for reminder work.
	TaskQueue = "reminders"
	// SignalTaskCompleted tells a running workflow the user finished the step.
	SignalTaskCompleted = "task-completed"
	// QueryStatus returns the workflow's current Status.
	QueryStatus = "status"
)

// Contact holds where a user can be reached.
type Contact struct {
	Email string `json:"email,omitempty"`
	Phone string `json:"phone,omitempty"`
}

// Address returns the destination for ch, or "" if the user has none.
func (c Contact) Address(ch reminder.Channel) string {
	switch ch {
	case reminder.Email:
		return c.Email
	case reminder.SMS, reminder.WhatsApp, reminder.Voice:
		return c.Phone
	}
	return ""
}

// Request starts a reminder workflow for one user and one task.
type Request struct {
	UserID    string            `json:"user_id"`
	Flow      string            `json:"flow"`
	Task      string            `json:"task"`
	EnteredAt time.Time         `json:"entered_at"`
	TimeZone  string            `json:"time_zone"`
	Priority  reminder.Priority `json:"priority"`
	Contact   Contact           `json:"contact"`
	Policy    reminder.Policy   `json:"policy"`
}

// ID is the workflow ID. It is derived from the event, so a redelivered
// "task entered" event maps onto the workflow that already exists instead
// of starting a second one.
func (r Request) ID() string {
	return fmt.Sprintf("reminder/%s/%s/%s", r.Flow, r.Task, r.UserID)
}

// Outcome is how a workflow ended.
type Outcome string

const (
	OutcomeCompleted Outcome = "completed" // user finished the task
	OutcomeExhausted Outcome = "exhausted" // cap reached without completion
	OutcomeRunning   Outcome = "running"
)

// Attempt records one scheduled reminder.
type Attempt struct {
	Index   int              `json:"index"`
	Channel reminder.Channel `json:"channel"`
	SentAt  time.Time        `json:"sent_at"`
	Sent    bool             `json:"sent"`
	Skipped string           `json:"skipped,omitempty"`
	Error   string           `json:"error,omitempty"`
}

// Status is the workflow's result, also served by the status query.
type Status struct {
	Outcome  Outcome   `json:"outcome"`
	Attempts []Attempt `json:"attempts"`
	Sent     int       `json:"sent"`
}
