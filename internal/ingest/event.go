// Package ingest turns journey stage events into workflow starts and signals.
// It is transport-agnostic: the Kafka consumer and the HTTP endpoint both
// call Handler.Handle.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/nudge"
	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/workflow"
)

// Event types.
const (
	StageEntered   = "stage_entered"
	StageCompleted = "stage_completed"
)

// Event is the message on the stage-events topic.
type Event struct {
	ID         string           `json:"id"`
	Type       string           `json:"type"`
	UserID     string           `json:"user_id"`
	Journey    string           `json:"journey"`
	Stage      string           `json:"stage"`
	OccurredAt time.Time        `json:"occurred_at"`
	TimeZone   string           `json:"time_zone,omitempty"`
	Priority   nudge.Priority   `json:"priority,omitempty"`
	Contact    workflow.Contact `json:"contact,omitempty"`
}

// ErrInvalid marks an event that will never succeed. Consumers should log it
// and move on (or dead-letter it) instead of retrying forever.
var ErrInvalid = errors.New("invalid event")

// Decode parses and validates an event.
func Decode(b []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(b, &e); err != nil {
		return e, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if e.UserID == "" || e.Journey == "" || e.Stage == "" {
		return e, fmt.Errorf("%w: user_id, journey and stage are required", ErrInvalid)
	}
	switch e.Type {
	case StageEntered, StageCompleted:
	default:
		return e, fmt.Errorf("%w: unknown type %q", ErrInvalid, e.Type)
	}
	if e.TimeZone == "" {
		e.TimeZone = "UTC"
	}
	if _, err := time.LoadLocation(e.TimeZone); err != nil {
		return e, fmt.Errorf("%w: time_zone: %v", ErrInvalid, err)
	}
	return e, nil
}

// Orchestrator is the part of Temporal the handler needs.
type Orchestrator interface {
	// Start starts the workflow, or does nothing if one with the same ID is
	// already running.
	Start(ctx context.Context, req workflow.Request) error
	// Complete signals the stage's workflow. A missing workflow is not an
	// error: the user may have finished before any nudge was due.
	Complete(ctx context.Context, workflowID string) error
}

// Handler maps events to orchestrator calls.
type Handler struct {
	Orch Orchestrator
	// PolicyFor picks the policy for a journey stage. Nil means the default.
	PolicyFor func(journey, stage string) nudge.Policy
}

// Handle processes one event. It is safe to call more than once with the same
// event, which is what at-least-once delivery from Kafka requires.
func (h *Handler) Handle(ctx context.Context, e Event) error {
	req := workflow.Request{
		UserID:    e.UserID,
		Journey:   e.Journey,
		Stage:     e.Stage,
		EnteredAt: e.OccurredAt,
		TimeZone:  e.TimeZone,
		Priority:  e.Priority,
		Contact:   e.Contact,
	}
	switch e.Type {
	case StageEntered:
		req.Policy = nudge.DefaultPolicy()
		if h.PolicyFor != nil {
			req.Policy = h.PolicyFor(e.Journey, e.Stage)
		}
		return h.Orch.Start(ctx, req)
	case StageCompleted:
		return h.Orch.Complete(ctx, req.ID())
	}
	return fmt.Errorf("%w: unknown type %q", ErrInvalid, e.Type)
}
