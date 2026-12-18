package ingest

import (
	"context"
	"errors"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/rohitgmehta029-cyber/event-nudge-orchestrator/internal/workflow"
)

// Temporal implements Orchestrator with a Temporal client.
type Temporal struct {
	Client client.Client
}

// Start implements Orchestrator. USE_EXISTING makes a duplicate start a no-op.
func (t *Temporal) Start(ctx context.Context, req workflow.Request) error {
	_, err := t.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       req.ID(),
		TaskQueue:                workflow.TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		Priority:                 temporal.Priority{PriorityKey: req.Priority.Key()},
	}, workflow.NudgeWorkflow, req)
	return err
}

// Complete implements Orchestrator.
func (t *Temporal) Complete(ctx context.Context, workflowID string) error {
	err := t.Client.SignalWorkflow(ctx, workflowID, "", workflow.SignalStageCompleted, nil)
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return nil
	}
	return err
}
