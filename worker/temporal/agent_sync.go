package temporal

import (
	"context"
	"time"

	"github.com/datazip-inc/olake-helm/worker/types"
	"github.com/datazip-inc/olake-helm/worker/utils"
	"github.com/datazip-inc/olake-helm/worker/utils/logger"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
)

const (
	// agentSyncPauseNote is the pause note olake-ui sets on a job's schedule while an agent sync
	// starts, with the agent flag on the schedule's sync input. It matches olake-ui's
	// temporal.AgentSyncPauseNote.
	agentSyncPauseNote = "agent sync starting"
	// agentSyncStartedNote replaces agentSyncPauseNote when the pause is lifted, as in olake-ui.
	agentSyncStartedNote = "agent sync started"
)

// clearAgentSyncFlag clears the agent flag from the job's schedule and lifts the agent sync's pause.
// olake-ui does this once it sees the agent's run start; this covers the case where it could not,
// such as a wait that timed out. It is cleanup, so a failure is logged and the sync goes on.
func (a *Activity) clearAgentSyncFlag(ctx context.Context, req *types.ExecutionRequest) {
	log := logger.Log(ctx)
	_, scheduleID := utils.SyncWorkflowAndScheduleID(req.ProjectID, req.JobID)
	handle := a.tempClient.ScheduleClient().GetHandle(ctx, scheduleID)

	err := utils.RetryWithBackoff(func() error {
		return handle.Update(ctx, client.ScheduleUpdateOptions{
			DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
				if !endAgentSync(&input.Description.Schedule) {
					return nil, temporal.ErrSkipScheduleUpdate
				}
				log.Info("clearing the agent flag left on the schedule", "jobID", req.JobID, "scheduleID", scheduleID)
				return &client.ScheduleUpdate{Schedule: &input.Description.Schedule}, nil
			},
		})
	}, 3, time.Second)
	if err != nil {
		log.Warn("failed to clear the agent flag from the schedule", "jobID", req.JobID, "scheduleID", scheduleID, "error", err)
	}
}

// endAgentSync clears the agent flag from the schedule's sync input and lifts the pause olake-ui
// set for the agent sync. A pause with another note (the user's, a clear destination's) stays, and
// a clear destination's input keeps its flag. It reports whether the schedule changed.
func endAgentSync(schedule *client.Schedule) bool {
	changed := clearAgentFlag(schedule.Action)
	if schedule.State != nil && schedule.State.Paused && schedule.State.Note == agentSyncPauseNote {
		schedule.State.Paused = false
		schedule.State.Note = agentSyncStartedNote
		changed = true
	}
	return changed
}

// clearAgentFlag clears the agent flag from the schedule's sync input; the rest of the input stays.
// A clear destination's input keeps its own flag. It reports whether the input changed.
func clearAgentFlag(action client.ScheduleAction) bool {
	workflowAction, ok := action.(*client.ScheduleWorkflowAction)
	if !ok || len(workflowAction.Args) != 1 {
		return false
	}
	payload, ok := workflowAction.Args[0].(*commonpb.Payload)
	if !ok {
		return false
	}
	var input types.ExecutionRequest
	if err := converter.GetDefaultDataConverter().FromPayload(payload, &input); err != nil {
		return false // an old schedule's input is only the job ID, with no flag
	}
	if !input.IsAIAgent || input.Command == types.ClearDestination {
		return false
	}
	input.IsAIAgent = false
	input.AIAgentName = ""
	workflowAction.Args = []any{input}
	return true
}
