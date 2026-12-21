package temporal

import (
	"context"
	"errors"
	"fmt"

	"github.com/datazip-inc/olake-helm/worker/constants"
	"github.com/datazip-inc/olake-helm/worker/database"
	"github.com/datazip-inc/olake-helm/worker/executor"
	"github.com/datazip-inc/olake-helm/worker/types"
	"github.com/datazip-inc/olake-helm/worker/utils"
	"github.com/datazip-inc/olake-helm/worker/utils/failure"
	"github.com/datazip-inc/olake-helm/worker/utils/logger"
	"github.com/datazip-inc/olake-helm/worker/utils/notifications"
	"github.com/datazip-inc/olake-helm/worker/utils/telemetry"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
)

type Activity struct {
	executor   *executor.AbstractExecutor
	indicator  executor.FailureIndicator
	db         *database.DB
	tempClient client.Client
}

func NewActivity(e *executor.AbstractExecutor, db *database.DB, c *Temporal) *Activity {
	return &Activity{executor: e, indicator: e.FailureIndicator(), db: db, tempClient: c.GetClient()}
}

func (a *Activity) ExecuteActivity(ctx context.Context, req *types.ExecutionRequest) (*types.ExecutorResponse, error) {
	log := logger.Log(ctx)
	log.Info("executing activity",
		"command", req.Command,
		"sourceType", req.ConnectorType,
		"version", req.Version,
		"workflowID", req.WorkflowID,
	)

	activity.RecordHeartbeat(ctx, "executing %s activity", req.Command)
	req.HeartbeatFunc = activity.RecordHeartbeat

	if req.Command == types.ClearDestination {
		jobDetails, err := a.db.GetJobData(ctx, req.JobID)
		if err != nil {
			return nil, err
		}

		// Clear-destination shares a job's index volume with its syncs, so it has
		// to read the same flag from the same row or the two would disagree about
		// a claim they both mount.
		indexRequired, err := jobDetails.IndexRequired()
		if err != nil {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidAdvanceSettings", err)
		}
		req.IndexRequired = indexRequired

		if err := utils.UpdateConfigForClearDestination(ctx, jobDetails, req); err != nil {
			return nil, err
		}
	}

	// base telemetry payload for non-sync commands; old CLI versions just ignore the file
	telemetry.WriteConfigs(req, telemetry.BasePayload(ctx, req))

	if err := utils.ValidateConnectorVersionForStorageMode(req.Version); err != nil {
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "UnsupportedConnectorVersion", err)
	}

	return a.executor.Execute(ctx, req)
}

func (a *Activity) SyncActivity(ctx context.Context, req *types.ExecutionRequest) (*types.ExecutorResponse, error) {
	log := logger.Log(ctx)
	log.Debug("executing sync activity", "jobID", req.JobID)

	// Record heartbeat before execution
	activity.RecordHeartbeat(ctx, "executing sync for job %d", req.JobID)
	req.HeartbeatFunc = activity.RecordHeartbeat

	// an agent's run copied the flag from the schedule's sync input: take it off the schedule,
	// in case olake-ui could not
	if req.IsAIAgent {
		a.clearAgentSyncFlag(ctx, req)
	}

	// Update the configs with latest
	jobDetails, err := a.db.GetJobData(ctx, req.JobID)
	if err != nil {
		telemetry.TrackSyncEvent(telemetry.BasePayload(ctx, req), telemetry.TelemetryEventFailed, "")
		errMsg := fmt.Sprintf("failed to get job data: %s", err)
		return nil, temporal.NewNonRetryableApplicationError(errMsg, "DatabaseError", err)
	}

	// mapping request type of deprecated workflow to new request type
	// old scheduled sync workflow has no connector type set
	if req.ConnectorType == "" {
		utils.UpdateSyncRequestForLegacy(jobDetails, req)
	}

	// The index volume is opt-in per job, so a deployment whose jobs do not use
	// the Iceberg delete path provisions no storage at all.
	indexRequired, err := jobDetails.IndexRequired()
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidAdvanceSettings", err)
	}
	req.IndexRequired = indexRequired

	// update the configs with latest job details first - this refreshes req.Version from
	// the DB, since req may carry a stale version from when a recurring schedule was created
	utils.UpdateConfigWithJobDetails(jobDetails, req)

	// calculate run count before sending in telemetry.json
	attempt := int(activity.GetInfo(ctx).Attempt)
	runCount := telemetry.GetOrIncrementSyncRunCount(ctx, a.tempClient, req, attempt)
	log.Info(fmt.Sprintf("Worker %s picked up job %s (id %d), attempt %d", logger.WorkerID(), jobDetails.JobName, req.JobID, attempt))
	cliTelemetry := telemetry.SupportsCLITelemetry(req.Version)
	payload := telemetry.BuildPayload(ctx, req, jobDetails, runCount)
	telemetry.WriteConfigs(req, payload)

	// Remove --state flag if state is empty
	if utils.IsStateEmpty(jobDetails.State) {
		req.Args = utils.RemoveFlagFromArgs(req.Args, constants.StateFlag)
	}

	// worker sends "started" only when the connector doesn't support it.
	if !cliTelemetry {
		telemetry.TrackSyncEvent(payload, telemetry.TelemetryEventStarted, "")
	}

	if err := utils.ValidateConnectorVersionForStorageMode(req.Version); err != nil {
		telemetry.TrackSyncEvent(payload, telemetry.TelemetryEventFailed, "")
		return nil, temporal.NewNonRetryableApplicationError(err.Error(), "UnsupportedConnectorVersion", err)
	}

	result, err := a.executor.Execute(ctx, req)
	if err != nil {
		// CRITICAL: Check if error is because context was cancelled
		if ctx.Err() != nil {
			log.Info("sync activity cancelled", "jobID", req.JobID)
			return nil, temporal.NewCanceledError("sync activity cancelled")
		}

		// This is the one place a failed sync is explained to the user; the
		// executors skip their generic error lines for syncs.
		var execFailure *failure.ExecutionFailure
		if errors.As(err, &execFailure) {
			// if the connector was killed externally (OOM/eviction) it never ran its
			// own exit telemetry, so the worker sends "failed" regardless of owner
			reason := failure.TelemetryReason(execFailure)
			if !cliTelemetry || reason != "" {
				telemetry.TrackSyncEvent(payload, telemetry.TelemetryEventFailed, reason)
			}

			userMsg := failure.Describe(execFailure)
			logUserFailure(log, userMsg)
			return nil, temporal.NewNonRetryableApplicationError(userMsg.Headline, "ExecutionFailed", err)
		}

		// connector never launched (e.g. image pull / container-create failure)
		log.Error(fmt.Sprintf("Sync failed: %s", err))
		telemetry.TrackSyncEvent(payload, telemetry.TelemetryEventFailed, "")
		return nil, temporal.NewNonRetryableApplicationError("execution failed", "ExecutionFailed", err)
	}

	return result, nil
}

// logUserFailure writes the failure explanation to worker.log, where the UI
// shows it under worker logs: headline, raw details, then the recommendation.
func logUserFailure(log tlog.Logger, msg failure.UserMessage) {
	log.Error(msg.Headline)
	if msg.Details != "" {
		log.Error(msg.Details)
	}
	if msg.Tip != "" {
		log.Info(msg.Tip, "tip", true)
	}
}

func (a *Activity) PostSyncActivity(ctx context.Context, req *types.ExecutionRequest, status syncStatus) error {
	_, workDir := utils.GetWorkflowDirAndSubDir(req.WorkflowID, req.Command)
	// After telemetry below, not in Cleanup: this activity still logs on the writer.
	defer utils.ReleaseWorkerLogWriter(workDir)

	log := logger.Log(ctx)
	log.Debug("cleaning up sync for job", "jobID", req.JobID)

	// again here, as SyncActivity may not have run or may have failed to clear it
	if req.IsAIAgent {
		a.clearAgentSyncFlag(ctx, req)
	}

	jobDetails, err := a.db.GetJobData(ctx, req.JobID)
	if err != nil {
		return err
	}

	if req.ConnectorType == "" {
		utils.UpdateSyncRequestForLegacy(jobDetails, req)
	}

	// update connector version to the latest data in db
	req.Version = jobDetails.Version

	if err := a.executor.CleanupAndPersistState(ctx, req); err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), "cleanup failed", err)
	}

	payload := telemetry.BuildPayload(ctx, req, jobDetails, telemetry.ReadSyncRunCount(ctx, req.JobID))

	switch status {
	case syncStatusSuccess:
		// worker sends "completed" only when the connector doesn't support it.
		if !telemetry.SupportsCLITelemetry(req.Version) {
			telemetry.TrackSyncEvent(payload, telemetry.TelemetryEventCompleted, "")
		}
	case syncStatusCancelled:
		telemetry.TrackSyncEvent(payload, telemetry.TelemetryEventCancelled, "")
	case syncStatusFailed:
		// SyncActivity already sent "failed".
	}
	return nil
}

// CRITICAL: Restore the schedule to its normal sync operation state
//
// When clear-destination is triggered, the backend (olake-ui) temporarily:
// 1. Updates the sync schedule's metadata to run clear-destination instead
// 2. Pauses the schedule to prevent the next scheduled run during the operation
//
// After clear-destination completes (success or failure), we must restore the schedule:
// 1. Revert metadata back to sync operation
// 2. Unpause the schedule to resume normal operations
//
// Without these steps, the schedule would remain paused and stuck in clear-destination mode,
// preventing all future sync runs.
func (a *Activity) PostClearActivity(ctx context.Context, req *types.ExecutionRequest) error {
	_, workDir := utils.GetWorkflowDirAndSubDir(req.WorkflowID, req.Command)
	defer utils.ReleaseWorkerLogWriter(workDir)

	log := logger.Log(ctx)
	log.Info("cleaning up clear-destination for job", "jobID", req.JobID)

	if err := a.executor.CleanupAndPersistState(ctx, req); err != nil {
		return err
	}

	utils.RevertUpdatesInSchedule(req)

	// update the schedule
	workflowID, scheduleID := utils.SyncWorkflowAndScheduleID(req.ProjectID, req.JobID)
	handle := a.tempClient.ScheduleClient().GetHandle(ctx, scheduleID)

	taskQueue := utils.GetTemporalTaskQueue()

	err := handle.Update(ctx, client.ScheduleUpdateOptions{
		DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			input.Description.Schedule.Action = &client.ScheduleWorkflowAction{
				ID:        workflowID,
				Workflow:  RunSyncWorkflow,
				Args:      []any{req},
				TaskQueue: taskQueue,
			}

			if input.Description.Schedule.State != nil {
				input.Description.Schedule.State.Paused = false
				input.Description.Schedule.State.Note = "Restored to sync after clear-destination"
			}

			return &client.ScheduleUpdate{
				Schedule: &input.Description.Schedule,
			}, nil
		},
	})
	if err != nil {
		log.Error("failed to update schedule", "jobID", req.JobID, "scheduleID", scheduleID, "error", err)
		return err
	}

	// Verify the schedule is actually unpaused
	desc, err := handle.Describe(ctx)
	if err != nil {
		log.Error("failed to describe schedule after update", "jobID", req.JobID, "scheduleID", scheduleID, "error", err)
		return err
	}
	if desc.Schedule.State.Paused {
		log.Error("schedule still paused after update", "jobID", req.JobID, "scheduleID", scheduleID)
		return fmt.Errorf("schedule %s, jobID: %d still paused after update", scheduleID, req.JobID)
	}

	log.Info("successfully updated schedule (clear-destination to sync)", "jobID", req.JobID, "scheduleID", scheduleID)

	return nil
}

func (a *Activity) SendWebhookNotificationActivity(ctx context.Context, req types.WebhookNotificationArgs) error {
	log := logger.Log(ctx)
	log.Info("Sending webhook alert", "jobID", req.JobID, "projectID", req.ProjectID)

	projectID := req.ProjectID
	if projectID == "" {
		// TODO: introduce a dedicated migration to backfill project_id into schedules for older jobs and remove this hardcoded fallback.
		projectID = "123"
		log.Info("project_id is empty, defaulting to fallback project_id", "jobID", req.JobID, "fallbackProjectID", projectID)
	}

	settings, err := a.db.GetProjectSettingsByProjectID(ctx, projectID)
	if err != nil {
		return fmt.Errorf("failed to get project settings: %w", err)
	}

	jobDetails, err := a.db.GetJobData(ctx, req.JobID)
	if err != nil {
		log.Warn("failed to get job data for webhook notification", "jobID", req.JobID, "error", err)
	}
	jobName := jobDetails.JobName

	if err := notifications.SendWebhookNotification(ctx, req, jobName, settings.WebhookAlertURL); err != nil {
		return fmt.Errorf("failed to send webhook notification: %w", err)
	}
	return nil
}

// IndicatorActivity is GitOps-only: spawns/deletes a failure indicator.
func (a *Activity) IndicatorActivity(ctx context.Context, req types.IndicatorRequest) error {
	log := logger.Log(ctx)
	log.Info("gitops indicator", "action", req.Action, "name", req.Name, "kind", req.Kind)
	return a.indicator.Indicator(ctx, &req)
}
