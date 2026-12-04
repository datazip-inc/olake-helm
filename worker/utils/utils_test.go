package utils

import (
	"testing"

	"github.com/datazip-inc/olake-helm/worker/types"
)

func TestRevertUpdatesInScheduleClearsAIAgent(t *testing.T) {
	// an agent's clear-destination request is saved back as the schedule's sync request
	req := &types.ExecutionRequest{Command: types.ClearDestination, IsAIAgent: true}
	RevertUpdatesInSchedule(req)
	if req.Command != types.Sync || req.IsAIAgent {
		t.Errorf("after revert: Command = %s, IsAIAgent = %v, want sync and false", req.Command, req.IsAIAgent)
	}
}
