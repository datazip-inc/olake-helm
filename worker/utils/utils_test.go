package utils

import (
	"testing"

	"github.com/datazip-inc/olake-helm/worker/types"
)

func TestRevertUpdatesInScheduleClearsAIAgent(t *testing.T) {
	// an agent's clear-destination request is saved back as the schedule's sync request
	req := &types.ExecutionRequest{Command: types.ClearDestination, IsAIAgent: true, AIAgentName: "codex"}
	RevertUpdatesInSchedule(req)
	if req.Command != types.Sync || req.IsAIAgent || req.AIAgentName != "" {
		t.Errorf("after revert: Command = %s, IsAIAgent = %v, AIAgentName = %q, want sync, false and empty", req.Command, req.IsAIAgent, req.AIAgentName)
	}
}
