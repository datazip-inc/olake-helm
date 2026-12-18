package telemetry

import (
	"encoding/json"
	"testing"
)

func TestPayloadIsAIAgent(t *testing.T) {
	for _, isAIAgent := range []bool{true, false} {
		payload := TelemetryPayload{JobID: 1, IsAIAgent: isAIAgent}

		// telemetry.json carries the flag even when false, so it always overrides the CLI's IS_AI_AGENT
		j, err := payload.JSON()
		if err != nil {
			t.Fatalf("JSON() error: %s", err)
		}
		var file map[string]any
		if err := json.Unmarshal([]byte(j), &file); err != nil {
			t.Fatalf("telemetry.json is not JSON: %s", err)
		}
		if got, ok := file["is_ai_agent"]; !ok || got != isAIAgent {
			t.Errorf("telemetry.json is_ai_agent = %v (present %v), want %v", got, ok, isAIAgent)
		}

		// worker-emitted events send the same flag to olake-ui
		if got := payload.Properties()["is_ai_agent"]; got != isAIAgent {
			t.Errorf("Properties() is_ai_agent = %v, want %v", got, isAIAgent)
		}
	}
}

func TestPayloadAIAgentName(t *testing.T) {
	for _, name := range []string{"codex", ""} {
		payload := TelemetryPayload{JobID: 1, IsAIAgent: name != "", AIAgentName: name}
		j, err := payload.JSON()
		if err != nil {
			t.Fatalf("JSON() error: %s", err)
		}
		var file map[string]any
		if err := json.Unmarshal([]byte(j), &file); err != nil {
			t.Fatalf("telemetry.json is not JSON: %s", err)
		}
		got, ok := file["ai_agent_name"]
		// set only for agent work, so the CLI's own AI_AGENT_NAME default stays for the rest
		if name == "" && ok {
			t.Errorf("telemetry.json has ai_agent_name = %v for work no agent started", got)
		}
		if name != "" && got != name {
			t.Errorf("telemetry.json ai_agent_name = %v, want %s", got, name)
		}
		if name != "" && payload.Properties()["ai_agent_name"] != name {
			t.Errorf("Properties() ai_agent_name = %v, want %s", payload.Properties()["ai_agent_name"], name)
		}
	}
}
