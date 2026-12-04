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
