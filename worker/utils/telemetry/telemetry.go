package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/datazip-inc/olake-helm/worker/constants"
	"github.com/datazip-inc/olake-helm/worker/utils/logger"
	"github.com/spf13/viper"
)

type TelemetryEvent string

const (
	TelemetryEventStarted   TelemetryEvent = "started"
	TelemetryEventCompleted TelemetryEvent = "completed"
	TelemetryEventFailed    TelemetryEvent = "failed"
	TelemetryEventCancelled TelemetryEvent = "cancelled"
)

var httpClient = &http.Client{Timeout: 10 * time.Second}

const uiVersionTimeout = 3 * time.Second

// fetchUIVersion reads the olake-ui version from its /telemetry-id endpoint, on the host of
// the callback URL. Returns "" on any failure so the field is omitted and the run goes on.
func fetchUIVersion(ctx context.Context) string {
	if viper.GetBool(constants.EnvTelemetryDisabled) {
		return ""
	}

	u, err := url.Parse(viper.GetString(constants.EnvCallbackURL))
	if err != nil || u.Host == "" {
		return ""
	}
	u.Path = "/telemetry-id"

	ctx, cancel := context.WithTimeout(ctx, uiVersionTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), http.NoBody)
	if err != nil {
		return ""
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		logger.Debugf("failed to fetch olake-ui version: %s", err)
		return ""
	}
	defer resp.Body.Close()

	var body struct {
		Data struct {
			Version string `json:"version"`
		} `json:"data"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&body) != nil {
		return ""
	}
	return body.Data.Version
}

// EventPayload is the sync-telemetry callback payload sent to olake-ui.
type EventPayload struct {
	JobID      int
	WorkflowID string
	Event      TelemetryEvent
	Properties map[string]any
}

// SendEvent sends a sync-telemetry event to olake-ui.
func SendEvent(payload EventPayload) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				logger.Warnf("recovered panic in telemetry SendEvent: %v", r)
			}
		}()

		switch payload.Event {
		case TelemetryEventStarted, TelemetryEventCompleted, TelemetryEventFailed, TelemetryEventCancelled:
		default:
			logger.Warnf("invalid telemetry event: %s", payload.Event)
			return
		}

		url := fmt.Sprintf("%s/sync-telemetry",
			viper.GetString(constants.EnvCallbackURL),
		)

		body := map[string]interface{}{
			"job_id":      payload.JobID,
			"workflow_id": payload.WorkflowID,
			"event":       payload.Event,
		}
		if len(payload.Properties) > 0 {
			body["properties"] = payload.Properties
		}

		jsonData, err := json.Marshal(body)
		if err != nil {
			logger.Warnf("failed to marshal request: %s", err)
			return
		}

		resp, err := httpClient.Post(url, "application/json", bytes.NewBuffer(jsonData))
		if err != nil {
			logger.Warnf("failed to update sync telemetry: %s", err)
			return
		}
		defer func() {
			if cerr := resp.Body.Close(); cerr != nil {
				logger.Warnf("failed to close response body: %s", cerr)
			}
		}()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			logger.Debugf("sync telemetry update failed: %d %s", resp.StatusCode, string(body))
		}
	}()
}
