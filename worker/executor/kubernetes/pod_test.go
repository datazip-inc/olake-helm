package kubernetes

import (
	"context"
	"strconv"
	"testing"

	"github.com/datazip-inc/olake-helm/worker/constants"
	"github.com/datazip-inc/olake-helm/worker/types"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestMemoryLimitKey(t *testing.T) {
	tests := []struct {
		name      string
		operation string
		jobID     string
		want      string
	}{
		{"sync points at the job profile", "sync", "123", "global.jobProfiles.123.resources.limits.memory"},
		{"clear destination points at the job profile", "clear-destination", "123", "global.jobProfiles.123.resources.limits.memory"},
		{"discover points at the default profile", "discover", "123", "global.jobProfiles.0.resources.limits.memory"},
		{"check points at the default profile", "check", "0", "global.jobProfiles.0.resources.limits.memory"},
		{"missing job id points at the default profile", "sync", "", "global.jobProfiles.0.resources.limits.memory"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				"olake.io/operation-type": tt.operation,
				"olake.io/job-id":         tt.jobID,
			}}}
			if got := memoryLimitKey(pod); got != tt.want {
				t.Errorf("memoryLimitKey() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestCreatePodSpecAIAgentEnv(t *testing.T) {
	for _, isAIAgent := range []bool{true, false} {
		k := newIndicatorExecutor(fake.NewClientset())
		req := &types.ExecutionRequest{
			Command:       types.Sync,
			ConnectorType: "postgres",
			WorkflowID:    "sync-123-1-2026-12-03T10:00:00Z",
			JobID:         1,
			IsAIAgent:     isAIAgent,
			AIAgentName:   map[bool]string{true: "codex"}[isAIAgent],
		}
		pod, err := k.client.CoreV1().Pods(k.namespace).Create(context.Background(), k.CreatePodSpec(req, "/tmp/wf", "olakego/source-postgres:v1.2.5", nil), metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("create pod: %s", err)
		}

		var got, names []string
		for _, env := range pod.Spec.Containers[0].Env {
			if env.Name == constants.EnvIsAIAgent {
				got = append(got, env.Value)
			}
			if env.Name == constants.EnvAIAgentName {
				names = append(names, env.Value)
			}
		}
		if want := map[bool]string{true: "codex"}[isAIAgent]; len(names) != 1 || names[0] != want {
			t.Errorf("IsAIAgent=%v: %s = %v, want [%s]", isAIAgent, constants.EnvAIAgentName, names, want)
		}
		// set for every command, false included
		if want := strconv.FormatBool(isAIAgent); len(got) != 1 || got[0] != want {
			t.Errorf("IsAIAgent=%v: %s = %v, want [%s]", isAIAgent, constants.EnvIsAIAgent, got, want)
		}
	}
}
