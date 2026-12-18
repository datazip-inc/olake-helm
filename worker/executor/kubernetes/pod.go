package kubernetes

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/datazip-inc/olake-helm/worker/constants"
	"github.com/datazip-inc/olake-helm/worker/storage"
	"github.com/datazip-inc/olake-helm/worker/types"
	"github.com/datazip-inc/olake-helm/worker/utils"
	"github.com/datazip-inc/olake-helm/worker/utils/failure"
	"github.com/datazip-inc/olake-helm/worker/utils/logger"
)

func (k *KubernetesExecutor) waitForPodCompletion(ctx context.Context, podName string, timeout time.Duration, heartbeatFunc func(context.Context, ...interface{})) error {
	log := logger.Log(ctx)
	log.Debug("waiting for pod to complete", "podName", podName, "timeout", timeout)
	deadline := time.Now().Add(timeout)

	// Tracks how long the pod has been rejected by the scheduler for a reason
	// that will not resolve on its own, and the last condition reported, so a
	// transient stall is visible in the worker log without repeating every poll.
	var unschedulableSince time.Time
	var lastSchedulingCondition string
	scheduledLogged := false

	for time.Now().Before(deadline) {
		// Record heartbeat to enable cancellation detection if heartbeat function is provided
		if heartbeatFunc != nil {
			heartbeatFunc(ctx, fmt.Sprintf("Waiting for pod %s (status check)", podName))
		}

		pod, err := k.client.CoreV1().Pods(k.namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			// the pod vanished mid-run (force-deleted or evicted and garbage collected)
			if apierrors.IsNotFound(err) && ctx.Err() == nil {
				return &failure.ExecutionFailure{Kind: failure.KindPod, Name: podName, NotFound: true}
			}
			log.Error("failed to get pod status", "podName", podName, "error", err)
			return fmt.Errorf("failed to get pod status: %s", err)
		}

		if !scheduledLogged && pod.Spec.NodeName != "" {
			log.Info(fmt.Sprintf("Pod %s scheduled on node %s, %s", podName, pod.Spec.NodeName, describeResources(pod)))
			scheduledLogged = true
		}

		// A pod that cannot be scheduled stays Pending forever, and the heartbeat
		// above keeps the Temporal activity alive with it. Turn the hang into a
		// failure with an actionable message.
		if pod.Status.Phase == corev1.PodPending {
			reason, message := unschedulableCondition(pod)

			// Keyed on the reason, not the message: a gated pod often carries no
			// message, and nothing else in this loop acts on it, so this line is
			// all that makes it visible.
			if condition := reason + ": " + message; reason != "" && condition != lastSchedulingCondition {
				log.Warn("pod is waiting to be scheduled", "podName", podName, "reason", reason, "detail", message)
				lastSchedulingCondition = condition
			}

			if schedulingIssue := permanentSchedulingFailure(reason, message); schedulingIssue != "" {
				if unschedulableSince.IsZero() {
					unschedulableSince = time.Now()
				} else if time.Since(unschedulableSince) > constants.UnschedulableGracePeriod {
					return &failure.ExecutionFailure{
						Kind:    failure.KindPod,
						Name:    podName,
						Reason:  corev1.PodReasonUnschedulable,
						Message: fmt.Sprintf("could not be scheduled for %v: %s", constants.UnschedulableGracePeriod, schedulingIssue),
					}
				}
			} else {
				unschedulableSince = time.Time{}
			}
		} else {
			unschedulableSince = time.Time{}
		}

		// Check if pod completed successfully
		if pod.Status.Phase == corev1.PodSucceeded {
			log.Info(fmt.Sprintf("Pod %s completed successfully", podName))
			return nil
		}

		// Check if pod failed
		if pod.Status.Phase == corev1.PodFailed {
			// Check if this is a retryable infrastructure failure
			retryableReasons := []string{"ImagePullBackOff", "ErrImagePull"}
			if slices.Contains(retryableReasons, pod.Status.Reason) {
				log.Warn("pod not running, continuing to poll", "podName", podName, "reason", pod.Status.Reason, "message", pod.Status.Message)
				continue
			}

			// Common exit codes:
			// - Exit 0: Success
			// - Exit 1: General application error
			// - Exit 2: Misuse of shell command or manual termination
			// - Exit 137: SIGKILL (OOMKilled or manual kill)
			// - Exit 143: SIGTERM (graceful termination)
			podFailure := &failure.ExecutionFailure{
				Kind:           failure.KindPod,
				Name:           podName,
				Node:           pod.Spec.NodeName,
				Reason:         pod.Status.Reason,
				Message:        pod.Status.Message,
				MemoryLimit:    memoryLimit(pod),
				MemoryLimitKey: memoryLimitKey(pod),
			}
			// A pod-level reason (Evicted, DeadlineExceeded) explains the kill better than
			// the container's own, which is usually just "Error" with exit 137.
			// refer: https://pkg.go.dev/k8s.io/api/core/v1#ContainerState
			if len(pod.Status.ContainerStatuses) > 0 && pod.Status.ContainerStatuses[0].State.Terminated != nil {
				term := pod.Status.ContainerStatuses[0].State.Terminated
				exitCode := int(term.ExitCode)
				podFailure.ExitCode = &exitCode
				if podFailure.Reason == "" {
					podFailure.Reason, podFailure.Message = term.Reason, term.Message
				}
			}
			// logs are gone once the pod is evicted before the container started
			if tail, err := k.getPodLogs(ctx, podName, ptr.To(int64(failure.LogTailLines))); err == nil {
				podFailure.LogTail = tail
			}
			return podFailure
		}

		// Wait before checking again, with responsive cancellation
		select {
		case <-time.After(5 * time.Second):
			// Continue to next iteration
		case <-ctx.Done():
			log.Debug("context cancelled while waiting for pod", "podName", podName)
			return ctx.Err()
		}
	}

	log.Error("pod timed out", "podName", podName, "timeout", timeout)
	return fmt.Errorf("pod timed out after %v", timeout)
}

// memoryLimitKey names the values key that sizes this pod's memory limit. Only
// async operations read the job's own profile; test, discover and spec use profile 0.
func memoryLimitKey(pod *corev1.Pod) string {
	profile := "0"
	if utils.IsAsyncCommand(types.Command(pod.Labels["olake.io/operation-type"])) {
		if jobID := pod.Labels["olake.io/job-id"]; jobID != "" {
			profile = jobID
		}
	}
	return fmt.Sprintf("global.jobProfiles.%s.resources.limits.memory", profile)
}

// unschedulableCondition returns why a pod has not been scheduled, as the
// reason and the explanation attached to it. Both are empty when the pod is not
// waiting on scheduling.
//
// All three reasons Kubernetes sets on PodScheduled=False are returned, not just
// Unschedulable: a pod carrying spec.schedulingGates is never attempted by the
// scheduler and would otherwise stay Pending, invisibly, for the whole run.
func unschedulableCondition(pod *corev1.Pod) (string, string) {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse {
			return condition.Reason, condition.Message
		}
	}
	return "", ""
}

// permanentSchedulingFailure turns a scheduler rejection into an actionable
// reason when no amount of waiting will fix it, and returns an empty string
// otherwise.
//
// Only Unschedulable qualifies: a gate exists so another controller can lift it,
// and a SchedulerError is retried. Recoverable rejections are deliberately not
// matched either - a cluster waiting on the autoscaler, or a node at its volume
// attachment limit (`exceed max volume count`) while other pods finish.
//
// Attachment failures never reach here at all: a `Multi-Attach error` is raised
// against an already-placed pod, so PodScheduled is True and the condition this
// reads is absent. Catching those means reading FailedAttachVolume events.
func permanentSchedulingFailure(reason, message string) string {
	if reason != corev1.PodReasonUnschedulable {
		return ""
	}

	switch {
	// The index volume is a zone-pinned block device, so a job whose scheduling
	// constraints no longer intersect its volume's zone can never be placed.
	case strings.Contains(message, "volume node affinity conflict"):
		return fmt.Sprintf("%s. The job's index volume is pinned to one availability zone; "+
			"align the job profile's nodeSelector/affinity with that zone, or discard the volume to rebuild the index elsewhere", message)

	// Nothing is provisioning the claim. Usually a cluster with no default
	// StorageClass, or no CSI driver installed for it - on EKS the
	// aws-ebs-csi-driver addon is not present by default. Also covers a
	// provisioner that keeps failing, for example on an exhausted disk quota.
	case strings.Contains(message, "unbound immediate PersistentVolumeClaims"),
		strings.Contains(message, "waiting for volume to be created"),
		strings.Contains(message, "no persistent volumes available for this claim"):
		return fmt.Sprintf("%s. The index volume was never provisioned: check that the cluster has a default "+
			"StorageClass (or set jobIndexes.default.storageClass), that its CSI driver is installed, and that the "+
			"storage quota is not exhausted", message)
	}
	return ""
}

// getPodLogs returns the connector output; tailLines nil means all of it.
func (k *KubernetesExecutor) getPodLogs(ctx context.Context, podName string, tailLines *int64) (string, error) {
	log := logger.Log(ctx)
	req := k.client.CoreV1().Pods(k.namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: "connector",
		TailLines: tailLines,
	})

	// no error logs here: the caller reports failures, and the failure tail is
	// best-effort (an evicted pod may have no logs left)
	logs, err := req.Stream(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to get pod logs: %s", err)
	}
	defer func() {
		if err := logs.Close(); err != nil {
			log.Warn("failed to close log stream", "podName", podName, "error", err)
		}
	}()

	buf := new(bytes.Buffer)
	_, err = io.Copy(buf, logs)
	if err != nil {
		return "", fmt.Errorf("failed to read pod logs: %s", err)
	}

	return buf.String(), nil
}

func (k *KubernetesExecutor) cleanupPod(ctx context.Context, podName string) error {
	log := logger.Log(ctx)
	log.Debug("cleaning up pod", "podName", podName, "namespace", k.namespace)

	// Delete the pod only
	err := k.client.CoreV1().Pods(k.namespace).Delete(ctx, podName, metav1.DeleteOptions{})
	if err != nil {
		// Treat "not found" as success - cleanup is idempotent
		if apierrors.IsNotFound(err) {
			log.Info("pod already deleted", "podName", podName, "namespace", k.namespace)
			return nil
		}
		log.Error("failed to delete pod", "podName", podName, "namespace", k.namespace, "error", err)
		return fmt.Errorf("failed to delete pod %s in namespace %s: %s", podName, k.namespace, err)
	}

	log.Debug("successfully cleaned up pod", "podName", podName, "namespace", k.namespace)
	return nil
}

// CreatePodSpec builds the connector pod. indexVolume is nil for operations that
// carry no Pebble index (spec, check, discover) or when index storage is disabled.
func (k *KubernetesExecutor) CreatePodSpec(req *types.ExecutionRequest, workDir, imageName string, indexVolume *IndexVolume) *corev1.Pod {
	subDir := filepath.Base(workDir)

	var volumeMounts []corev1.VolumeMount
	var volumes []corev1.Volume
	if storage.Mode() == constants.StorageModeNFS {
		volumes = []corev1.Volume{{
			Name: constants.JobVolumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: k.config.PVCName,
				},
			},
		}}
		volumeMounts = []corev1.VolumeMount{{
			Name:      constants.JobVolumeName,
			MountPath: "/mnt/config",
			SubPath:   subDir,
		}}
	}
	// User-supplied volumes and mounts (global.extraJobVolumes / global.extraJobVolumeMounts).
	extraJobVolumes, extraJobVolumeMounts := k.configWatcher.GetJobVolumes()
	volumes = append(volumes, extraJobVolumes...)
	volumeMounts = append(volumeMounts, extraJobVolumeMounts...)

	envFrom := []corev1.EnvFromSource{
		{
			ConfigMapRef: &corev1.ConfigMapEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{
					Name: constants.GlobalEnvConfigMap,
				},
				Optional: ptr.To(true),
			},
		},
	}
	if storage.Mode() == constants.StorageModeS3 && k.config.S3CredentialsSecret != "" {
		envFrom = append(envFrom, corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{
					Name: k.config.S3CredentialsSecret,
				},
			},
		})
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      k.sanitizeName(req.WorkflowID), // Sanitized name safe for Kubernetes
			Namespace: k.namespace,                    // Target namespace for pod creation

			// Labels are used for querying, filtering, and organizing pods; global.jobPodLabels merged in
			Labels: k.buildPodLabels(map[string]string{
				// Standard Kubernetes labels for ecosystem compatibility
				"app.kubernetes.io/name":       "olake",                                                      // Application name
				"app.kubernetes.io/component":  fmt.Sprintf("%s-%s", req.ConnectorType, string(req.Command)), // Component identifier
				"app.kubernetes.io/managed-by": "olake-workers",                                              // Management tool

				// Custom Olake labels for internal operations and queries
				"olake.io/operation-type": string(req.Command),            // sync, discover, or check
				"olake.io/connector":      req.ConnectorType,              // mysql, postgres, etc.
				"olake.io/job-id":         strconv.Itoa(req.JobID),        // Database job reference
				"olake.io/workflow-id":    k.sanitizeName(req.WorkflowID), // Sanitized workflow ID
			}),

			// Annotations store metadata that doesn't affect pod selection/scheduling.
			// Global job pod annotations (global.podAnnotations) are merged via buildPodAnnotations;
			// olake.io/* internal keys always take precedence over user-supplied ones.
			Annotations: k.buildPodAnnotations(map[string]string{
				"olake.io/created-by-pod": k.config.WorkerIdentity,
				"olake.io/created-at":     time.Now().Format(time.RFC3339),
				"olake.io/workflow-id":    req.WorkflowID,
				"olake.io/operation-type": string(req.Command),
				"olake.io/connector-type": req.ConnectorType,
				"olake.io/job-id":         fmt.Sprintf("%d", req.JobID),
			}),
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			// connectors never call the Kubernetes API, so the job SA's token stays out of them.
			// Cloud identity still works: IRSA, EKS Pod Identity and Azure WI inject their own
			// projected token, and GKE WI uses the metadata server.
			AutomountServiceAccountToken: ptr.To(false),
			NodeSelector:                 k.GetNodeSelectorForJob(req.JobID, req.Command),
			Tolerations:                  k.GetTolerationsForJob(req.JobID, req.Command),
			Affinity:                     k.BuildAffinityForJob(req.JobID, req.Command),
			SecurityContext:              k.config.SecurityContext,
			Containers: []corev1.Container{
				{
					Name:         "connector",
					Image:        imageName,
					Command:      []string{},
					Args:         req.Args,
					VolumeMounts: volumeMounts,
					Resources:    k.GetResourcesForJob(req.JobID, req.Command),
					Env: []corev1.EnvVar{
						{
							Name:  "OLAKE_WORKFLOW_ID",
							Value: req.WorkflowID,
						},
						{
							Name:  constants.EnvS3ConfigFolder,
							Value: utils.ConnectorConfigDir(req.Command, req.WorkflowID),
						},
						{
							Name:  constants.EnvSecretKey,
							Value: k.config.SecretKey,
						},
						{
							Name:  constants.EnvIsAIAgent,
							Value: strconv.FormatBool(req.IsAIAgent),
						},
						{
							Name:  constants.EnvAIAgentName,
							Value: req.AIAgentName,
						},
					},
					EnvFrom: envFrom,
				},
			},
			Volumes: volumes,
		},
	}

	// Mount the per-job index volume. The claim is keyed on JobID alone, so a
	// job's sync and clear-destination runs open the same Pebble index.
	if indexVolume != nil {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
			Name: constants.IndexVolumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: indexVolume.claimName,
				},
			},
		})
		pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{
			Name:      constants.IndexVolumeName,
			MountPath: indexVolume.mountPath,
		})
		// Mounting the volume is not enough: the driver opens its Pebble index at
		// the path this variable names. Without it the index is written to the
		// container's writable layer and lost when the pod is deleted.
		pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env,
			corev1.EnvVar{
				Name:  constants.EnvIndexDBDir,
				Value: indexVolume.mountPath,
			},
			corev1.EnvVar{
				Name:  constants.EnvIndexDBCacheSize,
				Value: strconv.Itoa(indexVolume.cacheSizeMB),
			},
			corev1.EnvVar{
				Name:  constants.EnvIndexDBMaxOpenFiles,
				Value: strconv.Itoa(indexVolume.maxOpenFiles),
			},
		)
	}

	// Set ServiceAccountName only if configured (non-empty)
	// If empty, Kubernetes will use the namespace's default service account
	if k.config.JobServiceAccount != "" && k.config.JobServiceAccount != "default" {
		pod.Spec.ServiceAccountName = k.config.JobServiceAccount
	}

	// Add liveness probe for long-running sync operations (NFS only — validates shared storage mount)
	if utils.IsAsyncCommand(req.Command) && storage.Mode() == constants.StorageModeNFS {
		pod.Spec.Containers[0].LivenessProbe = &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				Exec: &corev1.ExecAction{
					Command: []string{
						"/bin/sh",
						"-c",
						"echo ok > /mnt/config/.healthcheck",
					},
				},
			},
			InitialDelaySeconds: 10,
			PeriodSeconds:       30,
			TimeoutSeconds:      5,
			FailureThreshold:    3,
			SuccessThreshold:    1,
		}
	}

	return pod
}

func (k *KubernetesExecutor) createPod(ctx context.Context, podSpec *corev1.Pod) (*corev1.Pod, error) {
	log := logger.Log(ctx)
	result, err := k.client.CoreV1().Pods(k.namespace).Create(ctx, podSpec, metav1.CreateOptions{})
	if err != nil {
		if !apierrors.IsAlreadyExists(err) {
			log.Error("failed to create pod", "podName", podSpec.Name, "error", err)
			return nil, fmt.Errorf("failed to create pod: %s", err)
		}

		log.Info("pod already exists, resuming polling", "podName", podSpec.Name)

		// Fetch the existing pod
		existing, getErr := k.client.CoreV1().Pods(k.namespace).Get(ctx, podSpec.Name, metav1.GetOptions{})
		if getErr != nil {
			log.Error("pod exists but failed to fetch", "podName", podSpec.Name, "error", getErr)
			return nil, fmt.Errorf("pod exists but failed to fetch: %s", getErr)
		}
		return existing, nil
	}

	log.Info("successfully created pod", "podName", podSpec.Name)
	return result, nil
}

// describeResources renders the connector container's memory/cpu requests and
// limits for the user-facing worker log.
func describeResources(pod *corev1.Pod) string {
	if len(pod.Spec.Containers) == 0 {
		return "resources unknown"
	}
	res := pod.Spec.Containers[0].Resources
	return fmt.Sprintf("requests cpu=%s mem=%s, limits cpu=%s mem=%s",
		resourceOrNone(res.Requests, corev1.ResourceCPU), resourceOrNone(res.Requests, corev1.ResourceMemory),
		resourceOrNone(res.Limits, corev1.ResourceCPU), resourceOrNone(res.Limits, corev1.ResourceMemory))
}

// resourceOrNone returns a resource quantity, or "none" when it is not set.
func resourceOrNone(list corev1.ResourceList, name corev1.ResourceName) string {
	if quantity, ok := list[name]; ok {
		return quantity.String()
	}
	return "none"
}

// memoryLimit returns the connector container's memory limit, or "" when unset.
func memoryLimit(pod *corev1.Pod) string {
	if len(pod.Spec.Containers) == 0 {
		return ""
	}
	limit, ok := pod.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory]
	if !ok {
		return ""
	}
	return limit.String()
}
