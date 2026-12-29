// Package jobclient defines the Kubernetes Job to maintenance request protocol.
package jobclient

import (
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
)

func JobName(cluster string, action api.MaintenanceAction) string {
	return cluster + "-maintenance-" + strings.ToLower(string(action))
}

func RequestName(action api.MaintenanceAction, uid types.UID) string {
	return "tmo-" + strings.ToLower(string(action)) + "-" + string(uid)
}

func hasCondition(j *batchv1.Job, condition batchv1.JobConditionType) bool {
	for _, c := range j.Status.Conditions {
		if c.Type == condition && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func Complete(j *batchv1.Job) bool {
	return j.DeletionTimestamp.IsZero() && hasCondition(j, batchv1.JobComplete)
}

// Active does not depend on status.active: it may briefly be zero between Pods.
func Active(j *batchv1.Job) bool {
	if !j.DeletionTimestamp.IsZero() || (j.Spec.Suspend != nil && *j.Spec.Suspend) ||
		hasCondition(j, batchv1.JobFailed) || hasCondition(j, batchv1.JobFailureTarget) || Complete(j) {
		return false
	}
	return j.Spec.ActiveDeadlineSeconds == nil || j.Status.StartTime == nil ||
		time.Since(j.Status.StartTime.Time) < time.Duration(*j.Spec.ActiveDeadlineSeconds)*time.Second
}
