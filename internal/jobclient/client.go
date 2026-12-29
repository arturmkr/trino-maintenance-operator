package jobclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
)

// Run uses only the Kubernetes API. The Job deadline also bounds replacement Pods.
func Run(ctx context.Context, kube client.WithWatch, namespace string, spec api.TrinoMaintenanceSpec) error {
	if namespace == "" || spec.ClusterName == "" || spec.JobUID == "" {
		return errors.New("namespace, cluster and JOB_UID from the Job Pod are required")
	}
	key := client.ObjectKey{Namespace: namespace, Name: RequestName(spec.Action, spec.JobUID)}
	log := slog.With("request", key.String(), "cluster", spec.ClusterName, "action", spec.Action, "jobUID", spec.JobUID)
	if spec.Action == api.ActionResume {
		if err := retry(ctx, log, func() error {
			uid, err := completedDrain(ctx, kube, namespace, spec.ClusterName)
			spec.DrainUID = uid
			return err
		}); err != nil {
			return fmt.Errorf("resolve Drain: %w", err)
		}
	}
	want := &api.TrinoMaintenance{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: namespace}, Spec: spec}
	if err := retry(ctx, log, func() error {
		// An ambiguous POST can be repeated by name. Never replace an existing operation.
		created := want.DeepCopy()
		err := kube.Create(ctx, created)
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		if err == nil {
			want.UID = created.UID
		}
		return err
	}); err != nil {
		return fmt.Errorf("create %s: %w", key, err)
	}
	return retry(ctx, log, func() error {
		return observe(ctx, kube, want, log)
	})
}

func completedDrain(ctx context.Context, kube client.Reader, namespace, cluster string) (types.UID, error) {
	j := &batchv1.Job{}
	key := client.ObjectKey{Namespace: namespace, Name: JobName(cluster, api.ActionDrain)}
	if err := kube.Get(ctx, key, j); err != nil {
		return "", err
	}
	if !Complete(j) {
		return "", fmt.Errorf("expected completed Drain Job %s", key)
	}
	m := &api.TrinoMaintenance{}
	key.Name = RequestName(api.ActionDrain, j.UID)
	if err := kube.Get(ctx, key, m); err != nil {
		return "", err
	}
	if m.Spec.Action != api.ActionDrain || m.Spec.ClusterName != cluster || m.Spec.JobUID != j.UID ||
		!m.DeletionTimestamp.IsZero() || m.Status.Phase != api.PhaseDrained || m.Status.ObservedGeneration != m.Generation {
		return "", fmt.Errorf("%s is not the verified Drain for Job %s", key, j.UID)
	}
	return m.UID, nil
}

func observe(ctx context.Context, kube client.WithWatch, want *api.TrinoMaintenance, log *slog.Logger) error {
	m := &api.TrinoMaintenance{}
	if err := kube.Get(ctx, client.ObjectKeyFromObject(want), m); err != nil {
		return err
	}
	if want.UID == "" {
		want.UID = m.UID
	}
	log.Info("Observed maintenance request", "uid", m.UID, "phase", m.Status.Phase, "message", m.Status.Message)
	if m.UID == "" || m.UID != want.UID || m.Spec != want.Spec || !m.DeletionTimestamp.IsZero() {
		return fmt.Errorf("request %s was replaced, deleted or has an unexpected spec", want.Name)
	}
	if m.Status.Phase.IsTerminal() {
		return result(m)
	}
	// Always confirm a terminal event by a fresh GET. A closed or expired watch
	// restarts from the next GET's resourceVersion without re-creating the CR.
	w, err := kube.Watch(ctx, &api.TrinoMaintenanceList{}, client.InNamespace(m.Namespace),
		client.MatchingFields{"metadata.name": m.Name},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: m.ResourceVersion}})
	if err != nil {
		return err
	}
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e, ok := <-w.ResultChan():
			if !ok {
				return io.EOF
			}
			switch e.Type {
			case watch.Error:
				return apierrors.FromObject(e.Object)
			case watch.Deleted:
				return fmt.Errorf("request %s was deleted", want.Name)
			case watch.Added, watch.Modified:
				current, ok := e.Object.(*api.TrinoMaintenance)
				if !ok || current.UID != want.UID {
					return fmt.Errorf("unexpected watch identity for %s", want.Name)
				}
				log.Info("Maintenance status changed", "phase", current.Status.Phase, "message", current.Status.Message)
				if current.Status.Phase.IsTerminal() {
					return observeTerminal(ctx, kube, want)
				}
			}
		}
	}
}

func observeTerminal(ctx context.Context, kube client.Reader, want *api.TrinoMaintenance) error {
	m := &api.TrinoMaintenance{}
	if err := kube.Get(ctx, client.ObjectKeyFromObject(want), m); err != nil {
		return err
	}
	if m.UID != want.UID || m.Spec != want.Spec || !m.DeletionTimestamp.IsZero() {
		return fmt.Errorf("request %s changed before completion", want.Name)
	}
	return result(m)
}

func result(m *api.TrinoMaintenance) error {
	if m.Generation > 0 && m.Status.ObservedGeneration == m.Generation {
		if m.Spec.Action == api.ActionDrain && m.Status.Phase == api.PhaseDrained {
			return nil
		}
		if m.Spec.Action == api.ActionResume && m.Status.Phase == api.PhaseCompleted &&
			m.Spec.DrainUID != "" && m.Status.ActivatedDrainUID == m.Spec.DrainUID {
			return nil
		}
	}
	return fmt.Errorf("%s did not succeed: %s: %s", m.Name, m.Status.Phase, m.Status.Message)
}

func retry(ctx context.Context, log *slog.Logger, fn func() error) error {
	for delay := 250 * time.Millisecond; ; delay = min(5*time.Second, 2*delay) {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn()
		var network net.Error
		if err == nil || (!apierrors.IsResourceExpired(err) && !apierrors.IsGone(err) && !apierrors.IsTimeout(err) && !apierrors.IsServerTimeout(err) && !apierrors.IsTooManyRequests(err) && !apierrors.IsServiceUnavailable(err) && !apierrors.IsInternalError(err) && !errors.As(err, &network) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF)) {
			return err
		}
		log.Warn("Retrying Kubernetes request", "error", err, "delay", delay)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}
