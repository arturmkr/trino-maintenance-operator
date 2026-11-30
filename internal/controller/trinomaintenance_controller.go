package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
	"github.com/arturmkr/trino-maintenance-operator/internal/maintenance"
	"github.com/arturmkr/trino-maintenance-operator/internal/trino"
)

type TrinoMaintenanceReconciler struct {
	client.Client
	// Safety decisions need current API objects, not an eventually consistent informer.
	Reader                        client.Reader
	Recorder                      recorder.EventRecorder
	Maintenance                   *maintenance.Service
	LockNamespace                 string
	WaitingInterval, PollInterval time.Duration
}

// +kubebuilder:rbac:groups=trino.example.io,resources=trinomaintenances,verbs=get;list;watch
// +kubebuilder:rbac:groups=trino.example.io,resources=trinomaintenances/status,verbs=update
// +kubebuilder:rbac:groups=trino.example.io,resources=trinoclusters,verbs=get;list
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *TrinoMaintenanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &api.TrinoMaintenance{}
	if err := r.Reader.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !m.DeletionTimestamp.IsZero() || m.Status.Phase.IsTerminal() {
		return ctrl.Result{}, nil
	}
	old := m.Status.DeepCopy()
	out, err := r.step(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	m.Status.Phase, m.Status.Message, m.Status.ObservedGeneration = out.Phase, out.Message, m.Generation
	m.Status.RunningQueries, m.Status.QueuedQueries, m.Status.UnfinishedQueries = nil, nil, nil
	if out.Stats != nil {
		m.Status.RunningQueries = &out.Stats.Running
		m.Status.QueuedQueries = &out.Stats.Queued
		m.Status.UnfinishedQueries = &out.Stats.Unfinished
	}
	condition := metav1.ConditionFalse
	if out.Phase == api.PhaseDrained || out.Phase == api.PhaseCompleted {
		condition = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "Ready", Status: condition, Reason: string(out.Phase), Message: out.Message, ObservedGeneration: m.Generation})
	if !equality.Semantic.DeepEqual(*old, m.Status) {
		// Update carries resourceVersion: an old hook cannot patch its replacement by name.
		if err := r.Status().Update(ctx, m); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if old.Phase != out.Phase {
			ctrl.LoggerFrom(ctx).Info("Reconciled TrinoMaintenance", "phase", out.Phase, "cluster", m.Spec.ClusterName, "message", out.Message)
			if r.Recorder != nil {
				typ := corev1.EventTypeNormal
				if out.Phase == api.PhaseFailed {
					typ = corev1.EventTypeWarning
				}
				r.Recorder.Eventf(m, nil, typ, string(out.Phase), string(m.Spec.Action), "%s", out.Message)
			}
		}
	}
	switch out.Phase {
	case api.PhaseWaiting:
		return ctrl.Result{RequeueAfter: r.WaitingInterval}, nil
	case api.PhaseDraining, api.PhaseResuming:
		return ctrl.Result{RequeueAfter: r.PollInterval}, nil
	default:
		return ctrl.Result{}, nil
	}
}

func (r *TrinoMaintenanceReconciler) step(ctx context.Context, m *api.TrinoMaintenance) (maintenance.Outcome, error) {
	c := &api.TrinoCluster{}
	key := client.ObjectKey{Namespace: m.Namespace, Name: m.Spec.ClusterName}
	if err := r.Reader.Get(ctx, key, c); err != nil {
		return configError("TrinoCluster "+key.String(), err)
	}
	l, err := r.readWindow(ctx)
	if err != nil {
		return maintenance.Outcome{}, err
	}
	if !c.DeletionTimestamp.IsZero() {
		return maintenance.Result(api.PhaseFailed, "backend configuration is being deleted"), nil
	}
	if m.Spec.Action == api.ActionResume && m.Status.ActivatedDrainUID != "" {
		return r.finishResume(ctx, l, m)
	}
	t := trino.Coordinator{URL: c.Spec.Coordinator.URL}
	o := l.owner
	if m.Spec.Action == api.ActionDrain && o != nil && (o.ClusterUID != c.UID || o.Namespace != m.Namespace || o.Name != m.Name) {
		return maintenance.Result(api.PhaseWaiting, "Gateway is under maintenance by %s/%s", o.Namespace, o.Name), nil
	}
	if m.Spec.Action == api.ActionResume && (o == nil || o.ClusterUID != c.UID || m.Name != c.Name+"-resume" || o.PreviousResumeUID == m.UID) {
		return maintenance.Result(api.PhaseFailed, "Resume does not belong to the current drain"), nil
	}
	if ref := c.Spec.Coordinator.CredentialsSecret; ref != nil {
		secret := &corev1.Secret{}
		if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: ref.Name}, secret); err != nil {
			return maintenance.Result(api.PhaseFailed, "reading coordinator credentials: %v", err), nil
		}
		t.Username = string(secret.Data["username"])
		t.Password = string(secret.Data["password"])
		if t.Username == "" || t.Password == "" {
			return maintenance.Result(api.PhaseFailed, "coordinator Secret needs username and password"), nil
		}
	}
	v, err := r.Maintenance.Inspect(ctx, t.URL)
	if err != nil {
		return maintenance.Result(api.PhaseFailed, "reading Gateway: %v", err), nil
	}
	if o != nil && !v.Matches(o.Routes) {
		return maintenance.Result(api.PhaseFailed, "Gateway routes do not match the saved Drain inventory; refusing maintenance"), nil
	}
	switch m.Spec.Action {
	case api.ActionDrain:
		return r.drain(ctx, m, c, l, t, v)
	case api.ActionResume:
		return r.resume(ctx, m, l, t, v)
	default:
		return maintenance.Result(api.PhaseFailed, "unknown action %q", m.Spec.Action), nil
	}
}

func configError(resource string, err error) (maintenance.Outcome, error) {
	if apierrors.IsNotFound(err) {
		return maintenance.Result(api.PhaseFailed, "%s not found; refusing maintenance", resource), nil
	}
	return maintenance.Outcome{}, err
}

func (r *TrinoMaintenanceReconciler) drain(ctx context.Context, m *api.TrinoMaintenance, c *api.TrinoCluster, l *windowLock, t trino.Coordinator, v maintenance.Snapshot) (maintenance.Outcome, error) {
	owner := l.owner
	if owner != nil && owner.VerifiedOffline && !v.Offline() {
		owner.VerifiedOffline = false
		return maintenance.Result(api.PhaseDraining, "route reopened; invalidating idle checkpoint"), r.saveWindow(ctx, l, owner)
	}
	if owner == nil {
		// A copied URL would drain one coordinator while Argo restarts a different workload.
		var registrations api.TrinoClusterList
		if err := r.Reader.List(ctx, &registrations); err != nil {
			return maintenance.Outcome{}, err
		}
		for i := range registrations.Items {
			other := &registrations.Items[i]
			if other.UID != c.UID && v.Serves(other.Spec.Coordinator.URL) {
				return maintenance.Result(api.PhaseFailed, "coordinator is also registered as %s; refusing ambiguous Drain", client.ObjectKeyFromObject(other)), nil
			}
		}
	}
	// A slow Gateway read can outlive the hook that initiated it.
	if err := r.currentHook(ctx, m); err != nil {
		return maintenance.Outcome{}, err
	}
	if owner == nil || owner.DrainUID != m.UID {
		// Hooks have stable names, but every creation has a new UID. Fence off
		// the Resume that already exists, even on a retry of the same Git SHA.
		previous := &api.TrinoMaintenance{}
		err := r.Reader.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: c.Name + "-resume"}, previous)
		if client.IgnoreNotFound(err) != nil {
			return maintenance.Outcome{}, err
		}
		next := &window{
			Namespace: m.Namespace, Name: m.Name, ClusterName: c.Name,
			ClusterUID: c.UID, DrainUID: m.UID, PreviousResumeUID: previous.UID,
			VerifiedOffline: owner != nil && owner.VerifiedOffline,
			Routes:          v.Receipt(),
		}
		if owner != nil {
			next.Routes = owner.Routes
		}
		// Re-inspect Gateway after the CAS and before any write.
		return maintenance.Result(api.PhaseDraining, "reserved Gateway; checking routes"), r.saveWindow(ctx, l, next)
	}
	out := r.Maintenance.Drain(ctx, t, v, owner.VerifiedOffline)
	// Metrics are a scrape, not an atomic admission barrier. Confirm an idle
	// observation on the next poll rather than rolling immediately on the first.
	if out.Phase == api.PhaseDrained && !owner.VerifiedOffline && !previouslyIdle(m.Status) {
		out.Phase, out.Message = api.PhaseDraining, "first idle observation; confirming on the next poll"
		return out, nil
	}
	verified := out.Phase == api.PhaseDrained
	if verified != owner.VerifiedOffline {
		owner.VerifiedOffline = verified
		if err := r.saveWindow(ctx, l, owner); err != nil {
			return maintenance.Outcome{}, err
		}
	}
	return out, nil
}

func previouslyIdle(s api.TrinoMaintenanceStatus) bool {
	return s.RunningQueries != nil && *s.RunningQueries == 0 && s.QueuedQueries != nil && *s.QueuedQueries == 0 &&
		s.UnfinishedQueries != nil && *s.UnfinishedQueries == 0
}

func (r *TrinoMaintenanceReconciler) currentHook(ctx context.Context, m *api.TrinoMaintenance) error {
	current := &api.TrinoMaintenance{}
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(m), current); err != nil {
		return err
	}
	if current.UID != m.UID || !current.DeletionTimestamp.IsZero() {
		return fmt.Errorf("maintenance hook %s was replaced", m.Name)
	}
	return nil
}

func (r *TrinoMaintenanceReconciler) resume(ctx context.Context, m *api.TrinoMaintenance, l *windowLock, t trino.Coordinator, v maintenance.Snapshot) (maintenance.Outcome, error) {
	o := l.owner
	if err := r.Maintenance.Healthy(ctx, t); err != nil {
		return maintenance.Result(api.PhaseResuming, "waiting for coordinator: %v", err), nil
	}
	// A slow health probe may straddle BeforeHookCreation. Check both live
	// hook identities after the probe, before invalidating the checkpoint or writing.
	if err := r.currentHook(ctx, m); err != nil {
		return maintenance.Outcome{}, err
	}
	drain := &api.TrinoMaintenance{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: o.Namespace, Name: o.Name}, drain); err != nil {
		return configError("owning Drain", err)
	}
	if drain.UID != o.DrainUID || !drain.DeletionTimestamp.IsZero() || drain.Status.Phase != api.PhaseDrained {
		return maintenance.Result(api.PhaseFailed, "owning Drain is not the verified live hook"), nil
	}
	// Persist invalidation BEFORE the POST: a timeout or crash is not proof
	// that Gateway stayed closed. A later Drain must scrape the target again.
	if o.VerifiedOffline {
		o.VerifiedOffline = false
		if err := r.saveWindow(ctx, l, o); err != nil {
			return maintenance.Outcome{}, err
		}
	}
	out := r.Maintenance.Resume(ctx, v, o.Routes)
	if out.Phase == api.PhaseCompleted {
		m.Status.ActivatedDrainUID = o.DrainUID
		return maintenance.Result(api.PhaseResuming, "original routes restored; releasing Gateway"), nil
	}
	return out, nil
}

func (r *TrinoMaintenanceReconciler) finishResume(ctx context.Context, l *windowLock, m *api.TrinoMaintenance) (maintenance.Outcome, error) {
	if o := l.owner; o != nil && o.DrainUID == m.Status.ActivatedDrainUID {
		if err := r.saveWindow(ctx, l, nil); err != nil {
			return maintenance.Outcome{}, err
		}
	}
	return maintenance.Result(api.PhaseCompleted, "original routes restored; Gateway released"), nil
}

func (r *TrinoMaintenanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Maintenance == nil || r.LockNamespace == "" || r.PollInterval <= 0 || r.WaitingInterval <= 0 {
		return fmt.Errorf("maintenance service, operator namespace and positive poll/wait intervals are required")
	}
	r.Reader = mgr.GetAPIReader()
	return ctrl.NewControllerManagedBy(mgr).
		For(&api.TrinoMaintenance{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&api.TrinoMaintenance{}, handler.Funcs{UpdateFunc: r.wakeAfterResume}).
		WithOptions(crcontroller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}

// A peer's completed Resume releases the Gateway. Wake waiting Drains without
// watching every ConfigMap or letting a status update accelerate the idle polls.
func (r *TrinoMaintenanceReconciler) wakeAfterResume(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[ctrl.Request]) {
	if e.ObjectOld.(*api.TrinoMaintenance).Status.Phase == api.PhaseCompleted || e.ObjectNew.(*api.TrinoMaintenance).Status.Phase != api.PhaseCompleted {
		return
	}
	var hooks api.TrinoMaintenanceList
	if err := r.List(ctx, &hooks); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Could not list waiting TrinoMaintenance objects")
		return
	}
	for i := range hooks.Items {
		m := &hooks.Items[i]
		if m.Spec.Action == api.ActionDrain && m.Status.Phase == api.PhaseWaiting {
			q.Add(ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m)})
		}
	}
}
