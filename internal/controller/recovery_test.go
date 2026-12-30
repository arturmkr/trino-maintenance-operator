package controller

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
	"github.com/arturmkr/trino-maintenance-operator/internal/fakes"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
	"github.com/arturmkr/trino-maintenance-operator/internal/jobclient"
	"github.com/arturmkr/trino-maintenance-operator/internal/maintenance"
	"github.com/arturmkr/trino-maintenance-operator/internal/trino"
)

type recoveryFixture struct {
	t          *testing.T
	kube       client.Client
	gw         *fakes.Gateway
	co         *fakes.Coordinator
	metricsErr atomic.Int32
	routes     gateway.Client
	probes     trino.Client
}

func newRecoveryFixture(t *testing.T) *recoveryFixture {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, api.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	f := &recoveryFixture{
		t:    t,
		kube: fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.TrinoMaintenance{}).Build(),
		gw:   fakes.NewGateway(),
		co:   fakes.NewCoordinator("484"),
	}
	co := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := f.metricsErr.Load(); code != 0 && r.URL.Path == "/metrics" {
			w.WriteHeader(int(code))
			return
		}
		f.co.ServeHTTP(w, r)
	}))
	t.Cleanup(co.Close)
	gw := httptest.NewServer(f.gw)
	t.Cleanup(gw.Close)
	var err error
	f.routes, err = gateway.NewHTTPClient(gw.URL, "")
	require.NoError(t, err)
	f.probes, err = trino.NewHTTPClient(nil, "", nil)
	require.NoError(t, err)
	for name, url := range map[string]string{"a": co.URL, "b": co.URL + "/b", "c": co.URL + "/c"} {
		require.NoError(t, f.kube.Create(t.Context(), &api.TrinoCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(name)},
			Spec:       api.TrinoClusterSpec{Coordinator: api.CoordinatorSpec{URL: url}},
		}))
		f.gw.Set(gateway.Backend{Name: name, ProxyTo: url, Active: true, Status: "HEALTHY"})
	}
	return f
}

func (f *recoveryFixture) submit(cluster string, jobUID, drainUID types.UID) *api.TrinoMaintenance {
	f.t.Helper()
	spec := api.TrinoMaintenanceSpec{ClusterName: cluster, Action: api.ActionDrain, JobUID: jobUID, IdleTimeoutSeconds: 600}
	if drainUID != "" {
		spec.Action, spec.DrainUID, spec.IdleTimeoutSeconds = api.ActionResume, drainUID, 0
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: jobclient.JobName(cluster, spec.Action), Namespace: "ns", UID: jobUID,
	}}
	require.NoError(f.t, f.kube.Create(f.t.Context(), job))
	m := &api.TrinoMaintenance{
		ObjectMeta: metav1.ObjectMeta{Name: jobclient.RequestName(spec.Action, jobUID), Namespace: "ns", UID: "cr-" + jobUID, Generation: 1},
		Spec:       spec,
	}
	require.NoError(f.t, f.kube.Create(f.t.Context(), m))
	return m
}

func (f *recoveryFixture) drainJob() *batchv1.Job {
	f.t.Helper()
	j := &batchv1.Job{}
	key := client.ObjectKey{Namespace: "ns", Name: jobclient.JobName("a", api.ActionDrain)}
	require.NoError(f.t, f.kube.Get(f.t.Context(), key, j))
	return j
}

func (f *recoveryFixture) startResume(drain *api.TrinoMaintenance) *api.TrinoMaintenance {
	f.t.Helper()
	job := f.drainJob()
	require.Equal(f.t, drain.Spec.JobUID, job.UID)
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	require.NoError(f.t, f.kube.Status().Update(f.t.Context(), job))
	return f.submit("a", "restore", drain.UID)
}

// Recreate the reconciler for every poll. Only persisted state and the external
// HTTP services survive, including between activation and lock release.
func (f *recoveryFixture) poll(m *api.TrinoMaintenance, want api.MaintenancePhase) *window {
	f.t.Helper()
	r := &TrinoMaintenanceReconciler{
		Client: f.kube, Reader: f.kube, LockNamespace: "operator",
		Maintenance: maintenance.NewService(f.routes, f.probes),
	}
	key := client.ObjectKeyFromObject(m)
	_, err := r.Reconcile(f.t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(f.t, err)
	require.NoError(f.t, f.kube.Get(f.t.Context(), key, m))
	require.Equal(f.t, want, m.Status.Phase, "%s: %s", m.Name, m.Status.Message)
	lock, err := r.readWindow(f.t.Context())
	require.NoError(f.t, err)
	return lock.owner
}

func (f *recoveryFixture) beginDrain() *api.TrinoMaintenance {
	f.t.Helper()
	m := f.submit("a", "first", "")
	f.poll(m, api.PhaseDraining) // reserve
	f.poll(m, api.PhaseDraining) // deactivate
	f.poll(m, api.PhaseDraining) // start idle budget
	require.NotNil(f.t, m.Status.OfflineSince)
	require.False(f.t, f.gw.IsActive("a"))
	return m
}

func TestIdleEvidenceMustBeConsecutive(t *testing.T) {
	for _, interrupt := range []string{"running", "queued", "404", "route reopened"} {
		t.Run(interrupt, func(t *testing.T) {
			f := newRecoveryFixture(t)
			m := f.beginDrain()
			f.poll(m, api.PhaseDraining)
			require.True(t, previouslyIdle(m.Status))
			switch interrupt {
			case "running":
				f.co.SetQueries(1, 0)
			case "queued":
				f.co.SetQueries(0, 1)
			case "404":
				f.metricsErr.Store(http.StatusNotFound)
			case "route reopened":
				route, _ := f.gw.Get("a")
				route.Active = true
				f.gw.Set(route)
			}
			require.False(t, f.poll(m, api.PhaseDraining).VerifiedOffline)
			require.False(t, previouslyIdle(m.Status))
			f.co.SetQueries(0, 0)
			f.metricsErr.Store(0)
			if interrupt == "route reopened" {
				require.Nil(t, m.Status.OfflineSince)
				f.poll(m, api.PhaseDraining) // observe OFF again
			}
			require.False(t, f.poll(m, api.PhaseDraining).VerifiedOffline)
			require.True(t, previouslyIdle(m.Status))
			require.True(t, f.poll(m, api.PhaseDrained).VerifiedOffline)
		})
	}
}

func TestInvalidatedCheckpointCannotAuthorizeLaterOutage(t *testing.T) {
	for _, cause := range []string{"forbidden", "route reopened"} {
		t.Run(cause, func(t *testing.T) {
			f := newRecoveryFixture(t)
			m := f.beginDrain()
			f.poll(m, api.PhaseDraining)
			require.True(t, f.poll(m, api.PhaseDrained).VerifiedOffline)
			require.NoError(t, f.kube.Delete(t.Context(), f.drainJob()))
			retry := f.submit("a", "retry", "")
			require.True(t, f.poll(retry, api.PhaseDraining).VerifiedOffline)
			f.poll(retry, api.PhaseDraining) // start idle budget
			if cause == "route reopened" {
				route, _ := f.gw.Get("a")
				route.Active = true
				f.gw.Set(route)
				require.False(t, f.poll(retry, api.PhaseDraining).VerifiedOffline)
				f.poll(retry, api.PhaseDraining) // deactivate
				f.poll(retry, api.PhaseDraining) // observe OFF
			} else {
				f.metricsErr.Store(http.StatusForbidden)
				require.False(t, f.poll(retry, api.PhaseDraining).VerifiedOffline)
				require.Contains(t, retry.Status.Message, "403")
			}
			f.metricsErr.Store(http.StatusServiceUnavailable)
			require.False(t, f.poll(retry, api.PhaseDraining).VerifiedOffline)
			require.Contains(t, retry.Status.Message, "503")
			require.Nil(t, retry.Status.UnfinishedQueries)
		})
	}
}

func TestFreshJobRecoversTimedOutDrain(t *testing.T) {
	f := newRecoveryFixture(t)
	m := f.beginDrain()
	peers := []*api.TrinoMaintenance{f.submit("b", "second", ""), f.submit("c", "third", "")}
	for _, peer := range peers {
		require.Equal(t, m.UID, f.poll(peer, api.PhaseWaiting).DrainUID)
	}
	f.metricsErr.Store(http.StatusNotFound)
	f.poll(m, api.PhaseDraining)
	require.Contains(t, m.Status.Message, "404")
	// Advance only the persisted budget, without sleeping or changing the spec.
	then := metav1.NewTime(time.Now().Add(-time.Hour))
	m.Status.OfflineSince = &then
	require.NoError(t, f.kube.Status().Update(t.Context(), m))
	owner := f.poll(m, api.PhaseFailed)
	require.Contains(t, m.Status.Message, "idle timeout")
	require.False(t, owner.VerifiedOffline)
	require.False(t, f.gw.IsActive("a"))
	f.metricsErr.Store(0)
	require.Equal(t, m.UID, f.poll(m, api.PhaseFailed).DrainUID)

	require.NoError(t, f.kube.Delete(t.Context(), f.drainJob()))
	retry := f.submit("a", "retry", "")
	next := f.poll(retry, api.PhaseDraining)
	require.Equal(t, retry.UID, next.DrainUID)
	require.Equal(t, owner.Routes, next.Routes)
	f.poll(retry, api.PhaseDraining)
	f.poll(retry, api.PhaseDraining)
	require.True(t, f.poll(retry, api.PhaseDrained).VerifiedOffline)
	resume := f.startResume(retry)
	require.False(t, f.poll(resume, api.PhaseResuming).VerifiedOffline)
	require.True(t, f.gw.IsActive("a"))
	require.Equal(t, retry.UID, f.poll(resume, api.PhaseResuming).DrainUID)
	require.Equal(t, retry.UID, resume.Status.ActivatedDrainUID)
	for _, peer := range peers {
		require.Equal(t, retry.UID, f.poll(peer, api.PhaseWaiting).DrainUID)
		require.True(t, f.gw.IsActive(peer.Spec.ClusterName))
	}
	require.Nil(t, f.poll(resume, api.PhaseCompleted))
	require.Equal(t, peers[0].UID, f.poll(peers[0], api.PhaseDraining).DrainUID)
	require.Equal(t, peers[0].UID, f.poll(peers[1], api.PhaseWaiting).DrainUID)
}

func TestResumeAfterPartialActivation(t *testing.T) {
	f := newRecoveryFixture(t)
	alias, _ := f.gw.Get("a")
	alias.Name, alias.ProxyTo = "cell/a", alias.ProxyTo+"/"
	f.gw.Set(alias)
	disabled := alias
	disabled.Name, disabled.Active = "disabled", false
	f.gw.Set(disabled)

	drain := f.submit("a", "first", "")
	f.poll(drain, api.PhaseDraining) // reserve
	f.poll(drain, api.PhaseDraining) // deactivate a
	f.poll(drain, api.PhaseDraining) // deactivate cell/a
	require.False(t, f.gw.IsActive("a"))
	require.False(t, f.gw.IsActive(alias.Name))
	f.poll(drain, api.PhaseDraining) // observe OFF
	f.poll(drain, api.PhaseDraining) // first idle
	f.poll(drain, api.PhaseDrained)
	resume := f.startResume(drain)
	require.False(t, f.poll(resume, api.PhaseResuming).VerifiedOffline)
	require.True(t, f.gw.IsActive("a"))
	require.False(t, f.gw.IsActive(alias.Name))

	alias.Active, alias.Status = false, "PENDING"
	f.gw.Set(alias)
	f.poll(resume, api.PhaseResuming)
	require.True(t, f.gw.IsActive(alias.Name))
	require.Equal(t, drain.UID, f.poll(resume, api.PhaseResuming).DrainUID)
	require.Empty(t, resume.Status.ActivatedDrainUID)
	alias.Active, alias.Status = true, "HEALTHY"
	f.gw.Set(alias)
	f.poll(resume, api.PhaseResuming)
	require.Equal(t, drain.UID, resume.Status.ActivatedDrainUID)
	require.Nil(t, f.poll(resume, api.PhaseCompleted))
	require.False(t, f.gw.IsActive(disabled.Name))
	require.True(t, f.gw.IsActive("b"))
	var writes []string
	for _, call := range f.gw.Calls() {
		if strings.HasPrefix(call, "POST ") && call != "POST /webapp/getAllBackends" {
			writes = append(writes, call)
		}
	}
	require.Equal(t, []string{
		"POST /gateway/backend/deactivate/a", "POST /entity",
		"POST /gateway/backend/activate/a", "POST /entity",
	}, writes)
}

type lostActivationResponse struct{ gateway.Client }

func (g lostActivationResponse) SetActive(ctx context.Context, b gateway.Backend, active bool) error {
	if err := g.Client.SetActive(ctx, b, active); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

func TestLostActivationResponseInvalidatesCheckpoint(t *testing.T) {
	f := newRecoveryFixture(t)
	drain := f.beginDrain()
	f.poll(drain, api.PhaseDraining)
	require.True(t, f.poll(drain, api.PhaseDrained).VerifiedOffline)
	resume := f.startResume(drain)
	original := f.routes
	f.routes = lostActivationResponse{original}
	owner := f.poll(resume, api.PhaseFailed)
	require.True(t, f.gw.IsActive("a"), "Gateway applied the write before the response was lost")
	require.Equal(t, drain.UID, owner.DrainUID)
	require.False(t, owner.VerifiedOffline)
	require.Empty(t, resume.Status.ActivatedDrainUID)
	calls := f.gw.Calls()
	f.poll(resume, api.PhaseFailed)
	require.Equal(t, calls, f.gw.Calls(), "terminal Resume must not retry the write")

	f.routes = original
	require.NoError(t, f.kube.Delete(t.Context(), f.drainJob()))
	retry := f.submit("a", "retry", "")
	f.poll(retry, api.PhaseDraining)
	f.poll(retry, api.PhaseDraining)
	require.False(t, f.gw.IsActive("a"))
	f.poll(retry, api.PhaseDraining)
	f.metricsErr.Store(http.StatusServiceUnavailable)
	require.False(t, f.poll(retry, api.PhaseDraining).VerifiedOffline)
	require.Contains(t, retry.Status.Message, "503")
}
