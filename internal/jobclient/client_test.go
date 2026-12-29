package jobclient

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
)

func testClient(t *testing.T, objects ...client.Object) client.WithWatch {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, api.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func testDrain() *api.TrinoMaintenance {
	return &api.TrinoMaintenance{
		ObjectMeta: metav1.ObjectMeta{Name: "tmo-drain-123", Namespace: "ns", UID: "request", Generation: 1},
		Spec:       api.TrinoMaintenanceSpec{ClusterName: "backend", Action: api.ActionDrain, JobUID: "123"},
		Status:     api.TrinoMaintenanceStatus{ObservedGeneration: 1, Phase: api.PhaseDrained},
	}
}

func TestDuplicateAndStaleResults(t *testing.T) {
	for name, mutate := range map[string]func(*api.TrinoMaintenance){
		"duplicate Pod": nil,
		"other target":  func(m *api.TrinoMaintenance) { m.Spec.ClusterName = "other" },
		"other Job":     func(m *api.TrinoMaintenance) { m.Spec.JobUID = "previous" },
		"wrong phase":   func(m *api.TrinoMaintenance) { m.Status.Phase = api.PhaseCompleted },
		"old status":    func(m *api.TrinoMaintenance) { m.Status.ObservedGeneration = 0 },
		"failed":        func(m *api.TrinoMaintenance) { m.Status.Phase = api.PhaseFailed },
	} {
		t.Run(name, func(t *testing.T) {
			m := testDrain()
			spec := m.Spec
			if mutate != nil {
				mutate(m)
			}
			err := Run(t.Context(), testClient(t, m), "ns", spec)
			if mutate == nil {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

type lostCreateResponse struct {
	client.WithWatch
}

func (c lostCreateResponse) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	m := obj.(*api.TrinoMaintenance)
	m.UID, m.Generation, m.Status = "accepted", 1, testDrain().Status
	if err := c.WithWatch.Create(ctx, m, opts...); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

func TestAmbiguousCreate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	c := lostCreateResponse{testClient(t)}
	require.NoError(t, Run(ctx, c, "ns", testDrain().Spec))
	list := &api.TrinoMaintenanceList{}
	require.NoError(t, c.List(ctx, list))
	require.Len(t, list.Items, 1)
	require.Equal(t, "accepted", string(list.Items[0].UID))
}

func TestResumeRequiresMatchingReceipt(t *testing.T) {
	d := testDrain()
	j := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "backend-maintenance-drain", UID: d.Spec.JobUID},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
		}},
	}
	m := &api.TrinoMaintenance{
		ObjectMeta: metav1.ObjectMeta{Name: "tmo-resume-456", Namespace: "ns", UID: "resume", Generation: 1},
		Spec:       api.TrinoMaintenanceSpec{Action: api.ActionResume, ClusterName: "backend", JobUID: "456", DrainUID: d.UID},
		Status:     api.TrinoMaintenanceStatus{ObservedGeneration: 1, Phase: api.PhaseCompleted, ActivatedDrainUID: d.UID},
	}
	spec := m.Spec
	spec.DrainUID = ""
	require.NoError(t, Run(t.Context(), testClient(t, j, d, m), "ns", spec))
	m.Status.ActivatedDrainUID = "another"
	require.Error(t, Run(t.Context(), testClient(t, j, d, m), "ns", spec))
	m.Status.Phase = api.PhaseFailed
	require.Error(t, Run(t.Context(), testClient(t, j, d, m), "ns", spec))
	j.Status.Conditions = nil
	require.ErrorContains(t, Run(t.Context(), testClient(t, j, d, m), "ns", spec), "completed Drain Job")
}

type interruptedClient struct {
	client.WithWatch
	watches int
	onWatch func(int, *watch.RaceFreeFakeWatcher)
}

func (c *interruptedClient) Watch(_ context.Context, _ client.ObjectList, _ ...client.ListOption) (watch.Interface, error) {
	c.watches++
	w := watch.NewRaceFreeFake()
	c.onWatch(c.watches, w)
	return w, nil
}

func TestMissingOperatorAndInterrupt(t *testing.T) {
	for _, cancelWhileWaiting := range []bool{false, true} {
		m := testDrain()
		m.Status = api.TrinoMaintenanceStatus{}
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		c := &interruptedClient{WithWatch: testClient(t, m), onWatch: func(_ int, _ *watch.RaceFreeFakeWatcher) {
			if cancelWhileWaiting {
				cancel()
			}
		}}
		err := Run(ctx, c, "ns", m.Spec)
		cancel()
		if cancelWhileWaiting {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}
		require.Equal(t, 1, c.watches)
	}
}

func TestReconnectAndPinUID(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		m := testDrain()
		m.Status.Phase = api.PhaseDraining
		base := testClient(t, m)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		c := &interruptedClient{WithWatch: base, onWatch: func(n int, w *watch.RaceFreeFakeWatcher) {
			switch n {
			case 1:
				w.Stop()
			case 2:
				w.Error(&apierrors.NewResourceExpired("compacted").ErrStatus)
			case 3:
				current := testDrain()
				if replaced {
					current.UID = "replacement"
				} else {
					require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(m), current))
					current.Status.Phase = api.PhaseDrained
					require.NoError(t, base.Update(ctx, current))
				}
				w.Modify(current)
			default:
				t.Fatal("unexpected watch")
			}
		}}
		err := Run(ctx, c, "ns", m.Spec)
		cancel()
		require.Equal(t, 3, c.watches)
		if replaced {
			require.Error(t, err)
			require.False(t, errors.Is(err, context.DeadlineExceeded))
		} else {
			require.NoError(t, err)
		}
	}
}
