//go:build integration

package controller

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
	"github.com/arturmkr/trino-maintenance-operator/internal/jobclient"
)

// Allocate real Job identities but let the test submit requests instead of starting Pods.
func (f *fixture) job(cluster string, action api.MaintenanceAction) *batchv1.Job {
	j := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Namespace: f.namespace, Name: jobclient.JobName(cluster, action)},
		Spec: batchv1.JobSpec{
			Parallelism: new(int32),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: "fixture", Image: "example.com/unused"}},
			}},
		},
	}
	Expect(k8sClient.Create(ctx, j)).To(Succeed())
	return j
}

func (f *fixture) request(cluster string, j *batchv1.Job, drain types.UID, timeout int32) *api.TrinoMaintenance {
	action := api.ActionDrain
	if drain != "" {
		action = api.ActionResume
	}
	m := &api.TrinoMaintenance{
		ObjectMeta: metav1.ObjectMeta{Namespace: f.namespace, Name: jobclient.RequestName(action, j.UID)},
		Spec: api.TrinoMaintenanceSpec{ClusterName: cluster, Action: action, JobUID: j.UID,
			DrainUID: drain, IdleTimeoutSeconds: timeout},
	}
	Expect(k8sClient.Create(ctx, m)).To(Succeed())
	return m
}

var _ = Describe("Job ownership", func() {
	It("fences a delayed Resume Pod even if it reads the replacement Drain UID", func() {
		f := newFixture("job-repair", "a")
		firstJob := f.job("a", api.ActionDrain)
		first := f.request("a", firstJob, "", 10)
		Eventually(phase(first), eventually, tick).Should(Equal(api.PhaseDrained))
		stale := f.job("a", api.ActionResume)
		Expect(k8sClient.Delete(ctx, firstJob)).To(Succeed())
		Eventually(func() error {
			return k8sClient.Get(ctx, client.ObjectKeyFromObject(firstJob), &batchv1.Job{})
		}, eventually, tick).Should(MatchError(ContainSubstring("not found")))
		f.coordinator("a").SetDown(true)
		next := f.request("a", f.job("a", api.ActionDrain), "", 10)
		Eventually(phase(next), eventually, tick).Should(Equal(api.PhaseDrained))
		Expect(f.owner().DrainUID).To(Equal(next.UID))
		Expect(f.owner().Routes[0].Active).To(BeTrue())
		Expect(get(first).Status.Phase).To(Equal(api.PhaseDrained))
		f.coordinator("a").SetDown(false)
		late := f.request("a", stale, next.UID, 0)
		Eventually(message(late), eventually, tick).Should(ContainSubstring("does not belong"))
		legacy := f.maintenance("a", api.ActionResume)
		Eventually(phase(legacy), eventually, tick).Should(Equal(api.PhaseFailed))
		Expect(fakeGateway.IsActive(f.backend("a"))).To(BeFalse())
		Expect(f.owner().VerifiedOffline).To(BeTrue())
	})

	It("never lets an abandoned queued Job take the Gateway", func() {
		f := newFixture("job-queue", "a", "b")
		first := f.maintenance("a", api.ActionDrain)
		Eventually(phase(first), eventually, tick).Should(Equal(api.PhaseDrained))
		j := f.job("b", api.ActionDrain)
		queued := f.request("b", j, "", 1)
		Eventually(phase(queued), eventually, tick).Should(Equal(api.PhaseWaiting))
		Consistently(phase(queued), 1200*time.Millisecond, tick).Should(Equal(api.PhaseWaiting))
		Expect(get(queued).Status.OfflineSince).To(BeNil())
		Expect(k8sClient.Delete(ctx, j)).To(Succeed())
		Eventually(phase(queued), eventually, tick).Should(Equal(api.PhaseFailed))
		resume := f.maintenance("a", api.ActionResume)
		Eventually(phase(resume), eventually, tick).Should(Equal(api.PhaseCompleted))
		Expect(f.owner()).To(BeNil())
		Expect(fakeGateway.IsActive(f.backend("b"))).To(BeTrue())
	})

	It("keeps the window OFF on idle timeout instead of certifying running queries", func() {
		f := newFixture("job-timeout", "a")
		f.coordinator("a").SetQueries(1, 0)
		m := f.request("a", f.job("a", api.ActionDrain), "", 1)
		Eventually(phase(m), eventually, tick).Should(Equal(api.PhaseFailed))
		Expect(message(m)()).To(ContainSubstring("idle timeout"))
		f.coordinator("a").SetQueries(0, 0)
		Consistently(phase(m), 2*pollInterval, tick).Should(Equal(api.PhaseFailed))
		Expect(f.owner().DrainUID).To(Equal(m.UID))
		Expect(f.owner().VerifiedOffline).To(BeFalse())
		Expect(fakeGateway.IsActive(f.backend("a"))).To(BeFalse())
	})
})
