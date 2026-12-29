//go:build integration

package e2e

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tc "github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	authv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	api "github.com/arturmkr/trino-maintenance-operator/api/v1alpha1"
	"github.com/arturmkr/trino-maintenance-operator/internal/gateway"
	"github.com/arturmkr/trino-maintenance-operator/internal/jobclient"
	"github.com/arturmkr/trino-maintenance-operator/test/harness"
)

const ns = "trino-e2e"

type argoTest struct {
	t           *testing.T
	ctx         context.Context
	cluster     harness.Cluster
	kube        *kubernetes.Clientset
	apps, hooks dynamic.ResourceInterface
	config      string
}

func TestArgoUpgrade(t *testing.T) {
	cluster := harness.StartK3s(t)
	ctx := t.Context()
	dyn := dynamic.NewForConfigOrDie(cluster.Config)
	appResource := schema.GroupVersionResource{Group: "argoproj.io", Version: "v1alpha1", Resource: "applications"}
	a := argoTest{t: t, ctx: ctx, cluster: cluster, kube: kubernetes.NewForConfigOrDie(cluster.Config),
		apps:   dyn.Resource(appResource).Namespace("argocd"),
		hooks:  dyn.Resource(api.SchemeGroupVersion.WithResource("trinomaintenances")).Namespace(ns),
		config: filepath.Join(t.TempDir(), "k3s.yaml")}
	require.NoError(t, os.WriteFile(a.config, cluster.YAML, 0600))
	a.install()
	t.Log("registering three backends before enabling hooks")

	for _, id := range []string{"1", "2", "3"} {
		a.version(id, "0.1.0")
	}
	for _, id := range []string{"1", "2", "3"} {
		a.synced(id, "0.1.0")
		a.queries(id, 3)
	}
	before := a.workloadPods()
	a.version("1", "0.2.0")
	a.waitHook("1-drain", "Draining", 3)
	a.version("2", "0.2.0")
	a.version("3", "0.2.0")
	for _, id := range []string{"2", "3"} {
		a.waitHook(id+"-drain", "Waiting", 0)
	}
	a.serving("general-2", "general-3")
	a.checkClientRBAC()
	a.replaceDrainPod()
	a.restartManager()
	a.waitHook("1-drain", "Draining", 3)
	for _, id := range []string{"1", "2", "3"} {
		a.workload(id, "0.1.0")
	}
	require.Equal(t, before, a.workloadPods(), "neither Pod may be replaced while Drain is running")

	a.queries("1", 0)
	t.Log("first backend idle; waiting for Argo to report the broken rollout")
	a.waitHook("1-drain", "Drained", 0)
	a.waitApp("1", func(app *unstructured.Unstructured) bool {
		return field(app, "status", "health", "status") == "Degraded"
	})
	// The coordinator is healthy; only the worker prevents wave +10.
	a.deployment("fake-trino-1", "0.2.0", 1)
	a.deployment("fake-trino-1-worker", "0.2.0", 0)
	for workload, uid := range a.workloadPods() {
		require.NotEqual(t, before[workload], uid, "%s should be replaced after Drain", workload)
	}
	_, err := a.kube.BatchV1().Jobs(ns).Get(ctx, "general-1-maintenance-resume", metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err), "Argo must withhold Resume: %v", err)
	a.serving("general-2", "general-3")
	for _, id := range []string{"2", "3"} {
		a.workload(id, "0.1.0")
		a.waitHook(id+"-drain", "Waiting", 0)
	}

	// A failed Sync wave may still be Running. Terminate it the way the
	// Argo UI does, then submit the fixed chart. Never touch the Gateway lock.
	app, err := a.apps.Get(ctx, "general-1", metav1.GetOptions{})
	require.NoError(t, err)
	if field(app, "status", "operationState", "phase") == "Running" {
		_, err = a.apps.Patch(ctx, app.GetName(), types.MergePatchType,
			[]byte(`{"status":{"operationState":{"phase":"Terminating"}}}`), metav1.PatchOptions{})
		require.NoError(t, err)
		a.waitApp("1", func(obj *unstructured.Unstructured) bool {
			return slices.Contains([]string{"Failed", "Error"}, field(obj, "status", "operationState", "phase"))
		})
	}
	a.version("1", "0.3.0")
	t.Log("repairing first rollout; peers must proceed one at a time")
	a.synced("1", "0.3.0")
	a.waitHook("1-resume", "Completed", 0)
	pending := []string{"2", "3"}
	for len(pending) != 0 {
		var next string
		require.Eventually(t, func() bool {
			for _, id := range pending {
				if a.hook(id+"-drain", "Draining", 3) {
					next = id
					return true
				}
			}
			return false
		}, 2*time.Minute, time.Second)
		peers := []string{"general-1", "general-2", "general-3"}
		a.serving(slices.DeleteFunc(peers, func(peer string) bool { return peer == "general-"+next })...)
		pending = slices.DeleteFunc(pending, func(id string) bool { return id == next })
		for _, id := range pending {
			a.waitHook(id+"-drain", "Waiting", 0)
			a.workload(id, "0.1.0")
		}
		a.queries(next, 0)
		a.synced(next, "0.2.0")
		a.waitHook(next+"-resume", "Completed", 0)
	}
	a.serving("general-1", "general-2", "general-3")
	a.repeatSync()
	a.failedHooks()
}

func (a *argoTest) workloadPods() map[string]types.UID {
	result := map[string]types.UID{}
	for _, name := range []string{"fake-trino-1", "fake-trino-1-worker"} {
		list, err := a.kube.CoreV1().Pods(ns).List(a.ctx, metav1.ListOptions{LabelSelector: "app=" + name})
		require.NoError(a.t, err)
		require.Len(a.t, list.Items, 1)
		result[name] = list.Items[0].UID
	}
	return result
}

func (a *argoTest) checkClientRBAC() {
	for _, identity := range []struct{ namespace, name string }{
		{"tmo-system", "tmo-trino-maintenance-operator"}, {ns, "general-1-maintenance"},
	} {
		for _, namespace := range []string{ns, "tmo-system"} {
			for _, verb := range []string{"get", "list", "watch"} {
				a.expectDenied(identity.namespace, identity.name, authv1.ResourceAttributes{
					Namespace: namespace, Resource: "secrets", Verb: verb,
				})
			}
		}
	}
	for _, rule := range []authv1.ResourceAttributes{
		{Verb: "update", Resource: "configmaps", Name: "trino-maintenance-window", Namespace: "tmo-system"},
		{Verb: "patch", Group: "apps", Resource: "deployments"},
		{Verb: "delete", Group: "trino.example.io", Resource: "trinomaintenances"},
		{Verb: "update", Group: "trino.example.io", Resource: "trinomaintenances", Subresource: "status"},
		{Verb: "get", Group: "batch", Resource: "jobs", Name: "general-2-maintenance-drain"},
	} {
		if rule.Namespace == "" {
			rule.Namespace = ns
		}
		a.expectDenied(ns, "general-1-maintenance", rule)
	}
}

func (a *argoTest) expectDenied(namespace, name string, rule authv1.ResourceAttributes) {
	review := &authv1.SubjectAccessReview{Spec: authv1.SubjectAccessReviewSpec{
		User: "system:serviceaccount:" + namespace + ":" + name, ResourceAttributes: &rule,
		Groups: []string{"system:authenticated", "system:serviceaccounts", "system:serviceaccounts:" + namespace},
	}}
	res, err := a.kube.AuthorizationV1().SubjectAccessReviews().Create(a.ctx, review, metav1.CreateOptions{})
	require.NoError(a.t, err)
	require.False(a.t, res.Status.Allowed, "excess permission for %s: %+v", name, rule)
}

func (a *argoTest) failedHooks() {
	// Inject failures on writes only: the tests can still read actual routing.
	for _, tc := range []struct{ version, write, hook, workload string }{
		{"0.5.0", "deactivate", "drain", "0.4.0"},
		{"0.6.0", "activate", "resume", "0.6.0"},
	} {
		a.t.Logf("failing %s must fail sync %s", tc.hook, tc.version)
		a.fault(tc.write)
		a.version("1", tc.version)
		a.waitHook("1-"+tc.hook, "Failed", 0)
		a.waitApp("1", func(app *unstructured.Unstructured) bool {
			return field(app, "status", "operationState", "syncResult", "revision") == tc.version &&
				slices.Contains([]string{"Failed", "Error"}, field(app, "status", "operationState", "phase"))
		})
		a.workload("1", tc.workload)
	}
	a.serving("general-2", "general-3")
	a.fault("")
	a.version("1", "0.7.0")
	a.synced("1", "0.7.0")
	a.serving("general-1", "general-2", "general-3")
}

func (a *argoTest) fault(write string) {
	_, err := a.kube.CoreV1().Services(ns).ProxyGet("http", "fake-gateway", "8080", "fake/fault",
		map[string]string{"write": write}).DoRaw(a.ctx)
	require.NoError(a.t, err)
}

func (a *argoTest) replaceDrainPod() {
	jobs := a.kube.BatchV1().Jobs(ns)
	j, err := jobs.Get(a.ctx, "general-1-maintenance-drain", metav1.GetOptions{})
	require.NoError(a.t, err)
	pods := a.kube.CoreV1().Pods(ns)
	opts := metav1.ListOptions{LabelSelector: "batch.kubernetes.io/controller-uid=" + string(j.UID)}
	list, err := pods.List(a.ctx, opts)
	require.NoError(a.t, err)
	require.Len(a.t, list.Items, 1)
	old := list.Items[0]
	require.NoError(a.t, pods.Delete(a.ctx, old.Name, metav1.DeleteOptions{}))
	require.Eventually(a.t, func() bool {
		current, err := pods.List(a.ctx, opts)
		if err != nil {
			return false
		}
		for _, p := range current.Items {
			if p.UID != old.UID && p.Status.Phase == corev1.PodRunning {
				return true
			}
		}
		return false
	}, time.Minute, time.Second)
}

func (a *argoTest) restartManager() {
	pods := a.kube.CoreV1().Pods("tmo-system")
	list, err := pods.List(a.ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/instance=tmo"})
	require.NoError(a.t, err)
	require.Len(a.t, list.Items, 1)
	require.NoError(a.t, pods.Delete(a.ctx, list.Items[0].Name, metav1.DeleteOptions{}))
}

func (a *argoTest) repeatSync() {
	a.t.Log("full sync of unchanged revision, then a new revision during Drain")
	a.queries("1", 2)
	jobs := a.kube.BatchV1().Jobs(ns)
	before, err := jobs.Get(a.ctx, "general-1-maintenance-drain", metav1.GetOptions{})
	require.NoError(a.t, err)
	previous, err := jobs.Get(a.ctx, "general-1-maintenance-resume", metav1.GetOptions{})
	require.NoError(a.t, err)
	_, err = a.apps.Patch(a.ctx, "general-1", types.MergePatchType,
		[]byte(`{"operation":{"sync":{"revision":"0.3.0"}}}`), metav1.PatchOptions{})
	require.NoError(a.t, err)
	a.waitHook("1-drain", "Draining", 2)
	current, err := jobs.Get(a.ctx, before.Name, metav1.GetOptions{})
	require.NoError(a.t, err)
	require.NotEqual(a.t, before.UID, current.UID)
	a.version("1", "0.4.0")
	a.workload("1", "0.3.0")
	// The unchanged revision must not replace the Pod. Hold its coordinator
	// in startup to exercise a manager restart inside the first Resume.
	a.configure("1", map[string]string{"running": "0", "starting": "true"})
	a.waitHook("1-resume", "Resuming", 0)
	a.serving("general-2", "general-3")
	a.restartManager()
	a.configure("1", map[string]string{"starting": "false"})
	a.synced("1", "0.4.0")
	a.workload("1", "0.4.0")
	after, err := jobs.Get(a.ctx, before.Name, metav1.GetOptions{})
	require.NoError(a.t, err)
	require.NotEqual(a.t, current.UID, after.UID)
	resumed, err := jobs.Get(a.ctx, previous.Name, metav1.GetOptions{})
	require.NoError(a.t, err)
	require.NotEqual(a.t, previous.UID, resumed.UID)
	a.waitHook("1-resume", "Completed", 0)
	a.serving("general-1", "general-2", "general-3")
}

func (a *argoTest) install() {
	t, ctx := a.t, a.ctx
	provider, err := tc.NewDockerProvider()
	require.NoError(t, err)
	defer func() { _ = provider.Close() }()
	images := make([]string, 0, 2)
	for dir, repo := range map[string]string{
		"manager": "example.com/operator", "fake": "example.com/trino-maintenance-fakebackend",
	} {
		ref, err := provider.BuildImage(ctx, &tc.ContainerRequest{FromDockerfile: tc.FromDockerfile{
			Context: filepath.Join("/fixtures", dir), Repo: repo, Tag: "e2e"}})
		require.NoError(t, err)
		images = append(images, ref)
	}
	require.NoError(t, a.cluster.LoadImages(ctx, images...))
	a.helm("install", "tmo", "../../charts/trino-maintenance-operator", "-n", "tmo-system", "--create-namespace", "--wait",
		"--set", "image.repository=example.com/operator,image.tag=e2e,operator.pollInterval=1s,operator.waitingInterval=1s",
		"--set", "gateway.url=http://fake-gateway."+ns+".svc:8080")
	a.apply(file(t, "testdata/fakes.yaml"))

	argocd := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "argocd"}}
	_, err = a.kube.CoreV1().Namespaces().Create(ctx, argocd, metav1.CreateOptions{})
	require.NoError(t, err)
	// Use the exact preloaded images, including behind a corporate registry proxy.
	core := strings.ReplaceAll(string(file(t, "/fixtures/argocd-core.yaml")),
		"imagePullPolicy: Always", "imagePullPolicy: IfNotPresent")
	a.apply([]byte(core), "-n", "argocd")
	// Core has no API server to initialize the signing key for the in-cluster destination.
	_, err = a.kube.CoreV1().Secrets("argocd").Patch(ctx, "argocd-secret", types.MergePatchType,
		[]byte(`{"stringData":{"server.secretkey":"`+rand.Text()+`"}}`), metav1.PatchOptions{})
	require.NoError(t, err)
	chart, packages := t.TempDir(), t.TempDir()
	require.NoError(t, os.CopyFS(chart, os.DirFS("../../integrations/argocd/trino-chart")))
	workload := filepath.Join(chart, "templates", "workload.yaml")
	require.NoError(t, os.WriteFile(workload, file(t, "testdata/argo-workload.yaml"), 0600))
	for _, v := range []string{"0.1.0", "0.2.0", "0.3.0", "0.4.0", "0.5.0", "0.6.0", "0.7.0"} {
		a.helm("package", chart, "--version", v, "--destination", packages)
	}
	a.helm("repo", "index", packages)
	files, err := os.ReadDir(packages)
	require.NoError(t, err)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "chart-packages"}, BinaryData: map[string][]byte{}}
	for _, f := range files {
		cm.BinaryData[f.Name()] = file(t, filepath.Join(packages, f.Name()))
	}
	_, err = a.kube.CoreV1().ConfigMaps(ns).Create(ctx, cm, metav1.CreateOptions{})
	require.NoError(t, err)
	repoManifest := string(file(t, "testdata/chart-repo.yaml"))
	a.apply([]byte(strings.ReplaceAll(repoManifest, "CHART_SERVER_IMAGE", os.Getenv("CHART_SERVER_IMAGE"))))
	// Avoid caching a failed chart comparison during repo-server startup.
	for namespace, name := range map[string]string{"argocd": "argocd-repo-server", ns: "charts"} {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			d, err := a.kube.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
			if assert.NoError(c, err) {
				assert.Positive(c, d.Status.AvailableReplicas, "%s/%s", namespace, name)
			}
		}, 3*time.Minute, time.Second)
	}
}

func file(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(name)
	require.NoError(t, err)
	return b
}

func (a *argoTest) helm(args ...string) {
	a.t.Helper()
	cmd := exec.CommandContext(a.ctx, "helm", append([]string{"--kubeconfig", a.config}, args...)...)
	out, err := cmd.CombinedOutput()
	require.NoError(a.t, err, "helm %v: %s", args, out)
}

// kubectl exists only IN the new K3s node. There is no host kubectl fallback.
func (a *argoTest) apply(manifest []byte, flags ...string) {
	a.t.Helper()
	const path = "/tmp/tmo-manifest.yaml"
	require.NoError(a.t, a.cluster.CopyToContainer(a.ctx, manifest, path, 0600))
	cmd := []string{"kubectl", "--kubeconfig=/etc/rancher/k3s/k3s.yaml", "apply", "--server-side", "-f", path}
	code, r, err := a.cluster.Exec(a.ctx, append(cmd, flags...), tcexec.Multiplexed())
	require.NoError(a.t, err)
	out, err := io.ReadAll(r)
	require.NoError(a.t, err)
	require.Zero(a.t, code, "applying manifest: %s", out)
}

func (a *argoTest) version(id, v string) {
	template := string(file(a.t, "testdata/application.yaml"))
	values := strings.NewReplacer("ID", id, "VERSION", v, "HOOKS", strconv.FormatBool(v != "0.1.0"))
	a.apply([]byte(values.Replace(template)))
}

func field(obj *unstructured.Unstructured, keys ...string) string {
	s, _, _ := unstructured.NestedString(obj.Object, keys...)
	return s
}

func (a *argoTest) waitApp(id string, ok func(*unstructured.Unstructured) bool) {
	a.t.Helper()
	require.EventuallyWithT(a.t, func(c *assert.CollectT) {
		app, err := a.apps.Get(a.ctx, "general-"+id, metav1.GetOptions{})
		if assert.NoError(c, err) {
			assert.True(c, ok(app), "general-%s status: %v", id, app.Object["status"])
		}
	}, 4*time.Minute, 2*time.Second)
}

func (a *argoTest) synced(id, v string) {
	a.waitApp(id, func(app *unstructured.Unstructured) bool {
		return field(app, "status", "operationState", "syncResult", "revision") == v &&
			field(app, "status", "operationState", "phase") == "Succeeded" &&
			field(app, "status", "health", "status") == "Healthy"
	})
}

func (a *argoTest) hook(name, phase string, running int64) bool {
	id, action, _ := strings.Cut(name, "-")
	j, err := a.kube.BatchV1().Jobs(ns).Get(a.ctx, "general-"+id+"-maintenance-"+action, metav1.GetOptions{})
	if err != nil {
		return false
	}
	obj, err := a.hooks.Get(a.ctx, jobclient.RequestName(api.MaintenanceAction(action), j.UID), metav1.GetOptions{})
	if err != nil {
		return false
	}
	n, _, _ := unstructured.NestedInt64(obj.Object, "status", "runningQueries")
	return field(obj, "status", "phase") == phase && n == running
}

func (a *argoTest) waitHook(name, phase string, n int64) {
	a.t.Helper()
	require.Eventually(a.t, func() bool { return a.hook(name, phase, n) },
		2*time.Minute, time.Second, "hook %s, expected %s (%d running)", name, phase, n)
}

func (a *argoTest) queries(id string, n int) {
	a.configure(id, map[string]string{"running": strconv.Itoa(n)})
}

func (a *argoTest) configure(id string, params map[string]string) {
	_, err := a.kube.CoreV1().Services(ns).ProxyGet("http", "fake-trino-"+id, "8080", "fake/queries", params).
		DoRaw(a.ctx)
	require.NoError(a.t, err)
}

func (a *argoTest) serving(names ...string) {
	b, err := a.kube.CoreV1().Services(ns).ProxyGet("http", "fake-gateway", "8080", "gateway/backend/all", nil).
		DoRaw(a.ctx)
	require.NoError(a.t, err)
	var backends []gateway.Backend
	require.NoError(a.t, json.Unmarshal(b, &backends))
	var live []string
	for _, b := range backends {
		if b.Active && b.Status == "HEALTHY" {
			live = append(live, b.Name)
		}
	}
	require.ElementsMatch(a.t, names, live)
}

func (a *argoTest) workload(id, version string) {
	for _, suffix := range []string{"", "-worker"} {
		a.deployment("fake-trino-"+id+suffix, version, 1)
	}
}

func (a *argoTest) deployment(name, version string, ready int32) {
	d, err := a.kube.AppsV1().Deployments(ns).Get(a.ctx, name, metav1.GetOptions{})
	require.NoError(a.t, err)
	require.Contains(a.t, d.Spec.Template.Spec.Containers[0].Args, "--version="+version)
	require.Equal(a.t, ready, d.Status.ReadyReplicas)
}
