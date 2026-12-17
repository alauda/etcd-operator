package controller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
)

const metricsOption = "--listen-metrics-urls=http://0.0.0.0:2381"

func rolloutFixture(t *testing.T, tag string, options ...string) (*EtcdClusterReconciler, *ecv1alpha1.EtcdCluster) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, appsv1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))
	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "hcp-test", UID: "1"},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size: 3, Version: tag, ImageRegistry: "registry:5000/acp/k8s/etcd",
			EtcdOptions: options,
			StorageSpec: &ecv1alpha1.StorageSpec{VolumeSizeRequest: resource.MustParse("20Gi")},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec).Build()
	return &EtcdClusterReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(5)}, ec
}

func TestNativeProbes(t *testing.T) {
	for _, tc := range []struct {
		tag, option string
		port        int
	}{
		{"v3.6.13-acp.6", metricsOption, 2381},
		{"v3.5.32-acp.7", metricsOption, 2381},
		{"3.5.19", "--listen-metrics-urls=http://[::]:9238", 9238},
		{"v3.5.19-acp.1", metricsOption, 2381},
		{"v3.5.18", metricsOption, 0},
		{"v3.6.13-acp.6", "--listen-metrics-urls=http://127.0.0.1:2381", 0},
		{"v3.6.13-acp.6", "--listen-metrics-urls=https://0.0.0.0:2381", 0},
	} {
		t.Run(tc.tag+tc.option, func(t *testing.T) {
			r, ec := rolloutFixture(t, tc.tag, tc.option)
			ec.Spec.TLS = &ecv1alpha1.TLSCertificate{Provider: "cert-manager"}
			ctx := t.Context()
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
			sts := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), sts))
			require.Len(t, sts.Spec.Template.Spec.Containers, 1)
			c := sts.Spec.Template.Spec.Containers[0]
			require.Contains(t, c.Args, "--client-cert-auth")
			require.Contains(t, c.Args, tc.option)
			if tc.port == 0 {
				require.Nil(t, c.ReadinessProbe)
				require.Nil(t, c.LivenessProbe)
				require.Nil(t, c.StartupProbe)
				return
			}
			require.Equal(t, int32(10), sts.Spec.MinReadySeconds)
			require.Equal(t, appsv1.ParallelPodManagement, sts.Spec.PodManagementPolicy)
			for _, p := range []*corev1.Probe{c.StartupProbe, c.LivenessProbe, c.ReadinessProbe} {
				require.NotNil(t, p)
				require.NotNil(t, p.HTTPGet)
				require.Equal(t, tc.port, p.HTTPGet.Port.IntValue())
				require.Equal(t, corev1.URISchemeHTTP, p.HTTPGet.Scheme)
			}
			require.Equal(t, "/livez", c.StartupProbe.HTTPGet.Path)
			require.Equal(t, "/livez", c.LivenessProbe.HTTPGet.Path)
			require.Equal(t, "/readyz", c.ReadinessProbe.HTTPGet.Path)
		})
	}
}

func TestStableVersionRollout(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.5.32-acp.7")
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	key := client.ObjectKeyFromObject(ec)
	read := func() *appsv1.StatefulSet {
		sts := &appsv1.StatefulSet{}
		require.NoError(t, r.Get(ctx, key, sts))
		return sts
	}
	sts := read()
	ec.Spec.Version = "v3.6.13-acp.6"
	require.ErrorContains(t, reconcilePodTemplate(ctx, r.Client, ec, sts), "metrics")
	ec.Spec.EtcdOptions = []string{metricsOption}
	require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, sts))
	updated := read()
	c := updated.Spec.Template.Spec.Containers[0]
	require.Equal(t, "registry:5000/acp/k8s/etcd:v3.6.13-acp.6", c.Image)
	require.NotNil(t, c.ReadinessProbe)
	require.Equal(t, int32(10), updated.Spec.MinReadySeconds)
	require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, updated))
	require.Equal(t, updated.ResourceVersion, read().ResourceVersion)

	ec.Spec.Version = "v3.6.14-acp.1"
	updated.Status.CurrentRevision = "old"
	updated.Status.UpdateRevision = "new"
	res, err := r.reconcileClusterState(ctx, healthyState(ec, updated))
	require.NoError(t, err)
	require.NotZero(t, res.RequeueAfter)
	require.Equal(t, updated.ResourceVersion, read().ResourceVersion)

	ec.Spec.Version = "v3.6.13-acp.6"
	ec.Spec.EtcdOptions = nil
	completed := read()
	completed.Spec.UpdateStrategy.RollingUpdate.Partition = pointerToInt32(0)
	delete(completed.Annotations, rolloutPartition)
	require.NoError(t, r.Update(ctx, completed))
	require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, completed))
	require.Nil(t, read().Spec.Template.Spec.Containers[0].ReadinessProbe)
}

func TestAllowedVersionChanges(t *testing.T) {
	for _, tc := range [][2]string{
		{"v3.5.32-acp.7", "v3.6.13-acp.6"},
		{"3.6.13", "v3.6.13-acp.6"},
		{"v3.6.13-acp.6", "v3.6.14-acp.0"},
	} {
		require.NoError(t, validateEtcdVersionUpgrade(tc[0], tc[1]))
	}
}

func TestRolloutBoundaries(t *testing.T) {
	require.Error(t, validateEtcdVersionUpgrade("3.6.0", "3.6.0-rc.3"))
	require.Zero(t, nativeProbePort("3.5.19-rc.1", []string{metricsOption}))
}

func TestRolloutBudget(t *testing.T) {
	for _, value := range []intstr.IntOrString{intstr.FromInt(2), intstr.FromString("67%"), intstr.FromString("50%")} {
		t.Run(value.String(), func(t *testing.T) {
			ctx := t.Context()
			r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
			sts := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), sts))
			sts.Spec.UpdateStrategy.RollingUpdate = &appsv1.RollingUpdateStatefulSetStrategy{MaxUnavailable: &value}
			require.NoError(t, r.Update(ctx, sts))
			ec.Spec.Version = "v3.6.14"
			err := reconcilePodTemplate(ctx, r.Client, ec, sts)
			if value.String() == "50%" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "maxUnavailable")
			}
		})
	}
}

func TestBootstrapKeepsDataBinding(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	state := &reconcileState{cluster: ec}
	_, err := r.bootstrapStatefulSet(ctx, state)
	require.NoError(t, err)
	ec.Spec.StorageSpec = nil
	_, err = r.bootstrapStatefulSet(ctx, state)
	require.ErrorContains(t, err, "storage")
	sts := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), sts))
	require.Zero(t, *sts.Spec.Replicas)
	require.NotEmpty(t, dataBinding(&sts.Spec))
}

func TestRolloutOneVoterAtATime(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	read := func() *appsv1.StatefulSet {
		sts := &appsv1.StatefulSet{}
		require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), sts))
		return sts
	}
	ec.Spec.Version = "v3.6.14"
	require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, read()))
	sts := read()
	require.NotNil(t, sts.Spec.UpdateStrategy.RollingUpdate)
	require.Equal(t, int32(2), *sts.Spec.UpdateStrategy.RollingUpdate.Partition)
	sts.Status = appsv1.StatefulSetStatus{CurrentRevision: "old", UpdateRevision: "new", AvailableReplicas: 2, CurrentReplicas: 2, UpdatedReplicas: 1}
	step := func(want int32) {
		t.Helper()
		require.NoError(t, r.Status().Update(ctx, sts))
		_, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
		require.NoError(t, err)
		sts = read()
		require.Equal(t, want, *sts.Spec.UpdateStrategy.RollingUpdate.Partition)
	}
	step(2) // another voter unavailable
	sts.Status.AvailableReplicas = 3
	sts.Status.CurrentReplicas = 1
	step(2) // terminating member
	sts.Status.CurrentReplicas = 2
	step(1)
	step(1) // previous update still pending
	sts.Status.CurrentReplicas = 1
	sts.Status.UpdatedReplicas = 2
	step(0)
}

func TestRolloutConvergence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		count     int32
		marker    string
		partition int32
		want      int32
	}{
		{"terminating voter", 2, "", 0, 0},
		{"manual recovery", 3, "2", 2, 0},
		{"recovering", 2, "2", 2, 2},
		{"external partition", 3, "", 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
			sts := &appsv1.StatefulSet{}
			key := client.ObjectKeyFromObject(ec)
			require.NoError(t, r.Get(ctx, key, sts))
			sts.Spec.UpdateStrategy.RollingUpdate = &appsv1.RollingUpdateStatefulSetStrategy{Partition: pointerToInt32(tc.partition)}
			if tc.marker != "" {
				sts.Annotations = map[string]string{rolloutPartition: tc.marker}
			}
			require.NoError(t, r.Update(ctx, sts))
			sts.Status = appsv1.StatefulSetStatus{CurrentRevision: "a", UpdateRevision: "a", CurrentReplicas: tc.count, UpdatedReplicas: tc.count, AvailableReplicas: 3}
			require.NoError(t, r.Status().Update(ctx, sts))
			if tc.partition == 0 {
				ec.Spec.Version = "v3.6.14"
			}
			_, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
			require.NoError(t, err)
			current := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(ctx, key, current))
			require.Equal(t, tc.want, *current.Spec.UpdateStrategy.RollingUpdate.Partition)
			if tc.want == 0 {
				require.NotContains(t, current.Annotations, rolloutPartition)
			}
			require.Equal(t, sts.Spec.Template, current.Spec.Template)
		})
	}
}

func TestMetricsArguments(t *testing.T) {
	require.Zero(t, nativeProbePort("3.6.13", []string{metricsOption, "--listen-metrics-urls=http://127.0.0.1:2382"}))
	require.Equal(t, int32(2381), nativeProbePort("3.6.13", []string{"--listen-metrics-urls", "http://0.0.0.0:2381"}))
}

func TestBootstrapUsesLatestTemplate(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6")
	state := &reconcileState{cluster: ec}
	_, err := r.bootstrapStatefulSet(ctx, state)
	require.NoError(t, err)
	ec.Spec.ImageRegistry = "corrected/etcd"
	ec.Spec.EtcdOptions = []string{metricsOption}
	_, err = r.bootstrapStatefulSet(ctx, state)
	require.NoError(t, err)
	require.Equal(t, int32(1), *state.sts.Spec.Replicas)
	c := state.sts.Spec.Template.Spec.Containers[0]
	require.Equal(t, "corrected/etcd:v3.6.13-acp.6", c.Image)
	require.NotNil(t, c.ReadinessProbe)
}

func TestOrderedReadyRequiresMigration(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6")
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	sts := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), sts))
	sts.Spec.PodManagementPolicy = appsv1.OrderedReadyPodManagement
	require.NoError(t, r.Update(ctx, sts))
	ec.Spec.EtcdOptions = []string{metricsOption}
	require.ErrorContains(t, reconcilePodTemplate(ctx, r.Client, ec, sts), "Parallel")
	current := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), current))
	require.Equal(t, sts.ResourceVersion, current.ResourceVersion)
}

func TestFailedRolloutWarning(t *testing.T) {
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	sts := &appsv1.StatefulSet{
		Spec:   appsv1.StatefulSetSpec{Replicas: pointerToInt32(3)},
		Status: appsv1.StatefulSetStatus{CurrentRevision: "old", UpdateRevision: "new", AvailableReplicas: 2},
	}
	res, err := r.reconcileClusterState(t.Context(), healthyState(ec, sts))
	require.NoError(t, err)
	require.NotZero(t, res.RequeueAfter)
	select {
	case event := <-r.Recorder.(*record.FakeRecorder).Events:
		require.Contains(t, event, "EtcdRolloutPending")
		require.Contains(t, event, "quorum")
	default:
		t.Fatal("missing rollout guidance")
	}
}

func TestLearnerDoesNotBlockReconciliation(t *testing.T) {
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	sts, err := reconcileStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 2, r.Scheme)
	require.NoError(t, err)
	require.Zero(t, sts.Status.ReadyReplicas)
	require.Equal(t, int32(2), *sts.Spec.Replicas)
}

func TestBlockedEtcdVersions(t *testing.T) {
	for _, tc := range []struct{ current, desired string }{
		{"", "latest"},
		{"v3.6.13-acp.6", "v3.6.12-acp.7"},
		{"v3.6.13-acp.6", "v3.5.32-acp.7"},
		{"3.5.32", "v3.7.1"},
		{"v3.6.13", "4.0.0"},
		{"unknown", "v3.6.13"},
	} {
		t.Run(tc.current+"-to-"+tc.desired, func(t *testing.T) {
			r, ec := rolloutFixture(t, tc.desired, metricsOption)
			ctx := t.Context()
			key := client.ObjectKeyFromObject(ec)
			if tc.current != "" {
				old := ec.DeepCopy()
				old.Spec.Version = tc.current
				require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), old, r.Client, 0, r.Scheme))
			}
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			require.NoError(t, err)
			select {
			case event := <-r.Recorder.(*record.FakeRecorder).Events:
				require.Contains(t, event, "EtcdVersionUpgradeBlocked")
			default:
				t.Fatal("missing version guard event")
			}
			sts := &appsv1.StatefulSet{}
			err = r.Get(ctx, key, sts)
			if tc.current == "" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Zero(t, *sts.Spec.Replicas)
				require.Equal(t, ec.Spec.ImageRegistry+":"+tc.current, sts.Spec.Template.Spec.Containers[0].Image)
			}
		})
	}
}
