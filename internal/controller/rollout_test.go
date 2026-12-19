package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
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
	require.NoError(t, schedulingv1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))
	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "hcp-test", UID: "1"},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size: 3, Version: tag, ImageRegistry: "registry:5000/acp/k8s/etcd",
			EtcdOptions: options,
			StorageSpec: &ecv1alpha1.StorageSpec{VolumeSizeRequest: resource.MustParse("20Gi")},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec, systemPriorityClass()).Build()
	return &EtcdClusterReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(5)}, ec
}

func systemPriorityClass() *schedulingv1.PriorityClass {
	return &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: defaultEtcdPriorityClassName}, Value: 2000000000}
}

func createVoters(t *testing.T, c client.Client, sts *appsv1.StatefulSet, from, to int32) {
	t.Helper()
	pc := &schedulingv1.PriorityClass{}
	require.NoError(t, c.Get(t.Context(), client.ObjectKey{Name: sts.Spec.Template.Spec.PriorityClassName}, pc))
	for i := from; i < to; i++ {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("%s-%d", sts.Name, i), Namespace: sts.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))},
		}, Spec: corev1.PodSpec{PriorityClassName: pc.Name, Priority: &pc.Value, NodeName: fmt.Sprintf("node-%d", i)}}
		require.NoError(t, c.Create(t.Context(), pod))
	}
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
			checkTiming := func(p *corev1.Probe, period, timeout, failures int32) {
				t.Helper()
				require.Equal(t, period, p.PeriodSeconds)
				require.Equal(t, timeout, p.TimeoutSeconds)
				require.Equal(t, failures, p.FailureThreshold)
			}
			checkTiming(c.StartupProbe, 10, 10, 18)
			checkTiming(c.LivenessProbe, 5, 30, 5)
			checkTiming(c.ReadinessProbe, 5, 10, 15)
		})
	}
}

func TestEtcdResourcesRollout(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	initial := ec.DeepCopy()
	require.NoError(t, json.Unmarshal([]byte(`{"resources":{"requests":{"cpu":"300m","memory":"600Mi"}}}`), &initial.Spec))
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), initial, r.Client, 3, r.Scheme))
	read := func() *appsv1.StatefulSet {
		sts := &appsv1.StatefulSet{}
		require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), sts))
		return sts
	}
	sts := read()
	resources := sts.Spec.Template.Spec.Containers[0].Resources
	require.Equal(t, "300m", resources.Requests.Cpu().String())
	require.Equal(t, "600Mi", resources.Requests.Memory().String())
	require.Empty(t, resources.Limits)
	createVoters(t, r.Client, sts, 0, 3)
	// Omitted resources leave the existing template untouched.
	require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, sts))
	require.Equal(t, sts.ResourceVersion, read().ResourceVersion)
	require.NoError(t, json.Unmarshal([]byte(`{"resources":{"requests":{"cpu":"400m"},"limits":{"cpu":"1"}}}`), &ec.Spec))
	sts.Status = appsv1.StatefulSetStatus{CurrentReplicas: 3, UpdatedReplicas: 3, AvailableReplicas: 2, ObservedGeneration: sts.Generation}
	res, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.NoError(t, err)
	require.NotZero(t, res.RequeueAfter)
	require.Equal(t, sts.ResourceVersion, read().ResourceVersion)
	sts.Status.AvailableReplicas = 3
	_, err = r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.NoError(t, err)
	updated := read()
	require.Equal(t, int32(2), managedPartition(updated))
	resources = updated.Spec.Template.Spec.Containers[0].Resources
	require.Equal(t, "400m", resources.Requests.Cpu().String())
	require.NotContains(t, resources.Requests, corev1.ResourceMemory)
	require.Equal(t, "1", resources.Limits.Cpu().String())
	require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, updated))
	require.Equal(t, updated.ResourceVersion, read().ResourceVersion)
}

func TestEtcdResourcesOnRestartFromZero(t *testing.T) {
	for _, tc := range []struct {
		name      string
		resources *ecv1alpha1.EtcdResources
		wantCPU   string
	}{
		{"preserve", nil, "300m"},
		{"clear", &ecv1alpha1.EtcdResources{}, "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
			ec.Spec.Resources = &ecv1alpha1.EtcdResources{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("300m")}}
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 0, r.Scheme))
			ec.Spec.Resources = tc.resources
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 1, r.Scheme))
			sts := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), sts))
			require.Equal(t, tc.wantCPU, sts.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String())
		})
	}
}

func TestRepairPendingResourceScheduling(t *testing.T) {
	initial := &ecv1alpha1.EtcdResources{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("300m"),
			corev1.ResourceMemory: resource.MustParse("600Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"),
		},
	}
	oversized := &ecv1alpha1.EtcdResources{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("8"),
		},
	}
	for _, tc := range []struct {
		name         string
		reverted     *ecv1alpha1.EtcdResources
		wantRequests corev1.ResourceList
		wantLimits   corev1.ResourceList
	}{
		{
			name:         "restore previous values",
			reverted:     initial.DeepCopy(),
			wantRequests: initial.Requests.DeepCopy(),
			wantLimits:   initial.Limits.DeepCopy(),
		},
		{
			name:     "clear previous values",
			reverted: &ecv1alpha1.EtcdResources{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
			ec.Spec.Resources = initial.DeepCopy()
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
			key := client.ObjectKeyFromObject(ec)
			read := func() *appsv1.StatefulSet {
				sts := &appsv1.StatefulSet{}
				require.NoError(t, r.Get(ctx, key, sts))
				return sts
			}
			sts := read()
			createVoters(t, r.Client, sts, 0, 2)
			ec.Spec.Resources = oversized.DeepCopy()
			require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, sts))
			rolled := read()
			require.Equal(t, "8", rolled.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String())
			require.Equal(t, int32(2), managedPartition(rolled))

			pending := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Name: ec.Name + "-2", Namespace: ec.Namespace,
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(rolled, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))},
			}, Spec: corev1.PodSpec{Priority: &systemPriorityClass().Value}, Status: corev1.PodStatus{Phase: corev1.PodPending}}
			require.NoError(t, r.Create(ctx, pending))
			rolled.Status = appsv1.StatefulSetStatus{
				CurrentRevision: "old", UpdateRevision: "new", AvailableReplicas: 2, ObservedGeneration: rolled.Generation,
			}

			ec.Spec.Resources = tc.reverted
			repaired, err := repairPendingScheduling(ctx, r.Client, ec, rolled)
			require.NoError(t, err)
			require.True(t, repaired)
			current := read()
			container := current.Spec.Template.Spec.Containers[0]
			require.Equal(t, tc.wantRequests, container.Resources.Requests)
			require.Equal(t, tc.wantLimits, container.Resources.Limits)
			require.Equal(t, rolled.Spec.Template.Spec.Containers[0].Image, container.Image)
			require.Equal(t, rolled.Spec.Template.Spec.Containers[0].Args, container.Args)
			require.Equal(t, rolled.Spec.Template.Spec.Containers[0].ReadinessProbe, container.ReadinessProbe)
			require.Equal(t, rolled.Spec.Template.Spec.Containers[0].LivenessProbe, container.LivenessProbe)
			require.Equal(t, rolled.Spec.Template.Spec.Containers[0].StartupProbe, container.StartupProbe)
		})
	}
}

func TestScaleOutAppliesResourcesBeforeAddingMember(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	ec.Spec.Resources = &ecv1alpha1.EtcdResources{Requests: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("300m"),
	}}
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	key := client.ObjectKeyFromObject(ec)
	sts := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, key, sts))
	createVoters(t, r.Client, sts, 0, 3)
	sts.Status = appsv1.StatefulSetStatus{AvailableReplicas: 3, CurrentReplicas: 3, UpdatedReplicas: 3}

	ec.Spec.Size = 5
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{NodeSelector: map[string]string{"pool": "expanded"}}}
	ec.Spec.Resources = &ecv1alpha1.EtcdResources{Requests: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("400m"),
	}}
	_, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.NoError(t, err)
	require.NoError(t, r.Get(ctx, key, sts))
	require.Equal(t, "expanded", sts.Spec.Template.Spec.NodeSelector["pool"])
	require.Equal(t, "400m", sts.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String())
	require.Equal(t, int32(3), *sts.Spec.Replicas)
	require.Equal(t, int32(2), managedPartition(sts))
}

func TestOrderedReadyRejectsResourceUpdate(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6")
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	key := client.ObjectKeyFromObject(ec)
	sts := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, key, sts))
	sts.Spec.PodManagementPolicy = appsv1.OrderedReadyPodManagement
	require.NoError(t, r.Update(ctx, sts))
	createVoters(t, r.Client, sts, 0, 3)
	sts.Status = appsv1.StatefulSetStatus{AvailableReplicas: 3, CurrentReplicas: 3, UpdatedReplicas: 3}
	ec.Spec.Resources = &ecv1alpha1.EtcdResources{Requests: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("400m"),
	}}

	require.ErrorContains(t, reconcilePodTemplate(ctx, r.Client, ec, sts), "Parallel")
	ec.Spec.Size = 5
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{NodeSelector: map[string]string{"pool": "expanded"}}}
	_, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.ErrorContains(t, err, "Parallel")
	unchanged := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, key, unchanged))
	require.Equal(t, sts.ResourceVersion, unchanged.ResourceVersion)
}

func TestClearEtcdResources(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	ec.Spec.Resources = &ecv1alpha1.EtcdResources{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("300m"),
			corev1.ResourceMemory: resource.MustParse("600Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"),
		},
	}
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	key := client.ObjectKeyFromObject(ec)
	sts := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, key, sts))
	createVoters(t, r.Client, sts, 0, 3)
	ec.Spec.Resources = &ecv1alpha1.EtcdResources{}
	require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, sts))
	require.NoError(t, r.Get(ctx, key, sts))
	require.Empty(t, sts.Spec.Template.Spec.Containers[0].Resources.Requests)
	require.Empty(t, sts.Spec.Template.Spec.Containers[0].Resources.Limits)
	require.Equal(t, int32(2), managedPartition(sts))
}

func TestInvalidEtcdResourcesRejected(t *testing.T) {
	for _, tc := range []struct {
		name      string
		resources *ecv1alpha1.EtcdResources
		want      string
	}{
		{
			name: "negative request",
			resources: &ecv1alpha1.EtcdResources{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("-1"),
			}},
			want: "non-negative",
		},
		{
			name: "invalid resource name",
			resources: &ecv1alpha1.EtcdResources{Requests: corev1.ResourceList{
				corev1.ResourceName("not_a_valid_resource"): resource.MustParse("1"),
			}},
			want: "not_a_valid_resource",
		},
		{
			name: "request exceeds limit",
			resources: &ecv1alpha1.EtcdResources{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
			},
			want: "less than or equal",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
			ec.Spec.Resources = tc.resources
			require.NoError(t, r.Update(ctx, ec))
			state, _, err := r.fetchAndValidateState(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ec)})
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, state)
			require.ErrorContains(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme), tc.want)
			_, err = getStatefulSet(ctx, r.Client, ec.Name, ec.Namespace)
			require.Error(t, err)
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
	createVoters(t, r.Client, sts, 0, 3)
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
			createVoters(t, r.Client, sts, 0, 3)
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
	createVoters(t, r.Client, read(), 0, 3)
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
		require.Contains(t, event, "pause automatic rolling updates")
		require.NotContains(t, event, "correct the CR and StatefulSet template")
	default:
		t.Fatal("missing rollout guidance")
	}
}

func TestPriorityClassCannotPreemptVoters(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	low := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "low"}, Value: 10}
	require.NoError(t, r.Create(ctx, low))
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{PriorityClassName: low.Name}}
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	sts := &appsv1.StatefulSet{}
	key := client.ObjectKeyFromObject(ec)
	require.NoError(t, r.Get(ctx, key, sts))
	sts.UID = "set"
	require.NoError(t, r.Update(ctx, sts))
	createVoters(t, r.Client, sts, 0, 2)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: ec.Name + "-2", Namespace: ec.Namespace,
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))},
	}, Status: corev1.PodStatus{Phase: corev1.PodPending}}
	require.NoError(t, r.Create(ctx, pod))
	sts.Status.AvailableReplicas = 2
	ec.Spec.PodTemplate = nil // Restoring the default could evict a voter.
	_, err := repairPendingScheduling(ctx, r.Client, ec, sts)
	require.ErrorContains(t, err, "preempt")
	require.ErrorContains(t, reconcilePodTemplate(ctx, r.Client, ec, sts), "preempt")
	unchanged := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, key, unchanged))
	require.Equal(t, sts.ResourceVersion, unchanged.ResourceVersion)
	// A higher non-preempting class can safely be applied.
	never := corev1.PreemptNever
	safe := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "safe"}, Value: 20, PreemptionPolicy: &never}
	require.NoError(t, r.Create(ctx, safe))
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{PriorityClassName: safe.Name}}
	repaired, err := repairPendingScheduling(ctx, r.Client, ec, sts)
	require.NoError(t, err)
	require.True(t, repaired)
}

func TestPriorityClassBetweenSteps(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	pc := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "hcp-critical"}}
	require.NoError(t, r.Create(ctx, pc))
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{PriorityClassName: pc.Name}}
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	key := client.ObjectKeyFromObject(ec)
	sts := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, key, sts))
	createVoters(t, r.Client, sts, 0, 3)
	ec.Spec.Version = "v3.6.14"
	require.NoError(t, reconcilePodTemplate(ctx, r.Client, ec, sts))
	require.NoError(t, r.Get(ctx, key, sts))
	sts.Status = appsv1.StatefulSetStatus{CurrentRevision: "a", UpdateRevision: "b", AvailableReplicas: 3, CurrentReplicas: 2, UpdatedReplicas: 1}
	require.NoError(t, r.Status().Update(ctx, sts))
	require.NoError(t, r.Delete(ctx, pc))
	_, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.ErrorContains(t, err, pc.Name)
	require.NoError(t, r.Get(ctx, key, sts))
	require.Equal(t, int32(2), managedPartition(sts))
	// Recreating the same class at a higher value must not bypass preflight.
	higher := pc.DeepCopy()
	higher.ResourceVersion = ""
	higher.Value++
	require.NoError(t, r.Create(ctx, higher))
	_, err = r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.ErrorContains(t, err, "preempt")
	require.NoError(t, r.Get(ctx, key, sts))
	require.Equal(t, int32(2), managedPartition(sts))
	require.NoError(t, r.Delete(ctx, higher))
	pc.ResourceVersion = ""
	require.NoError(t, r.Create(ctx, pc))
	_, err = r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.NoError(t, err)
	require.NoError(t, r.Get(ctx, key, sts))
	require.Equal(t, int32(1), managedPartition(sts))
}

func TestSchedulingBeforeScaleOut(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{NodeSelector: map[string]string{"pool": "small"}}}
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	sts := &appsv1.StatefulSet{}
	key := client.ObjectKeyFromObject(ec)
	require.NoError(t, r.Get(ctx, key, sts))
	createVoters(t, r.Client, sts, 0, 3)
	sts.Status = appsv1.StatefulSetStatus{AvailableReplicas: 3, CurrentReplicas: 3, UpdatedReplicas: 3}
	ec.Spec.PodTemplate = nil
	ec.Spec.Size = 5
	ec.Spec.Version = "v3.6.14"
	res, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.NoError(t, err)
	require.NotZero(t, res.RequeueAfter)
	require.NoError(t, r.Get(ctx, key, sts))
	require.Nil(t, sts.Spec.Template.Spec.NodeSelector)
	require.Equal(t, int32(3), *sts.Spec.Replicas)
	require.Equal(t, int32(2), managedPartition(sts))
	require.Contains(t, sts.Spec.Template.Spec.Containers[0].Image, "v3.6.13-acp.6")
}

func TestProtectVotersWhileGrowingToThree(t *testing.T) {
	for _, n := range []int32{1, 2} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx := t.Context()
			r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, n, r.Scheme))
			sts := &appsv1.StatefulSet{}
			key := client.ObjectKeyFromObject(ec)
			require.NoError(t, r.Get(ctx, key, sts))
			createVoters(t, r.Client, sts, 0, n)
			sts.Status = appsv1.StatefulSetStatus{AvailableReplicas: n, CurrentReplicas: n, UpdatedReplicas: n}
			state := healthyState(ec, sts)
			state.memberHealth = state.memberHealth[:n]
			state.memberListResp.Members = state.memberListResp.Members[:n]
			ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{NodeSelector: map[string]string{"pool": "expanded"}}}
			_, err := r.reconcileClusterState(ctx, state)
			require.NoError(t, err)
			require.NoError(t, r.Get(ctx, key, sts))
			require.Equal(t, n, managedPartition(sts), "do not roll an existing voter before the third is available")
			require.Equal(t, "expanded", sts.Spec.Template.Spec.NodeSelector["pool"])
			sts.Status = appsv1.StatefulSetStatus{CurrentRevision: "old", UpdateRevision: "new", CurrentReplicas: n, AvailableReplicas: n}
			wait, err := waitForRollout(ctx, r.Client, sts, ec)
			require.NoError(t, err)
			require.False(t, wait, "allow a learner on the new revision without replacing a voter")
		})
	}
}

func TestCorrectPendingScheduling(t *testing.T) {
	for _, tc := range []struct {
		name      string
		replicas  int32
		node      string
		partition int32
		repair    bool
	}{
		{"bootstrap", 1, "", 0, true},
		{"second member", 2, "", 0, true},
		{"learner", 3, "", 0, true},
		{"retry first step", 3, "", 2, true},
		{"advanced rollout", 3, "", 1, false},
		{"already bound", 3, "node-a", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
			ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{NodeSelector: map[string]string{"pool": "wrong"}}}
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, tc.replicas, r.Scheme))
			key := client.ObjectKeyFromObject(ec)
			sts := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(ctx, key, sts))
			sts.UID = "set"
			if tc.partition > 0 {
				sts.Spec.UpdateStrategy.RollingUpdate = &appsv1.RollingUpdateStatefulSetStrategy{Partition: &tc.partition}
				sts.Annotations = map[string]string{rolloutPartition: fmt.Sprint(tc.partition)}
			}
			require.NoError(t, r.Update(ctx, sts))
			if tc.partition > 0 {
				sts.Status.CurrentRevision, sts.Status.UpdateRevision = "old", "new"
			}
			sts.Status.AvailableReplicas = tc.replicas - 1
			createVoters(t, r.Client, sts, 0, tc.replicas-1)
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", ec.Name, tc.replicas-1), Namespace: ec.Namespace,
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))},
			}, Spec: corev1.PodSpec{NodeName: tc.node, Priority: &systemPriorityClass().Value}, Status: corev1.PodStatus{Phase: corev1.PodPending}}
			require.NoError(t, r.Create(ctx, pod))
			ec.Spec.PodTemplate = nil
			ec.Spec.Version = "v3.6.14"
			res, err := r.bootstrapStatefulSet(ctx, &reconcileState{cluster: ec, sts: sts})
			require.NoError(t, err)
			current := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(ctx, key, current))
			if !tc.repair {
				require.Equal(t, sts.ResourceVersion, current.ResourceVersion)
				return
			}
			require.NotZero(t, res.RequeueAfter)
			require.Nil(t, current.Spec.Template.Spec.NodeSelector)
			require.Equal(t, tc.replicas-1, managedPartition(current))
			require.Equal(t, sts.Spec.Template.Spec.Containers, current.Spec.Template.Spec.Containers)
			require.Equal(t, sts.Spec.VolumeClaimTemplates, current.Spec.VolumeClaimTemplates)
			if tc.replicas == 2 {
				// After -1 is promoted, the next operation must be adding -2,
				// not deleting -0 while both votes are required.
				current.Status = appsv1.StatefulSetStatus{CurrentRevision: "a", UpdateRevision: "b", AvailableReplicas: 2, CurrentReplicas: 1, UpdatedReplicas: 1}
				wait, err := waitForRollout(ctx, r.Client, current, ec)
				require.NoError(t, err)
				require.False(t, wait)
				require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
				require.NoError(t, r.Get(ctx, key, current))
				require.Equal(t, int32(1), managedPartition(current))
				createVoters(t, r.Client, current, 2, 3)
				current.Status = appsv1.StatefulSetStatus{CurrentRevision: "a", UpdateRevision: "b", AvailableReplicas: 2, CurrentReplicas: 1, UpdatedReplicas: 2}
				_, err = r.reconcileClusterState(ctx, healthyState(ec, current))
				require.NoError(t, err)
				require.NoError(t, r.Get(ctx, key, current))
				require.Equal(t, int32(1), managedPartition(current))
				current.Status = appsv1.StatefulSetStatus{CurrentRevision: "a", UpdateRevision: "b", AvailableReplicas: 3, CurrentReplicas: 1, UpdatedReplicas: 2}
				_, err = r.reconcileClusterState(ctx, healthyState(ec, current))
				require.NoError(t, err)
				require.NoError(t, r.Get(ctx, key, current))
				require.Zero(t, managedPartition(current))
				require.False(t, isStaging(current))
			}
		})
	}
}

func TestPriorityClassBeforeScaleOut(t *testing.T) {
	ctx := t.Context()
	r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
	pc := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "hcp-critical"}}
	require.NoError(t, r.Create(ctx, pc))
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{PriorityClassName: pc.Name}}
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
	sts := &appsv1.StatefulSet{}
	require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(ec), sts))
	sts.Status = appsv1.StatefulSetStatus{AvailableReplicas: 3, CurrentReplicas: 3, UpdatedReplicas: 3}
	require.NoError(t, r.Delete(ctx, pc))
	ec.Spec.Size = 5
	_, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
	require.ErrorContains(t, err, pc.Name)
}

func TestRefreshStagedSchedulingBeforeReleasingVoters(t *testing.T) {
	for _, tc := range []struct {
		p       int32
		staging bool
	}{{1, true}, {2, true}, {1, false}, {2, false}} {
		t.Run(fmt.Sprintf("p=%d/staged=%t", tc.p, tc.staging), func(t *testing.T) {
			p := tc.p
			ctx := t.Context()
			r, ec := rolloutFixture(t, "v3.6.13-acp.6", metricsOption)
			ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{NodeSelector: map[string]string{"pool": "new-nodes-only"}}}
			require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, r.Client, 3, r.Scheme))
			key := client.ObjectKeyFromObject(ec)
			sts := &appsv1.StatefulSet{}
			require.NoError(t, r.Get(ctx, key, sts))
			sts.UID = "set"
			require.NoError(t, startRollout(sts, p, tc.staging))
			require.NoError(t, r.Update(ctx, sts))
			createVoters(t, r.Client, sts, 0, 3)
			sts.Status = appsv1.StatefulSetStatus{CurrentRevision: "a", UpdateRevision: "b", CurrentReplicas: p, UpdatedReplicas: 3 - p, AvailableReplicas: 3}
			// The selector was corrected while -2 was joining. Do not release
			// -0 or -1 with a template that cannot use their original nodes.
			ec.Spec.PodTemplate = nil
			ec.Spec.Version = "v3.6.14"
			_, err := r.reconcileClusterState(ctx, healthyState(ec, sts))
			require.NoError(t, err)
			require.NoError(t, r.Get(ctx, key, sts))
			require.Equal(t, int32(2), managedPartition(sts))
			require.True(t, isStaging(sts))
			require.Nil(t, sts.Spec.Template.Spec.NodeSelector)
			require.Contains(t, sts.Spec.Template.Spec.Containers[0].Image, "v3.6.13-acp.6")
			// With A/B/C, only two of the three Pods are represented in
			// CurrentReplicas + UpdatedReplicas. Verify each before continuing.
			sts.Status = appsv1.StatefulSetStatus{CurrentRevision: "a", UpdateRevision: "c", CurrentReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 3}
			for i, rev := range []string{"a", "b", "c"} {
				pod := &corev1.Pod{}
				require.NoError(t, r.Get(ctx, client.ObjectKey{Name: fmt.Sprintf("%s-%d", ec.Name, i), Namespace: ec.Namespace}, pod))
				pod.Labels = map[string]string{appsv1.ControllerRevisionHashLabelKey: rev}
				require.NoError(t, r.Update(ctx, pod))
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				require.NoError(t, r.Status().Update(ctx, pod))
			}
			_, err = r.reconcileClusterState(ctx, healthyState(ec, sts))
			require.NoError(t, err)
			require.NoError(t, r.Get(ctx, key, sts))
			require.Equal(t, int32(1), managedPartition(sts))
		})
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
