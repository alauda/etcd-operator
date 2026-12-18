package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/etcdutils"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestCreateOrPatchStatefulSetWithPodAffinity(t *testing.T) {
	ctx := t.Context()
	logger := log.FromContext(ctx)

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)

	affinity := &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
				{
					TopologyKey: "kubernetes.io/hostname",
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "test-etcd"},
					},
				},
			},
		},
	}

	tests := []struct {
		name             string
		podTemplate      *ecv1alpha1.PodTemplate
		expectedAffinity *corev1.Affinity
	}{
		{
			name: "applies pod template affinity",
			podTemplate: &ecv1alpha1.PodTemplate{
				Spec: &ecv1alpha1.EtcdPodTemplateSpec{Affinity: affinity},
			},
			expectedAffinity: affinity,
		},
		{
			name:             "leaves affinity unset without pod template spec",
			podTemplate:      &ecv1alpha1.PodTemplate{},
			expectedAffinity: nil,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
			ec := &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-etcd-affinity",
					Namespace: "default",
				},
				Spec: ecv1alpha1.EtcdClusterSpec{
					Size:        3,
					Version:     "3.5.17",
					PodTemplate: tt.podTemplate,
				},
			}

			err := createOrPatchStatefulSet(ctx, logger, ec, fakeClient, 3, scheme)
			require.NoError(t, err)

			sts := &appsv1.StatefulSet{}
			err = fakeClient.Get(ctx, client.ObjectKey{Name: ec.Name, Namespace: ec.Namespace}, sts)
			require.NoError(t, err)
			require.Equal(t, tt.expectedAffinity, sts.Spec.Template.Spec.Affinity, "case %d", i)
			require.Equal(t, "system-cluster-critical", sts.Spec.Template.Spec.PriorityClassName)
		})
	}
}

func TestSchedulingAcrossVersionUpgrade(t *testing.T) {
	ctx := t.Context()
	_, ec := rolloutFixture(t, "v3.5.32-acp.7", metricsOption)
	ec.ObjectMeta = metav1.ObjectMeta{Name: "etcd-scheduling", Namespace: "default"}
	// Exercise the public field names and CRD pruning, not just the Go types.
	const scheduling = `{
		"nodeSelector":{"cpaas.io/hcp-management-node":"true"},
		"tolerations":[{"key":"hcp","operator":"Exists","effect":"NoSchedule"}],
		"priorityClassName":"hcp-critical",
		"topologySpreadConstraints":[{
			"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone",
			"whenUnsatisfiable":"ScheduleAnyway",
			"labelSelector":{"matchLabels":{"app":"etcd-scheduling"}}
		}]
	}`
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{}
	require.NoError(t, json.Unmarshal([]byte(scheduling), &ec.Spec.PodTemplate.Spec))
	require.NoError(t, k8sClient.Create(ctx, ec))
	t.Cleanup(func() { require.NoError(t, k8sClient.Delete(context.Background(), ec)) })
	key := client.ObjectKeyFromObject(ec)
	err := createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, k8sClient, 3, k8sClient.Scheme())
	require.ErrorContains(t, err, "hcp-critical")
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, key, &appsv1.StatefulSet{})))
	pc := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "hcp-critical"}, Value: 100000}
	require.NoError(t, k8sClient.Create(ctx, pc))
	t.Cleanup(func() { require.NoError(t, k8sClient.Delete(context.Background(), pc)) })
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, k8sClient, 3, k8sClient.Scheme()))
	read := func() *appsv1.StatefulSet {
		t.Helper()
		sts := &appsv1.StatefulSet{}
		require.NoError(t, k8sClient.Get(ctx, key, sts))
		return sts
	}
	before := read()
	t.Cleanup(func() { require.NoError(t, k8sClient.Delete(context.Background(), before)) })
	for i := 0; i < 2; i++ {
		member := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("%s-%d", before.Name, i), Namespace: before.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(before, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))},
		}, Spec: corev1.PodSpec{PriorityClassName: pc.Name, Containers: []corev1.Container{{Name: "etcd", Image: "etcd:test"}}}}
		require.NoError(t, k8sClient.Create(ctx, member))
		t.Cleanup(func() { require.NoError(t, k8sClient.Delete(context.Background(), member)) })
	}
	pod := before.Spec.Template.Spec
	require.Equal(t, map[string]string{"cpaas.io/hcp-management-node": "true"}, pod.NodeSelector)
	require.Equal(t, []corev1.Toleration{{Key: "hcp", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}, pod.Tolerations)
	require.Equal(t, "hcp-critical", pod.PriorityClassName)
	require.Len(t, pod.TopologySpreadConstraints, 1)
	require.Equal(t, ec.Name, pod.TopologySpreadConstraints[0].LabelSelector.MatchLabels["app"])
	require.NoError(t, reconcilePodTemplate(ctx, k8sClient, ec, before))
	require.Equal(t, before.ResourceVersion, read().ResourceVersion)

	ec.Spec.Version = "v3.6.13-acp.6"
	ec.Spec.PodTemplate.Spec.PriorityClassName = "missing-class"
	require.ErrorContains(t, reconcilePodTemplate(ctx, k8sClient, ec, before), "missing-class")
	require.Equal(t, before.ResourceVersion, read().ResourceVersion)
	ec.Spec.PodTemplate.Spec.PriorityClassName = pc.Name
	require.NoError(t, reconcilePodTemplate(ctx, k8sClient, ec, before))
	after := read()
	require.Equal(t, int32(2), managedPartition(after))
	require.Equal(t, before.Spec.VolumeClaimTemplates, after.Spec.VolumeClaimTemplates)
	pod.Containers[0].Image = ec.Spec.ImageRegistry + ":" + ec.Spec.Version
	require.Equal(t, pod, after.Spec.Template.Spec)
}

func healthyState(ec *ecv1alpha1.EtcdCluster, sts *appsv1.StatefulSet) *reconcileState {
	state := &reconcileState{
		cluster: ec, sts: sts,
		memberListResp: &clientv3.MemberListResponse{Members: []*etcdserverpb.Member{{ID: 1}, {ID: 2}, {ID: 3}}},
	}
	for _, member := range state.memberListResp.Members {
		state.memberHealth = append(state.memberHealth, etcdutils.EpHealth{
			Health: true, Status: &clientv3.StatusResponse{Leader: 1, Header: &etcdserverpb.ResponseHeader{MemberId: member.ID}},
		})
	}
	return state
}

func TestReconcilePodTemplateAtStableSize(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, appsv1.AddToScheme(scheme))
	require.NoError(t, schedulingv1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(systemPriorityClass()).Build()
	require.NoError(t, c.Create(ctx, &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "hcp-critical"}}))
	r := &EtcdClusterReconciler{Client: c, Scheme: scheme}
	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "hcp-test", UID: "1"},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size: 3, ImageRegistry: "registry/etcd", Version: "v3.6.13-acp.6",
			TLS:         &ecv1alpha1.TLSCertificate{Provider: "cert-manager"},
			StorageSpec: &ecv1alpha1.StorageSpec{VolumeSizeRequest: resource.MustParse("20Gi")},
		},
	}
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, c, 3, scheme))
	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(ec), sts))
	sts.Spec.VolumeClaimTemplates[0].Spec.VolumeMode = new(corev1.PersistentVolumeMode)
	*sts.Spec.VolumeClaimTemplates[0].Spec.VolumeMode = corev1.PersistentVolumeFilesystem
	sts.Spec.Template.Spec.Containers[0].ImagePullPolicy = corev1.PullIfNotPresent
	// Legacy OrderedReady sets can still update options without opting into probes.
	sts.Spec.PodManagementPolicy = appsv1.OrderedReadyPodManagement
	require.NoError(t, c.Update(ctx, sts))
	sts.Status.AvailableReplicas = 3
	sts.Status.CurrentReplicas = 3
	sts.Status.UpdatedReplicas = 3
	require.NoError(t, c.Status().Update(ctx, sts))
	original := sts.DeepCopy()
	createVoters(t, c, sts, 0, 3)
	require.Equal(t, "system-cluster-critical", original.Spec.Template.Spec.PriorityClassName)
	state := healthyState(ec, sts)
	reconcile := func() {
		t.Helper()
		_, err := r.reconcileClusterState(ctx, state)
		require.NoError(t, err)
		state.sts = &appsv1.StatefulSet{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(ec), state.sts))
	}

	affinity := &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
			TopologyKey:   corev1.LabelHostname,
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": ec.Name}},
		}},
	}}
	spec := &ecv1alpha1.EtcdPodTemplateSpec{
		Affinity:          affinity,
		NodeSelector:      map[string]string{"pool": "hcp"},
		Tolerations:       []corev1.Toleration{{Key: "hcp", Operator: corev1.TolerationOpExists}},
		PriorityClassName: "hcp-critical",
		TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
			MaxSkew: 1, TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: corev1.ScheduleAnyway,
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": ec.Name}},
		}},
	}
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: spec}
	reconcile()
	pod := state.sts.Spec.Template.Spec
	require.Equal(t, spec.Affinity, pod.Affinity)
	require.Equal(t, spec.NodeSelector, pod.NodeSelector)
	require.Equal(t, spec.Tolerations, pod.Tolerations)
	require.Equal(t, spec.PriorityClassName, pod.PriorityClassName)
	require.Equal(t, spec.TopologySpreadConstraints, pod.TopologySpreadConstraints)

	ec.Spec.EtcdOptions = []string{"--quota-backend-bytes=8589934592"}
	reconcile()
	require.Contains(t, state.sts.Spec.Template.Spec.Containers[0].Args, ec.Spec.EtcdOptions[0])
	require.Contains(t, state.sts.Spec.Template.Spec.Containers[0].Args, "--client-cert-auth")
	version := state.sts.ResourceVersion
	reconcile()
	require.Equal(t, version, state.sts.ResourceVersion, "unchanged state must not trigger another write")

	ec.Spec.PodTemplate = nil
	ec.Spec.EtcdOptions = nil
	reconcile()
	require.Equal(t, original.Spec, state.sts.Spec)

	ec.Spec.TLS = nil
	_, err := r.reconcileClusterState(ctx, state)
	require.ErrorContains(t, err, "changing TLS mode")
	unchanged := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(ec), unchanged))
	require.Equal(t, original.Spec, unchanged.Spec)
}

func TestReconcilePodTemplateRefusesEphemeralRollout(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	require.NoError(t, appsv1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
		Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, Version: "3.5.17"},
	}
	require.NoError(t, createOrPatchStatefulSet(ctx, log.FromContext(ctx), ec, c, 1, scheme))
	sts := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(ec), sts))
	require.NoError(t, reconcilePodTemplate(ctx, c, ec, sts))
	// Adding a storage request to the CR does not persist the existing member.
	ec.Spec.StorageSpec = &ecv1alpha1.StorageSpec{VolumeSizeRequest: resource.MustParse("20Gi")}
	ec.Spec.EtcdOptions = []string{"--snapshot-count=10000"}
	require.ErrorContains(t, reconcilePodTemplate(ctx, c, ec, sts), "persistent")
	unchanged := &appsv1.StatefulSet{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(ec), unchanged))
	require.Equal(t, sts.ResourceVersion, unchanged.ResourceVersion)
}
