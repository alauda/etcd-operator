package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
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
		})
	}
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
	require.NoError(t, appsv1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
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
	ec.Spec.PodTemplate = &ecv1alpha1.PodTemplate{Spec: &ecv1alpha1.EtcdPodTemplateSpec{Affinity: affinity}}
	reconcile()
	require.Equal(t, affinity, state.sts.Spec.Template.Spec.Affinity)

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
