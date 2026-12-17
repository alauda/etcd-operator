package controller

import (
	"context"
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
)

// At stable membership, patch only the managed options and scheduling fields.
// Rebuilding the whole StatefulSet would also rewrite defaulted and immutable fields.
func reconcilePodTemplate(ctx context.Context, c client.Client, ec *ecv1alpha1.EtcdCluster, sts *appsv1.StatefulSet) error {
	updated := sts.DeepCopy()
	podSpec := &updated.Spec.Template.Spec
	applyPodTemplateSpec(ec.Spec.PodTemplate, podSpec)
	i := slices.IndexFunc(podSpec.Containers, func(container corev1.Container) bool {
		return container.Name == "etcd"
	})
	if i < 0 {
		return fmt.Errorf("StatefulSet %s/%s has no etcd container", sts.Namespace, sts.Name)
	}
	container := &podSpec.Containers[i]
	// Do not switch protocols without also reconciling certificate mounts.
	hasTLS := slices.ContainsFunc(container.VolumeMounts, func(mount corev1.VolumeMount) bool {
		return mount.Name == "server-secret"
	})
	if hasTLS != (ec.Spec.TLS != nil) {
		return fmt.Errorf("changing TLS mode on an existing etcd cluster is not supported")
	}
	container.Args = createArgs(ec.Name, ec.Spec.EtcdOptions, hasTLS)
	if equality.Semantic.DeepEqual(sts.Spec.Template.Spec, *podSpec) {
		return nil
	}
	if !hasPersistentData(sts, container) {
		return fmt.Errorf("refusing to roll StatefulSet %s/%s without persistent etcd data", sts.Namespace, sts.Name)
	}
	return c.Patch(ctx, updated, client.MergeFromWithOptions(sts, client.MergeFromWithOptimisticLock{}))
}

// Check the live RWO claim template or RWX volume, not a requested storage change.
func hasPersistentData(sts *appsv1.StatefulSet, container *corev1.Container) bool {
	for _, mount := range container.VolumeMounts {
		if mount.MountPath != etcdDataDir {
			continue
		}
		for _, claim := range sts.Spec.VolumeClaimTemplates {
			if claim.Name == mount.Name {
				return true
			}
		}
		for _, volume := range sts.Spec.Template.Spec.Volumes {
			if volume.Name == mount.Name && volume.PersistentVolumeClaim != nil {
				return true
			}
		}
	}
	return false
}
