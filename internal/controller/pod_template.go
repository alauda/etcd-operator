package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
)

// Kubernetes resolves the class at Pod admission, after a rolling update
// may already have deleted a voter. Check overrides before writing the template.
func checkPriorityClass(ctx context.Context, r client.Reader, name string) error {
	if name == defaultEtcdPriorityClassName {
		return nil
	}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, &schedulingv1.PriorityClass{}); err != nil {
		return fmt.Errorf("cannot verify etcd PriorityClass %q: %w", name, err)
	}
	return nil
}

// At stable membership, patch only the managed rollout and scheduling fields.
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
	previousPort := nativeProbePort(ec.Spec.Version, container.Args)
	container.Args = createArgs(ec.Name, ec.Spec.EtcdOptions, hasTLS)
	image := fmt.Sprintf("%s:%s", ec.Spec.ImageRegistry, ec.Spec.Version)
	if nativeProbePort(ec.Spec.Version, container.Args) != 0 {
		if sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement {
			return errors.New(parallelMigration)
		}
		applyNativeProbes(&updated.Spec, container, ec.Spec.Version)
	} else {
		if image != container.Image {
			return fmt.Errorf("etcd upgrade requires native probes: use etcd >= 3.5.19 and --listen-metrics-urls=http://0.0.0.0:2381")
		}
		if previousPort != 0 && container.ReadinessProbe != nil && container.ReadinessProbe.HTTPGet != nil &&
			container.ReadinessProbe.HTTPGet.Path == "/readyz" && container.ReadinessProbe.HTTPGet.Port.IntVal == previousPort {
			container.StartupProbe, container.LivenessProbe, container.ReadinessProbe = nil, nil, nil
		}
	}
	container.Image = image
	if equality.Semantic.DeepEqual(sts.Spec, updated.Spec) {
		return nil
	}
	if dataBinding(&sts.Spec) == "" {
		return fmt.Errorf("refusing to roll StatefulSet %s/%s without persistent etcd data", sts.Namespace, sts.Name)
	}
	if !equality.Semantic.DeepEqual(sts.Spec.Template, updated.Spec.Template) {
		if err := checkPriorityClass(ctx, c, podSpec.PriorityClassName); err != nil {
			return err
		}
		if err := startRollout(updated); err != nil {
			return err
		}
	}
	return c.Patch(ctx, updated, client.MergeFromWithOptions(sts, client.MergeFromWithOptimisticLock{}))
}

// Include both the RWO claim template or RWX claim and the per-member subpath.
func dataBinding(spec *appsv1.StatefulSetSpec) string {
	for _, c := range spec.Template.Spec.Containers {
		if c.Name != "etcd" {
			continue
		}
		for _, m := range c.VolumeMounts {
			if m.MountPath != etcdDataDir {
				continue
			}
			for _, claim := range spec.VolumeClaimTemplates {
				if claim.Name == m.Name {
					return "template:" + claim.Name + ":" + m.SubPath + ":" + m.SubPathExpr
				}
			}
			for _, v := range spec.Template.Spec.Volumes {
				if v.Name == m.Name && v.PersistentVolumeClaim != nil {
					return "claim:" + v.PersistentVolumeClaim.ClaimName + ":" + m.SubPath + ":" + m.SubPathExpr
				}
			}
		}
	}
	return ""
}
