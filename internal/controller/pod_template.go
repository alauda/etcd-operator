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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
)

// Kubernetes resolves the class at Pod admission, after a rolling update
// may already have deleted a voter. Check overrides before writing the template.
func checkPriorityClass(ctx context.Context, r client.Reader, name string) error {
	if name == "" || name == defaultEtcdPriorityClassName {
		return nil
	}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, &schedulingv1.PriorityClass{}); err != nil {
		return fmt.Errorf("cannot verify etcd PriorityClass %q: %w", name, err)
	}
	return nil
}

// A higher-priority replacement (including a learner) can preempt another
// voter to satisfy hard anti-affinity. Compare admitted priorities, not the
// previous class name: a rollout can span multiple revisions and a custom
// class may have been recreated. ordinal == replicas means scale-out.
func checkMemberPriority(ctx context.Context, r client.Reader, sts *appsv1.StatefulSet, ordinal int32) error {
	name := sts.Spec.Template.Spec.PriorityClassName
	pc := &schedulingv1.PriorityClass{}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, pc); err != nil {
		return fmt.Errorf("cannot verify etcd PriorityClass %q: %w", name, err)
	}
	if pc.PreemptionPolicy != nil && *pc.PreemptionPolicy == corev1.PreemptNever {
		return nil
	}
	for i := int32(0); i < *sts.Spec.Replicas; i++ {
		if i == ordinal {
			continue
		}
		pod := &corev1.Pod{}
		key := client.ObjectKey{Namespace: sts.Namespace, Name: fmt.Sprintf("%s-%d", sts.Name, i)}
		if err := r.Get(ctx, key, pod); err != nil {
			return err
		}
		if !metav1.IsControlledBy(pod, sts) || pod.DeletionTimestamp != nil || pod.Spec.Priority == nil {
			return fmt.Errorf("cannot verify priority of etcd member %s", key)
		}
		if pc.Value > *pod.Spec.Priority {
			return fmt.Errorf("PriorityClass %q could preempt etcd member %s; use a non-preempting class or a priority at most %d", name, key, *pod.Spec.Priority)
		}
	}
	return nil
}

// Keep image, arguments and probes unchanged during scheduling or resource repairs.
func schedulingUpdate(ec *ecv1alpha1.EtcdCluster, sts *appsv1.StatefulSet) *appsv1.StatefulSet {
	updated := sts.DeepCopy()
	applyPodTemplateSpec(ec.Spec.PodTemplate, &updated.Spec.Template.Spec)
	if ec.Spec.Resources != nil {
		for i := range updated.Spec.Template.Spec.Containers {
			if updated.Spec.Template.Spec.Containers[i].Name == "etcd" {
				applyEtcdResources(ec.Spec.Resources, &updated.Spec.Template.Spec.Containers[i])
				break
			}
		}
	}
	if equality.Semantic.DeepEqual(sts.Spec.Template.Spec, updated.Spec.Template.Spec) {
		return nil
	}
	return updated
}

// Only the highest ordinal can be replaced in isolation by RollingUpdate.
// Never retarget a partially advanced rollout: a new revision would also
// replace already updated higher ordinals before the failed Pod.
func repairPendingScheduling(ctx context.Context, c client.Client, ec *ecv1alpha1.EtcdCluster, sts *appsv1.StatefulSet) (bool, error) {
	if sts.Spec.Replicas == nil || *sts.Spec.Replicas < 1 ||
		sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement ||
		sts.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType ||
		sts.Status.ObservedGeneration < sts.Generation {
		return false, nil
	}
	last := *sts.Spec.Replicas - 1
	if sts.Status.AvailableReplicas != last ||
		(sts.Status.CurrentRevision != sts.Status.UpdateRevision && managedPartition(sts) != last && !isStaging(sts)) {
		return false, nil
	}
	updated := schedulingUpdate(ec, sts)
	if updated == nil {
		return false, nil
	}
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: sts.Namespace, Name: fmt.Sprintf("%s-%d", sts.Name, last)}
	if err := c.Get(ctx, key, pod); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(pod, sts) || pod.DeletionTimestamp != nil ||
		pod.Status.Phase != corev1.PodPending || pod.Spec.NodeName != "" {
		return false, nil
	}
	return true, patchPodTemplate(ctx, c, sts, updated, last, last > 0 && ec.Spec.Size >= 3)
}

// At stable membership, patch only the managed rollout and scheduling fields.
// Rebuilding the whole StatefulSet would also rewrite defaulted and immutable fields.
func reconcilePodTemplate(ctx context.Context, c client.Client, ec *ecv1alpha1.EtcdCluster, sts *appsv1.StatefulSet) error {
	if err := validateEtcdResources(ec.Spec.Resources); err != nil {
		return err
	}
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
	applyEtcdResources(ec.Spec.Resources, container)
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
	return patchPodTemplate(ctx, c, sts, updated, *sts.Spec.Replicas-1, false)
}

func patchPodTemplate(ctx context.Context, c client.Client, sts, updated *appsv1.StatefulSet, partition int32, staging bool) error {
	if equality.Semantic.DeepEqual(sts.Spec, updated.Spec) {
		return nil
	}
	if dataBinding(&sts.Spec) == "" {
		return fmt.Errorf("refusing to roll StatefulSet %s/%s without persistent etcd data", sts.Namespace, sts.Name)
	}
	if !equality.Semantic.DeepEqual(sts.Spec.Template, updated.Spec.Template) {
		if etcdResourcesChanged(sts, updated) && sts.Spec.Replicas != nil && *sts.Spec.Replicas > 0 &&
			sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement {
			return errors.New(resourceParallelMigration)
		}
		if err := checkMemberPriority(ctx, c, updated, partition); err != nil {
			return err
		}
		if err := startRollout(updated, partition, staging); err != nil {
			return err
		}
	}
	return c.Patch(ctx, updated, client.MergeFromWithOptions(sts, client.MergeFromWithOptimisticLock{}))
}

func etcdResourcesChanged(before, after *appsv1.StatefulSet) bool {
	beforeResources, beforeOK := etcdContainerResources(before)
	afterResources, afterOK := etcdContainerResources(after)
	if beforeOK != afterOK {
		return true
	}
	return beforeOK && !equality.Semantic.DeepEqual(beforeResources, afterResources)
}

func etcdContainerResources(sts *appsv1.StatefulSet) (corev1.ResourceRequirements, bool) {
	for _, container := range sts.Spec.Template.Spec.Containers {
		if container.Name == "etcd" {
			return container.Resources, true
		}
	}
	return corev1.ResourceRequirements{}, false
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
