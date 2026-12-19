package controller

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
)

const parallelMigration = "native readiness requires Parallel podManagementPolicy; migrate the immutable StatefulSet policy while preserving Pods and PVCs before enabling probes"
const resourceParallelMigration = "updating etcd resources requires Parallel podManagementPolicy; migrate the immutable StatefulSet policy while preserving Pods and PVCs before changing resources"

const rolloutPartition = "operator.etcd.io/rollout-partition"
const stagedScheduling = "operator.etcd.io/staged-scheduling"

// With Parallel management, StatefulSet may replace a higher ordinal even
// when a lower one is unavailable. Allow only one new ordinal per health check.
func startRollout(sts *appsv1.StatefulSet, p int32, staging bool) error {
	strategy := &sts.Spec.UpdateStrategy
	if strategy.Type == appsv1.OnDeleteStatefulSetStrategyType {
		return nil // manual replacement
	}
	ru := strategy.RollingUpdate
	if ru != nil && ru.MaxUnavailable != nil {
		n, err := intstr.GetScaledValueFromIntOrPercent(ru.MaxUnavailable, int(*sts.Spec.Replicas), false)
		if err != nil || n > 1 {
			return fmt.Errorf("unsafe etcd rolling update: maxUnavailable %s must allow at most one Pod", ru.MaxUnavailable)
		}
	}
	if sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement || p == 0 {
		return nil
	}
	if ru == nil {
		ru = &appsv1.RollingUpdateStatefulSetStrategy{}
		strategy.RollingUpdate = ru
	}
	// Only a managed step may be retried or raised to the last ordinal.
	// Never take over a manual partition.
	if ru.Partition != nil && *ru.Partition != 0 && managedPartition(sts) != p &&
		!(staging && managedPartition(sts) > 0 && p > managedPartition(sts)) {
		return fmt.Errorf("cannot start etcd rollout with an existing nonzero partition")
	}
	ru.Partition = &p
	if sts.Annotations == nil {
		sts.Annotations = make(map[string]string)
	}
	sts.Annotations[rolloutPartition] = strconv.Itoa(int(p))
	if staging {
		sts.Annotations[stagedScheduling] = "true"
	}
	return nil
}

func isStaging(sts *appsv1.StatefulSet) bool {
	return managedPartition(sts) > 0 && sts.Annotations[stagedScheduling] == "true"
}

func managedPartition(sts *appsv1.StatefulSet) int32 {
	ru := sts.Spec.UpdateStrategy.RollingUpdate
	if ru == nil || ru.Partition == nil || *ru.Partition <= 0 ||
		sts.Annotations[rolloutPartition] != strconv.Itoa(int(*ru.Partition)) {
		return 0
	}
	return *ru.Partition
}

func setRolloutPartition(ctx context.Context, c client.Client, sts *appsv1.StatefulSet, p int32) error {
	next := sts.DeepCopy()
	next.Spec.UpdateStrategy.RollingUpdate.Partition = &p
	if p == 0 {
		delete(next.Annotations, stagedScheduling)
		delete(next.Annotations, rolloutPartition)
	} else {
		next.Annotations[rolloutPartition] = strconv.Itoa(int(p))
	}
	return c.Patch(ctx, next, client.MergeFromWithOptions(sts, client.MergeFromWithOptimisticLock{}))
}

// Called after learner promotion, endpoint health and minReadySeconds checks.
// Counts exclude terminating Pods even when they still count as available.
func waitForRollout(ctx context.Context, c client.Client, sts *appsv1.StatefulSet, ec *ecv1alpha1.EtcdCluster) (bool, error) {
	n, p, status := *sts.Spec.Replicas, managedPartition(sts), sts.Status
	if status.CurrentRevision == status.UpdateRevision && status.CurrentReplicas == n && status.UpdatedReplicas == n {
		if p > 0 {
			// A manual recovery may have restored the previous template.
			return true, setRolloutPartition(ctx, c, sts, 0)
		}
		return false, nil
	}
	if p == 0 {
		return true, nil
	}
	if status.CurrentRevision == status.UpdateRevision || status.CurrentReplicas != p || status.UpdatedReplicas != n-p {
		if !isStaging(sts) {
			return true, nil
		}
		if ready, err := stagedPodsReady(ctx, c, sts); !ready || err != nil {
			return true, err
		}
	}
	if isStaging(sts) && n < 3 && ec.Spec.Size >= 3 {
		return false, nil // Grow to quorum-safe size before releasing any voter.
	}
	// The CR may have changed during this step. Only once every member
	// is healthy can we restart from the highest ordinal on the new rules.
	if updated := schedulingUpdate(ec, sts); updated != nil {
		return true, patchPodTemplate(ctx, c, sts, updated, n-1, true)
	}
	if err := checkMemberPriority(ctx, c, sts, p-1); err != nil {
		return true, err
	}
	return true, setRolloutPartition(ctx, c, sts, p-1)
}

// A corrected selector can leave old voters on distinct
// revisions. Counts alone cannot distinguish that from terminating Pods.
func stagedPodsReady(ctx context.Context, c client.Reader, sts *appsv1.StatefulSet) (bool, error) {
	for i := int32(0); i < *sts.Spec.Replicas; i++ {
		pod := &corev1.Pod{}
		key := client.ObjectKey{Namespace: sts.Namespace, Name: fmt.Sprintf("%s-%d", sts.Name, i)}
		if err := c.Get(ctx, key, pod); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		ready := slices.ContainsFunc(pod.Status.Conditions, func(cond corev1.PodCondition) bool {
			return cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue
		})
		if !ready || !metav1.IsControlledBy(pod, sts) || pod.DeletionTimestamp != nil ||
			(i >= managedPartition(sts) && pod.Labels[appsv1.ControllerRevisionHashLabelKey] != sts.Status.UpdateRevision) {
			return false, nil
		}
	}
	return true, nil
}

// Use the upstream version for upgrade boundaries: ACP appends a build suffix
// (e.g. v3.6.13-acp.6) which does not change the etcd storage version.
func normalizeEtcdVersion(tag string) (*version.Version, error) {
	v, err := version.ParseSemantic(tag)
	if err != nil || strings.TrimSpace(tag) != tag || strings.Contains(tag, "+") {
		return nil, fmt.Errorf("invalid etcd version tag %q", tag)
	}
	if n, ok := strings.CutPrefix(v.PreRelease(), "acp."); ok {
		if _, err := strconv.ParseUint(n, 10, 64); err == nil {
			return version.MustParseSemantic(fmt.Sprintf("%d.%d.%d", v.Major(), v.Minor(), v.Patch())), nil
		}
	}
	return v, nil
}

func validateEtcdVersionUpgrade(current, desired string) error {
	to, err := normalizeEtcdVersion(desired)
	if err != nil {
		return err
	}
	if current == "" {
		return nil // initial creation
	}
	from, err := normalizeEtcdVersion(current)
	if err != nil {
		return err
	}
	switch {
	case from.Major() != to.Major():
		return fmt.Errorf("major version change from %s to %s is not supported", current, desired)
	case to.LessThan(from):
		return fmt.Errorf("downgrade from %s to %s is not supported", current, desired)
	case to.Minor()-from.Minor() > 1:
		return fmt.Errorf("cannot skip an etcd minor version from %s to %s", current, desired)
	}
	return nil
}

func checkEtcdVersion(sts *appsv1.StatefulSet, desired string) error {
	if sts == nil {
		return validateEtcdVersionUpgrade("", desired)
	}
	for _, c := range sts.Spec.Template.Spec.Containers {
		if c.Name == "etcd" {
			// A registry port is not an image tag. Fail closed on unknown images.
			name := c.Image[strings.LastIndexByte(c.Image, '/')+1:]
			_, tag, ok := strings.Cut(name, ":")
			if !ok || tag == "" || strings.Contains(name, "@") {
				return fmt.Errorf("cannot determine current etcd version from %q", c.Image)
			}
			return validateEtcdVersionUpgrade(tag, desired)
		}
	}
	return fmt.Errorf("StatefulSet %s/%s has no etcd container", sts.Namespace, sts.Name)
}

// Native /readyz must include both linearizable_read and non_learner.
// etcd 3.5.18 lacks non_learner; require 3.5.19+ or 3.6+ (ACP 4.5:
// v3.5.32-acp.7 and v3.6.13-acp.6). /livez only needs a local read, so
// loss of quorum or learner status must not restart a recovering member.
func nativeProbePort(tag string, args []string) int32 {
	v, err := normalizeEtcdVersion(tag)
	if err != nil || v.LessThan(version.MustParseSemantic("3.5.19")) {
		return 0
	}
	// Only opt in on an explicitly configured HTTP metrics listener reachable
	// via the Pod IP. Never open a new unauthenticated port or probe mTLS 2379.
	// etcd accepts both flag forms; a later assignment replaces the URL list.
	for i := len(args) - 1; i >= 0; i-- {
		flag, value, found := strings.Cut(args[i], "=")
		if flag != "--listen-metrics-urls" && flag != "-listen-metrics-urls" {
			continue
		}
		if !found && i+1 < len(args) {
			value = args[i+1]
		}
		for _, addr := range strings.Split(value, ",") {
			u, err := url.Parse(addr)
			if err != nil || u.Scheme != "http" || (u.Hostname() != "0.0.0.0" && u.Hostname() != "::") {
				continue
			}
			if port, err := strconv.ParseUint(u.Port(), 10, 16); err == nil && port > 0 {
				return int32(port)
			}
		}
		return 0
	}
	return 0
}

func applyNativeProbes(spec *appsv1.StatefulSetSpec, c *corev1.Container, tag string) {
	port := nativeProbePort(tag, c.Args)
	if port == 0 {
		return
	}
	probe := func(path string, period, timeout, failures int32) *corev1.Probe {
		return &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
				Scheme: corev1.URISchemeHTTP, Path: path, Port: intstr.FromInt32(port),
			}},
			PeriodSeconds: period, TimeoutSeconds: timeout, SuccessThreshold: 1, FailureThreshold: failures,
		}
	}
	// Align with the HCP probe budgets: readiness 5s x 15 (timeout 10s),
	// liveness 5s x 5 (timeout 30s), startup 10s x 18 (timeout 10s).
	// Reconcile applies these unconditionally so existing native-probe clusters
	// adopt them through a guarded, one-member-at-a-time rollout.
	c.StartupProbe = probe("/livez", 10, 10, 18)
	c.LivenessProbe = probe("/livez", 5, 30, 5)
	c.ReadinessProbe = probe("/readyz", 5, 10, 15)
	spec.MinReadySeconds = max(spec.MinReadySeconds, 10)
}
