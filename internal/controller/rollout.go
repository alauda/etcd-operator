package controller

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const parallelMigration = "native readiness requires Parallel podManagementPolicy; migrate the immutable StatefulSet policy while preserving Pods and PVCs before enabling probes"

const rolloutPartition = "operator.etcd.io/rollout-partition"

// With Parallel management, StatefulSet may replace a higher ordinal even
// when a lower one is unavailable. Allow only one new ordinal per health check.
func startRollout(sts *appsv1.StatefulSet) error {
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
	if sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement || *sts.Spec.Replicas < 2 {
		return nil
	}
	if ru == nil {
		ru = &appsv1.RollingUpdateStatefulSetStrategy{}
		strategy.RollingUpdate = ru
	}
	if ru.Partition != nil && *ru.Partition != 0 {
		return fmt.Errorf("cannot start etcd rollout with an existing nonzero partition")
	}
	p := *sts.Spec.Replicas - 1
	ru.Partition = &p
	if sts.Annotations == nil {
		sts.Annotations = make(map[string]string)
	}
	sts.Annotations[rolloutPartition] = strconv.Itoa(int(p))
	return nil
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
		delete(next.Annotations, rolloutPartition)
	} else {
		next.Annotations[rolloutPartition] = strconv.Itoa(int(p))
	}
	return c.Patch(ctx, next, client.MergeFromWithOptions(sts, client.MergeFromWithOptimisticLock{}))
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
	probe := func(path string, period, failures int32) *corev1.Probe {
		return &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
				Scheme: corev1.URISchemeHTTP, Path: path, Port: intstr.FromInt32(port),
			}},
			PeriodSeconds: period, TimeoutSeconds: 5, SuccessThreshold: 1, FailureThreshold: failures,
		}
	}
	c.StartupProbe = probe("/livez", 10, 30)
	c.LivenessProbe = probe("/livez", 10, 6)
	c.ReadinessProbe = probe("/readyz", 5, 1)
	spec.MinReadySeconds = max(spec.MinReadySeconds, 10)
}
