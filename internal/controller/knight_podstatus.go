package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// podBlockerMaxLen caps the cause text put in a condition message.
const podBlockerMaxLen = 300

// podBlockingWaitReasons are the container Waiting reasons that explain why a
// pod cannot start.
var podBlockingWaitReasons = map[string]bool{
	"CreateContainerConfigError": true,
	"ErrImagePull":               true,
	"ImagePullBackOff":           true,
	"InvalidImageName":           true,
	"CrashLoopBackOff":           true,
	"CreateContainerError":       true,
}

// podStartBlocker returns a one-line cause for the first pod of the
// Deployment that is not Ready, or "" when there is nothing to report. It
// lists through the uncached APIReader (no Pod informer) and never fails the
// caller: a nil reader or a failed list yields "".
func (r *KnightReconciler) podStartBlocker(ctx context.Context, deploy *appsv1.Deployment) string {
	if r.APIReader == nil || deploy == nil || deploy.Spec.Selector == nil {
		return ""
	}
	sel, err := metav1.LabelSelectorAsSelector(deploy.Spec.Selector)
	if err != nil || sel.Empty() {
		return ""
	}
	pods := &corev1.PodList{}
	if err := r.APIReader.List(ctx, pods, client.InNamespace(deploy.Namespace),
		client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return ""
	}
	for i := range pods.Items {
		if msg := podBlocker(&pods.Items[i]); msg != "" {
			if len(msg) > podBlockerMaxLen {
				msg = msg[:podBlockerMaxLen]
			}
			return msg
		}
	}
	return ""
}

func podBlocker(pod *corev1.Pod) string {
	if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded {
		return ""
	}
	ready := false
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			ready = true
		}
	}
	if ready {
		return ""
	}
	statuses := append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...),
		pod.Status.ContainerStatuses...)
	for _, cs := range statuses {
		if w := cs.State.Waiting; w != nil && podBlockingWaitReasons[w.Reason] {
			return fmt.Sprintf("%s %s: %s: %s", pod.Name, cs.Name, w.Reason, w.Message)
		}
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			return fmt.Sprintf("%s: %s: %s", pod.Name, c.Reason, c.Message)
		}
	}
	return ""
}
