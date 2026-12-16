package controller

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func podStatusFixture(t *testing.T, pods ...*corev1.Pod) (*KnightReconciler, *appsv1.Deployment) {
	t.Helper()
	s := k8sruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	b := fake.NewClientBuilder().WithScheme(s)
	for _, p := range pods {
		b = b.WithObjects(p)
	}
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "kay", Namespace: "default"},
		Spec:       appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kay"}}},
	}
	return &KnightReconciler{APIReader: b.Build()}, deploy
}

func testPod(name string, st corev1.PodStatus) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Labels: map[string]string{"app": "kay"}},
		Status:     st,
	}
}

func TestPodStartBlocker(t *testing.T) {
	for _, reason := range []string{"CreateContainerConfigError", "ErrImagePull", "ImagePullBackOff",
		"InvalidImageName", "CrashLoopBackOff", "CreateContainerError"} {
		t.Run(reason, func(t *testing.T) {
			r, d := podStatusFixture(t, testPod("kay-1", corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{Name: "knight", State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: `secret "llm-api-keys" not found`}}}},
			}))
			want := `kay-1 knight: ` + reason + `: secret "llm-api-keys" not found`
			if got := r.podStartBlocker(context.Background(), d); got != want {
				t.Fatalf("got %q want %q", got, want)
			}
		})
	}
}

func TestPodStartBlockerInitContainerAndUnschedulable(t *testing.T) {
	r, d := podStatusFixture(t, testPod("kay-1", corev1.PodStatus{
		InitContainerStatuses: []corev1.ContainerStatus{{Name: "init", State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull", Message: "boom"}}}},
	}))
	if got := r.podStartBlocker(context.Background(), d); got != "kay-1 init: ErrImagePull: boom" {
		t.Fatalf("got %q", got)
	}
	r, d = podStatusFixture(t, testPod("kay-2", corev1.PodStatus{
		Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
			Reason: "Unschedulable", Message: "0/3 nodes available"}},
	}))
	if got := r.podStartBlocker(context.Background(), d); got != "kay-2: Unschedulable: 0/3 nodes available" {
		t.Fatalf("got %q", got)
	}
}

func TestPodStartBlockerTruncates(t *testing.T) {
	r, d := podStatusFixture(t, testPod("kay-1", corev1.PodStatus{
		ContainerStatuses: []corev1.ContainerStatus{{Name: "knight", State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull", Message: strings.Repeat("x", 1000)}}}},
	}))
	if got := r.podStartBlocker(context.Background(), d); len(got) != podBlockerMaxLen {
		t.Fatalf("len %d", len(got))
	}
}

func TestPodStartBlockerReadyAndNilReader(t *testing.T) {
	r, d := podStatusFixture(t, testPod("kay-1", corev1.PodStatus{
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: "knight", State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}}},
	}))
	if got := r.podStartBlocker(context.Background(), d); got != "" {
		t.Fatalf("ready pod: got %q", got)
	}
	r.APIReader = nil
	if got := r.podStartBlocker(context.Background(), d); got != "" {
		t.Fatalf("nil reader: got %q", got)
	}
}
