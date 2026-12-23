package controller

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	knightpkg "github.com/roundtable-k8s/roundtable/internal/knight"
	rtruntime "github.com/roundtable-k8s/roundtable/pkg/runtime"
)

// RegisterRuntimeBackends must hand the sandbox backend BuildDrainablePodSpec,
// not BuildPodSpec, or sandbox knights lose their drain grace period.
func TestRegisterRuntimeBackendsSandboxKeepsGracePeriod(t *testing.T) {
	c := fake.NewClientBuilder().Build()
	scheme := k8sruntime.NewScheme()
	r := &KnightReconciler{Client: c, Scheme: scheme, DefaultImage: "ghcr.io/roundtable-k8s/claude-knight:sha"}
	r.RegisterRuntimeBackends(c, scheme, true)

	if r.RuntimeBackend != r.RuntimeBackends["deployment"] {
		t.Fatalf("default RuntimeBackend is not the deployment backend")
	}
	sb, ok := r.RuntimeBackends["sandbox"].(*rtruntime.SandboxBackend)
	if !ok {
		t.Fatalf("sandbox entry = %T, want *rtruntime.SandboxBackend", r.RuntimeBackends["sandbox"])
	}

	k := &aiv1alpha1.Knight{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx", Namespace: "default"},
		Spec:       aiv1alpha1.KnightSpec{Domain: "security", TaskTimeoutSeconds: 600, Runtime: "sandbox"},
	}
	spec := sb.BuildPodSpec(context.Background(), k)
	want := knightpkg.TerminationGracePeriod(k)
	if spec.TerminationGracePeriodSeconds == nil || *spec.TerminationGracePeriodSeconds != want {
		t.Fatalf("sandbox TerminationGracePeriodSeconds = %v, want %d", spec.TerminationGracePeriodSeconds, want)
	}
	if want <= 30 {
		t.Fatalf("grace %d should exceed API default 30", want)
	}
}

func TestRegisterRuntimeBackendsWithoutSandbox(t *testing.T) {
	c := fake.NewClientBuilder().Build()
	r := &KnightReconciler{Client: c, Scheme: k8sruntime.NewScheme(), DefaultImage: "img:sha"}
	r.RegisterRuntimeBackends(c, r.Scheme, false)

	if _, ok := r.RuntimeBackends["sandbox"]; ok {
		t.Fatalf("sandbox backend registered while sandbox is disabled")
	}
	if len(r.RuntimeBackends) != 1 {
		t.Fatalf("RuntimeBackends = %d entries, want 1", len(r.RuntimeBackends))
	}
	if r.RuntimeBackend != r.RuntimeBackends["deployment"] {
		t.Fatalf("default RuntimeBackend is not the deployment backend")
	}
}
