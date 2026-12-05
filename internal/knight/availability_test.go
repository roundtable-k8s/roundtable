package knight

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
)

func TestAvailability(t *testing.T) {
	cond := func(reason string) []metav1.Condition {
		return []metav1.Condition{{Type: aiv1alpha1.ConditionKnightAvailable, Status: metav1.ConditionFalse, Reason: reason}}
	}
	asleep := func(reason string, suspend bool) *aiv1alpha1.Knight {
		k := &aiv1alpha1.Knight{}
		k.Spec.Suspend = suspend
		k.Status.Phase = aiv1alpha1.KnightPhaseSuspended
		k.Status.Conditions = cond(reason)
		return k
	}
	ready := &aiv1alpha1.Knight{}
	ready.Status.Ready = true
	other := &aiv1alpha1.Knight{}
	other.Status.Phase = aiv1alpha1.KnightPhaseDegraded

	cases := []struct {
		name string
		k    *aiv1alpha1.Knight
		want string
	}{
		{"ready", ready, "ready"},
		{"spec suspended, no autoscaling", &aiv1alpha1.Knight{Spec: aiv1alpha1.KnightSpec{Suspend: true}}, "suspended"},
		{"spec suspended, autoscaled to zero", asleep(aiv1alpha1.ReasonKnightScaledToZero, true), "suspended"},
		{"scaled to zero", asleep(aiv1alpha1.ReasonKnightScaledToZero, false), "asleep"},
		{"waking", asleep(aiv1alpha1.ReasonKnightWaking, false), "asleep"},
		{"suspended phase, other reason", asleep("Other", false), "notReady"},
		{"other phase", other, "notReady"},
	}
	for _, c := range cases {
		if got := Availability(c.k); got != c.want {
			t.Errorf("%s: got %q want %q", c.name, got, c.want)
		}
	}
}
