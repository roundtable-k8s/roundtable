package knight

import (
	"k8s.io/apimachinery/pkg/api/meta"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// Availability classifies a knight as ready, asleep (an autoscaled knight at
// zero, idle or waking), suspended (spec.suspend) or not ready. It is the one
// rule behind the agent card, the gateway views and the RoundTable counts.
func Availability(k *aiv1alpha1.Knight) string {
	switch {
	case k.Status.Ready:
		return natspkg.AvailabilityReady
	case k.Spec.Suspend:
		return natspkg.AvailabilitySuspended
	case IsScaledToZero(k):
		return natspkg.AvailabilityAsleep
	default:
		return natspkg.AvailabilityNotReady
	}
}

// IsScaledToZero reports whether KEDA scaled the knight to zero: phase
// Suspended with Available reason ScaledToZero (idle) or Waking (a task is
// queued and its pod is starting).
func IsScaledToZero(k *aiv1alpha1.Knight) bool {
	if k.Status.Phase != aiv1alpha1.KnightPhaseSuspended {
		return false
	}
	cond := meta.FindStatusCondition(k.Status.Conditions, aiv1alpha1.ConditionKnightAvailable)
	return cond != nil &&
		(cond.Reason == aiv1alpha1.ReasonKnightScaledToZero || cond.Reason == aiv1alpha1.ReasonKnightWaking)
}
