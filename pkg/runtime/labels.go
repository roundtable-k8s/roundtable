package runtime

import (
	"strings"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
)

// KnightLabels returns the standard labels on every resource the operator
// creates for a knight (Deployment, Sandbox, pods, PVCs). NetworkPolicies,
// PodMonitors and the dashboard select on them. It returns a fresh map.
func KnightLabels(k *aiv1alpha1.Knight) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "knight",
		"app.kubernetes.io/instance":   k.Name,
		"app.kubernetes.io/managed-by": "roundtable-operator",
		"roundtable.io/domain":         k.Spec.Domain,
	}
}

// KnightPodAnnotations returns the pod annotations set on knight pods by both
// the Deployment and Sandbox backends. It returns a fresh map.
func KnightPodAnnotations(k *aiv1alpha1.Knight) map[string]string {
	return map[string]string{
		"roundtable.io/model":  k.Spec.Model,
		"roundtable.io/skills": strings.Join(k.Spec.Skills, ","),
		"roundtable.io/domain": k.Spec.Domain,
	}
}
