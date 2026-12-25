package runtime

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
)

func TestKnightLabelsAndAnnotations(t *testing.T) {
	k := &aiv1alpha1.Knight{
		ObjectMeta: metav1.ObjectMeta{Name: "galahad"},
		Spec:       aiv1alpha1.KnightSpec{Domain: "security", Model: "sonnet", Skills: []string{"a", "b"}},
	}
	wantLabels := map[string]string{
		"app.kubernetes.io/name":       "knight",
		"app.kubernetes.io/instance":   "galahad",
		"app.kubernetes.io/managed-by": "roundtable-operator",
		"roundtable.io/domain":         "security",
	}
	if got := KnightLabels(k); !reflect.DeepEqual(got, wantLabels) {
		t.Errorf("KnightLabels = %v, want %v", got, wantLabels)
	}
	wantAnn := map[string]string{
		"roundtable.io/model":  "sonnet",
		"roundtable.io/skills": "a,b",
		"roundtable.io/domain": "security",
	}
	if got := KnightPodAnnotations(k); !reflect.DeepEqual(got, wantAnn) {
		t.Errorf("KnightPodAnnotations = %v, want %v", got, wantAnn)
	}
	KnightLabels(k)["x"] = "y"
	if _, ok := KnightLabels(k)["x"]; ok {
		t.Error("KnightLabels must return a fresh map")
	}
}
