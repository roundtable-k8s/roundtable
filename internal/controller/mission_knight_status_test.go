package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
)

// updateKnightStatuses writes readiness by name, generated and ephemeral
// knights included, even when the current entries are out of order.
func TestUpdateKnightStatusesByName(t *testing.T) {
	s := k8sruntime.NewScheme()
	if err := aiv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	knight := func(name string, ready bool) *aiv1alpha1.Knight {
		k := &aiv1alpha1.Knight{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}}
		k.Status.Ready = ready
		return k
	}
	r := &MissionReconciler{Client: fake.NewClientBuilder().WithScheme(s).WithObjects(
		knight("a", true), knight("b", false), knight("m-eph", true), knight("m-gen", false),
	).Build()}
	m := &aiv1alpha1.Mission{
		ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "ns"},
		Spec: aiv1alpha1.MissionSpec{
			Knights:          []aiv1alpha1.MissionKnight{{Name: "a"}, {Name: "b"}, {Name: "eph", Ephemeral: true}},
			GeneratedKnights: []aiv1alpha1.MissionKnight{{Name: "gen", Ephemeral: true}, {Name: "gone"}},
		},
		Status: aiv1alpha1.MissionStatus{KnightStatuses: []aiv1alpha1.MissionKnightStatus{
			{Name: "gen", Ready: true, Ephemeral: true, TasksCompleted: 3},
			{Name: "b", Ready: true},
			{Name: "a"},
		}},
	}
	for range 3 {
		r.updateKnightStatuses(t.Context(), m)
	}
	want := []aiv1alpha1.MissionKnightStatus{
		{Name: "a", Ready: true},
		{Name: "b"},
		{Name: "eph", Ready: true, Ephemeral: true},
		{Name: "gen", Ephemeral: true, TasksCompleted: 3},
		{Name: "gone"},
	}
	got := m.Status.KnightStatuses
	if len(got) != len(want) {
		t.Fatalf("statuses = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("status[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}
