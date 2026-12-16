package mission

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
)

// assemblyFixture returns an assembler over a fake client holding the mission
// and the knight, and the mission as stored.
func assemblyFixture(t *testing.T, mission *aiv1alpha1.Mission, knight *aiv1alpha1.Knight) (*KnightAssembler, client.Client) {
	t.Helper()
	s := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(s).
		WithObjects(mission, knight).
		WithStatusSubresource(mission, knight).
		Build()
	return &KnightAssembler{Client: c, Scheme: s}, c
}

func recruitedKnight(name string) *aiv1alpha1.Knight {
	return &aiv1alpha1.Knight{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "roundtable"},
	}
}

// scaledToZero makes k asleep through lifecycle.suspendPolicy auto.
func scaledToZero(k *aiv1alpha1.Knight) *aiv1alpha1.Knight {
	k.Spec.Lifecycle = &aiv1alpha1.KnightLifecycle{SuspendPolicy: "auto"}
	k.Status.Phase = aiv1alpha1.KnightPhaseSuspended
	return k
}

func assemblingMission(knights, generated []aiv1alpha1.MissionKnight) *aiv1alpha1.Mission {
	return &aiv1alpha1.Mission{
		ObjectMeta: metav1.ObjectMeta{Name: "uitest", Namespace: "roundtable"},
		Spec: aiv1alpha1.MissionSpec{
			Objective:        "test",
			TimeoutSeconds:   540,
			Knights:          knights,
			GeneratedKnights: generated,
		},
		Status: aiv1alpha1.MissionStatus{Phase: aiv1alpha1.MissionPhaseAssembling},
	}
}

// TestAssemblyRecruitsKnightScaledToZero: a recruited knight asleep through
// suspendPolicy auto wakes on its first task, so assembly does not wait for
// it — whether it was named in spec.knights or recruited by the planner.
func TestAssemblyRecruitsKnightScaledToZero(t *testing.T) {
	mk := []aiv1alpha1.MissionKnight{{Name: "tristan"}}
	for name, m := range map[string]*aiv1alpha1.Mission{
		"spec.knights":     assemblingMission(mk, nil),
		"generatedKnights": assemblingMission(nil, mk),
	} {
		t.Run(name, func(t *testing.T) {
			a, _ := assemblyFixture(t, m, scaledToZero(recruitedKnight("tristan")))
			if _, err := a.ReconcileAssembling(context.Background(), m); err != nil {
				t.Fatal(err)
			}
			if m.Status.Phase != aiv1alpha1.MissionPhaseBriefing {
				t.Fatalf("phase = %s, want Briefing", m.Status.Phase)
			}
			if !meta.IsStatusConditionTrue(m.Status.Conditions, "KnightsReady") {
				t.Error("KnightsReady should be True")
			}
		})
	}
}

// TestAssemblyBlocksOnSuspendedKnight: a knight suspended by hand does not
// wake on a task, so it holds assembly up and the timeout names it.
func TestAssemblyBlocksOnSuspendedKnight(t *testing.T) {
	m := assemblingMission([]aiv1alpha1.MissionKnight{{Name: "tristan"}}, nil)
	k := scaledToZero(recruitedKnight("tristan"))
	k.Spec.Suspend = true
	a, c := assemblyFixture(t, m, k)
	ctx := context.Background()

	if _, err := a.ReconcileAssembling(ctx, m); err != nil {
		t.Fatal(err)
	}
	if m.Status.Phase != aiv1alpha1.MissionPhaseAssembling {
		t.Fatalf("phase = %s, want Assembling", m.Status.Phase)
	}
	cond := meta.FindStatusCondition(m.Status.Conditions, "KnightsReady")
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "KnightSuspended" ||
		!strings.Contains(cond.Message, "tristan (suspended)") {
		t.Fatalf("KnightsReady = %+v, want False/KnightSuspended naming tristan", cond)
	}

	// Past the assembly window the mission fails, naming the knight and why.
	if err := c.Status().Update(ctx, m); err != nil {
		t.Fatal(err)
	}
	past := metav1.NewTime(time.Now().Add(-10 * time.Minute))
	m.Status.AssemblyStartedAt = &past
	if _, err := a.ReconcileAssembling(ctx, m); err != nil {
		t.Fatal(err)
	}
	got := &aiv1alpha1.Mission{}
	if err := c.Get(ctx, types.NamespacedName{Name: m.Name, Namespace: m.Namespace}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != aiv1alpha1.MissionPhaseFailed {
		t.Fatalf("phase = %s, want Failed", got.Status.Phase)
	}
	if !strings.Contains(got.Status.Result, "tristan (suspended)") {
		t.Errorf("result %q should name tristan as suspended", got.Status.Result)
	}
}

// TestAssemblyWindowStartsAtAssembly: a plan that took longer than the
// assembly window still leaves the whole window for assembly, because the
// timeout runs from the start of Assembling, not from status.startedAt.
func TestAssemblyWindowStartsAtAssembly(t *testing.T) {
	m := assemblingMission(nil, []aiv1alpha1.MissionKnight{{Name: "cluster-lead"}})
	admitted := metav1.NewTime(time.Now().Add(-5 * time.Minute)) // planning took 5m > the 3m window
	m.Status.StartedAt = &admitted
	a, _ := assemblyFixture(t, m, recruitedKnight("cluster-lead")) // not ready yet

	if _, err := a.ReconcileAssembling(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	if m.Status.Phase != aiv1alpha1.MissionPhaseAssembling {
		t.Fatalf("phase = %s, want Assembling (the window just started)", m.Status.Phase)
	}
	if m.Status.AssemblyStartedAt == nil || time.Since(m.Status.AssemblyStartedAt.Time) > time.Minute {
		t.Fatalf("assemblyStartedAt = %v, want now", m.Status.AssemblyStartedAt)
	}
	cond := meta.FindStatusCondition(m.Status.Conditions, "KnightsReady")
	if cond == nil || cond.Reason != "KnightsNotReady" || !strings.Contains(cond.Message, "cluster-lead") {
		t.Errorf("KnightsReady = %+v, want KnightsNotReady naming cluster-lead", cond)
	}
}
