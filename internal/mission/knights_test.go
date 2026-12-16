package mission

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

func knightsScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := aiv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func readyKnight(name string, ready bool) *aiv1alpha1.Knight {
	k := &aiv1alpha1.Knight{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}}
	k.Status.Ready = ready
	if ready {
		k.Status.Phase = aiv1alpha1.KnightPhaseReady
	}
	return k
}

func TestMissionKnightsOrderAndDedupe(t *testing.T) {
	m := &aiv1alpha1.Mission{Spec: aiv1alpha1.MissionSpec{
		Knights:          []aiv1alpha1.MissionKnight{{Name: "b"}, {Name: "a"}},
		GeneratedKnights: []aiv1alpha1.MissionKnight{{Name: "z", Ephemeral: true}, {Name: "a"}},
	}}
	got := make([]string, 0, 3)
	for _, mk := range MissionKnights(m) {
		got = append(got, mk.Name)
	}
	if len(got) != 3 || got[0] != "b" || got[1] != "a" || got[2] != "z" {
		t.Fatalf("MissionKnights = %v, want [b a z]", got)
	}
}

// Each knightStatuses entry keeps its own readiness, in spec order then
// generated knights, across reconciles.
func TestReconcileAssemblingKnightStatusesStable(t *testing.T) {
	m := &aiv1alpha1.Mission{
		ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "ns"},
		Spec: aiv1alpha1.MissionSpec{
			Knights: []aiv1alpha1.MissionKnight{
				{Name: "k1"}, {Name: "k2"}, {Name: "k3"}, {Name: "k4"},
			},
			GeneratedKnights: []aiv1alpha1.MissionKnight{{Name: "gen", Ephemeral: true}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(knightsScheme(t)).WithObjects(
		readyKnight("k1", true), readyKnight("k2", false), readyKnight("k3", true),
		readyKnight("k4", false), readyKnight("m-gen", true),
	).Build()
	a := &KnightAssembler{Client: c}
	want := []aiv1alpha1.MissionKnightStatus{
		{Name: "k1", Ready: true}, {Name: "k2"}, {Name: "k3", Ready: true}, {Name: "k4"},
		{Name: "gen", Ready: true, Ephemeral: true},
	}
	for round := range 5 {
		if _, err := a.ReconcileAssembling(t.Context(), m); err != nil {
			t.Fatal(err)
		}
		got := m.Status.KnightStatuses
		if len(got) != len(want) {
			t.Fatalf("round %d: %d statuses, want %d: %+v", round, len(got), len(want), got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("round %d: status[%d] = %+v, want %+v", round, i, got[i], want[i])
			}
		}
	}
}

func TestSetKnightStatusesKeepsTasksCompleted(t *testing.T) {
	m := &aiv1alpha1.Mission{
		Spec: aiv1alpha1.MissionSpec{Knights: []aiv1alpha1.MissionKnight{{Name: "a"}, {Name: "b"}}},
		Status: aiv1alpha1.MissionStatus{KnightStatuses: []aiv1alpha1.MissionKnightStatus{
			{Name: "b", Ready: true, TasksCompleted: 2}, {Name: "a", TasksCompleted: 1},
		}},
	}
	SetKnightStatuses(m, map[string]aiv1alpha1.MissionKnightStatus{"a": {Name: "a", Ready: true}})
	got := m.Status.KnightStatuses
	if len(got) != 2 || got[0] != (aiv1alpha1.MissionKnightStatus{Name: "a", Ready: true, TasksCompleted: 1}) ||
		got[1] != (aiv1alpha1.MissionKnightStatus{Name: "b", Ready: true, TasksCompleted: 2}) {
		t.Fatalf("statuses = %+v", got)
	}
}

// A finished planned mission reports the planner's cost, tasksCompleted for
// the knight that did the work and ephemeral: true for a generated knight.
func TestAggregateMissionCostPlannedMission(t *testing.T) {
	ch := &aiv1alpha1.Chain{
		ObjectMeta: metav1.ObjectMeta{Name: "mission-m-work", Namespace: "ns"},
		Spec: aiv1alpha1.ChainSpec{Steps: []aiv1alpha1.ChainStep{
			{Name: "s1", KnightRef: corev1.LocalObjectReference{Name: "m-coder"}},
			{Name: "s2", KnightRef: corev1.LocalObjectReference{Name: "m-coder"}},
			{Name: "s3", KnightRef: corev1.LocalObjectReference{Name: "reviewer"}},
		}},
		Status: aiv1alpha1.ChainStatus{StepStatuses: []aiv1alpha1.ChainStepStatus{
			{Name: "s1", Phase: aiv1alpha1.ChainStepPhaseSucceeded, Knight: "m-coder", CostUSD: "0.002000",
				KnightCosts: []aiv1alpha1.StepKnightCost{{Name: "m-coder", CostUSD: "0.002000"}}},
			{Name: "s2", Phase: aiv1alpha1.ChainStepPhaseSucceeded, Knight: "m-coder", CostUSD: "0.001000"},
			{Name: "s3", Phase: aiv1alpha1.ChainStepPhaseFailed, Knight: "reviewer", CostUSD: "0.000100"},
		}},
	}
	ct := &CostTracker{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(ch).Build()}
	m := &aiv1alpha1.Mission{
		ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "ns"},
		Spec: aiv1alpha1.MissionSpec{
			CostBudgetUSD:    "1",
			Knights:          []aiv1alpha1.MissionKnight{{Name: "reviewer"}},
			GeneratedKnights: []aiv1alpha1.MissionKnight{{Name: "coder", Ephemeral: true}},
		},
		Status: aiv1alpha1.MissionStatus{
			KnightStatuses: []aiv1alpha1.MissionKnightStatus{
				{Name: "reviewer", Ready: true}, {Name: "coder", Ready: true, Ephemeral: true},
			},
			ChainStatuses: []aiv1alpha1.MissionChainStatus{{
				Name: "work", ChainCRName: "mission-m-work", Phase: aiv1alpha1.ChainPhaseSucceeded,
				CostUSD: "0.003100", Tokens: &aiv1alpha1.TokenTotals{Input: 100, Output: 10},
			}},
			PlanningResult: &aiv1alpha1.PlanningResult{
				Knight: "m-planner", Ephemeral: true, CostUSD: "0.050000",
				Tokens: &aiv1alpha1.TokenTotals{Input: 1000, Output: 200},
			},
		},
	}

	bs, err := ct.CheckBudget(t.Context(), m)
	if err != nil {
		t.Fatal(err)
	}
	if bs.Total < 0.0531-1e-9 || bs.Total > 0.0531+1e-9 {
		t.Errorf("total = %v, want 0.0531 (chain 0.0031 + planner 0.05)", bs.Total)
	}
	if m.Status.TotalCost != "0.0531" {
		t.Errorf("totalCost = %q, want 0.0531", m.Status.TotalCost)
	}
	want := []aiv1alpha1.MissionKnightCost{
		{Name: "reviewer", CostUSD: "0.0001"},
		{Name: "coder", CostUSD: "0.0030", Ephemeral: true},
		{Name: "m-planner", CostUSD: "0.0500", Ephemeral: true},
	}
	bd := m.Status.CostBreakdown
	if len(bd) != len(want) {
		t.Fatalf("breakdown = %+v, want %+v", bd, want)
	}
	for i := range want {
		if bd[i] != want[i] {
			t.Errorf("breakdown[%d] = %+v, want %+v", i, bd[i], want[i])
		}
	}
	ks := m.Status.KnightStatuses
	if ks[0].TasksCompleted != 0 || ks[1].TasksCompleted != 2 {
		t.Errorf("tasksCompleted = reviewer %d, coder %d; want 0, 2", ks[0].TasksCompleted, ks[1].TasksCompleted)
	}

	ApplyChainUsage(m)
	if tok := m.Status.Tokens; tok == nil || tok.Input != 1100 || tok.Output != 210 {
		t.Errorf("tokens = %+v, want chain plus planner (1100 in, 210 out)", tok)
	}
	if m.Status.TotalCost != "0.0531" {
		t.Errorf("totalCost after ApplyChainUsage = %q, want 0.0531", m.Status.TotalCost)
	}
}

// The planner's cost pushes the mission over its budget.
func TestCheckBudgetCountsPlannerCost(t *testing.T) {
	ct := &CostTracker{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}
	m := &aiv1alpha1.Mission{
		ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "ns"},
		Spec:       aiv1alpha1.MissionSpec{CostBudgetUSD: "0.10"},
		Status: aiv1alpha1.MissionStatus{PlanningResult: &aiv1alpha1.PlanningResult{
			Knight: "planner", CostUSD: "0.25",
		}},
	}
	bs, err := ct.CheckBudget(t.Context(), m)
	if err != nil {
		t.Fatal(err)
	}
	if !bs.Exceeded {
		t.Errorf("budget not exceeded: %+v", bs)
	}
	if len(m.Status.CostBreakdown) != 1 || m.Status.CostBreakdown[0].Name != "planner" ||
		m.Status.CostBreakdown[0].Ephemeral {
		t.Errorf("breakdown = %+v, want one non-ephemeral planner line", m.Status.CostBreakdown)
	}
}

func TestRecordPlanningUsage(t *testing.T) {
	pr := &aiv1alpha1.PlanningResult{}
	knight := &aiv1alpha1.Knight{ObjectMeta: metav1.ObjectMeta{
		Name: "m-planner", Labels: map[string]string{aiv1alpha1.LabelEphemeral: "true"},
	}}
	res := &natspkg.TaskResult{Knight: "other", Cost: 0.0123,
		Tokens: &natspkg.TokenUsage{Input: 10, Output: -5, CacheRead: 3}}
	for range 2 { // reading the same result twice counts it once
		recordPlanningUsage(pr, knight, res)
	}
	if pr.Knight != "m-planner" || !pr.Ephemeral || pr.CostUSD != "0.012300" {
		t.Errorf("planning result = %+v", pr)
	}
	if pr.Tokens == nil || *pr.Tokens != (aiv1alpha1.TokenTotals{Input: 10, CacheRead: 3}) {
		t.Errorf("tokens = %+v", pr.Tokens)
	}

	recordPlanningUsage(pr, nil, &natspkg.TaskResult{Knight: "table-planner"})
	if pr.Knight != "table-planner" || pr.CostUSD != "" || pr.Tokens != nil {
		t.Errorf("planning result without usage = %+v", pr)
	}
}
