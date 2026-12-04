/*
Copyright 2026 dapperdivers.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package gateway

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	"github.com/roundtable-k8s/roundtable/internal/deadletter"
)

func tableSchedule(name, ownTable string, target aiv1alpha1.TriggerTarget) *aiv1alpha1.Trigger {
	t := &aiv1alpha1.Trigger{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNS},
		Spec: aiv1alpha1.TriggerSpec{
			Source: aiv1alpha1.TriggerSource{Schedule: &aiv1alpha1.TriggerScheduleSource{Cron: "0 * * * *"}},
			Target: target,
		},
	}
	if ownTable != "" {
		t.Spec.RoundTableRef = aiv1alpha1.LocalRef(ownTable)
	}
	return t
}

func chainTarget(n string) aiv1alpha1.TriggerTarget {
	return aiv1alpha1.TriggerTarget{ChainRef: &corev1.LocalObjectReference{Name: n}}
}

func knightTarget(n string) aiv1alpha1.TriggerTarget {
	return aiv1alpha1.TriggerTarget{Knight: &aiv1alpha1.TriggerKnightTarget{Name: n, Task: "do"}}
}

func TestTableGrantsSchedules(t *testing.T) {
	t.Parallel()
	svc := newTableService(t)
	svc.ScheduleReader = svc.Schedules
	ctx := context.Background()
	for _, s := range []*aiv1alpha1.Trigger{
		tableSchedule("home-chain-s", "", chainTarget("home-chain")),
		tableSchedule("dev-chain-s", "", chainTarget("dev-chain")),
		// mixed-chain has no roundTableRef; its steps are all on personal.
		tableSchedule("mixed-chain-s", "", chainTarget("mixed-chain")),
		tableSchedule("split-chain-s", "", chainTarget("split-chain")),
		tableSchedule("home-knight-s", "", knightTarget("home")),
		// The own roundTableRef is granted but the target is on dev.
		tableSchedule("bypass-knight-s", "personal", knightTarget("operator")),
		tableSchedule("bypass-chain-s", "personal", chainTarget("dev-chain")),
		// The target is granted but the own roundTableRef is not.
		tableSchedule("dev-own-s", "dev", knightTarget("home")),
		tableSchedule("home-mission-s", "personal", aiv1alpha1.TriggerTarget{Mission: &aiv1alpha1.TriggerMissionTarget{Objective: "x"}}),
		tableSchedule("mission-dev-knight-s", "personal", missionTarget(func(m *aiv1alpha1.TriggerMissionTarget) { m.Knights = []string{"operator"} })),
		tableSchedule("mission-dev-planner-s", "personal", missionTarget(func(m *aiv1alpha1.TriggerMissionTarget) {
			m.Planner = &aiv1alpha1.TriggerMissionPlanner{Knight: "operator"}
		})),
		tableSchedule("mission-dev-chain-s", "personal", missionTarget(func(m *aiv1alpha1.TriggerMissionTarget) {
			m.Chains = []aiv1alpha1.TriggerMissionChain{{Name: "dev-chain"}}
		})),
		tableSchedule("mission-home-refs-s", "personal", missionTarget(func(m *aiv1alpha1.TriggerMissionTarget) {
			m.Knights = []string{"home"}
			m.Chains = []aiv1alpha1.TriggerMissionChain{{Name: "home-chain"}}
		})),
		tableSchedule("dev-mission-s", "dev", aiv1alpha1.TriggerTarget{Mission: &aiv1alpha1.TriggerMissionTarget{Objective: "x"}}),
	} {
		if err := svc.Schedules.Create(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	desk := deskCtx()
	granted := []string{"home-chain-s", "home-knight-s", "home-mission-s", "mission-home-refs-s", "mixed-chain-s"}
	denied := []string{"bypass-chain-s", "bypass-knight-s", "dev-chain-s", "dev-mission-s", "dev-own-s",
		"mission-dev-chain-s", "mission-dev-knight-s", "mission-dev-planner-s", "split-chain-s"}

	list, err := svc.ListSchedules(desk, ScheduleFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if got := scheduleViewNames(list); !slices.Equal(got, granted) {
		t.Errorf("scoped list = %v, want %v", got, granted)
	}
	if all, _ := svc.ListSchedules(ctx, ScheduleFilter{}); len(all) != len(granted)+len(denied) {
		t.Errorf("unrestricted list has %d schedules", len(all))
	}
	for _, n := range granted {
		if _, err := svc.GetSchedule(desk, testNS, n); err != nil {
			t.Errorf("get %s: %v", n, err)
		}
	}
	for _, n := range denied {
		for call, f := range map[string]func() error{
			"get":     func() error { _, err := svc.GetSchedule(desk, testNS, n); return err },
			"suspend": func() error { _, err := svc.SuspendSchedule(desk, testNS, n); return err },
			"delete":  func() error { return svc.DeleteSchedule(desk, testNS, n) },
			"runs":    func() error { _, err := svc.ListScheduleRuns(desk, ScheduleRunsFilter{Name: n}); return err },
		} {
			if err := f(); !errors.Is(err, ErrNotFound) {
				t.Errorf("%s %s: want not found, got %v", call, n, err)
			}
		}
	}

	// Create and replace: 403 for an ungranted target, including a granted
	// own roundTableRef on an ungranted target.
	for name, req := range map[string]ScheduleRequest{
		"dev knight":                {Name: "n1", Spec: tableSchedule("", "", knightTarget("operator")).Spec},
		"bypass":                    {Name: "n2", Spec: tableSchedule("", "personal", chainTarget("dev-chain")).Spec},
		"mission with a dev knight": {Name: "n4", Spec: tableSchedule("", "personal", missionTarget(func(m *aiv1alpha1.TriggerMissionTarget) { m.Knights = []string{"operator"} })).Spec},
		"mission with a dev chain": {Name: "n5", Spec: tableSchedule("", "personal", missionTarget(func(m *aiv1alpha1.TriggerMissionTarget) {
			m.Chains = []aiv1alpha1.TriggerMissionChain{{Name: "dev-chain"}}
		})).Spec},
		"split chain": {Name: "n3", Spec: tableSchedule("", "", chainTarget("split-chain")).Spec},
	} {
		if _, err := svc.CreateSchedule(desk, req); !errors.Is(err, ErrForbidden) {
			t.Errorf("create %s: want forbidden, got %v", name, err)
		}
	}
	if _, err := svc.ReplaceSchedule(desk, testNS, "home-knight-s",
		ScheduleRequest{Spec: tableSchedule("", "personal", chainTarget("dev-chain")).Spec}); !errors.Is(err, ErrForbidden) {
		t.Errorf("replace to a dev target: %v", err)
	}
	// A chain without roundTableRef whose steps are all granted is allowed.
	if _, err := svc.CreateSchedule(desk, ScheduleRequest{Name: "ok-mixed",
		Spec: tableSchedule("", "", chainTarget("mixed-chain")).Spec}); err != nil {
		t.Errorf("create on a mixed chain: %v", err)
	}

	// Suspending a table: 403 for an ungranted one, granted-only otherwise.
	if _, err := svc.SuspendSchedules(desk, TableSchedulesRequest{Table: "dev"}); !errors.Is(err, ErrForbidden) {
		t.Errorf("suspend dev table: %v", err)
	}
	if _, err := svc.SuspendSchedules(desk, TableSchedulesRequest{Table: "personal"}); err != nil {
		t.Errorf("suspend personal table: %v", err)
	}
}

// dlBus serves dead-letter records from memory.
type dlBus struct {
	*tableBus
	recs    []DeadLetterRecord
	entries map[string]*deadletter.Entry
}

func (b *dlBus) DeadLetterRecords(context.Context) ([]DeadLetterRecord, error) {
	return slices.Clone(b.recs), nil
}

func (b *dlBus) DeadLetterEntry(_ context.Context, subject string) (*deadletter.Entry, error) {
	return b.entries[subject], nil
}

func TestTableGrantsDeadLetters(t *testing.T) {
	t.Parallel()
	svc := newTableService(t)
	dl := &dlBus{tableBus: svc.Bus.(*tableBus), entries: map[string]*deadletter.Entry{}}
	for key, table := range map[string]string{
		"personal.t-home":      "personal",
		"dev.t-dev":            "dev",
		"dev.team.t-dotted":    "dev.team", // a RoundTable name with a dot
		"personal.shared":      "personal",
		"dev.shared":           "dev",
		"personal.t-wrong-tbl": "dev", // key says personal, the entry says dev
	} {
		rec := DeadLetterRecord{Key: key}
		rec.Subject = "dlq." + key
		rec.State = deadletter.StateOpen
		dl.recs = append(dl.recs, rec)
		id, _ := strings.CutPrefix(key, table+".")
		dl.entries[rec.Subject] = &deadletter.Entry{TaskID: id, Table: table}
	}
	svc.Bus = dl
	desk := deskCtx()

	list, total, err := svc.ListDeadLetters(desk, DeadLetterFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || len(list) != 2 { // t-home and shared
		t.Errorf("scoped list = %d (total %d), want 2", len(list), total)
	}
	for _, v := range list {
		if v.Table == "dev" || v.Table == "dev.team" {
			t.Errorf("scoped list leaks %s on %s", v.TaskID, v.Table)
		}
	}
	if _, total, _ := svc.ListDeadLetters(context.Background(), DeadLetterFilter{}); total != 6 {
		t.Errorf("unrestricted total = %d, want 6", total)
	}
	if _, err := svc.GetDeadLetter(desk, "t-home", ""); err != nil {
		t.Errorf("get t-home: %v", err)
	}
	for _, id := range []string{"t-dev", "t-dotted", "t-wrong-tbl"} {
		if _, err := svc.GetDeadLetter(desk, id, ""); !errors.Is(err, ErrNotFound) {
			t.Errorf("get %s: want not found, got %v", id, err)
		}
		if _, err := svc.RetryDeadLetter(desk, RetryRequest{TaskID: id}); !errors.Is(err, ErrNotFound) {
			t.Errorf("retry %s: want not found, got %v", id, err)
		}
	}
	// "shared" is dead-lettered on both tables: unambiguous among granted ones.
	if v, err := svc.GetDeadLetter(desk, "shared", ""); err != nil || v.Table != "personal" {
		t.Errorf("get shared = %+v, %v", v, err)
	}
	if _, err := svc.GetDeadLetter(context.Background(), "shared", ""); !errors.Is(err, ErrInvalid) {
		t.Errorf("unrestricted get shared: want ambiguous, got %v", err)
	}
	// A dotted table is matched by a grant to it.
	teamCtx := WithCaller(context.Background(), Caller{Kind: CallerToken, Name: "t",
		Grants: &TableGrants{Tables: []string{"dev.team"}}})
	if _, err := svc.GetDeadLetter(teamCtx, "t-dotted", ""); err != nil {
		t.Errorf("get t-dotted with dev.team grant: %v", err)
	}
	if _, err := svc.GetDeadLetter(desk, "t-dotted", ""); !errors.Is(err, ErrNotFound) {
		t.Errorf("get t-dotted with personal grant: %v", err)
	}
}

func scheduleViewNames(vs []*ScheduleView) []string {
	out := make([]string, 0, len(vs))
	for _, v := range vs {
		out = append(out, v.Name)
	}
	return out
}

func missionTarget(f func(*aiv1alpha1.TriggerMissionTarget)) aiv1alpha1.TriggerTarget {
	m := &aiv1alpha1.TriggerMissionTarget{Objective: "x"}
	f(m)
	return aiv1alpha1.TriggerTarget{Mission: m}
}
