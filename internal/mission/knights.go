package mission

import (
	"fmt"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
)

// MissionKnights lists the mission's knights in a stable order: spec.knights,
// then the planner's spec.generatedKnights. A name listed twice is kept once,
// at its first place.
func MissionKnights(mission *aiv1alpha1.Mission) []aiv1alpha1.MissionKnight {
	out := make([]aiv1alpha1.MissionKnight, 0, len(mission.Spec.Knights)+len(mission.Spec.GeneratedKnights))
	seen := make(map[string]bool, cap(out))
	for _, list := range [][]aiv1alpha1.MissionKnight{mission.Spec.Knights, mission.Spec.GeneratedKnights} {
		for _, mk := range list {
			if seen[mk.Name] {
				continue
			}
			seen[mk.Name] = true
			out = append(out, mk)
		}
	}
	return out
}

// KnightCRName is the name of the Knight resource that runs mission knight
// mk: the mission-prefixed name for an ephemeral knight, mk.Name otherwise.
func KnightCRName(mission *aiv1alpha1.Mission, mk aiv1alpha1.MissionKnight) string {
	if mk.Ephemeral {
		return fmt.Sprintf("%s-%s", mission.Name, mk.Name)
	}
	return mk.Name
}

// missionKnightIndex maps the names a mission knight is known by (its mission
// name and, for an ephemeral knight, its Knight resource name) to its mission
// name.
func missionKnightIndex(mission *aiv1alpha1.Mission) map[string]string {
	idx := map[string]string{}
	for _, mk := range MissionKnights(mission) {
		idx[mk.Name] = mk.Name
		if cr := KnightCRName(mission, mk); cr != mk.Name {
			if _, taken := idx[cr]; !taken {
				idx[cr] = mk.Name
			}
		}
	}
	return idx
}

// SetKnightStatuses writes status.knightStatuses in MissionKnights order from
// statuses (keyed by mission knight name). A knight missing from statuses
// keeps its current entry, or gets an empty one. tasksCompleted is owned by
// the cost aggregation, so it is carried over from the current entry.
func SetKnightStatuses(mission *aiv1alpha1.Mission, statuses map[string]aiv1alpha1.MissionKnightStatus) {
	current := make(map[string]aiv1alpha1.MissionKnightStatus, len(mission.Status.KnightStatuses))
	for _, ks := range mission.Status.KnightStatuses {
		current[ks.Name] = ks
	}
	knights := MissionKnights(mission)
	out := make([]aiv1alpha1.MissionKnightStatus, 0, len(knights))
	for _, mk := range knights {
		ks, ok := statuses[mk.Name]
		if !ok {
			ks, ok = current[mk.Name]
		}
		if !ok {
			ks = aiv1alpha1.MissionKnightStatus{Name: mk.Name}
		}
		ks.Name = mk.Name
		ks.Ephemeral = mk.Ephemeral
		ks.TasksCompleted = current[mk.Name].TasksCompleted
		out = append(out, ks)
	}
	mission.Status.KnightStatuses = out
}

// setTasksCompleted sets each knightStatuses entry's tasksCompleted from
// completed, keyed by mission knight name.
func setTasksCompleted(mission *aiv1alpha1.Mission, completed map[string]int64) {
	for i := range mission.Status.KnightStatuses {
		mission.Status.KnightStatuses[i].TasksCompleted = completed[mission.Status.KnightStatuses[i].Name]
	}
}
