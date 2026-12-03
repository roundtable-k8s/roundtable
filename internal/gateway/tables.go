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
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
)

// tablesField starts the optional third field of a token-file line.
const tablesField = "tables="

// parseTableGrants parses the value of a tables= field: a comma-separated
// list of RoundTables, each "namespace/name" or a bare name (the gateway's
// namespace). Bare names are kept as they are and resolved when checked.
func parseTableGrants(v string) ([]string, error) {
	if v == "" {
		return nil, errors.New("tables= names no RoundTable")
	}
	var out []string
	for t := range strings.SplitSeq(v, ",") {
		ns, name, scoped := strings.Cut(t, "/")
		if !scoped {
			ns, name = "", t
		}
		if scoped && len(validation.IsDNS1123Label(ns)) > 0 {
			return nil, fmt.Errorf("tables=: %q is not a namespace", ns)
		}
		if len(validation.IsDNS1123Subdomain(name)) > 0 {
			return nil, fmt.Errorf("tables=: %q is not a RoundTable name", t)
		}
		out = append(out, t)
	}
	return out, nil
}

// restricted reports whether the caller of ctx is limited to named
// RoundTables. Callers without grants (unrestricted tokens, ServiceAccounts,
// in-process calls) are not.
func restricted(ctx context.Context) bool {
	c, ok := CallerFrom(ctx)
	return ok && c.Grants != nil
}

// tableGranted reports whether the caller of ctx may reach the RoundTable
// ns/table. An unrestricted caller may reach every table; a restricted one
// none without a name ("" table).
func (s *Service) tableGranted(ctx context.Context, ns, table string) bool {
	c, ok := CallerFrom(ctx)
	if !ok || c.Grants == nil {
		return true
	}
	if table == "" {
		return false
	}
	for _, g := range c.Grants.Tables {
		gns, name, scoped := strings.Cut(g, "/")
		if !scoped {
			gns, name = s.Opts.Namespace, g
		}
		if gns == ns && name == table {
			return true
		}
	}
	return false
}

// refuse logs a refusal for a restricted caller and returns the error the
// caller gets: ErrNotFound for objects, so a scoped token cannot tell whether
// something exists on another table.
func (s *Service) refuse(ctx context.Context, what, reason string) error {
	s.Log.Info("Refused request: RoundTable not granted", "caller", callerName(ctx), "object", what, "reason", reason)
	return fmt.Errorf("%w: %s", ErrNotFound, what)
}

// forbidTable is refuse for a request that names an ungranted table
// directly: 403.
func (s *Service) forbidTable(ctx context.Context, ns, table string) error {
	s.Log.Info("Refused request: RoundTable not granted", "caller", callerName(ctx),
		"roundTable", ns+"/"+table, "reason", "the token is not granted this RoundTable")
	return fmt.Errorf("%w: RoundTable %s/%s is not granted to this token", ErrForbidden, ns, table)
}

// knightGranted reports whether the caller may reach the knight ns/name,
// resolving its RoundTable as Invoke does. A knight that cannot be resolved
// is not granted to a restricted caller.
func (s *Service) knightGranted(ctx context.Context, ns, name string) bool {
	_, ok := s.knightGrant(ctx, ns, name)
	return ok
}

// knightGrant is knightGranted that also returns the knight's resolved
// RoundTable (only for a restricted caller).
func (s *Service) knightGrant(ctx context.Context, ns, name string) (string, bool) {
	if !restricted(ctx) {
		return "", true
	}
	table, err := s.Resolver.KnightTable(ctx, ns, name)
	return table, err == nil && s.tableGranted(ctx, ns, table)
}

// checkKnight returns a not-found refusal when the caller may not reach the
// knight ns/name, and fills the request's table for a restricted caller.
func (s *Service) checkKnight(ctx context.Context, ns, name string) error {
	if table, ok := s.knightGrant(ctx, ns, name); ok {
		if table != "" {
			setRequestTable(ctx, table)
		}
		return nil
	}
	return s.refuse(ctx, fmt.Sprintf("knight %s/%s", ns, name), "knight's RoundTable is not granted")
}

// chainTable is a Chain's RoundTable: spec.roundTableRef ("" without one).
func chainTable(c *aiv1alpha1.Chain) string { return aiv1alpha1.RefName(c.Spec.RoundTableRef) }

// chainGranted reports whether the caller may reach a Chain (template or run
// copy): its spec.roundTableRef must be granted or, without one, every
// step's knight must be on a granted table.
func (s *Service) chainGranted(ctx context.Context, c *aiv1alpha1.Chain) bool {
	if !restricted(ctx) {
		return true
	}
	if t := chainTable(c); t != "" {
		return s.tableGranted(ctx, c.Namespace, t)
	}
	if len(c.Spec.Steps) == 0 {
		return false
	}
	for i := range c.Spec.Steps {
		k := c.Spec.Steps[i].KnightRef.Name
		if k == "" || !s.knightGranted(ctx, c.Namespace, k) {
			return false
		}
	}
	return true
}

// checkChain returns a not-found refusal when the caller may not reach c.
func (s *Service) checkChain(ctx context.Context, kind string, c *aiv1alpha1.Chain) error {
	if s.chainGranted(ctx, c) {
		return nil
	}
	return s.refuse(ctx, fmt.Sprintf("%s %s/%s", kind, c.Namespace, c.Name), "chain's RoundTable is not granted")
}

// missionGranted reports whether the caller may reach a Mission: its
// spec.roundTableRef must be granted.
func (s *Service) missionGranted(ctx context.Context, m *aiv1alpha1.Mission) bool {
	return s.tableGranted(ctx, m.Namespace, aiv1alpha1.RefName(m.Spec.RoundTableRef))
}

// taskGranted reports whether the caller may reach a task: the RoundTable
// recorded on it, else its knight's RoundTable.
func (s *Service) taskGranted(ctx context.Context, rec *TaskRecord) bool {
	if !restricted(ctx) {
		return true
	}
	if rec.RoundTable != "" {
		return s.tableGranted(ctx, rec.Namespace, rec.RoundTable)
	}
	return rec.Knight != "" && rec.Namespace != "" && s.knightGranted(ctx, rec.Namespace, rec.Knight)
}

// scheduleGrant decides whether the restricted caller of ctx may reach a
// schedule with spec in ns, and returns the table to record for the request.
//
// The controller runs a schedule on its target's table (the target chain's
// roundTableRef, else the knight's table) before the Trigger's own
// roundTableRef, so the caller needs both: the target must be granted and so
// must spec.roundTableRef when set. A mission target runs on spec.roundTableRef,
// which it must therefore name. A chain target without a roundTableRef is
// granted when every step's knight is (chainGranted). r reads the target Chain.
func (s *Service) scheduleGrant(ctx context.Context, r client.Reader, ns string, spec *aiv1alpha1.TriggerSpec) (string, bool) {
	if !restricted(ctx) {
		return "", true
	}
	own := aiv1alpha1.RefName(spec.RoundTableRef)
	if own != "" && !s.tableGranted(ctx, ns, own) {
		return own, false
	}
	switch target := spec.Target; {
	case target.Knight != nil:
		table, ok := s.knightGrant(ctx, ns, target.Knight.Name)
		return table, ok
	case target.ChainRef != nil && target.ChainRef.Name != "" && r != nil:
		c := &aiv1alpha1.Chain{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: target.ChainRef.Name}, c); err != nil {
			return own, false
		}
		if t := chainTable(c); t != "" {
			return t, s.chainGranted(ctx, c)
		}
		return own, s.chainGranted(ctx, c)
	case target.Mission != nil:
		// The mission runs on roundTableRef, but it may also name knights, a
		// planner and chains: like StartMission, each must be granted.
		return own, own != "" && s.missionTargetRefsGranted(ctx, r, ns, target.Mission)
	}
	return own, false
}

// missionTargetRefsGranted reports whether every knight, planner knight and
// chain a mission target names is granted (the check checkMissionRefs makes
// for StartMission). A chain that cannot be read is not granted.
func (s *Service) missionTargetRefsGranted(ctx context.Context, r client.Reader, ns string, m *aiv1alpha1.TriggerMissionTarget) bool {
	knights := slices.Clone(m.Knights)
	if m.Planner != nil && m.Planner.Knight != "" {
		knights = append(knights, m.Planner.Knight)
	}
	for _, k := range knights {
		if !s.knightGranted(ctx, ns, k) {
			return false
		}
	}
	for _, ref := range m.Chains {
		if r == nil {
			return false
		}
		c := &aiv1alpha1.Chain{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, c); err != nil || !s.chainGranted(ctx, c) {
			return false
		}
	}
	return true
}

// authorizeSchedule refuses (404) a schedule whose table the restricted
// caller may not reach, and fills the request's table.
func (s *Service) authorizeSchedule(ctx context.Context, r client.Reader, t *aiv1alpha1.Trigger) error {
	table, ok := s.scheduleGrant(ctx, r, t.Namespace, &t.Spec)
	if !ok {
		return s.refuse(ctx, fmt.Sprintf("schedule %s/%s", t.Namespace, t.Name), "schedule's RoundTable is not granted")
	}
	if table != "" {
		setRequestTable(ctx, table)
	}
	return nil
}

// authorizeScheduleSpec refuses (403) a create or replace whose target is
// not granted: the request names the target itself.
func (s *Service) authorizeScheduleSpec(ctx context.Context, ns string, spec *aiv1alpha1.TriggerSpec) error {
	table, ok := s.scheduleGrant(ctx, s.Schedules, ns, spec)
	if !ok {
		s.Log.Info("Refused request: RoundTable not granted", "caller", callerName(ctx),
			"namespace", ns, "reason", "the schedule's target is not on a granted RoundTable")
		return fmt.Errorf("%w: the schedule's target is not on a RoundTable granted to this token", ErrForbidden)
	}
	if table != "" {
		setRequestTable(ctx, table)
	}
	return nil
}

// deadLetterGranted reports whether the caller may reach a dead-letter
// record. Its key is <table>.<taskId> and both parts may contain dots, so the
// record is granted when any split at a dot names a granted table.
func (s *Service) deadLetterGranted(ctx context.Context, ns string, r DeadLetterRecord) bool {
	if !restricted(ctx) {
		return true
	}
	for i, ch := range r.Key {
		if ch == '.' && i > 0 && s.tableGranted(ctx, ns, r.Key[:i]) {
			return true
		}
	}
	return false
}

// checkRun is checkChain for a run copy, and fills the request's table.
func (s *Service) checkRun(ctx context.Context, c *aiv1alpha1.Chain) error {
	if err := s.checkChain(ctx, "run", c); err != nil {
		return err
	}
	setRequestTable(ctx, chainTable(c))
	return nil
}

// checkMission returns a not-found refusal when the caller may not reach m,
// and fills the request's table.
func (s *Service) checkMission(ctx context.Context, m *aiv1alpha1.Mission) error {
	if !s.missionGranted(ctx, m) {
		return s.refuse(ctx, fmt.Sprintf("mission %s/%s", m.Namespace, m.Name), "mission's RoundTable is not granted")
	}
	setRequestTable(ctx, aiv1alpha1.RefName(m.Spec.RoundTableRef))
	return nil
}

// checkMissionRefs refuses a restricted caller's mission that names a knight
// or chain it may not reach, so a mission on a granted table cannot pull in
// work from another one.
func (s *Service) checkMissionRefs(ctx context.Context, ns string, req StartMissionRequest) error {
	if !restricted(ctx) {
		return nil
	}
	knights := slices.Clone(req.Knights)
	if req.Planner != nil && req.Planner.Knight != "" {
		knights = append(knights, req.Planner.Knight)
	}
	for _, k := range knights {
		if err := s.checkKnight(ctx, ns, k); err != nil {
			return err
		}
	}
	for _, ref := range req.Chains {
		c := &aiv1alpha1.Chain{}
		if err := s.getObject(ctx, ns, ref.Name, "Chain", c); err != nil {
			return err
		}
		if err := s.checkChain(ctx, "chain", c); err != nil {
			return err
		}
	}
	return nil
}
