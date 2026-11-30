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

package controller

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	knightpkg "github.com/roundtable-k8s/roundtable/internal/knight"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// Thresholds of the episode events on the events stream (#1157).
const (
	// DefaultPickupHeldEventAfter is how long issue pickup holds a
	// repository's ready issues before pickup.held is published.
	DefaultPickupHeldEventAfter = time.Hour
	// DefaultKnightNotReadyEventAfter is how long a knight is not Ready
	// (Provisioning or Degraded; a suspended knight is not counted) before
	// knight.notready is published.
	DefaultKnightNotReadyEventAfter = 15 * time.Minute
)

// roundTableKind is the RoundTable kind (owner references, pickup.held).
const roundTableKind = "RoundTable"

// publishEvent publishes ev through p, best effort: a missing provider or
// subject prefix skips it and a failed publish is logged.
func publishEvent(ctx context.Context, p *natspkg.Provider, subject, msgID string, ev natspkg.TableEvent) bool {
	if p == nil {
		return false
	}
	log := logf.FromContext(ctx)
	cli, err := p.Client()
	if err != nil {
		log.Error(err, "Table event not published", "event", ev.Event)
		return false
	}
	if err := natspkg.PublishTableEvent(ctx, cli, subject, msgID, ev); err != nil {
		log.Error(err, "Table event not published", "event", ev.Event, "subject", subject)
		return false
	}
	return true
}

// pickupHold is one hold episode of a repository: since the first poll that
// held its ready issues, until a poll that does not.
type pickupHold struct {
	since     time.Time
	published bool
}

func pickupHoldKey(rt *aiv1alpha1.RoundTable, repo string) string {
	return rt.Namespace + "/" + rt.Name + "/" + repo
}

// trackHold records whether this poll held repo's ready issues behind a
// breaking PR (heldCount > 0) and publishes pickup.held once per episode,
// when the hold has lasted HeldEventAfter. A poll that holds nothing ends
// the episode. Episodes are kept in memory: an operator restart starts a new
// one (and so can publish again, after the threshold).
func (r *IssuePickupReconciler) trackHold(ctx context.Context, rt *aiv1alpha1.RoundTable, repo, held string, heldCount int, now time.Time) {
	key := pickupHoldKey(rt, repo)
	if heldCount == 0 || held == "" {
		r.holds.Delete(key)
		return
	}
	v, _ := r.holds.LoadOrStore(key, &pickupHold{since: now})
	h := v.(*pickupHold)
	after := r.HeldEventAfter
	if after <= 0 {
		after = DefaultPickupHeldEventAfter
	}
	if h.published || now.Sub(h.since) < after || rt.Spec.NATS.SubjectPrefix == "" {
		return
	}
	since := h.since.UTC()
	ev := natspkg.TableEvent{
		Event:     natspkg.EventPickupHeld,
		Kind:      roundTableKind,
		Namespace: rt.Namespace,
		Name:      rt.Name,
		Reason:    "BreakingPROpen",
		Message:   truncateRunes(fmt.Sprintf("%d ready issue(s) held, open breaking PR(s): %s", heldCount, held), maxEventMessageRunes),
		Table:     rt.Name,
		Repo:      repo,
		Since:     &since,
		Time:      now.UTC(),
	}
	msgID := "pickup-held-" + string(rt.UID) + "-" + repo + "-" + strconv.FormatInt(since.Unix(), 10)
	subject := natspkg.PickupHeldEventSubject(rt.Spec.NATS.SubjectPrefix, rt.Namespace, rt.Name)
	h.published = publishEvent(ctx, r.NATS, subject, msgID, ev)
}

// knightNotReadyAfter is the knight.notready threshold.
func (r *KnightReconciler) knightNotReadyAfter() time.Duration {
	if r.NotReadyEventAfter > 0 {
		return r.NotReadyEventAfter
	}
	return DefaultKnightNotReadyEventAfter
}

// checkNotReady publishes knight.notready once per not-Ready episode: the
// knight is Provisioning or Degraded (not Ready, not Suspended) and its
// Available condition has been False for the threshold. The episode is the
// condition's last transition time, which is also the message id, so a
// retry or another operator replica within the duplicate window does not
// publish it twice. It returns how long until the threshold is crossed (0
// when nothing is pending), so the caller can requeue for it.
func (r *KnightReconciler) checkNotReady(ctx context.Context, knight *aiv1alpha1.Knight) time.Duration {
	key := string(knight.UID)
	c := meta.FindStatusCondition(knight.Status.Conditions, aiv1alpha1.ConditionKnightAvailable)
	notReady := knight.Status.Phase == aiv1alpha1.KnightPhaseProvisioning ||
		knight.Status.Phase == aiv1alpha1.KnightPhaseDegraded
	if !notReady || c == nil || c.Status != "False" || !knight.DeletionTimestamp.IsZero() {
		r.notReadyPublished.Delete(key)
		return 0
	}
	since := c.LastTransitionTime.Time
	if v, ok := r.notReadyPublished.Load(key); ok && v.(time.Time).Equal(since) {
		return 0
	}
	// Nothing to publish to: no wait either.
	if r.NATS == nil {
		return 0
	}
	prefix := r.tablePrefix(ctx, knight)
	if prefix == "" {
		return 0
	}
	after := r.knightNotReadyAfter()
	if left := after - r.now().Sub(since); left > 0 {
		return min(left, after) // a transition in the future (clock skew) waits one threshold
	}
	sinceUTC := since.UTC()
	ev := natspkg.TableEvent{
		Event:     natspkg.EventKnightNotReady,
		Kind:      "Knight",
		Namespace: knight.Namespace,
		Name:      knight.Name,
		Phase:     string(knight.Status.Phase),
		Reason:    c.Reason,
		Message:   truncateRunes(c.Message, maxEventMessageRunes),
		Table:     knightpkg.KnightTable(knight),
		Since:     &sinceUTC,
		Time:      r.now().UTC(),
	}
	msgID := "knight-notready-" + key + "-" + strconv.FormatInt(sinceUTC.Unix(), 10)
	subject := natspkg.KnightNotReadyEventSubject(prefix, knight.Namespace, knight.Name)
	if publishEvent(ctx, r.NATS, subject, msgID, ev) {
		r.notReadyPublished.Store(key, since)
		return 0
	}
	return RequeueSlow
}

// tablePrefix is the subject prefix of the knight's RoundTable, or "" when
// the knight has no table or it cannot be read.
func (r *KnightReconciler) tablePrefix(ctx context.Context, knight *aiv1alpha1.Knight) string {
	table := knightpkg.KnightTable(knight)
	if table == "" {
		return ""
	}
	rt := &aiv1alpha1.RoundTable{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: knight.Namespace, Name: table}, rt); err != nil {
		return ""
	}
	return rt.Spec.NATS.SubjectPrefix
}
