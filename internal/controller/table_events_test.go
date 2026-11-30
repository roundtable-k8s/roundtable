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
	"testing"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

func newTableEventsNATS() (*eventsFakeNATS, *natspkg.Provider) {
	nc := &eventsFakeNATS{fanoutFakeNATS: &fanoutFakeNATS{fakeNATSClient: newFakeNATSClient(), results: map[string]natspkg.TaskResult{}}}
	return nc, natspkg.NewProviderWithClient(nc, logr.Discard())
}

func eventsTable() *aiv1alpha1.RoundTable {
	rt := &aiv1alpha1.RoundTable{ObjectMeta: metav1.ObjectMeta{Name: "tbl", Namespace: "ns", UID: "rt-uid"}}
	rt.Spec.NATS.SubjectPrefix = "evt"
	return rt
}

// A hold publishes pickup.held once when it crosses the threshold, not
// before and not on later polls; a poll without a hold ends the episode and
// the next hold publishes again after the threshold.
func TestPickupHeldPublishesOncePerEpisode(t *testing.T) {
	nc, p := newTableEventsNATS()
	r := &IssuePickupReconciler{NATS: p, HeldEventAfter: time.Hour}
	rt := eventsTable()
	ctx := context.Background()
	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)

	r.trackHold(ctx, rt, "o/r", "#5", 2, t0)
	r.trackHold(ctx, rt, "o/r", "#5", 2, t0.Add(30*time.Minute))
	if n := len(nc.recorded()); n != 0 {
		t.Fatalf("events before threshold = %d, want 0", n)
	}
	r.trackHold(ctx, rt, "o/r", "#5", 2, t0.Add(61*time.Minute))
	r.trackHold(ctx, rt, "o/r", "#5", 2, t0.Add(90*time.Minute))
	got := nc.recorded()
	if len(got) != 1 {
		t.Fatalf("events = %d, want 1", len(got))
	}
	e := got[0]
	if e.subject != "evt.events.pickup.held.ns.tbl" || e.ev.Event != natspkg.EventPickupHeld ||
		e.ev.Repo != "o/r" || e.ev.Since == nil || !e.ev.Since.Equal(t0) || e.ev.Kind != "RoundTable" {
		t.Fatalf("event = %s %+v", e.subject, e.ev)
	}
	if e.msgID == "" {
		t.Fatal("no message id")
	}

	// Another repo and an unheld poll publish nothing.
	r.trackHold(ctx, rt, "o/other", "", 0, t0.Add(2*time.Hour))
	r.trackHold(ctx, rt, "o/r", "", 0, t0.Add(2*time.Hour))
	r.trackHold(ctx, rt, "o/r", "#6", 1, t0.Add(2*time.Hour+time.Minute))
	if n := len(nc.recorded()); n != 1 {
		t.Fatalf("events after hold ended = %d, want 1", n)
	}
	r.trackHold(ctx, rt, "o/r", "#6", 1, t0.Add(3*time.Hour+2*time.Minute))
	if n := len(nc.recorded()); n != 2 {
		t.Fatalf("events after second episode = %d, want 2", n)
	}
}

func newNotReadyReconciler(t *testing.T, p *natspkg.Provider, now *time.Time) *KnightReconciler {
	t.Helper()
	s := k8sruntime.NewScheme()
	if err := aiv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return &KnightReconciler{
		Client:             fake.NewClientBuilder().WithScheme(s).WithObjects(eventsTable()).Build(),
		Scheme:             s,
		NATS:               p,
		NotReadyEventAfter: 15 * time.Minute,
		Now:                func() time.Time { return *now },
	}
}

func notReadyKnight(phase aiv1alpha1.KnightPhase, since time.Time) *aiv1alpha1.Knight {
	k := &aiv1alpha1.Knight{ObjectMeta: metav1.ObjectMeta{
		Name: "gawain", Namespace: "ns", UID: "k-uid",
		Labels: map[string]string{aiv1alpha1.LabelRoundTable: "tbl"},
	}}
	k.Status.Phase = phase
	status := metav1.ConditionFalse
	if phase == aiv1alpha1.KnightPhaseReady {
		status = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&k.Status.Conditions, metav1.Condition{
		Type: aiv1alpha1.ConditionKnightAvailable, Status: status,
		Reason: "Provisioning", Message: "being provisioned", LastTransitionTime: metav1.NewTime(since),
	})
	return k
}

func TestKnightNotReadyPublishesOncePerEpisode(t *testing.T) {
	nc, p := newTableEventsNATS()
	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	now := t0.Add(5 * time.Minute)
	r := newNotReadyReconciler(t, p, &now)
	ctx := context.Background()
	k := notReadyKnight(aiv1alpha1.KnightPhaseProvisioning, t0)

	if left := r.checkNotReady(ctx, k); left != 10*time.Minute {
		t.Fatalf("requeue before threshold = %v, want 10m", left)
	}
	now = t0.Add(16 * time.Minute)
	r.checkNotReady(ctx, k)
	now = t0.Add(20 * time.Minute)
	if left := r.checkNotReady(ctx, k); left != 0 {
		t.Fatalf("requeue after publish = %v, want 0", left)
	}
	got := nc.recorded()
	if len(got) != 1 {
		t.Fatalf("events = %d, want 1", len(got))
	}
	e := got[0]
	if e.subject != "evt.events.knight.notready.ns.gawain" || e.ev.Event != natspkg.EventKnightNotReady ||
		e.ev.Phase != string(aiv1alpha1.KnightPhaseProvisioning) || e.ev.Reason != "Provisioning" ||
		e.ev.Table != "tbl" || e.ev.Since == nil || !e.ev.Since.Equal(t0) {
		t.Fatalf("event = %s %+v", e.subject, e.ev)
	}

	// Ready ends the episode; a new not-Ready episode publishes again.
	ready := notReadyKnight(aiv1alpha1.KnightPhaseReady, now)
	ready.UID = k.UID
	r.checkNotReady(ctx, ready)
	t1 := now.Add(time.Minute)
	k2 := notReadyKnight(aiv1alpha1.KnightPhaseDegraded, t1)
	now = t1.Add(16 * time.Minute)
	r.checkNotReady(ctx, k2)
	if n := len(nc.recorded()); n != 2 {
		t.Fatalf("events after second episode = %d, want 2", n)
	}
}

// Ready and suspended knights never publish, however long ago they changed.
func TestKnightReadyOrSuspendedPublishesNothing(t *testing.T) {
	nc, p := newTableEventsNATS()
	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	now := t0.Add(48 * time.Hour)
	r := newNotReadyReconciler(t, p, &now)
	for _, phase := range []aiv1alpha1.KnightPhase{aiv1alpha1.KnightPhaseReady, aiv1alpha1.KnightPhaseSuspended} {
		if left := r.checkNotReady(context.Background(), notReadyKnight(phase, t0)); left != 0 {
			t.Errorf("%s: requeue = %v, want 0", phase, left)
		}
	}
	if n := len(nc.recorded()); n != 0 {
		t.Fatalf("events = %d, want 0", n)
	}
}

// Without a NATS provider there is nothing to publish, so no requeue; a
// transition time ahead of the clock waits at most one threshold.
func TestKnightNotReadyRequeueBounds(t *testing.T) {
	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	now := t0.Add(-1000 * time.Hour)
	r := newNotReadyReconciler(t, nil, &now)
	r.NATS = nil
	k := notReadyKnight(aiv1alpha1.KnightPhaseProvisioning, t0)
	if left := r.checkNotReady(context.Background(), k); left != 0 {
		t.Fatalf("requeue without NATS = %v, want 0", left)
	}
	_, p := newTableEventsNATS()
	r.NATS = p
	if left := r.checkNotReady(context.Background(), k); left != 15*time.Minute {
		t.Fatalf("requeue with future transition = %v, want 15m", left)
	}
}
