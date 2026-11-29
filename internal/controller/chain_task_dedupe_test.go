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
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// streamFakeNATS is a tasks stream with a duplicate window (#1154): a
// publish whose message id it already stored is acked with the stored
// sequence and not stored again. failures makes the next publishes fail;
// a lost-ack failure stores the message and still returns an error, as
// when the ack does not come back.
type streamFakeNATS struct {
	*fakeNATSClient
	failures  []bool // per upcoming publish: true = ack lost (stored), false = not stored
	attempts  []string
	stored    map[string]uint64
	tasks     []natspkg.TaskPayload
	delivered uint64
	seq       uint64
}

func (f *streamFakeNATS) PublishJSONSeqCtx(_ context.Context, _ string, v any, opts ...natspkg.PublishOption) (uint64, error) {
	id := natspkg.MsgID(opts...)
	f.attempts = append(f.attempts, id)
	store := func() uint64 {
		if seq, ok := f.stored[id]; ok && id != "" {
			return seq
		}
		f.seq++
		f.stored[id] = f.seq
		f.tasks = append(f.tasks, v.(natspkg.TaskPayload))
		return f.seq
	}
	if len(f.failures) > 0 {
		lostAck := f.failures[0]
		f.failures = f.failures[1:]
		if lostAck {
			store()
		}
		return 0, errors.New("nats: timeout")
	}
	return store(), nil
}

func (f *streamFakeNATS) PublishJSONSeq(subject string, v any) (uint64, error) {
	return f.PublishJSONSeqCtx(context.Background(), subject, v)
}

func (f *streamFakeNATS) ConsumerDeliveredSeq(context.Context, string, string) (uint64, error) {
	return f.delivered, nil
}

func newStreamFakeReconciler(t *testing.T) (*ChainReconciler, *streamFakeNATS) {
	t.Helper()
	r, _ := newPhasesReconciler(t)
	nc := &streamFakeNATS{fakeNATSClient: newFakeNATSClient(), stored: map[string]uint64{}}
	r.NATS = natspkg.NewProviderWithClient(nc, logr.Discard())
	return r, nc
}

func TestDispatchTaskID(t *testing.T) {
	mint := func() string { return "new" }
	for name, tc := range map[string]struct {
		id   string
		seq  uint64
		want string
	}{
		"first attempt":          {want: "new"},
		"failed publish retried": {id: "old", want: "old"},
		"new attempt":            {id: "old", seq: 7, want: "new"},
	} {
		if got := dispatchTaskID(tc.id, tc.seq, mint); got != tc.want {
			t.Errorf("%s: dispatchTaskID(%q, %d) = %q, want %q", name, tc.id, tc.seq, got, tc.want)
		}
	}
}

// A step publish that fails three times (once after the stream stored it)
// and then succeeds leaves exactly one task, under one id; a later
// reconcile does not publish again.
func TestStepPublishRetriesYieldOneTask(t *testing.T) {
	r, nc := newStreamFakeReconciler(t)
	nc.failures = []bool{true, false, false}
	chain := phasesChain([]aiv1alpha1.ChainStep{{Name: "check", Task: "t"}}, pending("check"))

	for i := range 4 {
		// Clock-based ids would differ between these attempts.
		time.Sleep(2 * time.Millisecond)
		r.dispatchReadySteps(context.Background(), chain, newChainRun(phasesNATS, chain))
		if ss := stepStatus(t, chain, "check"); i < 3 && ss.Phase != aiv1alpha1.ChainStepPhasePending {
			t.Fatalf("after failed publish %d: phase %s, want Pending", i, ss.Phase)
		}
	}

	if len(nc.tasks) != 1 {
		t.Fatalf("stream holds %d tasks, want 1", len(nc.tasks))
	}
	ss := stepStatus(t, chain, "check")
	if ss.Phase != aiv1alpha1.ChainStepPhaseRunning || ss.TaskSeq != 1 || ss.TaskID != nc.tasks[0].TaskID {
		t.Fatalf("status = %+v, want Running with the stored task's id and seq 1", ss)
	}
	for i, id := range nc.attempts {
		if id != ss.TaskID {
			t.Fatalf("publish %d used message id %q, want the task id %q", i, id, ss.TaskID)
		}
	}

	r.dispatchReadySteps(context.Background(), chain, newChainRun(phasesNATS, chain))
	if len(nc.attempts) != 4 {
		t.Fatalf("reconcile after a successful publish published again (%d attempts)", len(nc.attempts))
	}
}

// A retry after the step ran (it has a stream sequence) is a new attempt
// with a new task id, so the duplicate window does not swallow it.
func TestStepRetryAfterRunGetsNewTaskID(t *testing.T) {
	r, nc := newStreamFakeReconciler(t)
	done := metav1.NewTime(time.Now().Add(-time.Hour))
	chain := phasesChain([]aiv1alpha1.ChainStep{{Name: "check", Task: "t"}},
		aiv1alpha1.ChainStepStatus{Name: "check", Phase: aiv1alpha1.ChainStepPhasePending, TaskID: "chain-phases-check.run-1-1", TaskSeq: 9, Retries: 1, CompletedAt: &done})

	r.dispatchReadySteps(context.Background(), chain, newChainRun(phasesNATS, chain))

	ss := stepStatus(t, chain, "check")
	if len(nc.tasks) != 1 || ss.TaskID == "chain-phases-check.run-1-1" || ss.Phase != aiv1alpha1.ChainStepPhaseRunning {
		t.Fatalf("retry: tasks %d, status %+v; want one task under a new id", len(nc.tasks), ss)
	}
}

func runningStep(seq uint64, startedAgo time.Duration) aiv1alpha1.ChainStepStatus {
	started := metav1.NewTime(time.Now().Add(-startedAgo))
	return aiv1alpha1.ChainStepStatus{
		Name: "check", Phase: aiv1alpha1.ChainStepPhaseRunning, TaskID: "chain-phases-check.run-1-1",
		TaskSeq: seq, StartedAt: &started, Knight: phasesKnight,
	}
}

// A step that gives up before its knight picked the task up removes the
// task from the queue; a delivered task is left to the knight.
func TestStepNotPickedUpWithdrawsTask(t *testing.T) {
	for name, tc := range map[string]struct {
		delivered   uint64
		wantDeleted []uint64
		wantPhase   aiv1alpha1.ChainStepPhase
	}{
		"undelivered": {delivered: 4, wantDeleted: []uint64{5}, wantPhase: aiv1alpha1.ChainStepPhaseFailed},
		"delivered":   {delivered: 5, wantPhase: aiv1alpha1.ChainStepPhaseRunning},
	} {
		t.Run(name, func(t *testing.T) {
			r, nc := newStreamFakeReconciler(t)
			nc.delivered = tc.delivered
			chain := phasesChain([]aiv1alpha1.ChainStep{{Name: "check", Task: "t"}}, runningStep(5, 2*defaultMaxQueueWait))
			run := newChainRun(phasesNATS, chain)

			r.collectStepResult(context.Background(), chain, run, &chain.Status.StepStatuses[0])

			if ss := chain.Status.StepStatuses[0]; ss.Phase != tc.wantPhase {
				t.Fatalf("phase = %s, want %s", ss.Phase, tc.wantPhase)
			}
			if !slices.Equal(nc.deletedSeqs, tc.wantDeleted) {
				t.Fatalf("deleted seqs = %v, want %v", nc.deletedSeqs, tc.wantDeleted)
			}
		})
	}
}

// A run that ends without results (cancel; chain timeout calls the same
// withdrawRunTasks) removes the undelivered tasks of its running steps,
// fan-out items and loop bodies, and leaves delivered ones.
func TestCancelWithdrawsUndeliveredTasks(t *testing.T) {
	r, nc := newStreamFakeReconciler(t)
	nc.delivered = 2
	running := aiv1alpha1.ChainStepPhaseRunning
	chain := phasesChain([]aiv1alpha1.ChainStep{
		{Name: "check", Task: "t"},
		{Name: "other", Task: "t"},
		{Name: "each", Task: "t", ForEach: &aiv1alpha1.ChainForEach{From: "x"}},
		{Name: "loop", Loop: &aiv1alpha1.ChainLoop{Steps: []aiv1alpha1.ChainLoopStep{
			{Name: "body", Task: "t", KnightRef: corev1.LocalObjectReference{Name: phasesKnight}},
		}}},
	},
		runningStep(3, time.Minute),
		aiv1alpha1.ChainStepStatus{Name: "other", Phase: running, TaskID: "x", TaskSeq: 2},
		aiv1alpha1.ChainStepStatus{Name: "each", Phase: running, FanOut: &aiv1alpha1.ChainFanOutStatus{Items: []aiv1alpha1.ChainItemStatus{
			{Index: 0, Phase: running, TaskID: "i0", TaskSeq: 1},
			{Index: 1, Phase: running, TaskID: "i1", TaskSeq: 4},
		}}},
		aiv1alpha1.ChainStepStatus{Name: "loop", Phase: running, Loop: &aiv1alpha1.ChainLoopStatus{Steps: []aiv1alpha1.ChainLoopStepStatus{
			{Name: "body", Phase: running, TaskID: "b", TaskSeq: 5},
		}}},
	)
	chain.Spec.RoundTableRef = &corev1.LocalObjectReference{Name: "phases-table"}
	rt := &aiv1alpha1.RoundTable{ObjectMeta: metav1.ObjectMeta{Name: "phases-table", Namespace: phasesNS}}
	rt.Spec.NATS.TasksStream = "pht_tasks"
	rt.Spec.NATS.SubjectPrefix = phasesPrefix
	r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).WithObjects(rt).Build()

	r.cancelRun(context.Background(), chain, "test")

	slices.Sort(nc.deletedSeqs)
	if !slices.Equal(nc.deletedSeqs, []uint64{3, 4, 5}) {
		t.Fatalf("deleted seqs = %v, want [3 4 5] (1 and 2 were delivered)", nc.deletedSeqs)
	}
}
