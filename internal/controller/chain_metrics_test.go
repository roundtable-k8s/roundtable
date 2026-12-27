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
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	"github.com/roundtable-k8s/roundtable/pkg/metrics"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

func stepDurationSamples(t *testing.T, table, chain, step, status string) (count uint64, sum float64) {
	t.Helper()
	obs, err := metrics.ChainStepDurationSeconds.GetMetricWithLabelValues(table, chain, step, status)
	if err != nil {
		t.Fatal(err)
	}
	var m dto.Metric
	if err := obs.(prometheus.Metric).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()
}

func runCounter(table, chain, status string) float64 {
	return testutil.ToFloat64(metrics.ChainRunsTotal.WithLabelValues(table, chain, status))
}

// A terminal run increments roundtable_chain_runs_total once, under the
// status of its outcome, and observes roundtable_chain_step_duration_seconds
// once per step that finished during the reconcile (#441).
func TestChainRunMetricsOnTerminalRun(t *testing.T) {
	ctx := context.Background()
	start := metav1.NewTime(time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC))
	done := func(d time.Duration) *metav1.Time { c := metav1.NewTime(start.Add(d)); return &c }

	cases := []struct {
		name       string
		steps      []aiv1alpha1.ChainStepStatus
		continueOn map[string]bool
		wantStatus string
		wantPhase  aiv1alpha1.ChainPhase
	}{
		{
			name: "succeeded",
			steps: []aiv1alpha1.ChainStepStatus{
				{Name: "plan", Phase: aiv1alpha1.ChainStepPhaseSucceeded, StartedAt: &start, CompletedAt: done(3 * time.Second)},
				{Name: "impl", Phase: aiv1alpha1.ChainStepPhaseSucceeded, StartedAt: &start, CompletedAt: done(10 * time.Second)},
			},
			wantStatus: "succeeded", wantPhase: aiv1alpha1.ChainPhaseSucceeded,
		},
		{
			name: "failed",
			steps: []aiv1alpha1.ChainStepStatus{
				{Name: "plan", Phase: aiv1alpha1.ChainStepPhaseSucceeded, StartedAt: &start, CompletedAt: done(3 * time.Second)},
				{Name: "impl", Phase: aiv1alpha1.ChainStepPhaseFailed, StartedAt: &start, CompletedAt: done(10 * time.Second)},
			},
			wantStatus: "failed", wantPhase: aiv1alpha1.ChainPhaseFailed,
		},
		{
			name: "partially_succeeded",
			steps: []aiv1alpha1.ChainStepStatus{
				{Name: "plan", Phase: aiv1alpha1.ChainStepPhaseSucceeded, StartedAt: &start, CompletedAt: done(3 * time.Second)},
				{Name: "impl", Phase: aiv1alpha1.ChainStepPhaseFailed, StartedAt: &start, CompletedAt: done(10 * time.Second)},
			},
			continueOn: map[string]bool{"impl": true},
			wantStatus: "partially_succeeded", wantPhase: aiv1alpha1.ChainPhasePartiallySucceeded,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			table, name := "tbl-metrics-"+tc.name, "chain-metrics-"+tc.name
			chain := &aiv1alpha1.Chain{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec:       aiv1alpha1.ChainSpec{RoundTableRef: aiv1alpha1.LocalRef(table)},
			}
			chain.Status.StepStatuses = tc.steps
			r := &ChainReconciler{Recorder: record.NewFakeRecorder(10)}

			// Steps start the reconcile running and finish during it.
			prev := map[string]aiv1alpha1.ChainStepPhase{}
			for _, ss := range tc.steps {
				prev[ss.Name] = aiv1alpha1.ChainStepPhaseRunning
			}
			specMap := map[string]*aiv1alpha1.ChainStep{}
			for n, c := range tc.continueOn {
				specMap[n] = &aiv1alpha1.ChainStep{Name: n, ContinueOnFailure: c}
			}

			before := runCounter(table, name, tc.wantStatus)
			r.observeFinishedSteps(ctx, chain, prev)
			r.completeRun(ctx, chain, specMap)

			if chain.Status.Phase != tc.wantPhase {
				t.Fatalf("phase = %q, want %q", chain.Status.Phase, tc.wantPhase)
			}
			if got := runCounter(table, name, tc.wantStatus) - before; got != 1 {
				t.Errorf("roundtable_chain_runs_total{status=%q} grew by %v, want 1", tc.wantStatus, got)
			}
			for _, other := range []string{"succeeded", "failed", "partially_succeeded"} {
				if other != tc.wantStatus && runCounter(table, name, other) != 0 {
					t.Errorf("status %q counter was incremented for a %s run", other, tc.name)
				}
			}
			for _, ss := range tc.steps {
				count, sum := stepDurationSamples(t, table, name, ss.Name, strings.ToLower(string(ss.Phase)))
				if count != 1 {
					t.Errorf("step %s duration observed %d times, want 1", ss.Name, count)
				}
				if want := ss.CompletedAt.Sub(ss.StartedAt.Time).Seconds(); sum != want {
					t.Errorf("step %s duration sum = %v, want %v", ss.Name, sum, want)
				}
			}
		})
	}
}

// A step that was already terminal before the reconcile, or has no start and
// completion time, adds no duration sample.
func TestObserveFinishedStepsSkipsRepeatsAndUntimedSteps(t *testing.T) {
	start := metav1.NewTime(time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC))
	end := metav1.NewTime(start.Add(5 * time.Second))
	chain := &aiv1alpha1.Chain{
		ObjectMeta: metav1.ObjectMeta{Name: "chain-metrics-skip", Namespace: "default"},
		Spec:       aiv1alpha1.ChainSpec{RoundTableRef: aiv1alpha1.LocalRef("tbl-metrics-skip")},
	}
	chain.Status.StepStatuses = []aiv1alpha1.ChainStepStatus{
		{Name: "old", Phase: aiv1alpha1.ChainStepPhaseSucceeded, StartedAt: &start, CompletedAt: &end},
		{Name: "untimed", Phase: aiv1alpha1.ChainStepPhaseSkipped},
	}
	r := &ChainReconciler{Recorder: record.NewFakeRecorder(10)}
	r.observeFinishedSteps(context.Background(), chain, map[string]aiv1alpha1.ChainStepPhase{
		"old":     aiv1alpha1.ChainStepPhaseSucceeded,
		"untimed": aiv1alpha1.ChainStepPhaseRunning,
	})
	if c, _ := stepDurationSamples(t, "tbl-metrics-skip", "chain-metrics-skip", "old", "succeeded"); c != 0 {
		t.Errorf("already-terminal step observed %d times", c)
	}
	if c, _ := stepDurationSamples(t, "tbl-metrics-skip", "chain-metrics-skip", "untimed", "skipped"); c != 0 {
		t.Errorf("untimed step observed %d times", c)
	}
}

// Run copies of one template count under the template's name; a Chain run
// directly keeps its own name (#1215).
func TestChainRunMetricsUseTemplateName(t *testing.T) {
	ctx := context.Background()
	start := metav1.NewTime(time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC))
	end := metav1.NewTime(start.Add(5 * time.Second))
	table := "tbl-metrics-template"
	r := &ChainReconciler{Recorder: record.NewFakeRecorder(10)}

	run := func(name, template string) {
		chain := &aiv1alpha1.Chain{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       aiv1alpha1.ChainSpec{RoundTableRef: aiv1alpha1.LocalRef(table)},
		}
		if template != "" {
			chain.Annotations = map[string]string{aiv1alpha1.AnnotationRunTemplate: template}
		}
		chain.Status.StepStatuses = []aiv1alpha1.ChainStepStatus{
			{Name: "plan", Phase: aiv1alpha1.ChainStepPhaseSucceeded, StartedAt: &start, CompletedAt: &end},
		}
		r.observeFinishedSteps(ctx, chain, map[string]aiv1alpha1.ChainStepPhase{"plan": aiv1alpha1.ChainStepPhaseRunning})
		r.completeRun(ctx, chain, nil)
	}
	run("pipe-tpl-1", "pipe-tpl")
	run("pipe-tpl-2", "pipe-tpl")
	run("direct-chain", "")

	if got := runCounter(table, "pipe-tpl", "succeeded"); got != 2 {
		t.Errorf("template runs = %v, want 2", got)
	}
	if got := runCounter(table, "direct-chain", "succeeded"); got != 1 {
		t.Errorf("direct run = %v, want 1", got)
	}
	for _, n := range []string{"pipe-tpl-1", "pipe-tpl-2"} {
		if got := runCounter(table, n, "succeeded"); got != 0 {
			t.Errorf("run copy name %q used as chain label (%v)", n, got)
		}
	}
	if c, _ := stepDurationSamples(t, table, "pipe-tpl", "plan", "succeeded"); c != 2 {
		t.Errorf("step duration samples under template = %d, want 2", c)
	}
	if c, _ := stepDurationSamples(t, table, "pipe-tpl-1", "plan", "succeeded"); c != 0 {
		t.Errorf("step duration recorded under run copy name")
	}
}

// A no-op run (no step executed) counts under the template's name for a run
// copy, on both the direct path and the deferred path a normal reconcile takes
// (#1215). The run copy's own name gets no series.
func TestNoOpRunMetricsUseTemplateName(t *testing.T) {
	table := "tbl-noop-metrics"
	noop := func(name string, annotations map[string]string) *aiv1alpha1.Chain {
		return &aiv1alpha1.Chain{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Annotations: annotations},
			Spec:       aiv1alpha1.ChainSpec{RoundTableRef: aiv1alpha1.LocalRef(table)},
			Status: aiv1alpha1.ChainStatus{StepStatuses: []aiv1alpha1.ChainStepStatus{
				{Name: "plan", Phase: aiv1alpha1.ChainStepPhaseSkipped},
			}},
		}
	}
	noopCounter := func(chain string) float64 {
		return testutil.ToFloat64(metrics.ChainNoOpRunsTotal.WithLabelValues(table, chain))
	}
	tpl := map[string]string{aiv1alpha1.AnnotationRunTemplate: "noop-tpl"}
	r := &ChainReconciler{Recorder: record.NewFakeRecorder(20)}

	// Direct path: no collector on the context, counted right away.
	direct := noop("noop-direct-1", tpl)
	r.warnNoStepsExecuted(context.Background(), direct)
	if got := noopCounter("noop-tpl"); got != 1 {
		t.Errorf("direct no-op run under template = %v, want 1", got)
	}
	if got := noopCounter("noop-direct-1"); got != 0 {
		t.Errorf("direct no-op run counted under run copy name (%v)", got)
	}

	// Deferred path: counted only once the status write moved the resourceVersion.
	deferred := noop("noop-deferred-1", tpl)
	deferred.ResourceVersion = "1"
	actx, pending := withPendingRunMetrics(context.Background())
	r.warnNoStepsExecuted(actx, deferred)
	pending.flushIfPersisted(actx, r, deferred, "1") // write not persisted
	if got := noopCounter("noop-tpl"); got != 1 {
		t.Fatalf("unpersisted no-op run was counted: template = %v, want 1", got)
	}
	deferred.ResourceVersion = "2"
	pending.flushIfPersisted(actx, r, deferred, "1")
	if got := noopCounter("noop-tpl"); got != 2 {
		t.Errorf("persisted no-op run under template = %v, want 2", got)
	}
	if got := noopCounter("noop-deferred-1"); got != 0 {
		t.Errorf("deferred no-op run counted under run copy name (%v)", got)
	}

	// A chain run directly keeps its own name.
	r.warnNoStepsExecuted(context.Background(), noop("noop-plain-1", nil))
	if got := noopCounter("noop-plain-1"); got != 1 {
		t.Errorf("direct chain no-op run = %v, want 1", got)
	}
}

// A transient provider failure is counted under the template's name for a run
// copy, for a plain step (applyStepResult) and for a loop body
// (deferLoopForProvider) (#1215).
func TestProviderRetryMetricsUseTemplateName(t *testing.T) {
	table := "tbl-retry-metrics"
	retryCounter := func(chain, step, reason string) float64 {
		return testutil.ToFloat64(metrics.ChainProviderRetriesTotal.WithLabelValues(table, chain, step, reason))
	}
	run := &aiv1alpha1.Chain{
		ObjectMeta: metav1.ObjectMeta{
			Name: "retry-run-1", Namespace: "default",
			Annotations: map[string]string{aiv1alpha1.AnnotationRunTemplate: "retry-tpl"},
		},
		Spec: aiv1alpha1.ChainSpec{RoundTableRef: aiv1alpha1.LocalRef(table)},
	}
	r := &ChainReconciler{Recorder: record.NewFakeRecorder(20), ProviderMaxRetries: 4}
	ctx := context.Background()

	// Plain step.
	res := &natspkg.TaskResult{Error: "connection reset", Transient: true, TransientReason: "network"}
	spec := &aiv1alpha1.ChainStep{Name: "build"}
	ss := &aiv1alpha1.ChainStepStatus{Name: "build"}
	r.applyStepResult(ctx, natsConfig{}, run, spec, ss, res)
	if ss.Phase != aiv1alpha1.ChainStepPhaseDeferred {
		t.Fatalf("plain step phase = %q, want deferred", ss.Phase)
	}
	if got := retryCounter("retry-tpl", "build", "network"); got != 1 {
		t.Errorf("plain step retry under template = %v, want 1", got)
	}
	if got := retryCounter("retry-run-1", "build", "network"); got != 0 {
		t.Errorf("plain step retry counted under run copy name (%v)", got)
	}

	// Loop body.
	loopRes := &natspkg.TaskResult{Error: "API Error: 529 Overloaded"}
	reason, ok := transientProviderReason(loopRes)
	if !ok {
		t.Fatal("529 result is not transient")
	}
	fix := &aiv1alpha1.ChainStep{Name: "fix"}
	fixSS := &aiv1alpha1.ChainStepStatus{Name: "fix"}
	bs := &aiv1alpha1.ChainLoopStepStatus{Name: "round", Phase: aiv1alpha1.ChainStepPhaseRunning, TaskID: "t"}
	if deferred, _ := r.deferLoopForProvider(ctx, run, fix, bs, fixSS, loopRes, loopRes.Error); !deferred {
		t.Fatal("loop body was not deferred")
	}
	if got := retryCounter("retry-tpl", "fix", reason); got != 1 {
		t.Errorf("loop body retry under template = %v, want 1", got)
	}
	if got := retryCounter("retry-run-1", "fix", reason); got != 0 {
		t.Errorf("loop body retry counted under run copy name (%v)", got)
	}
}
