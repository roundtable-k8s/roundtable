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
	"sync"
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// eventsFakeNATS records the table events published through PublishJSONCtx.
type eventsFakeNATS struct {
	*fanoutFakeNATS
	emu    sync.Mutex
	events []recordedEvent
}

type recordedEvent struct {
	subject, msgID string
	ev             natspkg.TableEvent
}


func (f *eventsFakeNATS) PublishJSONCtx(_ context.Context, subject string, v any, opts ...natspkg.PublishOption) error {
	if ev, ok := v.(natspkg.TableEvent); ok {
		f.emu.Lock()
		f.events = append(f.events, recordedEvent{subject: subject, msgID: natspkg.MsgID(opts...), ev: ev})
		f.emu.Unlock()
		return nil
	}
	return f.fanoutFakeNATS.PublishJSONCtx(context.Background(), subject, v, opts...)
}

func (f *eventsFakeNATS) recorded() []recordedEvent {
	f.emu.Lock()
	defer f.emu.Unlock()
	return append([]recordedEvent(nil), f.events...)
}

// finishChain stores chain in a fake API server and runs finishRun on it.
func finishChain(t *testing.T, chain *aiv1alpha1.Chain) *eventsFakeNATS {
	t.Helper()
	r, base := newPhasesReconciler(t)
	nc := &eventsFakeNATS{fanoutFakeNATS: base}
	r.NATS = natspkg.NewProviderWithClient(nc, logr.Discard())
	chain.Spec.RoundTableRef = &corev1.LocalObjectReference{Name: phasesNATS.Table}
	r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).WithObjects(chain, phasesTable(), phasesKnightObj()).
		WithStatusSubresource(&aiv1alpha1.Chain{}).Build()
	run := newChainRun(phasesNATS, chain)
	if _, err := r.finishRun(context.Background(), chain, run); err != nil {
		t.Fatal(err)
	}
	// Later reconciles of the terminal chain publish nothing more.
	for range 2 {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(chain)}); err != nil {
			t.Fatalf("terminal reconcile: %v", err)
		}
	}
	return nc
}

func phasesKnightObj() *aiv1alpha1.Knight {
	return &aiv1alpha1.Knight{
		ObjectMeta: metav1.ObjectMeta{Name: phasesKnight, Namespace: phasesNS},
		Spec:       aiv1alpha1.KnightSpec{Domain: "ops", Model: "claude-sonnet-4"},
	}
}

func phasesTable() *aiv1alpha1.RoundTable {
	rt := &aiv1alpha1.RoundTable{ObjectMeta: metav1.ObjectMeta{Name: phasesNATS.Table, Namespace: phasesNS}}
	rt.Spec.NATS.SubjectPrefix = phasesPrefix
	rt.Spec.NATS.TasksStream = phasesNATS.TasksStream
	rt.Spec.NATS.ResultsStream = phasesNATS.ResultsStream
	return rt
}

// Cancelling a running chain ends it Failed and publishes one event.
func TestChainCancelPublishesOneEndedEvent(t *testing.T) {
	r, base := newPhasesReconciler(t)
	nc := &eventsFakeNATS{fanoutFakeNATS: base}
	r.NATS = natspkg.NewProviderWithClient(nc, logr.Discard())
	chain := phasesChain([]aiv1alpha1.ChainStep{{Name: "a", Task: "t"}}, pending("a"))
	chain.Spec.RoundTableRef = &corev1.LocalObjectReference{Name: phasesNATS.Table}
	chain.Annotations = map[string]string{aiv1alpha1.AnnotationChainCancel: "no longer needed"}
	r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).WithObjects(chain, phasesTable(), phasesKnightObj()).
		WithStatusSubresource(&aiv1alpha1.Chain{}).Build()
	if handled, _, err := r.handleCancel(context.Background(), chain); !handled || err != nil {
		t.Fatalf("handleCancel = %v, %v", handled, err)
	}
	got := nc.recorded()
	if len(got) != 1 || got[0].ev.Reason != aiv1alpha1.ReasonChainCancelled {
		t.Fatalf("events = %+v, want one Cancelled", got)
	}
}

func TestChainFailedPublishesOneEndedEvent(t *testing.T) {
	failed := aiv1alpha1.ChainStepStatus{Name: "check", Phase: aiv1alpha1.ChainStepPhaseFailed, Error: "boom"}
	chain := phasesChain([]aiv1alpha1.ChainStep{{Name: "check", Task: "t"}}, failed)
	chain.UID = "uid-1"
	chain.Labels = map[string]string{"app": "pickup"}

	nc := finishChain(t, chain)

	got := nc.recorded()
	if len(got) != 1 {
		t.Fatalf("events = %d, want 1: %+v", len(got), got)
	}
	e := got[0]
	if e.subject != phasesPrefix+".events.chain."+phasesNS+".phases.ended" {
		t.Errorf("subject = %q", e.subject)
	}
	if e.msgID != "chain-ended-uid-1-run-1" {
		t.Errorf("msgID = %q", e.msgID)
	}
	if e.ev.Event != natspkg.EventChainEnded || e.ev.Kind != "Chain" || e.ev.Name != "phases" ||
		e.ev.Namespace != phasesNS || e.ev.Phase != string(aiv1alpha1.ChainPhaseFailed) ||
		e.ev.Reason != aiv1alpha1.ReasonChainFailed || !strings.Contains(e.ev.Message, "boom") ||
		e.ev.RunID != "run-1" || e.ev.Labels["app"] != "pickup" || e.ev.Time.IsZero() {
		t.Errorf("event = %+v", e.ev)
	}
}

func TestChainPartiallySucceededPublishesEndedEvent(t *testing.T) {
	chain := phasesChain([]aiv1alpha1.ChainStep{{Name: "a", Task: "t", ContinueOnFailure: true}, {Name: "b", Task: "t"}},
		aiv1alpha1.ChainStepStatus{Name: "a", Phase: aiv1alpha1.ChainStepPhaseFailed},
		aiv1alpha1.ChainStepStatus{Name: "b", Phase: aiv1alpha1.ChainStepPhaseSucceeded})
	got := finishChain(t, chain).recorded()
	if len(got) != 1 || got[0].ev.Phase != string(aiv1alpha1.ChainPhasePartiallySucceeded) {
		t.Fatalf("events = %+v, want one PartiallySucceeded", got)
	}
}

func TestChainSucceededPublishesNoEvent(t *testing.T) {
	chain := phasesChain([]aiv1alpha1.ChainStep{{Name: "a", Task: "t"}},
		aiv1alpha1.ChainStepStatus{Name: "a", Phase: aiv1alpha1.ChainStepPhaseSucceeded})
	if got := finishChain(t, chain).recorded(); len(got) != 0 {
		t.Fatalf("events = %+v, want none", got)
	}
}

// A still-running chain (one step running) publishes nothing.
func TestRunningChainPublishesNoEvent(t *testing.T) {
	chain := phasesChain([]aiv1alpha1.ChainStep{{Name: "a", Task: "t"}},
		aiv1alpha1.ChainStepStatus{Name: "a", Phase: aiv1alpha1.ChainStepPhaseRunning, TaskID: "x"})
	if got := finishChain(t, chain).recorded(); len(got) != 0 {
		t.Fatalf("events = %+v, want none", got)
	}
}
