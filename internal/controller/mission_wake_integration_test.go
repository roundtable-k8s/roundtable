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
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	missionpkg "github.com/roundtable-k8s/roundtable/internal/mission"
)

// A mission that recruits an existing knight scaled to zero (suspendPolicy
// auto) must not wait for it to be Ready: the knight only wakes once a task
// is queued, which happens after assembly (#1244).
var _ = Describe("Mission recruiting a knight scaled to zero", func() {
	const (
		namespace   = "default"
		missionName = "wake-mission"
		knightName  = "wake-knight"
		chainName   = "wake-chain"
		timeout     = 30 * time.Second
		interval    = 100 * time.Millisecond
	)

	It("assembles, runs its chain and succeeds", func() {
		missionNN := types.NamespacedName{Name: missionName, Namespace: namespace}
		knightNN := types.NamespacedName{Name: knightName, Namespace: namespace}
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &aiv1alpha1.Mission{ObjectMeta: metav1.ObjectMeta{Name: missionName, Namespace: namespace}})
			_ = k8sClient.Delete(ctx, &aiv1alpha1.Knight{ObjectMeta: metav1.ObjectMeta{Name: knightName, Namespace: namespace}})
			_ = k8sClient.Delete(ctx, &aiv1alpha1.Chain{ObjectMeta: metav1.ObjectMeta{Name: chainName, Namespace: namespace}})
		})

		Expect(k8sClient.Create(ctx, &aiv1alpha1.Knight{
			ObjectMeta: metav1.ObjectMeta{Name: knightName, Namespace: namespace},
			Spec: aiv1alpha1.KnightSpec{
				Domain: "general",
				Model:  "claude-sonnet-4",
				Skills: []string{"general"},
				NATS: aiv1alpha1.KnightNATS{
					URL:           "nats://nats.test:4222",
					Subjects:      []string{"test.tasks.general.>"},
					Stream:        "test_tasks",
					ResultsStream: "test_results",
				},
				Concurrency:        1,
				TaskTimeoutSeconds: 120,
				Lifecycle:          &aiv1alpha1.KnightLifecycle{SuspendPolicy: "auto"},
			},
		})).To(Succeed())
		// Asleep: scaled to zero, not Ready.
		Eventually(func() error {
			k := &aiv1alpha1.Knight{}
			if err := k8sClient.Get(ctx, knightNN, k); err != nil {
				return err
			}
			k.Status.Phase = aiv1alpha1.KnightPhaseSuspended
			k.Status.Ready = false
			return k8sClient.Status().Update(ctx, k)
		}, timeout, interval).Should(Succeed())

		Expect(k8sClient.Create(ctx, &aiv1alpha1.Chain{
			ObjectMeta: metav1.ObjectMeta{Name: chainName, Namespace: namespace},
			Spec: aiv1alpha1.ChainSpec{
				Steps: []aiv1alpha1.ChainStep{{
					Name:           "step1",
					KnightRef:      corev1.LocalObjectReference{Name: knightName},
					Task:           "Echo hello",
					TimeoutSeconds: 60,
				}},
				TimeoutSeconds: 300,
			},
		})).To(Succeed())

		Expect(k8sClient.Create(ctx, &aiv1alpha1.Mission{
			ObjectMeta: metav1.ObjectMeta{Name: missionName, Namespace: namespace},
			Spec: aiv1alpha1.MissionSpec{
				Objective:       "Recruit a sleeping knight",
				Knights:         []aiv1alpha1.MissionKnight{{Name: knightName}},
				Chains:          []aiv1alpha1.MissionChainRef{{Name: chainName, Phase: "Active"}},
				TTLSeconds:      3600,
				TimeoutSeconds:  540,
				RecruitExisting: true,
				RoundTableRef:   aiv1alpha1.LocalRef("test-rt"),
			},
		})).To(Succeed())

		r := &MissionReconciler{
			Client:      k8sClient,
			Scheme:      k8sClient.Scheme(),
			Recorder:    record.NewFakeRecorder(100),
			Assembler:   &missionpkg.KnightAssembler{Client: k8sClient, Scheme: k8sClient.Scheme()},
			Cleaner:     &missionpkg.Cleaner{Client: k8sClient},
			CostTracker: &missionpkg.CostTracker{Client: k8sClient},
			Briefer:     &missionpkg.Briefer{Client: k8sClient, Recorder: record.NewFakeRecorder(100)},
			Chains:      &missionpkg.ChainManager{Client: k8sClient, Scheme: k8sClient.Scheme()},
		}

		// Assembly passes with the knight still asleep; the mission goes
		// Active and its chain (whose step targets the knight, and whose
		// queued task wakes it) is created.
		reconcileMissionUntilChains(r, missionNN, chainName)

		m := &aiv1alpha1.Mission{}
		Expect(k8sClient.Get(ctx, missionNN, m)).To(Succeed())
		Expect(m.Status.AssemblyStartedAt).NotTo(BeNil())

		copyNN := types.NamespacedName{Name: fmt.Sprintf("mission-%s-%s", missionName, chainName), Namespace: namespace}
		mc := &aiv1alpha1.Chain{}
		Expect(k8sClient.Get(ctx, copyNN, mc)).To(Succeed())
		Expect(mc.Spec.Steps).To(HaveLen(1))
		Expect(mc.Spec.Steps[0].KnightRef.Name).To(Equal(knightName))

		// The step runs and the chain succeeds, so the mission succeeds.
		Eventually(func() error {
			c := &aiv1alpha1.Chain{}
			if err := k8sClient.Get(ctx, copyNN, c); err != nil {
				return err
			}
			now := metav1.Now()
			c.Status.Phase = aiv1alpha1.ChainPhaseSucceeded
			c.Status.CompletedAt = &now
			return k8sClient.Status().Update(ctx, c)
		}, timeout, interval).Should(Succeed())

		Eventually(func() aiv1alpha1.MissionPhase {
			_, _ = r.Reconcile(ctx, reconcile.Request{NamespacedName: missionNN})
			got := &aiv1alpha1.Mission{}
			_ = k8sClient.Get(ctx, missionNN, got)
			return got.Status.Phase
		}, timeout, interval).Should(Equal(aiv1alpha1.MissionPhaseSucceeded))
	})
})
