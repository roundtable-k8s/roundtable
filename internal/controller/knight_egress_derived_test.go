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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	missionpkg "github.com/roundtable-k8s/roundtable/internal/mission"
)

func derivedPeerReconciler(t *testing.T, objs ...client.Object) (*KnightReconciler, client.Client) {
	t.Helper()
	sch := k8sruntime.NewScheme()
	require.NoError(t, scheme.AddToScheme(sch))
	require.NoError(t, aiv1alpha1.AddToScheme(sch))
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(objs...).Build()
	return &KnightReconciler{Client: c, Scheme: sch, Recorder: record.NewFakeRecorder(100)}, c
}

func testService(ns, name string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": name}},
	}
}

func TestResolveDerivedPeers(t *testing.T) {
	// testEgressKnight lives in namespace "roundtable".
	r, _ := derivedPeerReconciler(t,
		testService("observability", "otel"),
		testService("roundtable", "collector"),
		testService("roundtable", "nats"),
	)
	cases := []struct {
		name, nats, otlp string
		peers            map[string]string
		warn             string
	}{
		{name: "svc.ns with Service", otlp: "http://otel.observability:4318",
			peers: map[string]string{"otel.observability": "observability"}},
		{name: "svc.ns without Service stays external", otlp: "http://otel.monitoring:4318"},
		{name: "two-label external host", otlp: "https://example.com:4317"},
		{name: "bare svc with Service", otlp: "collector:4317",
			peers: map[string]string{"collector": "roundtable"}},
		{name: "bare svc without Service", otlp: "http://otel:4317", warn: `OTLP endpoint host "otel"`},
		{name: "bare NATS svc with Service", nats: "nats://nats:4222",
			peers: map[string]string{"nats": "roundtable"}},
		{name: "bare NATS svc without Service", nats: "nats://queue:4222", warn: `NATS URL host "queue"`},
		{name: "full .svc.cluster.local form: no lookup, no warning",
			otlp: "http://otel-collector.observability.svc.cluster.local:4317"},
		{name: "full .svc form, NATS", nats: "nats://nats.database.svc:4222"},
		{name: "malformed .svc name", otlp: "http://a.b.c.svc:4317", warn: `OTLP endpoint host "a.b.c.svc"`},
		{name: "ip literal", otlp: "http://10.1.2.3:4317"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			k := testEgressKnight("")
			k.Spec.NATS.URL = c.nats
			peers, warnings, err := r.resolveDerivedPeers(context.Background(), k, c.otlp)
			require.NoError(t, err)
			if c.peers == nil {
				assert.Empty(t, peers)
			} else {
				assert.Equal(t, c.peers, peers)
			}
			if c.warn == "" {
				assert.Empty(t, warnings)
			} else {
				require.Len(t, warnings, 1)
				assert.Contains(t, warnings[0], c.warn)
			}
		})
	}
}

func TestRenderEgressShortDerivedPeers(t *testing.T) {
	k := testEgressKnight("")
	k.Spec.NATS.URL = "nats://nats:4222"
	s := missionpkg.DefaultNetPolSettings()
	allow := EgressAllowlist{
		OTLPEndpoint:   "http://otel.observability:4318",
		PeerNamespaces: map[string]string{"nats": "roundtable", "otel.observability": "observability"},
	}

	egress, _, _ := unstructured.NestedSlice(RenderCiliumEgressPolicy(k, allow, s).Object, "spec", "egress")
	nsOf := func(rule any) string {
		eps, _ := rule.(map[string]any)["toEndpoints"].([]any)
		if len(eps) == 0 {
			return ""
		}
		v, _ := eps[0].(map[string]any)["matchLabels"].(map[string]any)[ciliumNamespaceLabel].(string)
		return v
	}
	// DNS, NATS, OTLP, ...: both derived peers are in-cluster rules.
	assert.Equal(t, "roundtable", nsOf(egress[1]))
	assert.Equal(t, "observability", nsOf(egress[2]))
	for _, e := range egress {
		assert.NotContains(t, e.(map[string]any), "toFQDNs", "no FQDN rule for the short collector name: %v", e)
	}

	np := RenderEgressNetworkPolicy(k, allow, s)
	var namespaces []string
	for _, rule := range np.Spec.Egress {
		for _, to := range rule.To {
			if to.NamespaceSelector != nil {
				namespaces = append(namespaces, to.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"])
			}
		}
	}
	assert.Contains(t, namespaces, "roundtable")
	assert.Contains(t, namespaces, "observability")
	// The collector port is not opened to any destination.
	anyDest := np.Spec.Egress[len(np.Spec.Egress)-1]
	require.Empty(t, anyDest.To)
	assert.NotContains(t, npPorts(anyDest), int32(4318))

	// Without the lookup result, the same names stay external.
	allow.PeerNamespaces = nil
	egress, _, _ = unstructured.NestedSlice(RenderCiliumEgressPolicy(k, allow, s).Object, "spec", "egress")
	assert.Equal(t, []any{"all"}, egress[1].(map[string]any)["toEntities"])
	assert.Contains(t, egress[2].(map[string]any), "toFQDNs")
	np = RenderEgressNetworkPolicy(k, allow, s)
	assert.Contains(t, npPorts(np.Spec.Egress[len(np.Spec.Egress)-1]), int32(4318))
	assert.Equal(t, []networkingv1.NetworkPolicyPeer(nil), np.Spec.Egress[1].To)
}

func TestReconcileEgressReportsUnallowableDerivedPeer(t *testing.T) {
	k := testEgressKnight("")
	k.Spec.NATS.URL = "nats://queue:4222"
	r, c := derivedPeerReconciler(t, k)
	r.CiliumEnabled = true
	rec := r.Recorder.(*record.FakeRecorder)
	drain := func() []string {
		var out []string
		for len(rec.Events) > 0 {
			out = append(out, <-rec.Events)
		}
		return out
	}

	require.NoError(t, r.reconcileEgress(context.Background(), k))
	cond := meta.FindStatusCondition(k.Status.Conditions, aiv1alpha1.ConditionKnightEgressRestricted)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, aiv1alpha1.ReasonDerivedPeerNotInCluster, cond.Reason)
	assert.Contains(t, cond.Message, `NATS URL host "queue"`)
	var n int
	for _, e := range drain() {
		if strings.Contains(e, "Warning DerivedPeerNotInCluster") {
			n++
		}
	}
	assert.Equal(t, 1, n)

	// Unchanged: no repeated warning.
	require.NoError(t, r.reconcileEgress(context.Background(), k))
	for _, e := range drain() {
		assert.NotContains(t, e, "DerivedPeerNotInCluster")
	}

	// Once the Service exists the peer is in-cluster and the warning is gone.
	require.NoError(t, c.Create(context.Background(), testService("roundtable", "queue")))
	require.NoError(t, r.reconcileEgress(context.Background(), k))
	cond = meta.FindStatusCondition(k.Status.Conditions, aiv1alpha1.ConditionKnightEgressRestricted)
	require.NotNil(t, cond)
	assert.Equal(t, aiv1alpha1.ReasonFQDNPolicyApplied, cond.Reason)
	assert.NotContains(t, cond.Message, "queue")
	cnp := newCiliumEgressPolicy(k)
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(cnp), cnp))
	egress, _, _ := unstructured.NestedSlice(cnp.Object, "spec", "egress")
	nats := egress[1].(map[string]any)
	assert.NotContains(t, nats, "toEntities")
	sel := nats["toEndpoints"].([]any)[0].(map[string]any)["matchLabels"].(map[string]any)
	assert.Equal(t, "roundtable", sel[ciliumNamespaceLabel])

	// The full .svc form never warns.
	k.Spec.NATS.URL = egressTestNATSURL
	require.NoError(t, r.reconcileEgress(context.Background(), k))
	for _, e := range drain() {
		assert.NotContains(t, e, "DerivedPeerNotInCluster")
	}
}
