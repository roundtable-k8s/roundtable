package controller

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
	"github.com/roundtable-k8s/roundtable/pkg/usage"
)

type fakeUsage struct {
	mu   sync.Mutex
	recs map[string]*usage.Record
	err  error
}

func newFakeUsage() *fakeUsage { return &fakeUsage{recs: map[string]*usage.Record{}} }

func (f *fakeUsage) PutIfAbsent(_ context.Context, rec *usage.Record) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return false, f.err
	}
	if _, ok := f.recs[rec.TaskID]; ok {
		return false, nil
	}
	c := *rec
	f.recs[rec.TaskID] = &c
	return true, nil
}

func (f *fakeUsage) Keys(context.Context) ([]string, error) {
	k := make([]string, 0, len(f.recs))
	for id := range f.recs {
		k = append(k, id)
	}
	sort.Strings(k)
	return k, nil
}

func (f *fakeUsage) sum() (cost float64, tok usage.Tokens) {
	for _, r := range f.recs {
		cost += r.CostUSD
		tok.Input += r.Tokens.Input
		tok.Output += r.Tokens.Output
	}
	return
}

// A run copy with a retry, a fallback knight, a loop round and split items:
// one record per task result, the sum matches the status, a second accounting
// of the same results adds nothing, and invoke- tasks are never written.
func TestChainStepUsageRecords(t *testing.T) {
	fu := newFakeUsage()
	r := &ChainReconciler{Recorder: record.NewFakeRecorder(50), Usage: fu}
	chain := &aiv1alpha1.Chain{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pr-pipeline-roundtable-1172", Namespace: "ns",
			Annotations: map[string]string{aiv1alpha1.AnnotationRunTemplate: "pr-pipeline"},
		},
		Spec: aiv1alpha1.ChainSpec{RoundTableRef: aiv1alpha1.LocalRef("tbl")},
	}
	chain.Status.StepStatuses = []aiv1alpha1.ChainStepStatus{{Name: "impl", Knight: "kay"}, {Name: "fan"}}
	impl, fan := &chain.Status.StepStatuses[0], &chain.Status.StepStatuses[1]
	ctx := context.Background()
	res := func(id string, cost float64, in int64, errMsg string) *natspkg.TaskResult {
		return &natspkg.TaskResult{TaskID: id, Output: "x", Error: errMsg, Cost: cost, Model: "m1",
			Tokens: &natspkg.TokenUsage{Input: in, Output: in / 10}}
	}
	results := []struct {
		ss     *aiv1alpha1.ChainStepStatus
		knight string
		res    *natspkg.TaskResult
	}{
		{impl, "kay", res("chain-c-impl-1", 0.5, 100, "boom")},    // retry
		{impl, "kay", res("chain-c-impl-2", 0.25, 50, "")},        // retry succeeds
		{impl, "bors", res("chain-c-impl-3", 0.125, 40, "")},      // fallback knight
		{impl, "kay", res("chain-c-impl-loop-1", 0.0625, 10, "")}, // loop round
		{fan, "gawain", res("chain-c-fan-0", 1, 1000, "")},        // split items
		{fan, "gawain", res("chain-c-fan-1", 2, 2000, "")},
		{fan, "gawain", res("invoke-abc", 4, 5, "")},
	}
	for range 2 { // the second pass is a reconcile of the same results
		for _, x := range results {
			r.recordTaskUsage(ctx, chain, x.ss, x.knight, x.res.TaskID, x.res)
		}
	}
	if len(fu.recs) != 6 {
		t.Fatalf("want 6 records, got %d: %v", len(fu.recs), fu.recs)
	}
	if _, ok := fu.recs["invoke-abc"]; ok {
		t.Error("invoke- task written")
	}
	// The status counted the invoke- result and the replay as well, so check
	// the records against the six distinct results.
	cost, tok := fu.sum()
	if !near(cost, 3.9375) || tok.Input != 3200 {
		t.Errorf("sums: %v %+v", cost, tok)
	}
	rec := fu.recs["chain-c-impl-3"]
	if rec.Kind != usage.KindStep || rec.Chain != "pr-pipeline" || rec.Run != "pr-pipeline-roundtable-1172" ||
		rec.Step != "impl" || rec.Knight != "bors" || rec.Model != "m1" || rec.Table != "tbl" || rec.Status != "succeeded" {
		t.Errorf("record: %+v", rec)
	}
	if fu.recs["chain-c-impl-1"].Status != "failed" {
		t.Error("failed attempt not marked failed")
	}
}

// A chain run directly has its own name as chain and run; a failed write is
// counted and does not stop the accounting.
func TestChainStepUsageWriteFailure(t *testing.T) {
	fu := newFakeUsage()
	fu.err = errors.New("kv down")
	r := &ChainReconciler{Recorder: record.NewFakeRecorder(5), Usage: fu}
	chain := &aiv1alpha1.Chain{ObjectMeta: metav1.ObjectMeta{Name: "nightly"}}
	ss := &aiv1alpha1.ChainStepStatus{Name: "a"}
	r.recordTaskUsage(context.Background(), chain, ss, "kay", "chain-nightly-a-1", &natspkg.TaskResult{Output: "x", Cost: 0.5})
	if ss.CostUSD != "0.500000" {
		t.Errorf("status cost %q", ss.CostUSD)
	}
	fu.err = nil
	r.recordTaskUsage(context.Background(), chain, ss, "kay", "chain-nightly-a-2", &natspkg.TaskResult{Output: "x", Cost: 0.5})
	if rec := fu.recs["chain-nightly-a-2"]; rec == nil || rec.Chain != "nightly" || rec.Run != "nightly" {
		t.Errorf("record: %+v", rec)
	}
}

// Backfill writes one record per step and knight from the status, marked
// backfilled, once; chains that already have records are left alone.
func TestBackfillUsage(t *testing.T) {
	s := runtime.NewScheme()
	_ = aiv1alpha1.AddToScheme(s)
	mk := func(name, uid string) *aiv1alpha1.Chain {
		c := &aiv1alpha1.Chain{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
			Spec: aiv1alpha1.ChainSpec{RoundTableRef: aiv1alpha1.LocalRef("tbl")}}
		c.UID = k8stypes.UID("uid-" + uid)
		c.Status.StepStatuses = []aiv1alpha1.ChainStepStatus{{
			Name: "impl", Knight: "kay", CostUSD: "0.750000", Tokens: &aiv1alpha1.TokenTotals{Input: 150, Output: 15},
			KnightCosts: []aiv1alpha1.StepKnightCost{{Name: "kay", CostUSD: "0.500000"}, {Name: "bors", CostUSD: "0.250000"}},
		}}
		return c
	}
	old, covered := mk("old", "1"), mk("covered", "2")
	fu := newFakeUsage()
	_, _ = fu.PutIfAbsent(context.Background(), &usage.Record{TaskID: "chain-covered-impl-1"})
	r := &ChainReconciler{Usage: fu, Client: fake.NewClientBuilder().WithScheme(s).WithObjects(old, covered).Build()}
	for range 2 {
		if _, err := r.backfillUsage(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	var ids []string
	for id := range fu.recs {
		if strings.HasPrefix(id, "backfill/") {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if len(ids) != 2 || ids[0] != "backfill/uid-1/impl/bors" {
		t.Fatalf("ids %v", ids)
	}
	cost, tok := fu.sum()
	if !near(cost, 0.75) || tok.Input != 150 {
		t.Errorf("sums %v %+v", cost, tok)
	}
	if rec := fu.recs[ids[1]]; !rec.Backfilled || rec.Knight != "kay" || rec.Chain != "old" {
		t.Errorf("record %+v", rec)
	}
}

// A result applied while backfill runs (live record written, then status
// updated) must not be counted again by the backfill.
func TestBackfillUsageConcurrentLiveResult(t *testing.T) {
	s := runtime.NewScheme()
	_ = aiv1alpha1.AddToScheme(s)
	chain := &aiv1alpha1.Chain{ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: "ns", UID: "uid-1"},
		Spec: aiv1alpha1.ChainSpec{RoundTableRef: aiv1alpha1.LocalRef("tbl")}}
	fu := newFakeUsage()
	var c client.WithWatch
	applied := false
	c = fake.NewClientBuilder().WithScheme(s).WithObjects(chain).WithStatusSubresource(chain).
		WithInterceptorFuncs(interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, l client.ObjectList, o ...client.ListOption) error {
			if !applied {
				applied = true
				// The first live result lands just before the chains are listed.
				_, _ = fu.PutIfAbsent(ctx, &usage.Record{TaskID: "chain-run-impl-1", CostUSD: 0.5})
				var cur aiv1alpha1.Chain
				if err := cl.Get(ctx, client.ObjectKeyFromObject(chain), &cur); err != nil {
					return err
				}
				cur.Status.StepStatuses = []aiv1alpha1.ChainStepStatus{{Name: "impl", Knight: "kay", CostUSD: "0.500000",
					KnightCosts: []aiv1alpha1.StepKnightCost{{Name: "kay", CostUSD: "0.500000"}}}}
				if err := cl.Status().Update(ctx, &cur); err != nil {
					return err
				}
			}
			return cl.List(ctx, l, o...)
		}}).Build()
	r := &ChainReconciler{Usage: fu, Client: c}
	if _, err := r.backfillUsage(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cost, _ := fu.sum(); !near(cost, 0.5) {
		t.Errorf("usage sum %v, want 0.5 (the status cost)", cost)
	}
}
