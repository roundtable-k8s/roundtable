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
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	"github.com/roundtable-k8s/roundtable/internal/chainrun"
)

func pagingService(t *testing.T, n int, base time.Time) (*Service, *int) {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = aiv1alpha1.AddToScheme(scheme)
	objs := make([]client.Object, 0, n)
	for i := range n {
		c := templateChain(fmt.Sprintf("run-%04d", i), false)
		c.Labels[chainrun.LabelRunSource] = chainrun.SourceGateway
		// Ten runs share each second, to exercise the name tie-break.
		c.CreationTimestamp = metav1.NewTime(base.Add(time.Duration(i/10) * time.Second))
		objs = append(objs, c)
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	svc := NewService(&Resolver{Client: k8s}, nil, Options{Namespace: testNS}, logr.Discard())
	svc.Runs = k8s
	calls := new(int)
	svc.onRecord = func() { *calls++ }
	return svc, calls
}

func TestListRunsPaging(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	svc, calls := pagingService(t, 1000, base)

	// First page: records are built for the page (plus one probe), not the namespace.
	page, err := svc.ListRunsPage(t.Context(), RunFilter{Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Runs) != 50 || page.NextCursor == "" {
		t.Fatalf("page = %d runs, cursor %q", len(page.Runs), page.NextCursor)
	}
	if *calls != 51 {
		t.Errorf("record called %d times for a page of 50, want 51", *calls)
	}

	// Page through everything: each run exactly once, newest first.
	*calls = 0
	seen := map[string]bool{}
	var prev *RunRecord
	f := RunFilter{Limit: 200}
	for pages := 0; ; pages++ {
		p, err := svc.ListRunsPage(t.Context(), f)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range p.Runs {
			if seen[r.Run] {
				t.Fatalf("%s listed twice", r.Run)
			}
			seen[r.Run] = true
			if prev != nil && (r.CreatedAt.After(prev.CreatedAt) || (r.CreatedAt.Equal(prev.CreatedAt) && r.Run <= prev.Run)) {
				t.Fatalf("order broken: %s after %s", r.Run, prev.Run)
			}
			prev = r
		}
		if p.NextCursor == "" {
			if pages != 4 {
				t.Errorf("pages = %d, want 5", pages+1)
			}
			break
		}
		f.Cursor = p.NextCursor
	}
	if len(seen) != 1000 {
		t.Errorf("saw %d runs, want 1000", len(seen))
	}
	if *calls > 1000+5 {
		t.Errorf("record called %d times across 5 pages", *calls)
	}

	// A time range: seconds 10..19 (100 runs), in pages of 30.
	*calls = 0
	f = RunFilter{Limit: 30, Since: base.Add(10 * time.Second).Format(time.RFC3339),
		Until: base.Add(20 * time.Second).Format(time.RFC3339)}
	total := 0
	for {
		p, err := svc.ListRunsPage(t.Context(), f)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range p.Runs {
			if r.CreatedAt.Before(base.Add(10*time.Second)) || !r.CreatedAt.Before(base.Add(20*time.Second)) {
				t.Errorf("%s created %s is outside the range", r.Run, r.CreatedAt)
			}
		}
		total += len(p.Runs)
		if p.NextCursor == "" {
			break
		}
		f.Cursor = p.NextCursor
	}
	if total != 100 {
		t.Errorf("range returned %d runs, want 100", total)
	}
	if *calls > 104 {
		t.Errorf("record called %d times for a range of 100 runs", *calls)
	}
}

func TestListRunsPagingHTTP(t *testing.T) {
	t.Parallel()
	e := newRunEnv(t, Options{}, true)
	for _, q := range []string{"since=yesterday", "until=2026-01-01", "cursor=!!!", "cursor=aGVsbG8"} {
		resp, _ := e.do(t, http.MethodGet, "/v1/runs?source=all&"+q, testToken, nil)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", q, resp.StatusCode)
		}
	}
	// No new arguments: no nextCursor key.
	resp, out := e.do(t, http.MethodGet, "/v1/runs?source=all", testToken, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if _, ok := out["nextCursor"]; ok {
		t.Errorf("unexpected nextCursor: %v", out)
	}
}
