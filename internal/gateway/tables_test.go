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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	"github.com/roundtable-k8s/roundtable/internal/chainrun"
)

func writeTokenFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestTokenFileTables(t *testing.T) {
	t.Parallel()
	p := writeTokenFile(t, "plain-token-0123456789\n"+
		"dash dash-token-0123456789\n"+
		"desk desk-token-0123456789 tables=personal,other/home\n")
	a, err := NewTokenAuth(p, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/", nil)
	for tok, want := range map[string]*TableGrants{
		"plain-token-0123456789": nil,
		"dash-token-0123456789":  nil,
		"desk-token-0123456789":  {Tables: []string{"personal", "other/home"}},
	} {
		c, err := a.authenticate(req, tok)
		if err != nil {
			t.Fatalf("%s: %v", tok, err)
		}
		if (want == nil) != (c.Grants == nil) || (want != nil && !slices.Equal(want.Tables, c.Grants.Tables)) {
			t.Errorf("%s: grants = %+v, want %+v", tok, c.Grants, want)
		}
	}
	if c, _ := a.authenticate(req, "desk-token-0123456789"); c.Name != "desk" || c.Kind != CallerToken {
		t.Errorf("caller = %+v", c)
	}

	for name, content := range map[string]string{
		"unnamed restricted": "desk-token-0123456789 tables=personal\n",
		"empty tables":       "desk desk-token-0123456789 tables=\n",
		"bad table name":     "desk desk-token-0123456789 tables=Personal_Table\n",
		"bad namespace":      "desk desk-token-0123456789 tables=a/b/c\n",
		"empty entry":        "desk desk-token-0123456789 tables=personal,\n",
		"not tables=":        "desk desk-token-0123456789 roles=admin\n",
		"too many fields":    "desk desk-token-0123456789 tables=personal extra\n",
	} {
		if _, err := NewTokenAuth(writeTokenFile(t, content), time.Minute); err == nil {
			t.Errorf("%s: loaded, want an error", name)
		}
	}
}

// tableBus serves task records from memory.
type tableBus struct {
	Bus
	recs []*TaskRecord
}

func (b *tableBus) GetRecord(_ context.Context, id string) (*TaskRecord, error) {
	for _, r := range b.recs {
		if r.TaskID == id {
			cp := *r
			return &cp, nil
		}
	}
	return nil, ErrNotFound
}

func (b *tableBus) ListRecords(context.Context) ([]*TaskRecord, error) {
	out := make([]*TaskRecord, 0, len(b.recs))
	for _, r := range b.recs {
		cp := *r
		out = append(out, &cp)
	}
	return out, nil
}

func (b *tableBus) ListRecordsPage(ctx context.Context, q RecordQuery) ([]*TaskRecord, error) {
	recs, _ := b.ListRecords(ctx)
	slices.SortFunc(recs, func(a, c *TaskRecord) int {
		if n := c.CreatedAt.Compare(a.CreatedAt); n != 0 {
			return n
		}
		return strings.Compare(c.TaskID, a.TaskID)
	})
	var out []*TaskRecord
	for _, r := range recs {
		if (!q.Since.IsZero() && r.CreatedAt.Before(q.Since)) || (!q.Until.IsZero() && !r.CreatedAt.Before(q.Until)) ||
			(q.Match != nil && !q.Match(r)) {
			continue
		}
		if cmp := r.CreatedAt.Compare(q.AfterTime); q.HasAfter && (cmp > 0 || (cmp == 0 && r.TaskID >= q.AfterID)) {
			continue
		}
		out = append(out, r)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out, nil
}

func tableKnight(name, table string) *aiv1alpha1.Knight {
	k := knight(name, name, "", false)
	k.Labels[aiv1alpha1.LabelRoundTable] = table
	return k
}

func tableChain(name, table string, steps ...string) *aiv1alpha1.Chain {
	c := templateChain(name, true)
	c.Spec.RoundTableRef = aiv1alpha1.LocalRef(table)
	c.Spec.Steps = nil
	for _, k := range steps {
		c.Spec.Steps = append(c.Spec.Steps, aiv1alpha1.ChainStep{Name: "s-" + k,
			KnightRef: corev1.LocalObjectReference{Name: k}, Task: "do"})
	}
	return c
}

func gatewayRun(of *aiv1alpha1.Chain, name string) *aiv1alpha1.Chain {
	c := of.DeepCopy()
	c.Name = name
	c.Labels = map[string]string{chainrun.LabelRunSource: chainrun.SourceGateway}
	c.Annotations = map[string]string{annotationRunOf: of.Name}
	return c
}

func tableMission(name, table string) *aiv1alpha1.Mission {
	return &aiv1alpha1.Mission{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNS,
			Labels: map[string]string{aiv1alpha1.LabelCreatedBy: aiv1alpha1.CreatedByGateway}},
		Spec: aiv1alpha1.MissionSpec{Objective: "x", RoundTableRef: aiv1alpha1.LocalRef(table)},
	}
}

const deskToken = "desk-token-0123456789"

// newTableService is a gateway over two RoundTables: "personal" (knight
// home, chains home-chain and mixed-chain, mission home-m) and "dev" (knight
// operator, chain dev-chain, mission dev-m). mixed-chain has no
// roundTableRef, only steps on personal; split-chain has steps on both.
func newTableService(t *testing.T) *Service {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = aiv1alpha1.AddToScheme(scheme)
	mixed := tableChain("mixed-chain", "", "home")
	split := tableChain("split-chain", "", "home", "operator")
	homeChain := tableChain("home-chain", "personal", "home")
	devChain := tableChain("dev-chain", "dev", "operator")
	objs := []client.Object{
		&aiv1alpha1.RoundTable{ObjectMeta: metav1.ObjectMeta{Name: "personal", Namespace: testNS},
			Spec: aiv1alpha1.RoundTableSpec{NATS: aiv1alpha1.RoundTableNATS{SubjectPrefix: "rt-personal"}}},
		&aiv1alpha1.RoundTable{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: testNS},
			Spec: aiv1alpha1.RoundTableSpec{NATS: aiv1alpha1.RoundTableNATS{SubjectPrefix: prefix}}},
		tableKnight("home", "personal"),
		tableKnight("operator", "dev"),
		homeChain, devChain, mixed, split,
		gatewayRun(homeChain, "home-chain-gw-1"),
		gatewayRun(devChain, "dev-chain-gw-1"),
		tableMission("home-m", "personal"),
		tableMission("dev-m", "dev"),
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&aiv1alpha1.Chain{}, &aiv1alpha1.Mission{}).Build()
	now := time.Now()
	bus := &tableBus{recs: []*TaskRecord{
		{TaskID: "task-home", Knight: "home", Namespace: testNS, RoundTable: "personal", Status: TaskSucceeded, Output: "ok", CreatedAt: now},
		{TaskID: "task-dev", Knight: "operator", Namespace: testNS, RoundTable: "dev", Status: TaskSucceeded, Output: "ok", CreatedAt: now},
		// No table recorded: the knight's table counts.
		{TaskID: "task-home-old", Knight: "home", Namespace: testNS, Status: TaskSucceeded, Output: "ok", CreatedAt: now},
		{TaskID: "task-dev-old", Knight: "operator", Namespace: testNS, Status: TaskSucceeded, Output: "ok", CreatedAt: now},
	}}
	svc := NewService(&Resolver{Client: k8s}, bus, Options{Namespace: testNS, MaxTimeout: time.Minute}, logr.Discard())
	svc.Runs, svc.Missions, svc.Knights, svc.Schedules = k8s, k8s, k8s, k8s
	return svc
}

func deskCtx() context.Context {
	return WithCaller(context.Background(), Caller{Kind: CallerToken, Name: "desk",
		Grants: &TableGrants{Tables: []string{"personal"}}})
}

var errAdmitted = errors.New("admitted")

func TestTableGrantsMatrix(t *testing.T) {
	t.Parallel()
	svc := newTableService(t)
	desk := deskCtx()
	open := WithCaller(context.Background(), Caller{Kind: CallerToken, Name: "admin"})
	admit := InvokeRequest{Task: "hi", Admit: func() error { return errAdmitted }}

	// Invoke: Admit runs after the grant check, so reaching it means allowed.
	if _, err := svc.Invoke(desk, "home", admit); !errors.Is(err, errAdmitted) {
		t.Errorf("invoke home: %v, want admitted", err)
	}
	if _, err := svc.Invoke(desk, "operator", admit); !errors.Is(err, ErrNotFound) {
		t.Errorf("invoke operator: %v, want not found", err)
	}
	if _, err := svc.Invoke(open, "operator", admit); !errors.Is(err, errAdmitted) {
		t.Errorf("unrestricted invoke operator: %v, want admitted", err)
	}

	// Tasks.
	for id, ok := range map[string]bool{"task-home": true, "task-home-old": true, "task-dev": false, "task-dev-old": false} {
		_, err := svc.GetTask(desk, id)
		if ok != (err == nil) || (!ok && !errors.Is(err, ErrNotFound)) {
			t.Errorf("get %s: %v, want allowed=%v", id, err, ok)
		}
		if _, err := svc.GetTask(open, id); err != nil {
			t.Errorf("unrestricted get %s: %v", id, err)
		}
	}
	err := svc.FollowTask(desk, "task-dev", func(StreamEvent) error { return nil })
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("follow task-dev: %v", err)
	}

	// Chains and runs.
	if _, err := svc.RunChain(desk, "home-chain", RunChainRequest{}); err != nil {
		t.Errorf("run home-chain: %v", err)
	}
	if _, err := svc.RunChain(desk, "mixed-chain", RunChainRequest{}); err != nil {
		t.Errorf("run mixed-chain: %v", err)
	}
	for _, c := range []string{"dev-chain", "split-chain"} {
		if _, err := svc.RunChain(desk, c, RunChainRequest{}); !errors.Is(err, ErrNotFound) {
			t.Errorf("run %s: %v, want not found", c, err)
		}
	}
	if _, err := svc.GetRun(desk, testNS, "home-chain-gw-1", nil); err != nil {
		t.Errorf("get home run: %v", err)
	}
	if _, err := svc.GetRun(desk, testNS, "dev-chain-gw-1", nil); !errors.Is(err, ErrNotFound) {
		t.Errorf("get dev run: %v", err)
	}
	if _, err := svc.CancelRun(desk, testNS, "dev-chain-gw-1", "x"); !errors.Is(err, ErrNotFound) {
		t.Errorf("cancel dev run: %v", err)
	}
	if _, err := svc.RerunRun(desk, testNS, "dev-chain-gw-1", RerunRunRequest{}); !errors.Is(err, ErrNotFound) {
		t.Errorf("rerun dev run: %v", err)
	}
	if err := svc.FollowRun(desk, testNS, "dev-chain-gw-1", func(StreamEvent) error { return nil }); !errors.Is(err, ErrNotFound) {
		t.Errorf("follow dev run: %v", err)
	}

	// Missions: a request naming an ungranted table is 403, an object 404.
	start := StartMissionRequest{Objective: "x", RoundTable: "dev", CostBudgetUSD: 1,
		Chains: []MissionChainRequest{{Name: "home-chain"}}}
	if _, err := svc.StartMission(desk, start); !errors.Is(err, ErrForbidden) {
		t.Errorf("start mission on dev: %v, want forbidden", err)
	}
	start.RoundTable = "personal"
	if _, err := svc.StartMission(desk, start); err != nil {
		t.Errorf("start mission on personal: %v", err)
	}
	start.Chains = []MissionChainRequest{{Name: "dev-chain"}}
	if _, err := svc.StartMission(desk, start); !errors.Is(err, ErrNotFound) {
		t.Errorf("start mission on personal with dev-chain: %v, want not found", err)
	}
	start.Chains, start.Knights = []MissionChainRequest{{Name: "home-chain"}}, []string{"operator"}
	if _, err := svc.StartMission(desk, start); !errors.Is(err, ErrNotFound) {
		t.Errorf("start mission on personal with knight operator: %v, want not found", err)
	}
	if _, err := svc.GetMission(desk, testNS, "home-m", nil); err != nil {
		t.Errorf("get home-m: %v", err)
	}
	if _, err := svc.GetMission(desk, testNS, "dev-m", nil); !errors.Is(err, ErrNotFound) {
		t.Errorf("get dev-m: %v", err)
	}
	if err := svc.DeleteMission(desk, testNS, "dev-m"); !errors.Is(err, ErrNotFound) {
		t.Errorf("delete dev-m: %v", err)
	}

	// Snapshots.
	if _, err := svc.ListSnapshots(desk, testNS, "home"); err != nil {
		t.Errorf("snapshots home: %v", err)
	}
	if _, err := svc.ListSnapshots(desk, testNS, "operator"); !errors.Is(err, ErrNotFound) {
		t.Errorf("snapshots operator: %v", err)
	}
	if _, err := svc.SnapshotKnight(desk, testNS, "operator", nil); !errors.Is(err, ErrNotFound) {
		t.Errorf("snapshot operator: %v", err)
	}
}

func TestTableGrantsLists(t *testing.T) {
	t.Parallel()
	svc := newTableService(t)
	desk := deskCtx()
	open := context.Background()

	knights := func(ctx context.Context) []string {
		ks, err := svc.ListKnights(ctx, "", false)
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(ks))
		for _, k := range ks {
			out = append(out, k.Name)
		}
		return out
	}
	tasks := func(ctx context.Context) []string {
		recs, err := svc.ListTasks(ctx, TaskFilter{})
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(recs))
		for _, r := range recs {
			out = append(out, r.TaskID)
		}
		slices.Sort(out)
		return out
	}
	chains := func(ctx context.Context) []string {
		cs, err := svc.ListChains(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(cs))
		for _, c := range cs {
			out = append(out, c.Name)
		}
		return out
	}
	runs := func(ctx context.Context) []string {
		rs, err := svc.ListRuns(ctx, RunFilter{Source: sourceAll})
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(rs))
		for _, r := range rs {
			out = append(out, r.Run)
		}
		slices.Sort(out)
		return out
	}
	missions := func(ctx context.Context) []string {
		ms, err := svc.ListMissions(ctx, MissionFilter{})
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(ms))
		for _, m := range ms {
			out = append(out, m.Name)
		}
		slices.Sort(out)
		return out
	}
	for _, c := range []struct {
		name       string
		list       func(context.Context) []string
		desk, open []string
	}{
		{"knights", knights, []string{"home"}, []string{"home", "operator"}},
		{"tasks", tasks, []string{"task-home", "task-home-old"}, []string{"task-dev", "task-dev-old", "task-home", "task-home-old"}},
		{"chains", chains, []string{"home-chain", "mixed-chain"}, []string{"dev-chain", "home-chain", "mixed-chain", "split-chain"}},
		{"runs", runs, []string{"home-chain-gw-1"}, []string{"dev-chain-gw-1", "home-chain-gw-1"}},
		{"missions", missions, []string{"home-m"}, []string{"dev-m", "home-m"}},
	} {
		if got := c.list(desk); !slices.Equal(got, c.desk) {
			t.Errorf("%s (scoped) = %v, want %v", c.name, got, c.desk)
		}
		if got := c.list(open); !slices.Equal(got, c.open) {
			t.Errorf("%s (unrestricted) = %v, want %v", c.name, got, c.open)
		}
	}
}

func TestTableGrantsNamespacedGrant(t *testing.T) {
	t.Parallel()
	svc := newTableService(t)
	for grant, want := range map[string]bool{
		testNS + "/personal": true,
		"personal":           true,
		"other/personal":     false,
	} {
		ctx := WithCaller(context.Background(), Caller{Kind: CallerToken, Name: "desk",
			Grants: &TableGrants{Tables: []string{grant}}})
		if got := svc.tableGranted(ctx, testNS, "personal"); got != want {
			t.Errorf("grant %q: granted = %v, want %v", grant, got, want)
		}
	}
}

func TestTableGrantsMCP(t *testing.T) {
	t.Parallel()
	svc := newTableService(t)
	auth, err := NewTokenAuth(writeTokenFile(t, "desk "+deskToken+" tables=personal\n"), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(Handler(svc, auth))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "v0"}, nil)
	cs, err := c.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint:   srv.URL + "/mcp",
		HTTPClient: &http.Client{Transport: deskBearer{http.DefaultTransport}},
		MaxRetries: -1,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cs.Close() }()

	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "list_knights", Arguments: map[string]any{}})
	if err != nil || res.IsError {
		t.Fatalf("list_knights: %v %+v", err, res)
	}
	b, _ := json.Marshal(res.StructuredContent)
	var sc struct {
		Knights []KnightInfo `json:"knights"`
	}
	_ = json.Unmarshal(b, &sc)
	if len(sc.Knights) != 1 || sc.Knights[0].Name != "home" {
		t.Errorf("list_knights = %s, want only home", b)
	}

	res, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "invoke_knight",
		Arguments: map[string]any{"knight": "operator", "task": "hi"}})
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError {
		t.Fatalf("invoke_knight operator: not refused: %+v", res)
	}
	if tc, ok := res.Content[0].(*mcp.TextContent); !ok || !strings.Contains(tc.Text, "not found") {
		t.Errorf("invoke_knight operator: %+v, want not found", res.Content[0])
	}
}

type deskBearer struct{ rt http.RoundTripper }

func (b deskBearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+deskToken)
	return b.rt.RoundTrip(r)
}

func TestListTasksPaging(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	bus := &tableBus{}
	for i := range 45 {
		bus.recs = append(bus.recs, &TaskRecord{TaskID: fmt.Sprintf("t%02d", i), Knight: "k",
			CreatedAt: base.Add(time.Duration(i/3) * time.Minute)})
	}
	svc := NewService(&Resolver{}, bus, Options{}, logr.Discard())
	f := TaskFilter{Limit: 10, Since: base.Add(2 * time.Minute).Format(time.RFC3339),
		Until: base.Add(12 * time.Minute).Format(time.RFC3339)}
	seen := map[string]bool{}
	for pages := 0; ; pages++ {
		p, err := svc.ListTasksPage(t.Context(), f)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range p.Tasks {
			if seen[r.TaskID] {
				t.Fatalf("%s listed twice", r.TaskID)
			}
			seen[r.TaskID] = true
		}
		if p.NextCursor == "" {
			break
		}
		if pages > 10 {
			t.Fatal("too many pages")
		}
		f.Cursor = p.NextCursor
	}
	if len(seen) != 30 {
		t.Errorf("saw %d tasks, want 30", len(seen))
	}
	for _, f := range []TaskFilter{{Since: "yesterday"}, {Until: "x"}, {Cursor: "!!!"}} {
		if _, err := svc.ListTasksPage(t.Context(), f); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: err = %v, want ErrInvalid", f, err)
		}
	}
}
