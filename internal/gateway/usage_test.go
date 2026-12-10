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
	"errors"
	"math"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/roundtable-k8s/roundtable/pkg/usage"
)

type fakeUsage []*usage.Record

func (f fakeUsage) UsageRecords(context.Context) ([]*usage.Record, error) { return f, nil }

func usageService(recs ...*usage.Record) *Service {
	svc := NewService(&Resolver{}, nil, Options{Namespace: testNS}, logr.Discard())
	svc.Usage = fakeUsage(recs)
	svc.now = func() time.Time { return time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC) }
	return svc
}

func at(day, hour, min int) time.Time { return time.Date(2026, 6, day, hour, min, 0, 0, time.UTC) }

func TestUsageSummary(t *testing.T) {
	t.Parallel()
	svc := usageService(
		&usage.Record{TaskID: "t1", Kind: usage.KindTask, Table: "p", Knight: "a", CostUSD: 1, Tokens: usage.Tokens{Input: 10}, CompletedAt: at(5, 10, 0), Turns: 2},
		// A retried step: two attempts, two records, one run.
		&usage.Record{TaskID: "s1", Kind: usage.KindStep, Table: "p", Knight: "a", Chain: "pipe", Run: "pipe-r1", CostUSD: 0.5, CompletedAt: at(5, 11, 0)},
		&usage.Record{TaskID: "s2", Kind: usage.KindStep, Table: "p", Knight: "a", Chain: "pipe", Run: "pipe-r1", CostUSD: 0.25, CompletedAt: at(5, 11, 5)},
		&usage.Record{TaskID: "s3", Kind: usage.KindStep, Table: "p", Knight: "b", Chain: "pipe", Run: "pipe-r2", CostUSD: 2, CompletedAt: at(5, 12, 0)},
		&usage.Record{TaskID: "t2", Kind: usage.KindTask, Table: "p", Knight: "a", CostUSD: 4, CompletedAt: at(5, 23, 30)},
		&usage.Record{TaskID: "old", Kind: usage.KindTask, Table: "p", CostUSD: 100, CompletedAt: at(1, 0, 0)},
	)
	ctx := context.Background()
	f := UsageFilter{Since: "2026-06-04T00:00:00Z", Until: "2026-06-07T00:00:00Z"}

	sum, err := svc.GetUsage(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Rows) != 1 || sum.Rows[0].Tasks != 5 || math.Abs(sum.Rows[0].CostUSD-7.75) > 1e-9 {
		t.Fatalf("rows = %+v", sum.Rows)
	}
	if sum.OldestRecordAt == nil || !sum.OldestRecordAt.Equal(at(1, 0, 0)) {
		t.Errorf("oldest = %v", sum.OldestRecordAt)
	}

	f.GroupBy = []string{"chain"}
	f.Chain = "pipe"
	sum, err = svc.GetUsage(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Rows) != 1 || sum.Rows[0].Runs == nil || *sum.Rows[0].Runs != 2 || sum.Rows[0].Tasks != 3 || sum.Rows[0].Group["chain"] != "pipe" {
		t.Fatalf("chain rows = %+v", sum.Rows)
	}

	// kind filter and knight grouping.
	sum, err = svc.GetUsage(ctx, UsageFilter{Since: f.Since, Until: f.Until, Kind: "task", GroupBy: []string{"knight"}})
	if err != nil || len(sum.Rows) != 1 || sum.Rows[0].Group["knight"] != "a" || sum.Rows[0].Runs != nil {
		t.Fatalf("task rows = %+v, %v", sum, err)
	}

	// hourly buckets.
	sum, err = svc.GetUsage(ctx, UsageFilter{Since: f.Since, Until: f.Until, Bucket: "hour"})
	if err != nil || len(sum.Rows) != 4 {
		t.Fatalf("hour rows = %+v, %v", sum, err)
	}
}

func TestUsageTimeZone(t *testing.T) {
	t.Parallel()
	svc := usageService(&usage.Record{TaskID: "t", Kind: usage.KindTask, CostUSD: 1, CompletedAt: at(5, 23, 30)})
	f := UsageFilter{Since: "2026-06-04T00:00:00Z", Until: "2026-06-07T00:00:00Z"}
	sum, _ := svc.GetUsage(context.Background(), f)
	if got := sum.Rows[0].Bucket.Format("2006-01-02"); got != "2026-06-05" {
		t.Errorf("UTC day = %s", got)
	}
	f.TZ = "Europe/Berlin"
	sum, err := svc.GetUsage(context.Background(), f)
	if err != nil {
		t.Fatal(err)
	}
	if got := sum.Rows[0].Bucket.Format(time.RFC3339); got != "2026-06-06T00:00:00+02:00" {
		t.Errorf("Berlin day = %s", got)
	}
}

func TestUsageInvalid(t *testing.T) {
	t.Parallel()
	svc := usageService()
	for name, f := range map[string]UsageFilter{
		"since":   {Since: "yesterday"},
		"until":   {Until: "x"},
		"order":   {Since: "2026-06-05T00:00:00Z", Until: "2026-06-04T00:00:00Z"},
		"range":   {Since: "2026-01-01T00:00:00Z", Until: "2026-06-04T00:00:00Z"},
		"tz":      {TZ: "Mars/Base"},
		"bucket":  {Bucket: "week"},
		"kind":    {Kind: "job"},
		"groupBy": {GroupBy: []string{"colour"}},
	} {
		if _, err := svc.GetUsage(context.Background(), f); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestUsageRowLimit(t *testing.T) {
	t.Parallel()
	var recs []*usage.Record
	for i := 0; i <= maxUsageRows; i++ {
		recs = append(recs, &usage.Record{TaskID: "t", Kind: usage.KindTask, Knight: string(rune('a'+i%26)) + string(rune('a'+i/26%26)) + string(rune('a'+i/676)), CompletedAt: at(5, 1, 0)})
	}
	svc := usageService(recs...)
	_, err := svc.GetUsage(context.Background(), UsageFilter{GroupBy: []string{"knight"}, Since: "2026-06-04T00:00:00Z", Until: "2026-06-07T00:00:00Z"})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v", err)
	}
}

func TestUsageTableScope(t *testing.T) {
	t.Parallel()
	svc := newTableService(t)
	svc.Usage = fakeUsage{
		{TaskID: "mine", Kind: usage.KindTask, Namespace: testNS, Table: "personal", CostUSD: 1, CompletedAt: at(5, 1, 0)},
		{TaskID: "theirs", Kind: usage.KindTask, Namespace: testNS, Table: "dev", CostUSD: 10, CompletedAt: at(4, 1, 0)},
		{TaskID: "none", Kind: usage.KindTask, Namespace: testNS, CostUSD: 100, CompletedAt: at(3, 1, 0)},
	}
	svc.now = func() time.Time { return at(10, 0, 0) }
	sum, err := svc.GetUsage(deskCtx(), UsageFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Rows) != 1 || sum.Rows[0].CostUSD != 1 || sum.Rows[0].Tasks != 1 {
		t.Fatalf("restricted rows = %+v", sum.Rows)
	}
	if sum.OldestRecordAt == nil || !sum.OldestRecordAt.Equal(at(5, 1, 0)) {
		t.Errorf("oldest leaks other tables: %v", sum.OldestRecordAt)
	}
}
