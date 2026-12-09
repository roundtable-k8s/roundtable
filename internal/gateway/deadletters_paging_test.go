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
	"fmt"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/roundtable-k8s/roundtable/internal/deadletter"
)

// countingDLBus serves dead letters from memory and counts entry reads.
type countingDLBus struct {
	Bus
	recs    []DeadLetterRecord
	entries map[string]*deadletter.Entry
	reads   int
}

func (b *countingDLBus) DeadLetterRecords(context.Context) ([]DeadLetterRecord, error) {
	return append([]DeadLetterRecord(nil), b.recs...), nil
}

func (b *countingDLBus) DeadLetterEntry(_ context.Context, subject string) (*deadletter.Entry, error) {
	b.reads++
	return b.entries[subject], nil
}

func newDLPagingService(n int, base time.Time) (*Service, *countingDLBus) {
	bus := &countingDLBus{entries: map[string]*deadletter.Entry{}}
	for i := range n {
		table := "alpha"
		if i%2 == 1 {
			table = "beta"
		}
		id := fmt.Sprintf("t-%04d", i)
		// Ten entries share each second, to exercise the key tie-break.
		at := base.Add(time.Duration(i/10) * time.Second)
		rec := DeadLetterRecord{Key: table + "." + id}
		rec.Subject = "dlq." + rec.Key
		rec.State, rec.Reason, rec.Knight = deadletter.StateOpen, deadletter.ReasonFailed, "k"
		rec.DeadLetteredAt, rec.UpdatedAt = at, at
		bus.recs = append(bus.recs, rec)
		bus.entries[rec.Subject] = &deadletter.Entry{TaskID: id, Table: table, DeadLetteredAt: at}
	}
	return NewService(&Resolver{}, bus, Options{Namespace: testNS}, logr.Discard()), bus
}

func TestListDeadLettersPaging(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	svc, bus := newDLPagingService(1000, base)

	// No new arguments: the same first page and total as before, plus a cursor.
	page, err := svc.ListDeadLettersPage(t.Context(), DeadLetterFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.DeadLetters) != 100 || page.Total != 1000 || page.NextCursor == "" {
		t.Fatalf("page = %d, total %d, cursor %q", len(page.DeadLetters), page.Total, page.NextCursor)
	}
	if bus.reads != 101 {
		t.Errorf("entries read = %d for a page of 100, want 101", bus.reads)
	}

	// Page through all of them: each once, newest first, one page read per request.
	seen := map[string]bool{}
	var prev *DeadLetterView
	f := DeadLetterFilter{Limit: 50}
	pages := 0
	for {
		bus.reads = 0
		p, err := svc.ListDeadLettersPage(t.Context(), f)
		if err != nil {
			t.Fatal(err)
		}
		if bus.reads > f.Limit+1 {
			t.Fatalf("page %d read %d entries, want at most %d", pages, bus.reads, f.Limit+1)
		}
		for _, v := range p.DeadLetters {
			if seen[v.TaskID] {
				t.Fatalf("%s listed twice", v.TaskID)
			}
			seen[v.TaskID] = true
			if prev != nil && v.DeadLetteredAt.After(*prev.DeadLetteredAt) {
				t.Fatalf("%s is newer than the entry before it", v.TaskID)
			}
			prev = v
		}
		pages++
		if p.NextCursor == "" {
			break
		}
		f.Cursor = p.NextCursor
	}
	if len(seen) != 1000 || pages != 20 {
		t.Errorf("saw %d entries in %d pages, want 1000 in 20", len(seen), pages)
	}
}

func TestListDeadLettersTimeRangeAndTable(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	svc, bus := newDLPagingService(1000, base)

	// Seconds 10..19 hold entries 100..199.
	f := DeadLetterFilter{Since: base.Add(10 * time.Second).Format(time.RFC3339), Until: base.Add(20 * time.Second).Format(time.RFC3339), Limit: 30}
	bus.reads = 0
	p, err := svc.ListDeadLettersPage(t.Context(), f)
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 100 || len(p.DeadLetters) != 30 || p.NextCursor == "" || bus.reads > 31 {
		t.Fatalf("range: total %d, page %d, cursor %q, reads %d", p.Total, len(p.DeadLetters), p.NextCursor, bus.reads)
	}
	for _, v := range p.DeadLetters {
		if v.DeadLetteredAt.Before(base.Add(10*time.Second)) || !v.DeadLetteredAt.Before(base.Add(20*time.Second)) {
			t.Errorf("%s at %s is outside the range", v.TaskID, v.DeadLetteredAt)
		}
	}

	f = DeadLetterFilter{Table: "beta", Limit: 100}
	p, err = svc.ListDeadLettersPage(t.Context(), f)
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 500 || len(p.DeadLetters) != 100 {
		t.Fatalf("table: total %d, page %d", p.Total, len(p.DeadLetters))
	}
	for _, v := range p.DeadLetters {
		if v.Table != "beta" {
			t.Errorf("%s is on table %s", v.TaskID, v.Table)
		}
	}

	for _, bad := range []DeadLetterFilter{{Since: "yesterday"}, {Until: "x"}, {Cursor: "not-a-cursor"}} {
		if _, err := svc.ListDeadLettersPage(t.Context(), bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: err = %v, want ErrInvalid", bad, err)
		}
	}
}
