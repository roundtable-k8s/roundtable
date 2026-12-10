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
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/roundtable-k8s/roundtable/pkg/usage"
)

// UsageSource returns the usage records the table holds.
type UsageSource interface {
	UsageRecords(ctx context.Context) ([]*usage.Record, error)
}

const (
	// maxUsageRows caps the rows of one usage summary.
	maxUsageRows = 5000
	// defaultUsageRange is the range of a summary without since.
	defaultUsageRange = 7 * 24 * time.Hour
)

var usageGroups = []string{"knight", "model", "kind", "billing", "status", "chain"}

// UsageFilter is the query of GET /v1/usage and the get_usage tool.
type UsageFilter struct {
	Since     string `json:"since,omitempty" jsonschema:"only work completed at or after this time (RFC 3339); default 7 days before until"`
	Until     string `json:"until,omitempty" jsonschema:"only work completed before this time (RFC 3339); default now"`
	Table     string `json:"table,omitempty" jsonschema:"only usage of this RoundTable"`
	Namespace string `json:"namespace,omitempty" jsonschema:"only usage in this namespace"`
	Knight    string `json:"knight,omitempty" jsonschema:"only usage of this knight"`
	Chain     string `json:"chain,omitempty" jsonschema:"only usage of this chain (template chain name)"`
	Kind      string `json:"kind,omitempty" jsonschema:"task or step; default both"`
	Bucket    string `json:"bucket,omitempty" jsonschema:"hour or day; default day"`
	TZ        string `json:"tz,omitempty" jsonschema:"IANA time zone where a bucket starts; default UTC"`
	// GroupBy is comma-separated over HTTP.
	GroupBy []string `json:"groupBy,omitempty" jsonschema:"any of knight, model, kind, billing, status, chain"`
}

// UsageRow is one row of a usage summary.
type UsageRow struct {
	// Bucket is the start of the hour or day, in the requested zone.
	Bucket time.Time `json:"bucket"`
	// Group holds the value of each groupBy dimension (empty for none).
	Group      map[string]string `json:"group,omitempty"`
	Tasks      int               `json:"tasks"`
	CostUSD    float64           `json:"costUSD"`
	Tokens     usage.Tokens      `json:"tokens"`
	DurationMs float64           `json:"durationMs"`
	Turns      int               `json:"turns"`
	ToolCalls  int               `json:"toolCalls"`
	// Runs is the number of distinct runs among the row's records; set only
	// when chain is in groupBy.
	Runs *int `json:"runs,omitempty"`
}

// UsageSummary is the answer of GET /v1/usage.
type UsageSummary struct {
	Since  time.Time  `json:"since"`
	Until  time.Time  `json:"until"`
	Bucket string     `json:"bucket"`
	TZ     string     `json:"tz"`
	Rows   []UsageRow `json:"rows"`
	// OldestRecordAt is the completion time of the oldest record held that
	// the caller may see; omitted when there is none. Figures reach back no
	// further than this.
	OldestRecordAt *time.Time `json:"oldestRecordAt,omitempty"`
}

func (s *Service) usageTTL() time.Duration {
	if s.UsageTTL > 0 {
		return s.UsageTTL
	}
	return usage.DefaultTTL
}

// GetUsage sums the usage records by bucket and the groupBy dimensions.
// Records are placed by completion time; since is inclusive, until exclusive.
func (s *Service) GetUsage(ctx context.Context, f UsageFilter) (*UsageSummary, error) {
	if s.Usage == nil {
		return nil, fmt.Errorf("%w: usage is not available on this gateway", ErrNotFound)
	}
	until := s.now()
	var err error
	if f.Until != "" {
		if until, err = parseRunTime("until", f.Until); err != nil {
			return nil, err
		}
	}
	since := until.Add(-defaultUsageRange)
	if f.Since != "" {
		if since, err = parseRunTime("since", f.Since); err != nil {
			return nil, err
		}
	}
	if !since.Before(until) {
		return nil, fmt.Errorf("%w: since must be before until", ErrInvalid)
	}
	if until.Sub(since) > s.usageTTL() {
		return nil, fmt.Errorf("%w: the range may not exceed %s, how long usage records are kept", ErrInvalid, s.usageTTL())
	}
	bucket := f.Bucket
	switch bucket {
	case "":
		bucket = "day"
	case "hour", "day":
	default:
		return nil, fmt.Errorf("%w: bucket must be hour or day", ErrInvalid)
	}
	tz := f.TZ
	if tz == "" {
		tz = defaultScheduleTimeZone
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, fmt.Errorf("%w: tz %q is not an IANA time zone", ErrInvalid, tz)
	}
	if f.Kind != "" && f.Kind != usage.KindTask && f.Kind != usage.KindStep {
		return nil, fmt.Errorf("%w: kind must be task or step", ErrInvalid)
	}
	for _, g := range f.GroupBy {
		if !slices.Contains(usageGroups, g) {
			return nil, fmt.Errorf("%w: groupBy %q is not one of %s", ErrInvalid, g, strings.Join(usageGroups, ", "))
		}
	}
	groupBy := slices.Clone(f.GroupBy)
	slices.Sort(groupBy)
	groupBy = slices.Compact(groupBy)
	withRuns := slices.Contains(groupBy, ScheduleTargetChain)
	if f.Namespace != "" {
		if _, err := s.namespace(f.Namespace); err != nil {
			return nil, err
		}
	}

	recs, err := s.Usage.UsageRecords(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}

	type agg struct {
		row  UsageRow
		runs map[string]struct{}
	}
	rows := map[string]*agg{}
	var oldest *time.Time
	granted := map[string]bool{}
	for _, r := range recs {
		if restricted(ctx) {
			key := r.Namespace + "/" + r.Table + "/" + r.Knight
			ok, seen := granted[key]
			if !seen {
				ok = s.usageGranted(ctx, r)
				granted[key] = ok
			}
			if !ok {
				continue
			}
		}
		if !r.CompletedAt.IsZero() && (oldest == nil || r.CompletedAt.Before(*oldest)) {
			t := r.CompletedAt
			oldest = &t
		}
		if r.CompletedAt.Before(since) || !r.CompletedAt.Before(until) ||
			(f.Table != "" && r.Table != f.Table) ||
			(f.Namespace != "" && r.Namespace != f.Namespace) ||
			(f.Knight != "" && r.Knight != f.Knight) ||
			(f.Chain != "" && r.Chain != f.Chain) ||
			(f.Kind != "" && r.Kind != f.Kind) {
			continue
		}
		start := usageBucketStart(r.CompletedAt, bucket, loc)
		group := make(map[string]string, len(groupBy))
		key := start.Format(time.RFC3339)
		for _, g := range groupBy {
			v := usageGroupValue(r, g)
			group[g] = v
			key += "\x00" + v
		}
		a := rows[key]
		if a == nil {
			if len(rows) >= maxUsageRows {
				return nil, fmt.Errorf("%w: the summary has more than %d rows; narrow the range or groupBy", ErrInvalid, maxUsageRows)
			}
			a = &agg{row: UsageRow{Bucket: start}, runs: map[string]struct{}{}}
			if len(group) > 0 {
				a.row.Group = group
			}
			rows[key] = a
		}
		a.row.Tasks++
		a.row.CostUSD += r.CostUSD
		a.row.Tokens.Input += r.Tokens.Input
		a.row.Tokens.Output += r.Tokens.Output
		a.row.Tokens.CacheRead += r.Tokens.CacheRead
		a.row.Tokens.CacheWrite += r.Tokens.CacheWrite
		a.row.DurationMs += r.DurationMs
		a.row.Turns += r.Turns
		a.row.ToolCalls += r.ToolCalls
		if withRuns && r.Run != "" {
			a.runs[r.Run] = struct{}{}
		}
	}
	out := make([]UsageRow, 0, len(rows))
	for _, a := range rows {
		if withRuns {
			n := len(a.runs)
			a.row.Runs = &n
		}
		out = append(out, a.row)
	}
	slices.SortFunc(out, func(a, b UsageRow) int {
		if c := a.Bucket.Compare(b.Bucket); c != 0 {
			return c
		}
		for _, g := range groupBy {
			if c := strings.Compare(a.Group[g], b.Group[g]); c != 0 {
				return c
			}
		}
		return 0
	})
	return &UsageSummary{Since: since, Until: until, Bucket: bucket, TZ: tz, Rows: out, OldestRecordAt: oldest}, nil
}

// usageGranted reports whether a restricted caller may see a usage record:
// by its RoundTable, else by its knight's.
func (s *Service) usageGranted(ctx context.Context, r *usage.Record) bool {
	ns := r.Namespace
	if ns == "" {
		ns = s.Opts.Namespace
	}
	if r.Table != "" {
		return s.tableGranted(ctx, ns, r.Table)
	}
	return r.Knight != "" && s.knightGranted(ctx, ns, r.Knight)
}

func usageBucketStart(t time.Time, bucket string, loc *time.Location) time.Time {
	t = t.In(loc)
	if bucket == "hour" {
		return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), 0, 0, 0, loc)
	}
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
}

func usageGroupValue(r *usage.Record, g string) string {
	switch g {
	case ScheduleTargetKnight:
		return r.Knight
	case "model":
		return r.Model
	case "kind":
		return r.Kind
	case "billing":
		return r.Billing
	case "status":
		return r.Status
	case ScheduleTargetChain:
		return r.Chain
	}
	return ""
}

func (s *Service) handleUsage(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := UsageFilter{Since: q.Get("since"), Until: q.Get("until"), Table: q.Get("table"),
		Namespace: q.Get("namespace"), Knight: q.Get("knight"), Chain: q.Get("chain"),
		Kind: q.Get("kind"), Bucket: q.Get("bucket"), TZ: q.Get("tz")}
	for _, v := range q["groupBy"] {
		for g := range strings.SplitSeq(v, ",") {
			if g = strings.TrimSpace(g); g != "" {
				f.GroupBy = append(f.GroupBy, g)
			}
		}
	}
	sum, err := s.GetUsage(r.Context(), f)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sum)
}
