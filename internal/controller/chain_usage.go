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
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	"github.com/roundtable-k8s/roundtable/internal/deadletter"
	"github.com/roundtable-k8s/roundtable/pkg/metrics"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
	"github.com/roundtable-k8s/roundtable/pkg/usage"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// billingUnknown labels cost whose result did not say how it is billed. It
// counts as real spend (billing!="subscription").
const billingUnknown = "unknown"

// parseCostUSD reads a status cost string; empty or malformed is 0.
func parseCostUSD(s string) float64 {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	return v
}

func formatCostUSD(v float64) string { return fmt.Sprintf("%.6f", v) }

// nonNegative clamps a reported token count at zero.
func nonNegative(n int64) int64 {
	if n < 0 {
		return 0
	}
	return n
}

// metricsChainName is the chain label of the usage metrics: the template's
// name for a run copy started by issue pickup, a Trigger or the gateway, so
// cardinality stays bounded; the chain's own name otherwise.
func metricsChainName(chain *aiv1alpha1.Chain) string {
	if t := chain.Annotations[aiv1alpha1.AnnotationRunTemplate]; t != "" {
		return t
	}
	return chain.Name
}

// chainMissionName is the mission a chain belongs to: spec.missionRef, else
// the mission label of mission-scoped chains.
func chainMissionName(chain *aiv1alpha1.Chain) string {
	if m := aiv1alpha1.RefName(chain.Spec.MissionRef); m != "" {
		return m
	}
	return chain.Labels[aiv1alpha1.LabelMission]
}

// recordUsage adds one finished task attempt's cost and tokens to the step's
// status totals and to the usage metrics. knight is the knight that ran it.
// Results without usage (older knights) change nothing.
func (r *ChainReconciler) recordUsage(ctx context.Context, chain *aiv1alpha1.Chain, ss *aiv1alpha1.ChainStepStatus, knight string, res *natspkg.TaskResult) {
	r.recordTaskUsage(ctx, chain, ss, knight, "", res)
}

// recordTaskUsage is recordUsage for a task whose id is known: it also writes
// the task's usage record (kind step), keyed by the task id so accounting the
// same result again leaves one record. taskID falls back to the result's.
func (r *ChainReconciler) recordTaskUsage(ctx context.Context, chain *aiv1alpha1.Chain, ss *aiv1alpha1.ChainStepStatus, knight, taskID string, res *natspkg.TaskResult) {
	if ss == nil || res == nil {
		return
	}
	if taskID == "" {
		taskID = res.GetTaskID()
	}
	// A knight reporting a negative count or cost must not lower the totals:
	// each value is clamped at zero before it is added.
	var tok aiv1alpha1.TokenTotals
	if res.Tokens != nil {
		tok = aiv1alpha1.TokenTotals{
			Input: nonNegative(res.Tokens.Input), Output: nonNegative(res.Tokens.Output),
			CacheRead: nonNegative(res.Tokens.CacheRead), CacheWrite: nonNegative(res.Tokens.CacheWrite),
		}
	}
	cost := res.Cost
	if cost < 0 {
		cost = 0
	}
	r.writeStepUsage(ctx, chain, ss, knight, taskID, res, cost, tok)
	if cost <= 0 && tok.IsZero() {
		return
	}
	if cost > 0 {
		ss.CostUSD = formatCostUSD(parseCostUSD(ss.CostUSD) + cost)
		addKnightCost(ss, knight, cost)
	}
	if !tok.IsZero() {
		ss.Tokens = ss.Tokens.Add(tok)
	}

	table := r.chainTable(ctx, chain)
	name := metricsChainName(chain)
	billing := res.Billing
	if billing == "" {
		billing = billingUnknown
	}
	if cost > 0 {
		metrics.ChainStepCostUSDTotal.WithLabelValues(table, name, ss.Name, knight, billing).Add(cost)
		if m := chainMissionName(chain); m != "" {
			metrics.MissionCostUSDTotal.WithLabelValues(table, m, billing).Add(cost)
		}
	}
	for _, c := range []struct {
		typ string
		n   int64
	}{
		{"input", tok.Input}, {"output", tok.Output},
		{"cacheRead", tok.CacheRead}, {"cacheWrite", tok.CacheWrite},
	} {
		if c.n > 0 {
			metrics.ChainStepTokensTotal.WithLabelValues(table, name, ss.Name, knight, c.typ).Add(float64(c.n))
		}
	}
}

// refreshChainUsage sets the chain's run totals to the sum of its steps'.
func refreshChainUsage(chain *aiv1alpha1.Chain) {
	var cost float64
	var tokens *aiv1alpha1.TokenTotals
	for _, ss := range chain.Status.StepStatuses {
		cost += parseCostUSD(ss.CostUSD)
		if ss.Tokens != nil {
			tokens = tokens.Add(*ss.Tokens)
		}
	}
	chain.Status.CostUSD = ""
	if cost > 0 {
		chain.Status.CostUSD = formatCostUSD(cost)
	}
	chain.Status.Tokens = tokens
}

// addKnightCost adds cost to the step's per-knight split.
func addKnightCost(ss *aiv1alpha1.ChainStepStatus, knight string, cost float64) {
	for i := range ss.KnightCosts {
		if ss.KnightCosts[i].Name == knight {
			ss.KnightCosts[i].CostUSD = formatCostUSD(parseCostUSD(ss.KnightCosts[i].CostUSD) + cost)
			return
		}
	}
	ss.KnightCosts = append(ss.KnightCosts, aiv1alpha1.StepKnightCost{Name: knight, CostUSD: formatCostUSD(cost)})
}

const (
	usageStatusSucceeded = "succeeded"
	usageStatusFailed    = "failed"
)

// usageWriter is the part of the usage bucket the chain controller uses.
type usageWriter interface {
	PutIfAbsent(ctx context.Context, rec *usage.Record) (bool, error)
	Keys(ctx context.Context) ([]string, error)
}

// usageWriter returns the usage bucket, opened on first use.
func (r *ChainReconciler) usageWriter(ctx context.Context) (usageWriter, error) {
	if r.Usage != nil {
		return r.Usage, nil
	}
	r.usageMu.Lock()
	defer r.usageMu.Unlock()
	if r.usageStore != nil {
		return r.usageStore, nil
	}
	if r.NATS == nil {
		return nil, fmt.Errorf("NATS provider not configured")
	}
	cli, err := r.NATS.Client()
	if err != nil {
		return nil, err
	}
	nc := deadletter.Connection(cli)
	if nc == nil {
		return nil, fmt.Errorf("NATS client exposes no connection")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	st, err := usage.Open(ctx, js, r.UsageBucket, r.UsageTTL)
	if err != nil {
		return nil, err
	}
	r.usageStore = st
	return st, nil
}

// skipUsageTask reports task ids that are not chain step tasks: no id, or a
// gateway invocation (its record is written by the gateway).
func skipUsageTask(id string) bool {
	return id == "" || strings.HasPrefix(id, "invoke-")
}

// writeStepUsage writes the usage record of one finished step attempt. A
// failed write is logged and counted; it never fails the step.
func (r *ChainReconciler) writeStepUsage(ctx context.Context, chain *aiv1alpha1.Chain, ss *aiv1alpha1.ChainStepStatus, knight, taskID string, res *natspkg.TaskResult, cost float64, tok aiv1alpha1.TokenTotals) {
	if skipUsageTask(taskID) || (r.Usage == nil && r.NATS == nil) {
		return
	}
	status := usageStatusSucceeded
	if res.GetError() != "" {
		status = usageStatusFailed
	}
	rec := &usage.Record{
		TaskID: taskID, Kind: usage.KindStep, Namespace: chain.Namespace,
		Table: r.chainTable(ctx, chain), Knight: knight, Model: res.Model,
		Billing: res.Billing, Status: status, CostUSD: cost,
		Tokens:      usage.Tokens{Input: tok.Input, Output: tok.Output, CacheRead: tok.CacheRead, CacheWrite: tok.CacheWrite},
		DurationMs:  res.DurationMs,
		Turns:       int(res.Turns),
		CompletedAt: time.Now().UTC(),
		Chain:       metricsChainName(chain), Run: chain.Name, Step: ss.Name,
	}
	if res.ToolCalls != nil {
		rec.ToolCalls = int(*res.ToolCalls)
	}
	if t, err := time.Parse(time.RFC3339, res.Timestamp); err == nil {
		rec.CompletedAt = t.UTC()
	}
	if rec.Model == "" {
		rec.Model = ss.Model
	}
	w, err := r.usageWriter(ctx)
	if err == nil {
		_, err = w.PutIfAbsent(context.WithoutCancel(ctx), rec)
	}
	if err != nil {
		metrics.UsageRecordWriteFailuresTotal.Inc()
		logf.FromContext(ctx).Error(err, "Failed to write usage record", "taskId", taskID, "chain", chain.Name, "step", ss.Name)
	}
}

// backfillUsage writes records for the step results of the Chains that still
// exist, as far as their status allows: one record per step and knight with
// that knight's cost from knightCosts, marked backfilled. A chain that
// already has records (its task ids start chain-<name>-) is left alone, so a
// restart does not count its attempts twice. It returns the records written.
func (r *ChainReconciler) backfillUsage(ctx context.Context) (int, error) {
	w, err := r.usageWriter(ctx)
	if err != nil {
		return 0, err
	}
	// Chains are listed before the keys are read. A live record is written
	// before the status that counts its cost, so a chain whose listed status
	// holds an attempt's cost always has that record in the later key
	// snapshot. The other order double-counts a result applied in between.
	var chains aiv1alpha1.ChainList
	if err := r.List(ctx, &chains, &client.ListOptions{}); err != nil {
		return 0, err
	}
	keys, err := w.Keys(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for i := range chains.Items {
		chain := &chains.Items[i]
		if usageKeysCover(keys, chain) {
			continue
		}
		table := r.chainTable(ctx, chain)
		for _, ss := range chain.Status.StepStatuses {
			for _, rec := range backfillRecords(chain, table, ss) {
				ok, err := w.PutIfAbsent(ctx, rec)
				if err != nil {
					metrics.UsageRecordWriteFailuresTotal.Inc()
					logf.FromContext(ctx).Error(err, "Failed to backfill usage record", "taskId", rec.TaskID)
					continue
				}
				if ok {
					n++
				}
			}
		}
	}
	return n, nil
}

// usageKeysCover reports whether keys hold a record of one of the chain's
// task ids or of its earlier backfill.
func usageKeysCover(keys []string, chain *aiv1alpha1.Chain) bool {
	taskPrefix := "chain-" + chain.Name + "-"
	backfillPrefix := "backfill/" + string(chain.UID) + "/"
	for _, k := range keys {
		if strings.HasPrefix(k, taskPrefix) || strings.HasPrefix(k, backfillPrefix) {
			return true
		}
	}
	return false
}

// backfillRecords is the records one step status accounts for.
func backfillRecords(chain *aiv1alpha1.Chain, table string, ss aiv1alpha1.ChainStepStatus) []*usage.Record {
	base := usage.Record{
		Kind: usage.KindStep, Namespace: chain.Namespace, Table: table, Model: ss.Model,
		Status: usageStatusSucceeded, CompletedAt: chain.CreationTimestamp.UTC(),
		Chain: metricsChainName(chain), Run: chain.Name, Step: ss.Name, Backfilled: true,
	}
	if ss.CompletedAt != nil {
		base.CompletedAt = ss.CompletedAt.UTC()
	}
	if ss.Phase == aiv1alpha1.ChainStepPhaseFailed {
		base.Status = usageStatusFailed
	}
	id := func(knight string) string {
		return fmt.Sprintf("backfill/%s/%s/%s", chain.UID, ss.Name, knight)
	}
	var out []*usage.Record
	for _, kc := range ss.KnightCosts {
		rec := base
		rec.TaskID, rec.Knight, rec.CostUSD = id(kc.Name), kc.Name, parseCostUSD(kc.CostUSD)
		out = append(out, &rec)
	}
	// Tokens are not split by knight: they go on the first record, or on a
	// record of the step's own knight when no cost was split out.
	if ss.Tokens != nil && !ss.Tokens.IsZero() {
		if len(out) == 0 {
			rec := base
			rec.TaskID, rec.Knight = id(ss.Knight), ss.Knight
			rec.CostUSD = parseCostUSD(ss.CostUSD)
			out = append(out, &rec)
		}
		out[0].Tokens = usage.Tokens{Input: ss.Tokens.Input, Output: ss.Tokens.Output, CacheRead: ss.Tokens.CacheRead, CacheWrite: ss.Tokens.CacheWrite}
	}
	return out
}
