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

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	// Knights is the number of knights per table and phase, recomputed from
	// the Knight list on every RoundTable reconcile. Knights without a table
	// are counted under table="none" by the Knight reconciler.
	Knights = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "roundtable_knights",
			Help: "Number of knights by table and phase",
		},
		[]string{"table", "phase"},
	)

	// KnightWakeSeconds tracks wake latency: the time from a scaled-to-zero
	// knight entering Waking (tasks queued) until it becomes Ready.
	// Labels: table, knight (knight name), namespace
	// Buckets: 1s, 2s, 4s, ... 512s (covers 1s to 5m and beyond)
	KnightWakeSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "roundtable_knight_wake_seconds",
			Help:    "Time from a scaled-to-zero knight entering Waking until it is Ready, in seconds",
			Buckets: prometheus.ExponentialBuckets(1, 2, 10),
		},
		[]string{"table", "knight", "namespace"},
	)

	// ChainRunsTotal counts chain runs that reached a terminal phase.
	// status: succeeded, partially_succeeded, failed. The chain label is the
	// template's name for run copies.
	ChainRunsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "roundtable_chain_runs_total",
			Help: "Total chain runs by terminal status",
		},
		[]string{"table", "chain", "status"},
	)

	// FinishedChainsDeletedTotal counts finished Chains the operator deleted
	// to enforce retention. reason: ttl, count.
	FinishedChainsDeletedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "roundtable_finished_chains_deleted_total",
			Help: "Total finished Chains deleted by retention, by reason (ttl, count)",
		},
		[]string{"source", "reason"},
	)

	// ChainNoOpRunsTotal tracks chain runs that completed without executing
	// a single step (all outputs restored from cache). A nonzero rate usually
	// means stale KV entries are masking a real problem. The chain label is
	// the template's name for run copies.
	ChainNoOpRunsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "roundtable_chain_noop_runs_total",
			Help: "Total chain runs that completed without executing any steps",
		},
		[]string{"table", "chain"},
	)

	// ChainProviderRetriesTotal counts chain step retries after a transient
	// model provider failure (overloaded, 5xx), #481. reason: overloaded,
	// provider_5xx, network, unknown. The chain label is the template's name
	// for run copies.
	ChainProviderRetriesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "roundtable_chain_provider_retries_total",
			Help: "Chain step retries after a transient model provider failure",
		},
		[]string{"table", "chain", "step", "reason"},
	)

	// ChainStepDurationSeconds observes how long a chain step took, when it
	// finishes. status: succeeded, failed, skipped. The chain label is the
	// template's name for run copies.
	ChainStepDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "roundtable_chain_step_duration_seconds",
			Help:    "Chain step duration in seconds",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12), // 1s to ~34min
		},
		[]string{"table", "chain", "step", "status"},
	)

	// ChainStepCostUSDTotal is the cost in USD of finished step attempts. The
	// chain label is the template's name for run copies. billing separates
	// real spend from the notional cost of subscription-billed models.
	ChainStepCostUSDTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "roundtable_chain_step_cost_usd_total",
			Help: "Cost in USD of finished chain step attempts",
		},
		[]string{"table", "chain", "step", "knight", "billing"},
	)

	// ChainStepTokensTotal counts tokens of finished step attempts.
	// type: input, output, cacheRead, cacheWrite
	ChainStepTokensTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "roundtable_chain_step_tokens_total",
			Help: "Tokens used by finished chain step attempts",
		},
		[]string{"table", "chain", "step", "knight", "type"},
	)

	// MissionCostUSDTotal is the cost in USD of a mission's finished step attempts.
	MissionCostUSDTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "roundtable_mission_cost_usd_total",
			Help: "Cost in USD of the finished step attempts of a mission's chains",
		},
		[]string{"table", "mission", "billing"},
	)

	// Missions is the number of missions per table and phase, recomputed from
	// the Mission list on every RoundTable reconcile. Missions without a table
	// are counted under table="none" by the Mission reconciler.
	Missions = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "roundtable_missions",
			Help: "Number of missions by table and phase",
		},
		[]string{"table", "phase"},
	)

	// TableCostUSD is the cumulative cost in USD of a table.
	TableCostUSD = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "roundtable_table_cost_usd",
			Help: "Total cost in USD by table",
		},
		[]string{"table"},
	)
)

// TasksDeadLetteredTotal counts tasks written to a table's dead-letter stream.
// Labels: table, knight, reason (lost, failed, timeout, usage_limited, refused).
var TasksDeadLetteredTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "roundtable_tasks_dead_lettered_total",
		Help: "Tasks written to the dead-letter stream, by table, knight and reason",
	},
	[]string{"table", "knight", "reason"},
)

// DeadLettersOpen is the number of dead-letter entries still in state open
// (neither resolved by a later success nor retried). Labels: table, knight.
var DeadLettersOpen = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "roundtable_dead_letters_open",
		Help: "Dead-letter entries in state open, by table and knight",
	},
	[]string{"table", "knight"},
)

// KnightIsolated is 1 for each knight's current Isolated condition reason
// (Isolated, OptedOut, RuntimeClassNotFound, FQDNPolicyUnavailable,
// EgressPolicyFailed, IsolationDisabled), so a dashboard or alert can list
// every knight that is not isolated. Labels: table, knight, reason.
var KnightIsolated = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "roundtable_knight_isolated",
		Help: "1 for the knight's current Isolated condition reason (Isolated when isolated), by table, knight and reason",
	},
	[]string{"table", "knight", "reason"},
)

// KnightConsumerReady is 1 when the knight's durable task consumer exists
// with the expected config (ConsumerReady=True) and 0 otherwise, so an alert
// can catch a knight KEDA cannot wake. Labels: table, knight.
var KnightConsumerReady = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "roundtable_knight_consumer_ready",
		Help: "1 when the knight's durable task consumer exists with the expected config, 0 otherwise, by table and knight",
	},
	[]string{"table", "knight"},
)

// TriggerFiringsTotal counts Trigger events by what became of them. Labels:
// table (the target chain's roundTableRef, none if unset), trigger, source
// (schedule, nats, webhook, github), outcome (started, deduped, skipped,
// error).
var TriggerFiringsTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "roundtable_trigger_firings_total",
		Help: "Trigger events by table, trigger, source and outcome",
	},
	[]string{"table", "trigger", "source", "outcome"},
)

// TriggerRunsFinishedTotal counts the knight and mission firings of a Trigger
// that reached a final outcome. Labels: table, trigger, source, outcome
// (succeeded, failed, lost). Chain targets are in ChainRunsTotal.
var TriggerRunsFinishedTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "roundtable_trigger_runs_finished_total",
		Help: "Finished knight and mission Trigger runs by table, trigger, source and outcome",
	},
	[]string{"table", "trigger", "source", "outcome"},
)

// TriggerLastFiredTimestampSeconds is the Unix time a Trigger last started a
// run. Labels: namespace, table, trigger.
var TriggerLastFiredTimestampSeconds = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "roundtable_trigger_last_fired_timestamp_seconds",
		Help: "Unix time of the Trigger's last started run, by namespace, table and trigger",
	},
	[]string{"namespace", "table", "trigger"},
)

// TriggerGitHubHeldItems is the number of items a github-source Trigger held
// back in its last poll because an open pull request with its hold label
// exists in the repository. Labels: namespace, trigger, repository. The series
// exists only while the repository is held.
var TriggerGitHubHeldItems = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "roundtable_trigger_github_held_items",
		Help: "Items held back by an open breaking pull request in the last poll, by namespace, trigger and repository",
	},
	[]string{"namespace", "trigger", "repository"},
)

// TriggerGitHubHoldStartedTimestampSeconds is the Unix time a repository's
// hold by an open pull request began. Labels: namespace, trigger, repository.
// The series is removed when the hold ends.
var TriggerGitHubHoldStartedTimestampSeconds = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "roundtable_trigger_github_hold_started_timestamp_seconds",
		Help: "Unix time the repository's hold by an open breaking pull request began, by namespace, trigger and repository",
	},
	[]string{"namespace", "trigger", "repository"},
)

// BuildInfo is 1 for the version each component is running. Set once at
// start-up through SetBuildInfo; the version comes from the -ldflags
// "-X main.version=..." build variable ("dev" for unstamped builds).
var BuildInfo = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "roundtable_build_info",
		Help: "Version of the running operator or gateway, always 1",
	},
	[]string{"component", "version"},
)

// SetBuildInfo records the running version of a component (operator or
// gateway). A later call for the same component replaces its earlier series.
func SetBuildInfo(component, version string) {
	BuildInfo.DeletePartialMatch(prometheus.Labels{"component": component})
	BuildInfo.WithLabelValues(component, version).Set(1)
}

// GatewayRequestsTotal counts invoke gateway HTTP requests. route is the
// registered route pattern (never the raw path), code the HTTP status, table
// the request's RoundTable (none when not known), caller_kind how the caller
// authenticated (serviceaccount, token, or none). Never the caller's name:
// one series per ServiceAccount would grow without bound.
var GatewayRequestsTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "roundtable_gateway_requests_total",
		Help: "Invoke gateway HTTP requests by route, status code, table and caller kind",
	},
	[]string{"route", "code", "table", "caller_kind"},
)

// GatewayRequestDurationSeconds observes invoke gateway request duration.
// Requests can wait for a knight, so the buckets reach ~17min.
var GatewayRequestDurationSeconds = prometheus.NewHistogramVec(
	prometheus.HistogramOpts{
		Name:    "roundtable_gateway_request_duration_seconds",
		Help:    "Invoke gateway HTTP request duration in seconds by route template",
		Buckets: prometheus.ExponentialBuckets(0.01, 4, 10),
	},
	[]string{"route"},
)

// GithubPaginationTruncatedTotal counts GitHub list calls that stopped at the
// page cap with more pages left, so part of the result set was not read.
// call names the client method (a fixed set).
var GithubPaginationTruncatedTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "roundtable_github_pagination_truncated_total",
		Help: "GitHub list calls that hit the page cap with more results available, by call",
	},
	[]string{"call"},
)

// UsageRecordWriteFailuresTotal counts usage records that could not be
// written. The task is not affected; its usage is missing from the history.
var UsageRecordWriteFailuresTotal = prometheus.NewCounter(
	prometheus.CounterOpts{
		Name: "roundtable_usage_record_write_failures_total",
		Help: "Usage records that failed to be written to the usage bucket",
	},
)

func init() {
	// Register all custom metrics with the controller-runtime metrics registry
	metrics.Registry.MustRegister(
		Knights,
		KnightWakeSeconds,
		ChainRunsTotal,
		FinishedChainsDeletedTotal,
		ChainNoOpRunsTotal,
		ChainProviderRetriesTotal,
		ChainStepDurationSeconds,
		ChainStepCostUSDTotal,
		ChainStepTokensTotal,
		MissionCostUSDTotal,
		Missions,
		TableCostUSD,
		KnightIsolated,
		KnightConsumerReady,
		TasksDeadLetteredTotal,
		DeadLettersOpen,
		TriggerFiringsTotal,
		TriggerRunsFinishedTotal,
		TriggerLastFiredTimestampSeconds,
		TriggerGitHubHeldItems,
		TriggerGitHubHoldStartedTimestampSeconds,
		GatewayRequestsTotal,
		GatewayRequestDurationSeconds,
		GithubPaginationTruncatedTotal,
		UsageRecordWriteFailuresTotal,
		BuildInfo,
	)
}
