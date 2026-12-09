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

// Package gateway is the synchronous front door to the knights: an HTTP API
// and an MCP (streamable HTTP) endpoint that publish a task on a knight's NATS
// subject and wait for its result on the RoundTable's results stream.
package gateway

import (
	"errors"
	"time"

	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
	"github.com/roundtable-k8s/roundtable/pkg/usage"
)

// TaskStatus is the lifecycle state of an invoked task.
type TaskStatus string

const (
	// TaskPending means the task was published and no result has arrived yet.
	TaskPending TaskStatus = "pending"
	// TaskSucceeded means the knight returned non-empty output and no error.
	TaskSucceeded TaskStatus = "succeeded"
	// TaskFailed means the knight reported an error or returned empty output.
	TaskFailed TaskStatus = "failed"
)

// InvokeRequest is the body of POST /v1/knights/{name}/invoke and the input of
// the invoke_knight MCP tool.
type InvokeRequest struct {
	// Task is the prompt for the knight.
	Task string `json:"task" jsonschema:"the prompt to send to the knight"`
	// RunID continues an earlier conversation: pass the runId of a previous
	// invocation and the knight reuses that agent session. Empty starts a
	// fresh session.
	RunID string `json:"runId,omitempty" jsonschema:"runId of an earlier invocation to continue that conversation; omit to start a new one"`
	// Model overrides the knight's model for this task only (a model ID or a
	// RoundTable model alias).
	Model string `json:"model,omitempty" jsonschema:"model ID or RoundTable alias for this task only; omit to use the knight's model"`
	// TimeoutSeconds is how long to wait for the result before returning the
	// pending task. nil uses the server default; 0 returns immediately.
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty" jsonschema:"seconds to wait for the result before returning a pending task (0 = do not wait)"`
	// Namespace of the Knight; defaults to the gateway's namespace.
	Namespace string `json:"namespace,omitempty" jsonschema:"namespace of the knight; omit for the default"`
	// IdempotencyKey, from the Idempotency-Key header, makes a retry return
	// the original task instead of publishing a new one. Not part of the
	// JSON body.
	IdempotencyKey string `json:"-"`
	// Admit, when set, runs after the idempotency lookup finds no earlier
	// task and before anything is sent; an error aborts the invoke and is
	// returned as is. In-process callers only.
	Admit func() error `json:"-"`
}

// IdempotencyEntry is what the gateway stores per idempotency key of an
// invoke: the task it made and a fingerprint of the request.
type IdempotencyEntry struct {
	TaskID      string `json:"taskId"`
	Fingerprint string `json:"fingerprint"`
	// CreatedAt lets a replay tell an entry whose first call crashed before
	// storing the task from one still being started. Zero on old entries.
	CreatedAt time.Time `json:"createdAt,omitzero"`
	// Revision is the KV revision the entry was read at; never stored.
	Revision uint64 `json:"-"`
}

// TaskRecord is what the gateway stores per invoked task (NATS KV) and
// returns from the API.
type TaskRecord struct {
	TaskID     string     `json:"taskId"`
	RunID      string     `json:"runId"`
	Knight     string     `json:"knight"`
	Namespace  string     `json:"namespace"`
	RoundTable string     `json:"roundTable,omitempty"`
	Status     TaskStatus `json:"status"`
	// TraceID is the trace the task belongs to (the gateway's server span for
	// the invoke call); omitted when tracing is not active.
	TraceID string `json:"traceId,omitempty"`
	// Caller is who asked for the task: "<namespace>/<name>" for a
	// ServiceAccount, the token's name for a static token.
	Caller string `json:"caller,omitempty"`
	// Output is the knight's answer (set once the task finished).
	Output string `json:"output,omitempty"`
	// Error is the knight's error (status failed).
	Error string `json:"error,omitempty"`
	// UsageLimited marks a failure that is a plan-quota refusal (the knight's
	// plan usage is used up), as opposed to an ordinary failure. Callers should
	// back off rather than retry. Omitted otherwise.
	UsageLimited bool `json:"usageLimited,omitempty"`
	// RequestedModel is the resolved per-task model override sent with the task.
	RequestedModel string `json:"requestedModel,omitempty"`
	// Model is the model the knight reports having used.
	Model string `json:"model,omitempty"`
	// PRs and Verdict are the structured result fields (reported by the knight,
	// else recovered from the prose output).
	PRs     []natspkg.PRRef `json:"prs,omitempty"`
	Verdict string          `json:"verdict,omitempty"`
	// Cost (USD, notional for subscription billing; see Billing), Billing,
	// DurationMs, Tokens, Turns and ToolCalls are the usage the knight
	// reported. Each is omitted when the knight did not send it; ToolCalls is
	// a pointer so an absent count is not a zero count.
	Cost        float64             `json:"cost,omitempty"`
	Billing     string              `json:"billing,omitempty"`
	DurationMs  float64             `json:"durationMs,omitempty"`
	Tokens      *natspkg.TokenUsage `json:"tokens,omitempty"`
	Turns       int                 `json:"turns,omitempty"`
	ToolCalls   *int                `json:"toolCalls,omitempty"`
	CreatedAt   time.Time           `json:"createdAt"`
	CompletedAt *time.Time          `json:"completedAt,omitempty"`
	// Replayed marks a record returned for a repeated Idempotency-Key (the
	// Idempotent-Replay response header). Not serialized.
	Replayed bool `json:"-"`

	// ResultSubject and ResultsStream locate the result on NATS.
	ResultSubject string `json:"resultSubject"`
	ResultsStream string `json:"resultsStream,omitempty"`
}

// Done reports whether the task has a result.
func (r *TaskRecord) Done() bool { return r.Status != TaskPending }

// UsageOf returns the usage record of a task record: its cost, tokens and
// outcome, nothing of its prompt, output or error. CompletedAt falls back to
// CreatedAt for a record that has none.
func UsageOf(r *TaskRecord) *usage.Record {
	u := &usage.Record{
		TaskID: r.TaskID, Kind: usage.KindTask, Namespace: r.Namespace, Table: r.RoundTable,
		Knight: r.Knight, Model: r.Model, Billing: r.Billing, Status: string(r.Status),
		CostUSD: r.Cost, DurationMs: r.DurationMs, Turns: r.Turns, CompletedAt: r.CreatedAt,
	}
	if r.CompletedAt != nil {
		u.CompletedAt = *r.CompletedAt
	}
	if r.Tokens != nil {
		u.Tokens = usage.Tokens{Input: r.Tokens.Input, Output: r.Tokens.Output, CacheRead: r.Tokens.CacheRead, CacheWrite: r.Tokens.CacheWrite}
	}
	if r.ToolCalls != nil {
		u.ToolCalls = *r.ToolCalls
	}
	return u
}

// KnightInfo is one entry of list_knights / GET /v1/knights.
type KnightInfo struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Domain    string `json:"domain"`
	Model     string `json:"model,omitempty"`
	Runtime   string `json:"runtime,omitempty"`
	Phase     string `json:"phase,omitempty"`
	Ready     bool   `json:"ready"`
	// Suspended is spec.suspend. Kept for now; use Availability instead.
	Suspended bool `json:"suspended,omitempty"`
	// Availability is ready, asleep (scaled to zero; a task wakes it),
	// suspended (spec.suspend) or notReady.
	Availability string `json:"availability,omitempty"`
	RoundTable   string `json:"roundTable,omitempty"`
	// Description and Skills (ids) come from the knight's agent card; unset
	// when the knight has no card or the gateway cannot read cards.
	Description string   `json:"description,omitempty"`
	Skills      []string `json:"skills,omitempty"`
	// Queue is the knight's task load; set only when asked for (load=true)
	// and the NATS lookup succeeded.
	Queue *KnightQueue `json:"queue,omitempty"`
}

// KnightDetail is the answer of get_knight / GET /v1/knights/{name}: the
// knight's KnightInfo plus its full agent card (nil when it has none).
type KnightDetail struct {
	KnightInfo
	Card *natspkg.AgentCard `json:"card"`
}

// KnightQueue is how busy a knight is: tasks waiting for it and tasks it has
// taken but not yet answered, from its durable consumer (so it includes work
// started by chains).
type KnightQueue struct {
	Pending  uint64 `json:"pending"`
	InFlight uint64 `json:"inFlight"`
}

// Errors the HTTP and MCP layers map to status codes.
var (
	ErrNotFound    = errors.New("not found")
	ErrInvalid     = errors.New("invalid request")
	ErrUnavailable = errors.New("unavailable")
	ErrBusy        = errors.New("too many in-flight invocations")
	ErrForbidden   = errors.New("forbidden")
	// ErrConflict maps to 409; see ConflictError.
	ErrConflict = errors.New("conflict")
	// ErrUnprocessable maps to 422.
	ErrUnprocessable = errors.New("unprocessable")
	// ErrDeclined marks an invoke the caller's Admit hook refused.
	ErrDeclined = errors.New("declined")
)

// ConflictError is a 409 that carries the dead-letter entry's current state.
type ConflictError struct {
	State  string
	Reason string
}

func (e *ConflictError) Error() string { return "conflict: " + e.Reason }

// Is makes errors.Is(err, ErrConflict) true.
func (e *ConflictError) Is(target error) bool { return target == ErrConflict }
