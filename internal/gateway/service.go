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
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	knightpkg "github.com/roundtable-k8s/roundtable/internal/knight"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

const (
	// maxTaskBytes bounds the prompt size.
	maxTaskBytes = 256 << 10
	// defaultListLimit and maxListLimit bound list_tasks.
	defaultListLimit = 20
	maxListLimit     = 200
)

// Task IDs become NATS subject tokens and KV keys, run IDs session keys: no
// wildcards, spaces or empty tokens.
var (
	taskIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._-]{0,299}$`)
	runIDPattern  = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._:-]{0,127}$`)
)

// Options configures a Service.
type Options struct {
	// Namespace is the default namespace for knights.
	Namespace string
	// AllowedNamespaces are the namespaces callers may target. The default
	// namespace is always allowed.
	AllowedNamespaces []string
	// DefaultTimeout is how long invoke waits when the caller doesn't say.
	DefaultTimeout time.Duration
	// MaxTimeout caps the caller's wait.
	MaxTimeout time.Duration
	// MaxInFlight caps concurrently waiting invocations (0 = unlimited).
	MaxInFlight int
	// MaxStreams caps concurrently open event streams (0 = unlimited).
	MaxStreams int
	// StreamHeartbeat is how often an idle event stream gets a comment line
	// (default 15s).
	StreamHeartbeat time.Duration
	// DefaultKnightImage is the operator's DEFAULT_KNIGHT_IMAGE, used to
	// infer a knight's runtime for model validation.
	DefaultKnightImage string
	// Missions configures the mission endpoints (served when
	// Service.Missions is set).
	Missions MissionOptions
	// Runs configures the chain-run endpoints (served when Service.Runs is
	// set).
	Runs RunOptions
	// Hooks configures the webhook endpoint (served when Service.Hooks is
	// set).
	Hooks HookOptions
	// Version is reported as info.version of the OpenAPI document.
	Version string
}

// Service implements the gateway operations shared by the HTTP API and MCP.
type Service struct {
	// onRecord, when set (tests), is called for every run record built.
	onRecord func()
	Resolver *Resolver
	Bus      Bus
	Opts     Options
	Log      logr.Logger
	// Missions creates, reads and deletes Missions. nil disables the
	// mission endpoints.
	Missions client.Client
	// Runs creates, reads and deletes run copies of opted-in Chains. nil
	// disables the chain-run endpoints.
	Runs client.Client
	// Schedules reads, creates, replaces, deletes and patches (suspend, resume,
	// run now) Triggers with a schedule source (and reads Chains, for their
	// RoundTable). nil disables the schedule endpoints.
	Schedules client.Client
	// Knights patches Knights (the snapshot annotation). nil disables
	// POST /v1/knights/{name}/snapshot and the snapshot_knight tool.
	Knights client.Client
	// Hooks reads webhook and schedule Triggers, their RoundTables and the
	// webhook Triggers' labelled credential Secrets. nil disables
	// POST /v1/hooks/{namespace}/{trigger} and
	// POST /v1/triggers/{namespace}/{name}/fire.
	Hooks client.Reader
	// ScheduleReader reads schedule Triggers and the Chains they started. nil
	// disables GET /v1/schedules/{namespace}/{name}/runs and its result route.
	ScheduleReader client.Reader
	// Cards reads knight agent cards (get_knight, GET /v1/knights/{name} and
	// the description/skills of list_knights). nil serves knights without cards.
	Cards CardSource
	// Usage reads the usage records (GET /v1/usage, get_usage). nil answers
	// those with 404.
	Usage UsageSource
	// UsageTTL is how long usage records are kept; it bounds the range of
	// GET /v1/usage. Zero means usage.DefaultTTL.
	UsageTTL time.Duration

	hookLimits *hookLimiter
	hookMisses *hookMissCache
	hookTables *hookTableCache
	now        func() time.Time
	inflight   chan struct{}
	// streams holds a slot per open event stream; closing ends them all.
	streams   chan struct{}
	closing   chan struct{}
	closeOnce sync.Once
}

// NewService builds a Service.
func NewService(resolver *Resolver, bus Bus, opts Options, log logr.Logger) *Service {
	if opts.DefaultTimeout <= 0 {
		opts.DefaultTimeout = 60 * time.Second
	}
	if opts.MaxTimeout < opts.DefaultTimeout {
		opts.MaxTimeout = opts.DefaultTimeout
	}
	opts.Missions.defaults()
	opts.Runs.defaults()
	opts.Hooks.defaults()
	s := &Service{Resolver: resolver, Bus: bus, Opts: opts, Log: log, now: time.Now, closing: make(chan struct{}),
		hookLimits: newHookLimiter(opts.Hooks.Rate, opts.Hooks.Burst), hookMisses: newHookMissCache(), hookTables: newHookTableCache()}
	if opts.MaxStreams > 0 {
		s.streams = make(chan struct{}, opts.MaxStreams)
	}
	if opts.MaxInFlight > 0 {
		s.inflight = make(chan struct{}, opts.MaxInFlight)
	}
	return s
}

func (s *Service) namespace(ns string) (string, error) {
	if ns == "" || ns == s.Opts.Namespace {
		return s.Opts.Namespace, nil
	}
	if ns != "*" && (slices.Contains(s.Opts.AllowedNamespaces, ns) || slices.Contains(s.Opts.AllowedNamespaces, "*")) {
		return ns, nil
	}
	return "", fmt.Errorf("%w: namespace %q is not allowed", ErrInvalid, ns)
}

// ListKnights lists the knights in a namespace.
// With load, each knight's Queue is filled from its NATS consumer; a lookup
// failure is logged and leaves that knight's Queue unset.
func (s *Service) ListKnights(ctx context.Context, namespace string, load bool) ([]KnightInfo, error) {
	ns, err := s.namespace(namespace)
	if err != nil {
		return nil, err
	}
	knights, err := s.Resolver.Knights(ctx, ns)
	if err != nil {
		return nil, err
	}
	out := make([]KnightInfo, 0, len(knights))
	cards := newTableCards(s.Cards, s.Log)
	for i := range knights {
		if !s.knightGranted(ctx, ns, knights[i].Name) {
			continue
		}
		info := knightInfo(&knights[i], s.Opts.DefaultKnightImage)
		if card := cards.get(info.RoundTable, info.Name); card != nil {
			info.addCard(card)
		}
		if load {
			info.Queue = s.knightQueue(ctx, &knights[i])
		}
		out = append(out, info)
	}
	slices.SortFunc(out, func(a, b KnightInfo) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// knightQueue reads a knight's consumer counters; nil when they are
// unavailable.
func (s *Service) knightQueue(ctx context.Context, k *aiv1alpha1.Knight) *KnightQueue {
	stream, err := s.Resolver.TasksStream(ctx, k)
	if err != nil || stream == "" {
		if err != nil {
			s.Log.Error(err, "Could not resolve knight tasks stream", "knight", k.Name)
		}
		return nil
	}
	pending, inFlight, err := s.Bus.ConsumerLoad(ctx, stream, natspkg.KnightTaskConsumerName(k.Name))
	if err != nil {
		s.Log.Error(err, "Could not read knight queue load", "knight", k.Name)
		return nil
	}
	return &KnightQueue{Pending: pending, InFlight: inFlight}
}

// acquireSlot takes one maxInFlight slot without blocking and returns the func
// that gives it back, or ErrBusy when none is free. With no limit configured
// it takes nothing.
func (s *Service) acquireSlot() (release func(), err error) {
	if s.inflight == nil {
		return func() {}, nil
	}
	select {
	case s.inflight <- struct{}{}:
		return func() { <-s.inflight }, nil
	default:
		return nil, ErrBusy
	}
}

// Invoke publishes a task to a knight and waits for its result up to the
// requested timeout. It always returns the task record; the record's status
// says whether the result arrived (Done) or the caller should poll GetTask.
func (s *Service) Invoke(ctx context.Context, knightName string, req InvokeRequest) (*TaskRecord, error) {
	if strings.TrimSpace(req.Task) == "" {
		return nil, fmt.Errorf("%w: task is required", ErrInvalid)
	}
	if len(req.Task) > maxTaskBytes {
		return nil, fmt.Errorf("%w: task exceeds %d bytes", ErrInvalid, maxTaskBytes)
	}
	if req.RunID != "" && !runIDPattern.MatchString(req.RunID) {
		return nil, fmt.Errorf("%w: runId must match %s", ErrInvalid, runIDPattern)
	}
	wait := s.Opts.DefaultTimeout
	if req.TimeoutSeconds != nil {
		if *req.TimeoutSeconds < 0 {
			return nil, fmt.Errorf("%w: timeoutSeconds must be >= 0", ErrInvalid)
		}
		wait = min(time.Duration(*req.TimeoutSeconds)*time.Second, s.Opts.MaxTimeout)
	}
	if err := validIdempotencyKey(req.IdempotencyKey); err != nil {
		return nil, err
	}
	ns, err := s.namespace(req.Namespace)
	if err != nil {
		return nil, err
	}
	if err := s.checkKnight(ctx, ns, knightName); err != nil {
		return nil, err
	}
	var idemKey, fingerprint string
	if req.IdempotencyKey != "" {
		idemKey = idempotencyPrefix + idempotencyHash(ns, knightName, req.IdempotencyKey)
		fingerprint = invokeFingerprint(req)
		if prior, err := s.Bus.GetIdempotency(ctx, idemKey); err == nil {
			rec, stale, err := s.replayInvoke(ctx, idemKey, prior, fingerprint, wait, false)
			if !stale {
				return rec, err
			}
			// An orphaned entry was removed: run this request as a new call.
		} else if !errors.Is(err, ErrNotFound) {
			return nil, fmt.Errorf("%w: idempotency key: %v", ErrUnavailable, err)
		}
	}

	if req.Admit != nil {
		if err := req.Admit(); err != nil {
			return nil, err
		}
	}

	t, err := s.Resolver.resolve(ctx, ns, knightName)
	if err != nil {
		return nil, err
	}
	setRequestTable(ctx, t.RoundTable)
	if t.Knight.Spec.Suspend {
		return nil, fmt.Errorf("%w: knight %s/%s is suspended", ErrUnavailable, ns, knightName)
	}
	model, err := knightpkg.ResolveModel(req.Model, t.ModelAliases,
		knightpkg.EffectiveImage(t.Knight, s.Opts.DefaultKnightImage))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid model for knight %q: %v", ErrInvalid, knightName, err)
	}

	release, err := s.acquireSlot()
	if err != nil {
		return nil, err
	}
	defer release()

	runID := req.RunID
	if runID == "" {
		runID = string(uuid.NewUUID())
	}
	taskID := newTaskID(knightName)
	rec := &TaskRecord{
		TaskID:         taskID,
		RunID:          runID,
		Knight:         knightName,
		Namespace:      ns,
		RoundTable:     t.RoundTable,
		Status:         TaskPending,
		Caller:         callerName(ctx),
		TraceID:        traceIDFrom(ctx),
		RequestedModel: model,
		CreatedAt:      s.now().UTC(),
		ResultSubject:  natspkg.ResultSubject(t.SubjectPrefix, taskID),
		ResultsStream:  t.ResultsStream,
	}

	watch, err := s.Bus.Watch(rec.ResultSubject)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	defer watch.Close()

	// Follow the task's activity for MCP progress before publishing, as the
	// result watch above: a knight that starts at once publishes task.started
	// and its first tool events before a later subscription would exist.
	// Progress is best-effort, so a failure here only drops it.
	var pump *activityPump
	if progressFrom(ctx) != nil && wait > 0 {
		pump = s.newActivityPump(ctx)
		defer pump.close()
		if err := pump.add(taskID, natspkg.ActivitySubject(t.SubjectPrefix, knightName, taskID)); err != nil {
			s.Log.Error(err, "Not reporting task progress", "taskId", taskID)
			pump = nil
		}
	}

	if idemKey != "" {
		entry := IdempotencyEntry{TaskID: taskID, Fingerprint: fingerprint, CreatedAt: s.now().UTC()}
		for attempt := 0; ; attempt++ {
			prior, err := s.Bus.CreateIdempotency(ctx, idemKey, entry)
			if err != nil {
				return nil, fmt.Errorf("%w: idempotency key: %v", ErrUnavailable, err)
			}
			if prior == nil {
				break
			}
			// A concurrent request with the same key won.
			rec, stale, err := s.replayInvoke(ctx, idemKey, prior, fingerprint, wait, true)
			if !stale {
				return rec, err
			}
			if attempt > 0 {
				return nil, fmt.Errorf("%w: the request with this Idempotency-Key is still being started; retry shortly", ErrUnavailable)
			}
		}
	}
	// A failed start must not hold the key: the caller's retry should run.
	releaseKey := func() {
		if idemKey != "" {
			_ = s.Bus.DeleteIdempotency(context.WithoutCancel(ctx), idemKey)
		}
	}
	if err := s.Bus.PutRecord(ctx, rec); err != nil {
		releaseKey()
		return nil, fmt.Errorf("%w: store task: %v", ErrUnavailable, err)
	}
	payload := natspkg.TaskPayload{
		TaskID: taskID,
		RunID:  runID,
		Task:   req.Task,
		Model:  model,
	}
	subject := natspkg.TaskSubject(t.SubjectPrefix, t.Knight.Spec.Domain, knightName)
	if err := s.Bus.Publish(ctx, subject, payload, t.RoundTable); err != nil {
		rec.Status = TaskFailed
		rec.Error = "publish failed: " + err.Error()
		done := s.now().UTC()
		rec.CompletedAt = &done
		_ = s.Bus.PutRecord(context.WithoutCancel(ctx), rec)
		releaseKey()
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	s.Log.Info("Invoked knight", "knight", knightName, "namespace", ns, "taskId", taskID, "runId", runID, "model", model)
	if pump != nil {
		// Report the task's tool calls to an MCP client that asked for progress.
		stop := s.startProgress(ctx, progressFrom(ctx), func(ctx context.Context, emit func(StreamEvent) error) error {
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case data := <-pump.out:
					if err := emit(StreamEvent{Name: "activity", Data: json.RawMessage(data)}); err != nil {
						return err
					}
				}
			}
		})
		defer stop()
	}

	if wait > 0 {
		wctx, cancel := context.WithTimeout(ctx, wait)
		data, err := watch.Next(wctx)
		cancel()
		if err == nil {
			s.complete(ctx, rec, data)
			return rec, nil
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			s.Log.Error(err, "Waiting for result failed", "taskId", taskID)
		}
	}
	// The result may have landed between the subscription and now through a
	// path the watch missed (e.g. a reconnect): check the stream once.
	if data, err := s.Bus.LastResult(ctx, rec.ResultsStream, rec.ResultSubject); err == nil && data != nil {
		s.complete(ctx, rec, data)
	}
	return rec, nil
}

// orphanGrace is how long an idempotency entry may exist without a task
// record before it is treated as left by a crashed first call.
const orphanGrace = 30 * time.Second

// replayInvoke answers a repeated Idempotency-Key with the original task. Like
// the first call it waits up to wait for a pending task's result, which counts
// against maxInFlight unless the caller already holds a slot (hasSlot).
// stale is true when the entry was an orphan (no task record after
// orphanGrace) and this call removed it: the caller should proceed as a new
// call. The removal is conditional on the revision read, so when another retry
// already replaced the entry the key is read again instead.
func (s *Service) replayInvoke(ctx context.Context, idemKey string, prior *IdempotencyEntry, fingerprint string, wait time.Duration, hasSlot bool) (rec *TaskRecord, stale bool, err error) {
	for range 3 {
		if prior.Fingerprint != fingerprint {
			return nil, false, fmt.Errorf("%w: Idempotency-Key was already used with a different request (task, model or runId)", ErrUnprocessable)
		}
		rec, err = s.GetTask(ctx, prior.TaskID)
		if errors.Is(err, ErrNotFound) {
			if prior.CreatedAt.IsZero() || s.now().Sub(prior.CreatedAt) <= orphanGrace {
				return nil, false, fmt.Errorf("%w: the request with this Idempotency-Key is still being started; retry shortly", ErrUnavailable)
			}
			deleted, derr := s.Bus.DeleteIdempotencyAt(context.WithoutCancel(ctx), idemKey, prior.Revision)
			if derr != nil {
				return nil, false, fmt.Errorf("%w: idempotency key: %v", ErrUnavailable, derr)
			}
			if deleted {
				return nil, true, nil
			}
			// Someone else replaced the entry: look at theirs.
			next, gerr := s.Bus.GetIdempotency(ctx, idemKey)
			if errors.Is(gerr, ErrNotFound) {
				return nil, true, nil
			}
			if gerr != nil {
				return nil, false, fmt.Errorf("%w: idempotency key: %v", ErrUnavailable, gerr)
			}
			prior = next
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if !rec.Done() && wait > 0 {
			if !hasSlot {
				release, err := s.acquireSlot()
				if err != nil {
					return nil, false, err
				}
				defer release()
			}
			s.waitReplay(ctx, rec, wait)
		}
		rec.Replayed = true
		return rec, false, nil
	}
	return nil, false, fmt.Errorf("%w: the request with this Idempotency-Key is still being started; retry shortly", ErrUnavailable)
}

// waitReplay waits up to wait for a pending task's result and completes rec
// from it.
func (s *Service) waitReplay(ctx context.Context, rec *TaskRecord, wait time.Duration) {
	watch, err := s.Bus.Watch(rec.ResultSubject)
	if err != nil {
		s.Log.Error(err, "Watching result for replay failed", "taskId", rec.TaskID)
		return
	}
	defer watch.Close()
	// The result may have landed before the watch existed.
	if data, err := s.Bus.LastResult(ctx, rec.ResultsStream, rec.ResultSubject); err == nil && data != nil {
		s.complete(ctx, rec, data)
		return
	}
	wctx, cancel := context.WithTimeout(ctx, wait)
	data, err := watch.Next(wctx)
	cancel()
	if err == nil {
		s.complete(ctx, rec, data)
		return
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		s.Log.Error(err, "Waiting for replayed result failed", "taskId", rec.TaskID)
	}
	if data, err := s.Bus.LastResult(ctx, rec.ResultsStream, rec.ResultSubject); err == nil && data != nil {
		s.complete(ctx, rec, data)
	}
}

// maxIdempotencyKeyLen bounds an Idempotency-Key.
const maxIdempotencyKeyLen = 255

// validIdempotencyKey accepts an empty key or up to 255 printable ASCII
// characters.
func validIdempotencyKey(k string) error {
	if len(k) > maxIdempotencyKeyLen {
		return fmt.Errorf("%w: Idempotency-Key exceeds %d characters", ErrInvalid, maxIdempotencyKeyLen)
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x20 || k[i] > 0x7e {
			return fmt.Errorf("%w: Idempotency-Key must be printable ASCII", ErrInvalid)
		}
	}
	return nil
}

// idempotencyHash is the hex sha256 of namespace/target/key.
func idempotencyHash(ns, target, key string) string {
	sum := sha256.Sum256([]byte(ns + "/" + target + "/" + key))
	return hex.EncodeToString(sum[:])
}

// invokeFingerprint identifies an invoke request's content.
func invokeFingerprint(req InvokeRequest) string {
	sum := sha256.Sum256([]byte(req.Task + "\x00" + req.Model + "\x00" + req.RunID))
	return hex.EncodeToString(sum[:])
}

// GetTask returns a task, reading its result from the results stream if it
// hasn't been recorded yet.
func (s *Service) GetTask(ctx context.Context, taskID string) (*TaskRecord, error) {
	if !taskIDPattern.MatchString(taskID) {
		return nil, fmt.Errorf("%w: task %q", ErrNotFound, taskID)
	}
	rec, err := s.Bus.GetRecord(ctx, taskID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, fmt.Errorf("%w: task %q", ErrNotFound, taskID)
		}
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	if !s.taskGranted(ctx, rec) {
		return nil, s.refuse(ctx, fmt.Sprintf("task %q", taskID), "task's RoundTable is not granted")
	}
	setRequestTable(ctx, rec.RoundTable)
	if !rec.Done() {
		data, err := s.Bus.LastResult(ctx, rec.ResultsStream, rec.ResultSubject)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		if data != nil {
			s.complete(ctx, rec, data)
		}
	}
	return rec, nil
}

// TaskFilter narrows ListTasks.
type TaskFilter struct {
	Knight string     `json:"knight,omitempty" jsonschema:"only tasks for this knight"`
	RunID  string     `json:"runId,omitempty" jsonschema:"only tasks of this conversation (runId)"`
	Status TaskStatus `json:"status,omitempty" jsonschema:"only tasks in this status: pending, succeeded or failed"`
	Limit  int        `json:"limit,omitempty" jsonschema:"maximum number of tasks to return (default 20, max 200)"`
	Since  string     `json:"since,omitempty" jsonschema:"only tasks created at or after this time (RFC 3339)"`
	Until  string     `json:"until,omitempty" jsonschema:"only tasks created before this time (RFC 3339)"`
	Cursor string     `json:"cursor,omitempty" jsonschema:"opaque cursor: the nextCursor of the previous page"`
}

// TaskPage is one page of ListTasksPage.
type TaskPage struct {
	Tasks []*TaskRecord
	// NextCursor is set when more tasks follow this page.
	NextCursor string
}

const taskCursorVersion = "v1"

func encodeTaskCursor(created time.Time, id string) string {
	return base64.RawURLEncoding.EncodeToString(
		[]byte(taskCursorVersion + "|" + strconv.FormatInt(created.UnixNano(), 10) + "|" + id))
}

func decodeTaskCursor(c string) (time.Time, string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(c)
	parts := strings.SplitN(string(raw), "|", 3)
	if err != nil || len(parts) != 3 || parts[0] != taskCursorVersion || parts[2] == "" {
		return time.Time{}, "", fmt.Errorf("%w: cursor is not valid", ErrInvalid)
	}
	n, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("%w: cursor is not valid", ErrInvalid)
	}
	return time.Unix(0, n), parts[2], nil
}

// ListTasks returns recorded tasks, newest first. Records are as stored:
// call GetTask to refresh a pending one.
func (s *Service) ListTasks(ctx context.Context, f TaskFilter) ([]*TaskRecord, error) {
	p, err := s.ListTasksPage(ctx, f)
	if err != nil {
		return nil, err
	}
	return p.Tasks, nil
}

// ListTasksPage is ListTasks plus the cursor of the next page. since
// (inclusive) and until (exclusive) bound the creation time. The bucket's
// entries are read but only the records of the page (plus one probe for the
// next page) are fully decoded.
func (s *Service) ListTasksPage(ctx context.Context, f TaskFilter) (*TaskPage, error) {
	q := RecordQuery{}
	var err error
	if f.Since != "" {
		if q.Since, err = parseRunTime("since", f.Since); err != nil {
			return nil, err
		}
	}
	if f.Until != "" {
		if q.Until, err = parseRunTime("until", f.Until); err != nil {
			return nil, err
		}
	}
	if f.Cursor != "" {
		q.HasAfter = true
		if q.AfterTime, q.AfterID, err = decodeTaskCursor(f.Cursor); err != nil {
			return nil, err
		}
	}
	limit := f.Limit
	if limit <= 0 {
		limit = defaultListLimit
	}
	limit = min(limit, maxListLimit)
	q.Limit = limit + 1
	q.Match = func(r *TaskRecord) bool {
		return (f.Knight == "" || r.Knight == f.Knight) &&
			(f.RunID == "" || r.RunID == f.RunID) &&
			(f.Status == "" || r.Status == f.Status) && s.taskGranted(ctx, r)
	}
	recs, err := s.Bus.ListRecordsPage(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	page := &TaskPage{Tasks: recs}
	if len(recs) > limit {
		page.Tasks = recs[:limit]
		last := page.Tasks[limit-1]
		page.NextCursor = encodeTaskCursor(last.CreatedAt, last.TaskID)
	}
	return page, nil
}

// complete fills rec from a result message and stores it. A malformed result
// marks the task failed rather than leaving it pending forever.
func (s *Service) complete(ctx context.Context, rec *TaskRecord, data []byte) {
	var res natspkg.TaskResult
	if err := json.Unmarshal(data, &res); err != nil {
		rec.Status = TaskFailed
		rec.Error = "malformed result: " + err.Error()
	} else {
		rec.Output = res.GetOutput()
		rec.Model = res.Model
		rec.Cost, rec.Billing, rec.DurationMs = res.Cost, res.Billing, res.DurationMs
		rec.Tokens, rec.Turns = res.Tokens, int(res.Turns)
		if res.ToolCalls != nil {
			n := int(*res.ToolCalls)
			rec.ToolCalls = &n
		}
		st := res.Structured()
		rec.PRs, rec.Verdict = st.PRs, st.Verdict
		switch e := res.GetError(); {
		case e != "":
			rec.Status = TaskFailed
			rec.Error = e
		case strings.TrimSpace(rec.Output) == "":
			rec.Status = TaskFailed
			rec.Error = "knight returned empty output"
		default:
			rec.Status = TaskSucceeded
		}
		rec.UsageLimited = res.QuotaRefused() && rec.Status == TaskFailed
	}
	done := s.now().UTC()
	rec.CompletedAt = &done
	if err := s.Bus.PutRecord(ctx, rec); err != nil {
		// Keep the result in the stream so GET can still find it.
		s.Log.Error(err, "Failed to store task result", "taskId", rec.TaskID)
		return
	}
	if err := s.Bus.Discard(ctx, rec.ResultsStream, rec.ResultSubject); err != nil {
		s.Log.Error(err, "Failed to discard recorded result from the results stream", "taskId", rec.TaskID)
	}
}

// TaskIDPrefix starts every task ID the gateway's single-task path makes.
const TaskIDPrefix = "invoke-"

// newTaskID returns "invoke-<knight>-<unix ms>-<random>".
func newTaskID(knight string) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s%s-%d-%s", TaskIDPrefix, knight, time.Now().UnixMilli(), hex.EncodeToString(b[:]))
}
