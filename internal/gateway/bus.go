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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/roundtable-k8s/roundtable/internal/deadletter"
	"github.com/roundtable-k8s/roundtable/pkg/metrics"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
	"github.com/roundtable-k8s/roundtable/pkg/usage"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// Bus is the gateway's NATS side.
type Bus interface {
	// Watch subscribes to a result subject. Call it before publishing the
	// task so a fast result can't be missed.
	Watch(subject string) (ResultWatch, error)
	// Publish publishes a task through JetStream, so it fails when no
	// stream captures the subject.
	Publish(ctx context.Context, subject string, payload natspkg.TaskPayload, table string) error
	// PublishEvent publishes an event to subject through JetStream, expecting
	// it to land in stream. A non-empty msgID becomes Nats-Msg-Id, so a
	// repeat within the stream's duplicate window is dropped: duplicate is
	// then true and seq is the original's sequence.
	PublishEvent(ctx context.Context, stream, subject string, data []byte, header nats.Header, msgID string) (seq uint64, duplicate bool, err error)
	// LastResult returns the newest message on subject in stream, or nil
	// when there is none. It never consumes or acknowledges the message.
	LastResult(ctx context.Context, stream, subject string) ([]byte, error)
	// Discard removes a result that has been recorded from a WorkQueue
	// stream, standing in for the ack nobody else will send. Results in
	// Limits/Interest streams are left to the stream's own retention.
	Discard(ctx context.Context, stream, subject string) error
	// ConsumerLoad returns the tasks queued (pending) and delivered but not
	// yet acknowledged (ackPending) on a durable consumer. A consumer that
	// does not exist yet reports zeros.
	ConsumerLoad(ctx context.Context, stream, consumer string) (pending, ackPending uint64, err error)

	// PutRecord stores a task record.
	PutRecord(ctx context.Context, rec *TaskRecord) error
	// GetRecord loads a task record; ErrNotFound when it doesn't exist.
	GetRecord(ctx context.Context, taskID string) (*TaskRecord, error)
	// ListRecords returns every stored task record.
	ListRecords(ctx context.Context) ([]*TaskRecord, error)
	// ListRecordsPage returns the records of the query, newest first, up to
	// q.Limit, decoding no more than the page needs.
	ListRecordsPage(ctx context.Context, q RecordQuery) ([]*TaskRecord, error)

	// GetIdempotency loads the entry stored for an idempotency key;
	// ErrNotFound when there is none.
	GetIdempotency(ctx context.Context, key string) (*IdempotencyEntry, error)
	// CreateIdempotency stores e under key unless the key exists. When it
	// does, the stored entry is returned and nothing is written.
	CreateIdempotency(ctx context.Context, key string, e IdempotencyEntry) (existing *IdempotencyEntry, err error)
	// DeleteIdempotency removes an idempotency key.
	DeleteIdempotency(ctx context.Context, key string) error
	// DeleteIdempotencyAt removes the key only if it is still at revision
	// rev (an entry's Revision); deleted is false when it has changed.
	DeleteIdempotencyAt(ctx context.Context, key string, rev uint64) (deleted bool, err error)

	// DeadLetterRecords returns the state of every dead-letter entry.
	DeadLetterRecords(ctx context.Context) ([]DeadLetterRecord, error)
	// DeadLetterEntry returns the entry body stored at a record's subject,
	// or nil when it has aged out of the dead-letter stream.
	DeadLetterEntry(ctx context.Context, subject string) (*deadletter.Entry, error)
	// UpdateDeadLetterRecord stores rec if the key is still at revision;
	// errStaleRevision when somebody else changed it first.
	UpdateDeadLetterRecord(ctx context.Context, key string, rec deadletter.Record, revision uint64) error
}

// DeadLetterRecord is a dead-letter entry's KV state with its key and revision.
type DeadLetterRecord struct {
	Key      string
	Revision uint64
	deadletter.Record
}

// errStaleRevision is a lost compare-and-set on a dead-letter record.
var errStaleRevision = errors.New("dead-letter record changed")

// ResultWatch waits for messages on one subject.
type ResultWatch interface {
	// Next returns the next message's data or the context's error.
	Next(ctx context.Context) ([]byte, error)
	// Close stops the watch.
	Close()
}

// NATSBus implements Bus on a NATS connection with JetStream. Task records
// live in a JetStream KV bucket so every gateway replica sees them and they
// survive restarts.
type NATSBus struct {
	nc *nats.Conn
	js jetstream.JetStream
	kv jetstream.KeyValue
	// usage, when set, receives a usage record for every task record that
	// reaches a final status.
	usage *usage.Store

	// onDecode, when set (tests), is called for every record fully decoded by ListRecordsPage.
	onDecode func()

	streamMu sync.Mutex
	streams  map[string]jetstream.Stream
}

// stream returns the cached handle for a stream, looking it up on first use.
func (b *NATSBus) stream(ctx context.Context, name string) (jetstream.Stream, error) {
	b.streamMu.Lock()
	st, ok := b.streams[name]
	b.streamMu.Unlock()
	if ok {
		return st, nil
	}
	st, err := b.js.Stream(ctx, name)
	if err != nil {
		return nil, err
	}
	b.streamMu.Lock()
	if b.streams == nil {
		b.streams = map[string]jetstream.Stream{}
	}
	b.streams[name] = st
	b.streamMu.Unlock()
	return st, nil
}

// forgetStream drops a cached handle so the next use fetches it afresh.
func (b *NATSBus) forgetStream(name string) {
	b.streamMu.Lock()
	delete(b.streams, name)
	b.streamMu.Unlock()
}

// dropStream forgets a cached handle once its stream is gone.
func (b *NATSBus) dropStream(name string, err error) {
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		b.streamMu.Lock()
		delete(b.streams, name)
		b.streamMu.Unlock()
	}
}

// NewNATSBus binds to (or creates) the task-record KV bucket. ttl bounds how
// long records are kept.
//
// With WithUsage the bus also keeps a usage record for each finished task.
func NewNATSBus(ctx context.Context, nc *nats.Conn, bucket string, ttl time.Duration, opts ...BusOption) (*NATSBus, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("JetStream context: %w", err)
	}
	kv, err := js.KeyValue(ctx, bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		kv, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:      bucket,
			Description: "Round Table gateway task records",
			History:     1,
			TTL:         ttl,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("KV bucket %s: %w", bucket, err)
	}
	b := &NATSBus{nc: nc, js: js, kv: kv}
	for _, o := range opts {
		if err := o(ctx, b); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// BusOption configures NewNATSBus.
type BusOption func(ctx context.Context, b *NATSBus) error

// WithUsage makes the bus write a usage record to the usage bucket (created
// with ttl when missing) for every task record that reaches a final status.
func WithUsage(bucket string, ttl time.Duration) BusOption {
	return func(ctx context.Context, b *NATSBus) error {
		// Usage recording never fails the bus: without the bucket, tasks
		// still run and are recorded, only their usage records are missing.
		st, err := usage.Open(ctx, b.js, bucket, ttl)
		if err != nil {
			metrics.UsageRecordWriteFailuresTotal.Inc()
			logf.Log.WithName("usage").Error(err, "Usage bucket unavailable; continuing without usage records", "bucket", bucket)
			return nil
		}
		b.usage = st
		return nil
	}
}

// Watch implements Bus.
func (b *NATSBus) Watch(subject string) (ResultWatch, error) {
	// A core subscription sees the knight's publish whether or not (and
	// however) a stream also stores it, and creates no JetStream consumer,
	// so it can't clash with WorkQueue streams' one-consumer-per-subject rule.
	sub, err := b.nc.SubscribeSync(subject)
	if err != nil {
		return nil, fmt.Errorf("subscribe %s: %w", subject, err)
	}
	// Make sure the server has registered the interest before we publish.
	if err := b.nc.Flush(); err != nil {
		_ = sub.Unsubscribe()
		return nil, fmt.Errorf("flush: %w", err)
	}
	return &natsWatch{sub: sub}, nil
}

type natsWatch struct{ sub *nats.Subscription }

func (w *natsWatch) Next(ctx context.Context) ([]byte, error) {
	msg, err := w.sub.NextMsgWithContext(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	return msg.Data, nil
}

func (w *natsWatch) Close() { _ = w.sub.Unsubscribe() }

// Publish implements Bus.
func (b *NATSBus) Publish(ctx context.Context, subject string, payload natspkg.TaskPayload, table string) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	// Every invoke and dead-letter retry mints a new task id, so the id as
	// the message id only drops a repeat of the same publish (#1154).
	if _, err := natspkg.PublishTraced(ctx, b.js, subject, data, payload.TaskID, natspkg.WithTable(table), natspkg.WithMsgID(payload.TaskID)); err != nil {
		return fmt.Errorf("publish %s: %w", subject, err)
	}
	return nil
}

// PublishEvent implements Bus.
func (b *NATSBus) PublishEvent(ctx context.Context, stream, subject string, data []byte, header nats.Header, msgID string) (uint64, bool, error) {
	msg := &nats.Msg{Subject: subject, Data: data, Header: header}
	opts := []jetstream.PublishOpt{jetstream.WithExpectStream(stream)}
	if msgID != "" {
		opts = append(opts, jetstream.WithMsgID(msgID))
	}
	ack, err := b.js.PublishMsg(ctx, msg, opts...)
	if err != nil {
		return 0, false, fmt.Errorf("publish %s: %w", subject, err)
	}
	return ack.Sequence, ack.Duplicate, nil
}

// ConsumerLoad implements Bus.
func (b *NATSBus) ConsumerLoad(ctx context.Context, stream, consumer string) (uint64, uint64, error) {
	return natspkg.ConsumerLoad(ctx, b.js, stream, consumer)
}

// LastResult implements Bus.
func (b *NATSBus) LastResult(ctx context.Context, stream, subject string) ([]byte, error) {
	if stream == "" {
		return nil, nil
	}
	st, err := b.stream(ctx, stream)
	if err != nil {
		return nil, fmt.Errorf("read %s from stream %s: %w", subject, stream, err)
	}
	msg, err := st.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		b.dropStream(stream, err)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s from stream %s: %w", subject, stream, err)
	}
	return msg.Data, nil
}

// Discard implements Bus. It looks the result up with retries: a result can
// reach the gateway over core NATS before JetStream has stored it in the
// results stream, so the first lookup may find nothing even though the
// message is on its way.
func (b *NATSBus) Discard(ctx context.Context, stream, subject string) error {
	if stream == "" {
		return nil
	}
	st, err := b.stream(ctx, stream)
	if err != nil {
		return fmt.Errorf("stream info %s: %w", stream, err)
	}
	// The cached handle's retention can be stale (the stream may have been
	// recreated under the same name), so read the live info, which also
	// refreshes the handle.
	info, err := st.Info(ctx)
	if err != nil {
		b.forgetStream(stream)
		return fmt.Errorf("stream info %s: %w", stream, err)
	}
	if info.Config.Retention != jetstream.WorkQueuePolicy {
		return nil
	}
	msg, err := lastMsgWithRetry(ctx, st, subject)
	if err != nil {
		b.dropStream(stream, err)
		return err
	}
	if msg == nil {
		return nil
	}
	if err := st.DeleteMsg(ctx, msg.Sequence); err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
		b.forgetStream(stream)
		return fmt.Errorf("delete %s seq %d: %w", stream, msg.Sequence, err)
	}
	return nil
}

// Package variables so tests can change the lookup window.
var (
	// discardLookupAttempts is how many times Discard looks for the result.
	discardLookupAttempts = 10
	// discardLookupWait is the pause between two lookups.
	discardLookupWait = 20 * time.Millisecond
)

// lastMsgWithRetry returns the last message stored on subject, or nil when
// none shows up after discardLookupAttempts lookups. Only not-found is
// retried; any other error, or ctx ending, is returned.
func lastMsgWithRetry(ctx context.Context, st jetstream.Stream, subject string) (*jetstream.RawStreamMsg, error) {
	for attempt := 1; ; attempt++ {
		msg, err := st.GetLastMsgForSubject(ctx, subject)
		if err == nil {
			return msg, nil
		}
		if !errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil, err
		}
		if attempt >= discardLookupAttempts {
			return nil, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(discardLookupWait):
		}
	}
}

// PutRecord implements Bus.
func (b *NATSBus) PutRecord(ctx context.Context, rec *TaskRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err = b.kv.Put(ctx, rec.TaskID, data); err != nil {
		return err
	}
	b.putUsage(ctx, rec)
	return nil
}

// putUsage writes the usage record of a finished task. A failure is logged
// and counted; it never fails the task.
func (b *NATSBus) putUsage(ctx context.Context, rec *TaskRecord) {
	if b.usage == nil || !rec.Done() {
		return
	}
	if err := b.usage.Put(context.WithoutCancel(ctx), UsageOf(rec)); err != nil {
		metrics.UsageRecordWriteFailuresTotal.Inc()
		logf.Log.WithName("usage").Error(err, "Failed to write usage record", "taskId", rec.TaskID)
	}
}

// BackfillUsage writes the usage records missing for the finished task
// records in the task bucket. It never overwrites a record, so it is safe to
// run on every start. It returns how many records it wrote.
func (b *NATSBus) BackfillUsage(ctx context.Context) (int, error) {
	if b.usage == nil {
		return 0, nil
	}
	recs, err := b.ListRecords(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, rec := range recs {
		if !rec.Done() {
			continue
		}
		ok, err := b.usage.PutIfAbsent(ctx, UsageOf(rec))
		if err != nil {
			metrics.UsageRecordWriteFailuresTotal.Inc()
			logf.Log.WithName("usage").Error(err, "Failed to backfill usage record", "taskId", rec.TaskID)
			continue
		}
		if ok {
			n++
		}
	}
	return n, nil
}

// GetRecord implements Bus.
func (b *NATSBus) GetRecord(ctx context.Context, taskID string) (*TaskRecord, error) {
	entry, err := b.kv.Get(ctx, taskID)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	var rec TaskRecord
	if err := json.Unmarshal(entry.Value(), &rec); err != nil {
		return nil, fmt.Errorf("decode task %s: %w", taskID, err)
	}
	return &rec, nil
}

// idempotencyPrefix namespaces idempotency keys in the task KV bucket.
const idempotencyPrefix = "idempotency/"

// GetIdempotency implements Bus.
func (b *NATSBus) GetIdempotency(ctx context.Context, key string) (*IdempotencyEntry, error) {
	entry, err := b.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	var e IdempotencyEntry
	if err := json.Unmarshal(entry.Value(), &e); err != nil {
		return nil, fmt.Errorf("decode idempotency key: %w", err)
	}
	e.Revision = entry.Revision()
	return &e, nil
}

// CreateIdempotency implements Bus.
func (b *NATSBus) CreateIdempotency(ctx context.Context, key string, e IdempotencyEntry) (*IdempotencyEntry, error) {
	data, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	if _, err := b.kv.Create(ctx, key, data); err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return b.GetIdempotency(ctx, key)
		}
		return nil, err
	}
	return nil, nil
}

// DeleteIdempotency implements Bus.
func (b *NATSBus) DeleteIdempotency(ctx context.Context, key string) error {
	err := b.kv.Delete(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	return err
}

// DeleteIdempotencyAt implements Bus.
func (b *NATSBus) DeleteIdempotencyAt(ctx context.Context, key string, rev uint64) (bool, error) {
	err := b.kv.Delete(ctx, key, jetstream.LastRevision(rev))
	if err == nil {
		return true, nil
	}
	var apiErr *jetstream.APIError
	if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyExists) ||
		(errors.As(err, &apiErr) && apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence) {
		return false, nil
	}
	return false, err
}

// drainKV reads every live entry of kv with one watch: it collects entries
// until the initial-values-done marker and then stops the watcher, so the cost
// is one consumer rather than one request per key.
func drainKV(ctx context.Context, kv jetstream.KeyValue) ([]jetstream.KeyValueEntry, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w, err := kv.WatchAll(ctx, jetstream.IgnoreDeletes())
	if err != nil {
		return nil, err
	}
	defer func() { _ = w.Stop() }()
	var out []jetstream.KeyValueEntry
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case ent, ok := <-w.Updates():
			if !ok {
				return nil, errors.New("KV watch closed before initial values were read")
			}
			if ent == nil {
				return out, nil
			}
			out = append(out, ent)
		}
	}
}

// ListRecords implements Bus.
func (b *NATSBus) ListRecords(ctx context.Context) ([]*TaskRecord, error) {
	entries, err := drainKV(ctx, b.kv)
	if err != nil {
		return nil, err
	}
	out := make([]*TaskRecord, 0, len(entries))
	for _, ent := range entries {
		if strings.HasPrefix(ent.Key(), idempotencyPrefix) {
			continue
		}
		var rec TaskRecord
		if err := json.Unmarshal(ent.Value(), &rec); err != nil {
			continue // not a record we understand
		}
		out = append(out, &rec)
	}
	return out, nil
}

// RecordQuery bounds ListRecordsPage.
type RecordQuery struct {
	// Since (inclusive) and Until (exclusive) bound the record's creation
	// time; the zero time is no bound.
	Since, Until time.Time
	// After resumes after a record: only records older than AfterTime (or as
	// old with a smaller task ID) are returned. Used when HasAfter is set.
	HasAfter  bool
	AfterTime time.Time
	AfterID   string
	// Match filters decoded records; nil keeps all.
	Match func(*TaskRecord) bool
	// Limit is the number of matching records to return; 0 means all.
	Limit int
}

// recordHead is the part of a record that places it in the list order.
type recordHead struct {
	TaskID    string    `json:"taskId"`
	CreatedAt time.Time `json:"createdAt"`
}

// ListRecordsPage implements Bus. The bucket's entries are read (the KV has
// no index), but a record is fully decoded only when it can be on the page:
// an entry last written before q.Since cannot have been created in range, the
// rest are placed by their creation time alone, and are decoded newest first
// until the page is full.
func (b *NATSBus) ListRecordsPage(ctx context.Context, q RecordQuery) ([]*TaskRecord, error) {
	entries, err := drainKV(ctx, b.kv)
	if err != nil {
		return nil, err
	}
	type cand struct {
		head recordHead
		val  []byte
	}
	cands := make([]cand, 0, len(entries))
	for _, ent := range entries {
		if strings.HasPrefix(ent.Key(), idempotencyPrefix) {
			continue
		}
		// A record is written at or after its creation.
		if !q.Since.IsZero() && ent.Created().Before(q.Since) {
			continue
		}
		var h recordHead
		if err := json.Unmarshal(ent.Value(), &h); err != nil {
			continue // not a record we understand
		}
		c := h.CreatedAt
		if (!q.Since.IsZero() && c.Before(q.Since)) || (!q.Until.IsZero() && !c.Before(q.Until)) {
			continue
		}
		if q.HasAfter {
			if cmp := c.Compare(q.AfterTime); cmp > 0 || (cmp == 0 && h.TaskID >= q.AfterID) {
				continue
			}
		}
		cands = append(cands, cand{h, ent.Value()})
	}
	slices.SortFunc(cands, func(a, b cand) int {
		if c := b.head.CreatedAt.Compare(a.head.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(b.head.TaskID, a.head.TaskID)
	})
	var out []*TaskRecord
	for _, c := range cands {
		if b.onDecode != nil {
			b.onDecode()
		}
		var rec TaskRecord
		if err := json.Unmarshal(c.val, &rec); err != nil {
			continue
		}
		if q.Match != nil && !q.Match(&rec) {
			continue
		}
		out = append(out, &rec)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out, nil
}

// deadLetterKV binds the operator's dead-letter state bucket; nil when the
// operator hasn't created it yet (no table has dead-lettering).
func (b *NATSBus) deadLetterKV(ctx context.Context) (jetstream.KeyValue, error) {
	kv, err := b.js.KeyValue(ctx, deadletter.KVBucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		return nil, nil
	}
	return kv, err
}

// DeadLetterRecords implements Bus.
func (b *NATSBus) DeadLetterRecords(ctx context.Context) ([]DeadLetterRecord, error) {
	kv, err := b.deadLetterKV(ctx)
	if err != nil || kv == nil {
		return nil, err
	}
	entries, err := drainKV(ctx, kv)
	if err != nil {
		return nil, err
	}
	out := make([]DeadLetterRecord, 0, len(entries))
	for _, ent := range entries {
		if op := ent.Operation(); op == jetstream.KeyValueDelete || op == jetstream.KeyValuePurge {
			continue
		}
		rec := DeadLetterRecord{Key: ent.Key(), Revision: ent.Revision()}
		if err := json.Unmarshal(ent.Value(), &rec.Record); err != nil {
			continue // not a record we understand
		}
		out = append(out, rec)
	}
	return out, nil
}

// DeadLetterEntry implements Bus.
func (b *NATSBus) DeadLetterEntry(ctx context.Context, subject string) (*deadletter.Entry, error) {
	stream, err := b.js.StreamNameBySubject(ctx, subject)
	if err != nil {
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, nil
		}
		return nil, err
	}
	st, err := b.js.Stream(ctx, stream)
	if err != nil {
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, nil
		}
		return nil, err
	}
	msg, err := st.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil, nil
		}
		return nil, err
	}
	var e deadletter.Entry
	if err := json.Unmarshal(msg.Data, &e); err != nil {
		return nil, fmt.Errorf("decode dead-letter entry %s: %w", subject, err)
	}
	return &e, nil
}

// UpdateDeadLetterRecord implements Bus.
func (b *NATSBus) UpdateDeadLetterRecord(ctx context.Context, key string, rec deadletter.Record, revision uint64) error {
	kv, err := b.deadLetterKV(ctx)
	if err != nil {
		return err
	}
	if kv == nil {
		return ErrNotFound
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err := kv.Update(ctx, key, data, revision); err != nil {
		var api *jetstream.APIError
		if errors.Is(err, jetstream.ErrKeyExists) || (errors.As(err, &api) && api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence) {
			return errStaleRevision
		}
		return err
	}
	return nil
}

// UsageRecords returns every usage record held; nil when usage recording is
// off.
func (b *NATSBus) UsageRecords(ctx context.Context) ([]*usage.Record, error) {
	if b.usage == nil {
		return nil, nil
	}
	return b.usage.All(ctx)
}
