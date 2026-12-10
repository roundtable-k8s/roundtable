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

// Package usage defines the usage record the table keeps for every finished
// piece of work, and the KV bucket it lives in. Both the gateway and the
// operator import it, so the record has one shape and one store.
//
// A record holds numbers and names only: no prompt, output or error text.
package usage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	// DefaultBucket is the KV bucket usage records are kept in (chart value
	// gateway.usageBucket).
	DefaultBucket = "roundtable_usage"
	// DefaultTTL is how long usage records are kept (chart value
	// gateway.usageTTL): 30 days.
	DefaultTTL = 720 * time.Hour

	// KindTask is a gateway invocation or a knight-target Trigger task.
	KindTask = "task"
	// KindStep is a chain step.
	KindStep = "step"
)

// Tokens are the token counts of a piece of work, by type.
type Tokens struct {
	Input      int64 `json:"input"`
	Output     int64 `json:"output"`
	CacheRead  int64 `json:"cacheRead"`
	CacheWrite int64 `json:"cacheWrite"`
}

// Record is the usage of one finished task or chain step.
type Record struct {
	TaskID    string `json:"taskId"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Table     string `json:"table,omitempty"`
	Knight    string `json:"knight,omitempty"`
	Model     string `json:"model,omitempty"`
	Billing   string `json:"billing,omitempty"`
	// Status is the outcome ("succeeded", "failed", ...).
	Status     string  `json:"status"`
	CostUSD    float64 `json:"costUSD"`
	Tokens     Tokens  `json:"tokens"`
	DurationMs float64 `json:"durationMs"`
	Turns      int     `json:"turns"`
	ToolCalls  int     `json:"toolCalls"`
	// CompletedAt is when the work finished.
	CompletedAt time.Time `json:"completedAt"`

	// Chain, Run and Step locate a chain step (Kind "step").
	Chain string `json:"chain,omitempty"`
	Run   string `json:"run,omitempty"`
	Step  string `json:"step,omitempty"`

	// Backfilled marks a record rebuilt from a Chain's status rather than
	// written when the result arrived.
	Backfilled bool `json:"backfilled,omitempty"`
}

// Store is the usage KV bucket.
type Store struct {
	kv jetstream.KeyValue
}

// Open binds to (or creates) the usage bucket. ttl bounds how long records
// are kept; zero or negative means DefaultTTL.
func Open(ctx context.Context, js jetstream.JetStream, bucket string, ttl time.Duration) (*Store, error) {
	if bucket == "" {
		bucket = DefaultBucket
	}
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	kv, err := js.KeyValue(ctx, bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		kv, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:      bucket,
			Description: "Round Table usage records",
			History:     1,
			TTL:         ttl,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("usage KV bucket %s: %w", bucket, err)
	}
	return &Store{kv: kv}, nil
}

// Put stores rec under its task id. Writing the same task id again replaces
// the record, so it stays one record.
func (s *Store) Put(ctx context.Context, rec *Record) error {
	if rec.TaskID == "" {
		return errors.New("usage record has no task id")
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	_, err = s.kv.Put(ctx, rec.TaskID, data)
	return err
}

// PutIfAbsent stores rec unless a record of that task id exists; written
// tells which happened.
func (s *Store) PutIfAbsent(ctx context.Context, rec *Record) (written bool, err error) {
	data, err := json.Marshal(rec)
	if err != nil {
		return false, err
	}
	if _, err := s.kv.Create(ctx, rec.TaskID, data); err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// Keys lists the task ids that have a record.
func (s *Store) Keys(ctx context.Context) ([]string, error) {
	keys, err := s.kv.Keys(ctx)
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		return nil, nil
	}
	return keys, err
}

// Get loads the record of a task id; ErrNotFound when there is none.
func (s *Store) Get(ctx context.Context, taskID string) (*Record, error) {
	e, err := s.kv.Get(ctx, taskID)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	var rec Record
	if err := json.Unmarshal(e.Value(), &rec); err != nil {
		return nil, fmt.Errorf("decode usage %s: %w", taskID, err)
	}
	return &rec, nil
}

// ErrNotFound is returned by Get for a task id with no record.
var ErrNotFound = errors.New("usage record not found")

// All returns every record held. Records that no longer decode are skipped.
func (s *Store) All(ctx context.Context) ([]*Record, error) {
	w, err := s.kv.Watch(ctx, ">", jetstream.IgnoreDeletes())
	if err != nil {
		return nil, err
	}
	defer func() { _ = w.Stop() }()
	var out []*Record
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case e := <-w.Updates():
			if e == nil { // end of the initial values
				return out, nil
			}
			var rec Record
			if err := json.Unmarshal(e.Value(), &rec); err != nil {
				continue
			}
			out = append(out, &rec)
		}
	}
}
