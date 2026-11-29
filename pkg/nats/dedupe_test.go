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

package nats

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/go-logr/logr"
	natstest "github.com/nats-io/nats-server/v2/test"
)

func tasksStreamConfig() StreamConfig {
	return StreamConfig{
		Name: "rt_tasks", Subjects: []string{"rt.tasks.>"},
		Retention: RetentionWorkQueue, Storage: StorageFile,
		Duplicates: TaskDuplicateWindow,
	}
}

func streamMsgs(t *testing.T, c *JetStreamClient, stream string) uint64 {
	t.Helper()
	info, err := c.StreamInfo(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

// A task published twice under the same message id is stored once, and the
// second publish is acked with the first copy's sequence (#1154).
func TestPublishWithMsgIDDeduplicates(t *testing.T) {
	ctx := context.Background()
	c := connectTestClient(t)
	if _, err := c.EnsureStream(ctx, tasksStreamConfig()); err != nil {
		t.Fatal(err)
	}
	p := TaskPayload{TaskID: "chain-a-s.run-1", Task: "x"}
	seq1, err := c.PublishJSONSeqCtx(ctx, "rt.tasks.d.k", p, WithMsgID(p.TaskID))
	if err != nil {
		t.Fatal(err)
	}
	seq2, err := c.PublishJSONSeqCtx(ctx, "rt.tasks.d.k", p, WithMsgID(p.TaskID))
	if err != nil {
		t.Fatal(err)
	}
	if seq1 != seq2 {
		t.Fatalf("duplicate acked with seq %d, want first copy's %d", seq2, seq1)
	}
	if n := streamMsgs(t, c, "rt_tasks"); n != 1 {
		t.Fatalf("stream holds %d messages, want 1", n)
	}
	// Without a message id nothing is deduplicated (results, dead-letter
	// retries keep their behaviour).
	if _, err := c.PublishJSONSeqCtx(ctx, "rt.tasks.d.k", p); err != nil {
		t.Fatal(err)
	}
	if n := streamMsgs(t, c, "rt_tasks"); n != 2 {
		t.Fatalf("stream holds %d messages, want 2", n)
	}
}

// EnsureStream gives an existing tasks stream the task duplicate window.
func TestEnsureStreamSetsDuplicateWindow(t *testing.T) {
	ctx := context.Background()
	c := connectTestClient(t)
	cfg := tasksStreamConfig()
	cfg.Duplicates = 0
	if err := c.CreateStream(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	updated, err := c.EnsureStream(ctx, tasksStreamConfig())
	if err != nil || !updated {
		t.Fatalf("EnsureStream = %v, %v; want updated", updated, err)
	}
	info, err := c.StreamInfo(ctx, "rt_tasks")
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.Duplicates != TaskDuplicateWindow {
		t.Fatalf("duplicate window = %s, want %s", info.Config.Duplicates, TaskDuplicateWindow)
	}
	if updated, err := c.EnsureStream(ctx, tasksStreamConfig()); err != nil || updated {
		t.Fatalf("second EnsureStream = %v, %v; want unchanged", updated, err)
	}
}

func TestDeleteMsg(t *testing.T) {
	ctx := context.Background()
	c := connectTestClient(t)
	if _, err := c.EnsureStream(ctx, tasksStreamConfig()); err != nil {
		t.Fatal(err)
	}
	seq, err := c.PublishJSONSeq("rt.tasks.d.k", TaskPayload{TaskID: "t1", Task: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteMsg(ctx, "rt_tasks", seq); err != nil {
		t.Fatal(err)
	}
	if n := streamMsgs(t, c, "rt_tasks"); n != 0 {
		t.Fatalf("stream holds %d messages after delete, want 0", n)
	}
	// Already gone, or no such stream: not an error.
	if err := c.DeleteMsg(ctx, "rt_tasks", seq); err != nil {
		t.Fatalf("second delete: %v", err)
	}
	if err := c.DeleteMsg(ctx, "no_such_stream", 1); err != nil {
		t.Fatalf("delete on missing stream: %v", err)
	}
}

// The #1154 outage: NATS is unreachable while a step is dispatched and
// reconcile retries the publish many times, then NATS comes back. Each
// publish during the outage must fail (not be buffered and flushed on
// reconnect), and the retries after it, all with the same task id, must
// leave exactly one message.
func TestPublishDuringOutageYieldsOneTask(t *testing.T) {
	ctx := context.Background()
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	s := natstest.RunServer(&opts)
	port := s.Addr().(*net.TCPAddr).Port
	url := s.ClientURL()

	c := NewClient(Config{
		URL: url, RetryOnFailedConnect: true, MaxReconnects: -1, ReconnectWait: 50 * time.Millisecond,
	}, logr.Discard()).(*JetStreamClient)
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.EnsureStream(ctx, tasksStreamConfig()); err != nil {
		t.Fatal(err)
	}

	s.Shutdown()
	s.WaitForShutdown()
	deadline := time.Now().Add(5 * time.Second)
	for c.IsConnected() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	p := TaskPayload{TaskID: "chain-merlin-check-check.run-1", Task: "x"}
	for i := range 5 {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		start := time.Now()
		_, err := c.PublishJSONSeqCtx(pctx, "rt.tasks.d.k", p, WithMsgID(p.TaskID))
		cancel()
		if err == nil {
			t.Fatalf("publish %d during the outage succeeded", i)
		}
		// Fails at once: not held in a reconnect buffer until the
		// publish gives up on it.
		if d := time.Since(start); d > time.Second {
			t.Fatalf("publish %d during the outage took %s; it was buffered", i, d)
		}
	}

	opts.Port = port
	s = natstest.RunServer(&opts)
	t.Cleanup(s.Shutdown)
	deadline = time.Now().Add(10 * time.Second)
	for !c.IsConnected() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !c.IsConnected() {
		t.Fatal("client did not reconnect")
	}

	// Reconcile retries with the same id: the first succeeds, the next is a
	// duplicate of it.
	var seqs []uint64
	for range 2 {
		var seq uint64
		var err error
		for range 50 {
			if seq, err = c.PublishJSONSeqCtx(ctx, "rt.tasks.d.k", p, WithMsgID(p.TaskID)); err == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if err != nil {
			t.Fatalf("publish after reconnect: %v", err)
		}
		seqs = append(seqs, seq)
	}
	if seqs[0] != seqs[1] {
		t.Fatalf("retry got seq %d, want %d", seqs[1], seqs[0])
	}
	// Anything the client had buffered would land by now.
	time.Sleep(200 * time.Millisecond)
	if n := streamMsgs(t, c, "rt_tasks"); n != 1 {
		t.Fatalf("stream holds %d messages after the outage, want 1", n)
	}
}

// A stream with a max age shorter than the window gets the max age: JetStream
// rejects a longer duplicate window.
func TestDuplicateWindowCappedAtMaxAge(t *testing.T) {
	ctx := context.Background()
	c := connectTestClient(t)
	cfg := tasksStreamConfig()
	cfg.MaxAge = 10 * time.Minute
	if err := c.CreateStream(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	info, err := c.StreamInfo(ctx, "rt_tasks")
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.Duplicates != 10*time.Minute {
		t.Fatalf("duplicate window = %s, want 10m", info.Config.Duplicates)
	}
}
