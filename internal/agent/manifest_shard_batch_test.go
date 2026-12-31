package agent

import (
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func TestManifestShardBatcherBoundsEvents(t *testing.T) {
	var events []*agentv1.Event
	executor := &Executor{}
	executor.SetBestEffortSink(func(event *agentv1.Event) {
		events = append(events, event)
	})
	batcher := newManifestShardBatcher(executor, "task-batch", "v1")

	const total = manifestShardBatchSize*2 + 2
	for index := 0; index < total; index++ {
		batcher.add(uint32(index), &agentv1.ManifestShard{Path: "part", Lines: 1}, uint64(index), uint64(index), "sha")
		// The first shard is emitted on its own, before any size/interval
		// condition can fire; the rest accumulate into batches.
		if index == 0 && len(events) != 1 {
			t.Fatalf("first shard emitted %d events, want 1 immediately", len(events))
		}
	}
	batcher.flush()

	// 1 single (first shard) + 2 full batches + 1 trailing single.
	if len(events) != 4 {
		t.Fatalf("events = %d, want 4", len(events))
	}
	got := 0
	for eventIndex, event := range events {
		if event.GetEventType() != "manifest_shard_written" {
			t.Fatalf("event %d type = %q", eventIndex, event.GetEventType())
		}
		if written := event.GetManifestShardWritten(); written != nil {
			got++
			continue
		}
		batch := event.GetManifestShardsWritten()
		if batch == nil {
			t.Fatalf("event %d has no shard payload", eventIndex)
		}
		if n := len(batch.GetShards()); n != manifestShardBatchSize {
			t.Fatalf("event %d shards = %d, want %d", eventIndex, n, manifestShardBatchSize)
		}
		got += len(batch.GetShards())
	}
	if got != total {
		t.Fatalf("shards forwarded = %d, want %d", got, total)
	}
}

// list-first emits its next shard only after a whole directory or subtree has
// been listed. The first shard must not wait for it: the Server promotes the
// task and wakes the dispatcher on the first shard event.
func TestManifestShardBatcherSendsFirstShardImmediately(t *testing.T) {
	var events []*agentv1.Event
	executor := &Executor{}
	executor.SetBestEffortSink(func(event *agentv1.Event) { events = append(events, event) })
	batcher := newManifestShardBatcher(executor, "task-first", "v1")

	batcher.add(0, &agentv1.ManifestShard{Path: "part-0", Lines: 5}, 5, 50, "sha")
	if len(events) != 1 {
		t.Fatalf("events after first add = %d, want 1", len(events))
	}
	if written := events[0].GetManifestShardWritten(); written == nil || written.GetShardIndex() != 0 {
		t.Fatalf("first event = %+v, want the single first shard", events[0])
	}

	// The second shard is batched normally (it flushes on the next add after
	// the interval, or on Close).
	batcher.add(1, &agentv1.ManifestShard{Path: "part-1", Lines: 5}, 10, 100, "sha")
	if len(events) != 1 {
		t.Fatalf("events after second add = %d, want 1 (still batched)", len(events))
	}
	batcher.flush()
	if len(events) != 2 || events[1].GetManifestShardWritten() == nil {
		t.Fatalf("events after flush = %d, want a trailing single shard", len(events))
	}
}

func TestManifestShardBatcherSendsSingleShardUnchanged(t *testing.T) {
	var event *agentv1.Event
	executor := &Executor{}
	executor.SetBestEffortSink(func(emitted *agentv1.Event) { event = emitted })
	batcher := newManifestShardBatcher(executor, "task-single", "v1")
	batcher.add(1, &agentv1.ManifestShard{Path: "part-000001.txt", Lines: 1}, 1, 10, "sha")
	batcher.flush()

	if event == nil {
		t.Fatal("no event emitted")
	}
	if written := event.GetManifestShardWritten(); written == nil || written.GetShardIndex() != 1 {
		t.Fatalf("single shard event = %+v", event)
	}
	if batch := event.GetManifestShardsWritten(); batch != nil {
		t.Fatalf("single shard event unexpectedly batched: %+v", batch)
	}
}
