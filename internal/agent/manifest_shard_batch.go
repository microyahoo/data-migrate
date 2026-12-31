package agent

import (
	"time"

	"github.com/google/uuid"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

const (
	// manifestShardBatchSize bounds one best-effort shard-progress event. A
	// 2000-shard capacity split used to enqueue 2000 events, which competed
	// with heartbeats on the control stream.
	manifestShardBatchSize = 64
	// manifestShardBatchInterval bounds how stale a partially filled batch may
	// get. There is no timer: the next add flushes it once the interval has
	// elapsed, and Close/flush drains whatever is left. The first shard is sent
	// immediately (see add) so the Server can promote the task and schedule
	// early shards without waiting for a second one.
	manifestShardBatchInterval = time.Second
)

// manifestShardBatcher accumulates manifest_shard_written progress and sends
// it in bounded batches. The final split result remains authoritative; the
// Server reconciles any shard it did not receive as a best-effort event.
type manifestShardBatcher struct {
	executor  *Executor
	taskID    string
	version   string
	pending   []*agentv1.ManifestShardWritten
	lastFlush time.Time
	// flushed is false until the first batch is emitted. The first shard goes
	// out on its own: the Server promotes importing->running on the first
	// manifest_shard_written, so holding it could delay scheduling for a whole
	// listing (list-first emits shards minutes apart).
	flushed bool
}

func newManifestShardBatcher(executor *Executor, taskID, version string) *manifestShardBatcher {
	return &manifestShardBatcher{
		executor:  executor,
		taskID:    taskID,
		version:   version,
		lastFlush: time.Now(),
	}
}

func (b *manifestShardBatcher) add(index uint32, shard *agentv1.ManifestShard, lines, bytes uint64, checksum string) {
	b.pending = append(b.pending, &agentv1.ManifestShardWritten{
		TaskId:              b.taskID,
		ManifestVersion:     b.version,
		ShardIndex:          index,
		Shard:               shard,
		TotalLinesProcessed: lines,
		TotalBytesProcessed: bytes,
		ShardSha256:         checksum,
	})
	if !b.flushed || len(b.pending) >= manifestShardBatchSize || time.Since(b.lastFlush) >= manifestShardBatchInterval {
		b.flush()
	}
}

func (b *manifestShardBatcher) flush() {
	if len(b.pending) == 0 {
		return
	}
	pending := b.pending
	b.pending = nil
	b.lastFlush = time.Now()
	b.flushed = true
	if b.executor == nil {
		return
	}
	b.executor.sinkMu.RLock()
	sink := b.executor.bestEffortSink
	b.executor.sinkMu.RUnlock()
	if sink == nil {
		return
	}
	if len(pending) == 1 {
		sink(&agentv1.Event{
			EventId:   uuid.NewString(),
			EventType: "manifest_shard_written",
			Body:      &agentv1.Event_ManifestShardWritten{ManifestShardWritten: pending[0]},
		})
		return
	}
	sink(&agentv1.Event{
		EventId:   uuid.NewString(),
		EventType: "manifest_shard_written",
		Body: &agentv1.Event_ManifestShardsWritten{
			ManifestShardsWritten: &agentv1.ManifestShardsWritten{Shards: pending},
		},
	})
}
