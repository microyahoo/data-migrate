package agentserver

import (
	"context"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestDispatchManifestShardWrittenHandlesSingleAndBatch(t *testing.T) {
	var got []*agentv1.ManifestShardWritten
	control := &Server{OnManifestShardWritten: func(written *agentv1.ManifestShardWritten) {
		got = append(got, written)
	}}

	single := &agentv1.ManifestShardWritten{ShardIndex: 1}
	control.dispatchManifestShardWritten(&agentv1.Event{
		Body: &agentv1.Event_ManifestShardWritten{ManifestShardWritten: single},
	})
	batch := &agentv1.ManifestShardsWritten{Shards: []*agentv1.ManifestShardWritten{
		{ShardIndex: 2},
		{ShardIndex: 3},
	}}
	control.dispatchManifestShardWritten(&agentv1.Event{
		Body: &agentv1.Event_ManifestShardsWritten{ManifestShardsWritten: batch},
	})

	if len(got) != 3 {
		t.Fatalf("forwarded = %d, want 3", len(got))
	}
	for index, written := range got {
		want := uint32(index + 1)
		if written.GetShardIndex() != want {
			t.Fatalf("shard %d index = %d, want %d", index, written.GetShardIndex(), want)
		}
	}
}

// handleIncoming snapshots the worker before processing a best-effort event and
// writes the snapshot back afterwards. A batched shard event makes that window
// as long as 64 database round trips, so a concurrent operator update must not
// be reverted when the batch finishes. The hook below stands in for that
// update; it runs while the handler is still inside the batch.
func TestManifestShardBatchDoesNotRevertConcurrentWorkerUpdate(t *testing.T) {
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{
		ID: "worker-batch", ConnectionState: "connected", HealthState: "healthy",
		SchedulingState: "enabled", AgentEpoch: "agent-batch", Region: "idc",
	}); err != nil {
		t.Fatal(err)
	}
	control, err := New(&fakeUOW{}, metadata)
	if err != nil {
		t.Fatal(err)
	}
	control.OnManifestShardWritten = func(*agentv1.ManifestShardWritten) {
		worker, ok := metadata.GetWorker("worker-batch")
		if !ok {
			t.Error("worker disappeared during the batch")
			return
		}
		// Same read-modify-write shape as handleSetWorkerScheduling.
		worker.SchedulingState = "disabled"
		worker.SchedulingReason = "operator_disabled"
		if err := metadata.UpdateWorker(worker); err != nil {
			t.Errorf("operator update: %v", err)
		}
	}

	current := &session{workerID: "worker-batch", agentEpoch: "agent-batch"}
	envelope := &agentv1.Envelope{
		WorkerId: "worker-batch", AgentEpoch: "agent-batch",
		DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
			EventId: "event-batch", EventType: "manifest_shard_written",
			Body: &agentv1.Event_ManifestShardsWritten{ManifestShardsWritten: &agentv1.ManifestShardsWritten{
				Shards: []*agentv1.ManifestShardWritten{{
					TaskId: "task-batch", ManifestVersion: "v1", ShardIndex: 1,
					Shard: &agentv1.ManifestShard{Path: "part-1", Lines: 1},
				}},
			}},
		}},
	}
	if err := control.handleIncoming(context.Background(), current, envelope); err != nil {
		t.Fatalf("handleIncoming: %v", err)
	}

	worker, ok := metadata.GetWorker("worker-batch")
	if !ok {
		t.Fatal("worker missing after the batch")
	}
	if worker.SchedulingState != "disabled" || worker.SchedulingReason != "operator_disabled" {
		t.Fatalf("concurrent worker update was reverted: state=%q reason=%q", worker.SchedulingState, worker.SchedulingReason)
	}
}
