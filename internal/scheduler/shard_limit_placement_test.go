package scheduler

import (
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// These cases pin the rule documented in docs/task-scheduling-limits.md: the
// task-level shard limit only reduces how many shards a worker runs. It never
// changes the transfer mode or the region an uncapped task would have used.

func addActiveShard(t *testing.T, st *store.Memory, taskID, shardID, workerID string) {
	t.Helper()
	if err := st.CreateShard(&model.Shard{
		ID: shardID, TaskID: taskID, WorkerID: workerID, Status: model.ShardStatusRunning,
	}); err != nil {
		t.Fatal(err)
	}
}

func createPlacementTask(t *testing.T, st *store.Memory, src, dst string, limit int) *model.Task {
	t.Helper()
	task := &model.Task{
		ID: "task-placement", SourceFS: src, DestinationFS: dst,
		Status: model.TaskStatusRunning, MaxShardsPerWorker: limit,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	return task
}

func pickPlacement(t *testing.T, sch *Scheduler, task *model.Task) dispatchCandidate {
	t.Helper()
	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatalf("pickDispatchCandidate = %v", err)
	}
	return candidate
}

func requireSlotWait(t *testing.T, sch *Scheduler, task *model.Task) {
	t.Helper()
	_, err := sch.pickDispatchCandidate(task)
	if err == nil || !strings.Contains(err.Error(), "waiting for a slot") {
		t.Fatalf("pickDispatchCandidate error = %v, want a slot wait", err)
	}
}

// Same-region local→local, both ends SFTP-enabled: this is the e2e failure. The
// remote fallback must not take over while a same-region worker exists.
func TestPlacementSameRegionLocalUncappedStaysLocal(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 1)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	task := createPlacementTask(t, st, "sftp-a:src", "sftp-a:dst", 0)
	addActiveShard(t, st, task.ID, "active-a", "worker-a")

	chosen := pickPlacement(t, New(st), task)
	if chosen.worker.ID != "worker-a" || chosen.plan.mode != TransferModeDirectLocal {
		t.Fatalf("chose %s/%s, want worker-a/direct_local", chosen.worker.ID, chosen.plan.mode)
	}
}

func TestPlacementSameRegionLocalLimitOneWaits(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 1)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	task := createPlacementTask(t, st, "sftp-a:src", "sftp-a:dst", 1)
	addActiveShard(t, st, task.ID, "active-a", "worker-a")

	requireSlotWait(t, New(st), task)
}

func TestPlacementSameRegionLocalLimitOneUsesSecondRegionWorker(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 1)
	registerTestWorker(t, st, "worker-a2", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	task := createPlacementTask(t, st, "sftp-a:src", "sftp-a:dst", 1)
	addActiveShard(t, st, task.ID, "active-a", "worker-a")

	chosen := pickPlacement(t, New(st), task)
	if chosen.worker.ID != "worker-a2" || chosen.plan.mode != TransferModeDirectLocal {
		t.Fatalf("chose %s/%s, want worker-a2/direct_local", chosen.worker.ID, chosen.plan.mode)
	}
}

// A same-region local→local task never becomes an SFTP→SFTP copy, even when
// its own region has no schedulable worker: the shard waits instead.
func TestPlacementSameRegionLocalNoRegionWorkerWaits(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	task := createPlacementTask(t, st, "sftp-a:src", "sftp-a:dst", 1)

	_, err := New(st).pickDispatchCandidate(task)
	if err == nil || !strings.Contains(err.Error(), "waiting for a worker in region-a") {
		t.Fatalf("pickDispatchCandidate error = %v, want a region-a wait (not an SFTP→SFTP fallback)", err)
	}
}

// A Worker at its global cap is not a reason to downgrade a same-region pair:
// the shard waits for that Worker instead of copying SFTP→SFTP from region-b.
func TestPlacementSameRegionLocalGlobalCapWaits(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 1)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	task := createPlacementTask(t, st, "sftp-a:src", "sftp-a:dst", 0)

	_, err := New(st, WithMaxShardsPerWorker(1)).pickDispatchCandidate(task)
	if err == nil || !strings.Contains(err.Error(), "waiting for a worker in region-a") {
		t.Fatalf("pickDispatchCandidate error = %v, want a region-a wait (not an SFTP→SFTP fallback)", err)
	}
}

// Cross-region local↔local: uncapped stays on the destination region; with a
// limit of 1 the next shard moves to the source region, and both regions wait
// once full. Neither case may use an SFTP→SFTP remote plan.
func TestPlacementCrossRegionUncappedStaysOnDestination(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 1)
	task := createPlacementTask(t, st, "sftp-a:src", "sftp-b:dst", 0)
	addActiveShard(t, st, task.ID, "active-b", "worker-b")

	chosen := pickPlacement(t, New(st), task)
	if chosen.worker.ID != "worker-b" || chosen.plan.mode != TransferModeDestinationLocal {
		t.Fatalf("chose %s/%s, want worker-b/destination_local", chosen.worker.ID, chosen.plan.mode)
	}
}

func TestPlacementCrossRegionLimitOneSpreads(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 1)
	task := createPlacementTask(t, st, "sftp-a:src", "sftp-b:dst", 1)
	addActiveShard(t, st, task.ID, "active-b", "worker-b")

	sch := New(st)
	chosen := pickPlacement(t, sch, task)
	if chosen.worker.ID != "worker-a" || chosen.plan.mode != TransferModeSourceLocal {
		t.Fatalf("chose %s/%s, want worker-a/source_local", chosen.worker.ID, chosen.plan.mode)
	}

	addActiveShard(t, st, task.ID, "active-a", "worker-a")
	requireSlotWait(t, sch, task)
}

// S3↔S3 follows the same rule: stay in the bucket region while it has a
// worker, fall back to other regions only when it has none.
func createSameRegionS3Pair(t *testing.T, st *store.Memory) {
	t.Helper()
	createTestRemote(t, st, &model.Remote{ID: "s3-src", Name: "s3-src", Type: "s3", Params: map[string]string{dmRegionKey: "region-a"}})
	createTestRemote(t, st, &model.Remote{ID: "s3-dst", Name: "s3-dst", Type: "s3", Params: map[string]string{dmRegionKey: "region-a"}})
}

func TestPlacementS3LimitOneWaitsInBucketRegion(t *testing.T) {
	st := store.NewMemory()
	createSameRegionS3Pair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 1)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	task := createPlacementTask(t, st, "s3-src:bucket/a", "s3-dst:bucket/b", 1)
	addActiveShard(t, st, task.ID, "active-a", "worker-a")

	requireSlotWait(t, New(st), task)
}

func TestPlacementS3NoBucketRegionWorkerFallsBack(t *testing.T) {
	st := store.NewMemory()
	createSameRegionS3Pair(t, st)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	task := createPlacementTask(t, st, "s3-src:bucket/a", "s3-dst:bucket/b", 1)

	chosen := pickPlacement(t, New(st), task)
	if chosen.worker.ID != "worker-b" || chosen.plan.mode != TransferModeRemote {
		t.Fatalf("chose %s/%s, want worker-b/remote", chosen.worker.ID, chosen.plan.mode)
	}
}

// A cross-region S3 pair has two sensible homes: the destination bucket's region
// and the source bucket's. Leaving the task to scatter across unrelated regions
// when the destination is unavailable would move data through two clouds that
// host neither endpoint.
func createCrossRegionS3Pair(t *testing.T, st *store.Memory) {
	t.Helper()
	createTestRemote(t, st, &model.Remote{ID: "s3-src", Name: "s3-src", Type: "s3", Params: map[string]string{dmRegionKey: "region-a"}})
	createTestRemote(t, st, &model.Remote{ID: "s3-dst", Name: "s3-dst", Type: "s3", Params: map[string]string{dmRegionKey: "region-b"}})
}

// TestPlacementS3CrossRegionUsesSourceWhenDestinationUnavailable covers the
// outage shape: the destination region has no schedulable Worker, so the shard
// runs at the source instead of in an unrelated region.
func TestPlacementS3CrossRegionUsesSourceWhenDestinationUnavailable(t *testing.T) {
	st := store.NewMemory()
	createCrossRegionS3Pair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-c", "region-c", 0) // unrelated region
	task := createPlacementTask(t, st, "s3-src:bucket/a", "s3-dst:bucket/b", 1)

	for i := 0; i < 4; i++ {
		chosen := pickPlacement(t, New(st), task)
		if chosen.worker.ID != "worker-a" {
			t.Fatalf("chose %s, want worker-a (source region) over the unrelated region", chosen.worker.ID)
		}
	}
}

// TestPlacementS3CrossRegionUsesSourceWhenDestinationAtLimit is the reason
// narrow keeps both regions rather than narrowing to one: a destination region
// with a single Worker at the task limit must not queue while the source region
// sits idle.
func TestPlacementS3CrossRegionUsesSourceWhenDestinationAtLimit(t *testing.T) {
	st := store.NewMemory()
	createCrossRegionS3Pair(t, st)
	registerTestWorker(t, st, "worker-b", "region-b", 1)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	task := createPlacementTask(t, st, "s3-src:bucket/a", "s3-dst:bucket/b", 1)
	addActiveShard(t, st, task.ID, "active-b", "worker-b")

	chosen := pickPlacement(t, New(st), task)
	if chosen.worker.ID != "worker-a" {
		t.Fatalf("chose %s, want worker-a in the source region instead of waiting on worker-b", chosen.worker.ID)
	}
}

// TestPlacementS3CrossRegionFallsBackWhenNeitherEndpointHasWorker keeps the last
// resort intact: with both endpoint regions empty the shard still runs somewhere
// rather than stalling forever.
func TestPlacementS3CrossRegionFallsBackWhenNeitherEndpointHasWorker(t *testing.T) {
	st := store.NewMemory()
	createCrossRegionS3Pair(t, st)
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	task := createPlacementTask(t, st, "s3-src:bucket/a", "s3-dst:bucket/b", 1)

	chosen := pickPlacement(t, New(st), task)
	if chosen.worker.ID != "worker-c" {
		t.Fatalf("chose %s, want the unrelated-region worker as a last resort", chosen.worker.ID)
	}
}

// TestPreferredRemoteRegionAltOnlyForCrossRegionS3 pins the second preference:
// it exists only when both ends are S3 in different regions.
func TestPreferredRemoteRegionAltOnlyForCrossRegionS3(t *testing.T) {
	s3 := func(region string) fsSide { return fsSide{rtype: "s3", region: region, network: true} }
	local := fsSide{rtype: "local", region: "region-a", local: true}

	cases := []struct {
		name          string
		src, dst      fsSide
		wantRegion    string
		wantAltRegion string
	}{
		{"cross-region s3", s3("region-a"), s3("region-b"), "region-b", "region-a"},
		{"same-region s3", s3("region-a"), s3("region-a"), "region-a", ""},
		// The destination is local, so the S3 side's region is all there is.
		{"s3 to local", s3("region-a"), local, "region-a", ""},
		{"local to s3", local, s3("region-b"), "region-b", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			region, alt := preferredRemoteRegion(tc.src, tc.dst)
			if region != tc.wantRegion || alt != tc.wantAltRegion {
				t.Fatalf("preferredRemoteRegion = (%q, %q), want (%q, %q)",
					region, alt, tc.wantRegion, tc.wantAltRegion)
			}
		})
	}
}
