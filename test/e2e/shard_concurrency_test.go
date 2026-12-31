package e2e

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestPatchTransfersAppliesToSubsequentShards covers the PATCH path for
// transfers: a value set after the task exists must reach the rclone jobs of
// shards dispatched later.
//
// The check reads the Agent log rather than the database, because transfers is
// never persisted per shard — the scheduler reads it from the task at dispatch
// time, which is exactly the property under test.
func (s *E2ETestSuite) TestPatchTransfersAppliesToSubsequentShards() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "patch-transfers-src")
	dstDir := filepath.Join(s.mountA2, "patch-transfers-dst")

	const patched = 9
	tree := map[string]string{
		"a/first.bin":  "first\n",
		"b/second.bin": "second\n",
	}
	s.writeTree(srcDir, tree)

	// One file per shard and one shard at a time, so the second shard is still
	// queued when the patch lands and must pick up the new value.
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:               "e2e-patch-transfers",
		SourceFS:           remoteA + ":" + srcDir,
		DestinationFS:      remoteA + ":" + dstDir,
		FilterType:         string(model.FilterFileList),
		FilterPaths:        []string{"a/first.bin", "b/second.bin"},
		FilesPerShard:      1,
		DryRun:             true,
		MaxShardsPerWorker: 1,
	})
	s.Require().NoError(err, "create task")

	status, body, err := s.serverClient.PatchTask(ctx, task.ID, map[string]any{"transfers": patched})
	s.Require().NoError(err, "patch transfers")
	s.Require().Equal(200, status, "patch rejected: %s", body)

	stored, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Require().Equal(patched, stored.Transfers, "transfers was not persisted")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 3*time.Minute),
		"task should finish")

	s.Assert().True(s.agentSawTransfers(patched),
		"no Agent log shows transfers=%d; the patched value did not reach rclone", patched)
	// Not asserting checkers here: it is only derived from transfers when the
	// deployment sets a checkers ratio, and the e2e server leaves it unset.
}

// TestPatchShardLimitRejectedAboveRoleCeiling covers the server-side ceiling on
// the per-task shard limit. The e2e server runs with auth disabled, so every
// caller is an administrator — the ceiling that applies is the hard one, and a
// value above it must be refused rather than clamped.
func (s *E2ETestSuite) TestPatchShardLimitRejectedAboveRoleCeiling() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "patch-limit-src")
	dstDir := filepath.Join(s.mountA2, "patch-limit-dst")
	s.writeTree(srcDir, map[string]string{"a/one.bin": "one\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-patch-limit",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   []string{"a/one.bin"},
		DryRun:        true,
	})
	s.Require().NoError(err, "create task")

	status, body, err := s.serverClient.PatchTask(ctx, task.ID, map[string]any{
		"max_shards_per_worker": 100001,
	})
	s.Require().NoError(err, "patch shard limit")
	s.Assert().Equal(400, status, "an over-ceiling value must be rejected, got %s", body)
	s.Assert().Contains(body, "exceeds the maximum")

	// The rejected patch must leave the stored value untouched.
	stored, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Assert().NotEqual(100001, stored.MaxShardsPerWorker,
		"a rejected patch must not be applied")
}

// TestCreateWithoutShardLimitUsesDefaultOne pins the new default: a task created
// without the field is capped at one concurrent shard per Worker instead of being
// uncapped.
func (s *E2ETestSuite) TestCreateWithoutShardLimitUsesDefaultOne() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "default-limit-src")
	dstDir := filepath.Join(s.mountA2, "default-limit-dst")
	s.writeTree(srcDir, map[string]string{"a/one.bin": "one\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-default-limit",
		SourceFS:       remoteA + ":" + srcDir,
		DestinationFS:  remoteA + ":" + dstDir,
		FilterType:     string(model.FilterFileList),
		FilterPaths:    []string{"a/one.bin"},
		DryRun:         true,
		OmitShardLimit: true,
	})
	s.Require().NoError(err, "create task")
	s.Assert().Equal(1, task.MaxShardsPerWorker,
		"a create request without the field must resolve to the default of 1")
}

// TestDefaultLimitSameRegionStaysLocal is the regression the default of 1 first
// exposed: a same-region local→local task (both remotes SFTP-enabled) with more
// shards than same-region workers. region-a has one worker, so with a limit of 1
// the later shards must wait for it; they must not be moved to region-b as an
// SFTP→SFTP remote copy.
func (s *E2ETestSuite) TestDefaultLimitSameRegionStaysLocal() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "default-limit-local-src")
	dstDir := filepath.Join(s.mountA2, "default-limit-local-dst")
	files, paths := shardLimitTree(4)
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-default-limit-local",
		SourceFS:       remoteA + ":" + srcDir,
		DestinationFS:  remoteA + ":" + dstDir,
		FilterType:     string(model.FilterFileList),
		FilterPaths:    paths,
		FilesPerShard:  1,
		OmitShardLimit: true,
	})
	s.Require().NoError(err, "create task")
	s.Require().Equal(1, task.MaxShardsPerWorker, "the task should use the default limit")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 3*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertNoConcurrentShardsPerWorker(task.ID)
	s.assertCopied(task.ID, dstDir, files)
}

// TestDefaultLimitCrossRegionNeverRemote covers the cross-region local↔local
// pair under the default of 1. Its plans are destination_local and source_local,
// so a shard may run in either region, but never as an SFTP→SFTP remote copy,
// and no worker may run two of its shards at once.
func (s *E2ETestSuite) TestDefaultLimitCrossRegionNeverRemote() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "default-limit-xr-src") // region-a
	dstDir := filepath.Join(s.mountB, "default-limit-xr-dst")  // region-b
	files, paths := shardLimitTree(4)
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-default-limit-xr",
		SourceFS:       remoteA + ":" + srcDir,
		DestinationFS:  remoteB + ":" + dstDir,
		FilterType:     string(model.FilterFileList),
		FilterPaths:    paths,
		FilesPerShard:  1,
		OmitShardLimit: true,
	})
	s.Require().NoError(err, "create task")
	s.Require().Equal(1, task.MaxShardsPerWorker, "the task should use the default limit")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 3*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID) // exactly one side over SFTP: never remote→remote
	s.assertNoConcurrentShardsPerWorker(task.ID)
	s.assertCopied(task.ID, dstDir, files)
}

// shardLimitTree builds n one-file directories and the file list naming them,
// each file 1 KiB with distinguishable content.
func shardLimitTree(n int) (map[string]string, []string) {
	return shardLimitTreeSize(n, 1024)
}

// shardLimitTreeSize is shardLimitTree with an explicit file size. Concurrency
// cases need a payload big enough (with bw_limit) to keep jobs alive while
// other shards are dispatched; 1 KiB shards would finish instantly.
func shardLimitTreeSize(n, payload int) (map[string]string, []string) {
	files := make(map[string]string, n)
	paths := make([]string, 0, n)
	for i := 0; i < n; i++ {
		p := fmt.Sprintf("d%d/f%d.bin", i, i)
		files[p] = strings.Repeat(fmt.Sprintf("%d", i), payload)
		paths = append(paths, p)
	}
	return files, paths
}

// assertNoConcurrentShardsPerWorker checks, from shard_attempts, that no worker
// ran two of the task's shards over overlapping time spans. With the default
// limit of 1 that is the guarantee the limit makes.
//
// It first requires a timed attempt for every shard: without timestamps the
// overlap check would have nothing to compare and pass vacuously.
func (s *E2ETestSuite) assertNoConcurrentShardsPerWorker(taskID string) {
	ctx := context.Background()
	shards, err := s.dbClient.ListShards(ctx, taskID)
	s.Require().NoError(err, "list shards")
	attempts, err := s.dbClient.ListShardAttempts(ctx, taskID)
	s.Require().NoError(err, "list shard attempts")
	// Counts, not distinct shard coverage, on purpose. A retried shard contributes
	// several attempts, so the total can exceed the shard count; that is fine. What
	// matters is that a shard which never ran cannot hide here: assertShardsConsistent
	// runs first and requires every shard to have succeeded, so every shard that did
	// run has an attempt and reaches the overlap check below.
	s.Require().GreaterOrEqual(len(attempts), len(shards),
		"only %d of %d shards have attempts with started_at and finished_at; the concurrency check would be empty",
		len(attempts), len(shards))

	byWorker := map[string][]clients.ShardAttempt{}
	for _, a := range attempts {
		byWorker[a.WorkerID] = append(byWorker[a.WorkerID], a)
	}
	for worker, list := range byWorker {
		for i := 1; i < len(list); i++ {
			prev, cur := list[i-1], list[i]
			s.Assert().False(cur.StartedAt.Time.Before(prev.FinishedAt.Time),
				"worker %s ran shards %s and %s concurrently", worker, prev.ShardID, cur.ShardID)
		}
	}
}

// TestPatchTransfersRejectsOutOfRange covers the range check on the new field.
func (s *E2ETestSuite) TestPatchTransfersRejectsOutOfRange() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "patch-transfers-bad-src")
	dstDir := filepath.Join(s.mountA2, "patch-transfers-bad-dst")
	s.writeTree(srcDir, map[string]string{"a/one.bin": "one\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-patch-transfers-bad",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   []string{"a/one.bin"},
		DryRun:        true,
	})
	s.Require().NoError(err, "create task")

	for _, bad := range []int{0, 65, -1} {
		status, body, err := s.serverClient.PatchTask(ctx, task.ID, map[string]any{"transfers": bad})
		s.Require().NoError(err, "patch transfers=%d", bad)
		s.Assert().Equal(400, status, "transfers=%d should be rejected, got %s", bad, body)
		s.Assert().Contains(body, "transfers must be between 1 and 64")
	}
}

// agentSawTransfers reports whether any Agent started an rclone copy with the
// given transfers value. The Agent logs transfers and checkers at copy start, so
// this proves the patched value reached rclone rather than only the task row.
func (s *E2ETestSuite) agentSawTransfers(transfers int) bool {
	for _, handle := range s.agentHandles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		for _, entry := range parseStructuredLogs(logs) {
			if entry.message() == "rclone copy starting" && int(entry.numberField("transfers")) == transfers {
				return true
			}
		}
	}
	return false
}

// TestGlobalCapSameRegionWaitsInsteadOfCrossRegion covers the case the task-level
// limit never reaches: a same-region local→local task whose single same-region
// worker fills its per-Worker global shard cap.
//
// region-a has one worker and the cap defaults to 8. One file per shard plus a
// bandwidth limit keeps each job alive for seconds, so the worker really reaches
// 8 active shards while the 9th is pending; the assertions below verify that
// concurrency from shard_attempts instead of trusting wall-clock timing. The
// queued shard must wait for a worker slot — not move to region-b, where both
// endpoints become "remote:" and the copy crosses regions twice.
//
// The bug this pins predates the task-level limit: eligibleWorkers drops a worker
// at its global cap just like an offline one, so the local plan loses its only
// candidate and the remote fallback — which matches any region — took over.
// transferPlans no longer offers that fallback.
func (s *E2ETestSuite) TestGlobalCapSameRegionWaitsInsteadOfCrossRegion() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "global-cap-src")
	dstDir := filepath.Join(s.mountA2, "global-cap-dst")

	// One more shard than the worker cap, so at least one shard has to queue.
	// 4 MiB at 512KiB/s keeps a shard running ~8s, leaving ample margin for a
	// slow CI dispatcher to fill all eight slots before the first one finishes.
	const shards = 9
	const payload = 4 << 20
	// scheduler.defaultMaxShardsPerWorker; the e2e server leaves the setting
	// unset, so this is the cap the single region-a worker runs with.
	const globalCap = 8
	files, paths := shardLimitTreeSize(shards, payload)
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-global-cap-waits",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   paths,
		FilesPerShard: 1, // one file per shard → one shard per file
		BWLimit:       "512k",
	})
	s.Require().NoError(err, "create task")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 3*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertCopied(task.ID, dstDir, files)

	// Every shard must be a local copy. A shard that fell through to the remote
	// fallback would have both endpoints as "remote:path" — an SFTP→SFTP copy
	// between two regions for data that lives on one machine.
	assigns := s.findShardAssignments(task.ID)
	s.Require().Len(assigns, shards, "expected one assignment per shard")
	for _, a := range assigns {
		s.Assert().False(isRemoteEndpoint(a.srcFS) && isRemoteEndpoint(a.dstFS),
			"shard %s degenerated to SFTP→SFTP: src=%s dst=%s", a.shardID, a.srcFS, a.dstFS)
		s.Assert().Equal("direct_local", a.transferMode,
			"shard %s ran as %s; the worker hit its cap and the shard moved region instead of waiting",
			a.shardID, a.transferMode)
	}

	// The case only means anything if the worker really was full while a shard
	// remained pending. Without this, a fast machine could finish the first
	// eight shards before dispatching the ninth and the test would pass
	// vacuously.
	attempts, err := s.dbClient.ListShardAttempts(ctx, task.ID)
	s.Require().NoError(err, "list timed shard attempts")
	s.Require().Len(attempts, shards, "each shard should have a timed attempt")
	s.Assert().Equal(globalCap, maxConcurrentAttempts(attempts),
		"worker-a must have had %d shards in flight at once for the %dth to wait", globalCap, shards)
}

// TestSameRegionWorkerDrainedWaitsInsteadOfRemote covers the other way the
// preferred region can have no schedulable Worker: the region's only Worker is
// scheduling-disabled (maintenance). The pair is same-region with both remotes
// SFTP-enabled, which used to leave a rank-3 remote fallback — the shards moved
// to region-b and ran as an SFTP→SFTP copy. transferPlans now offers only
// direct_local, so they stay pending until the Worker is re-enabled.
//
// Draining through the API (rather than stopping the Agent) keeps the Worker
// connected, so the scan and the later dispatch need no process restart and the
// case stays deterministic.
func (s *E2ETestSuite) TestSameRegionWorkerDrainedWaitsInsteadOfRemote() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "drained-src")
	dstDir := filepath.Join(s.mountA2, "drained-dst")
	files, paths := shardLimitTree(4)
	s.writeTree(srcDir, files)

	worker, err := s.serverClient.SetWorkerSchedulingDisabled(ctx, s.workerA, true)
	s.Require().NoError(err, "disable worker-a scheduling")
	s.Require().True(worker.SchedulingDisabled)
	s.T().Cleanup(func() {
		_, err := s.serverClient.SetWorkerSchedulingDisabled(context.Background(), s.workerA, false)
		s.Require().NoError(err, "re-enable worker-a scheduling")
	})

	// A file_list task carries its own paths, so it needs no top-level listing
	// and can be created while region-a has no schedulable Worker.
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-drained-waits",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   paths,
		FilesPerShard: 1,
	})
	s.Require().NoError(err, "create task")

	// Give the dispatcher several ticks: no shard may be assigned while the
	// only region-a Worker is out of scheduling. A remote fallback would have
	// assigned them to worker-b within one tick.
	s.Require().Never(func() bool {
		for _, shard := range s.listShardsDB(task.ID) {
			if shard.WorkerID != "" {
				return true
			}
		}
		return false
	}, 10*time.Second, 500*time.Millisecond,
		"a shard was assigned while region-a had no schedulable Worker")

	stalled, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Assert().NotEqual(model.TaskStatusCompleted, stalled.Status)
	s.Assert().NotEqual(model.TaskStatusFailed, stalled.Status)

	// The pending shards must tell the user they are waiting for region-a, not
	// that no worker can execute the task — the latter reads like a
	// configuration error in the UI ("等待中（…）").
	s.Assert().Eventually(func() bool {
		shards, _, err := s.serverClient.ListTaskShards(ctx, task.ID, nil)
		if err != nil {
			return false
		}
		for _, shard := range shards {
			if shard.Status == model.ShardStatusPending &&
				strings.Contains(shard.LastError, "等待调度：waiting for a worker in "+regionACode) {
				return true
			}
		}
		return false
	}, 15*time.Second, 500*time.Millisecond,
		"pending shards should report waiting for region-a")

	_, err = s.serverClient.SetWorkerSchedulingDisabled(ctx, s.workerA, false)
	s.Require().NoError(err, "re-enable worker-a scheduling")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete once the region-a Worker is schedulable again")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertAllShardsPinnedTo(task.ID, s.workerA)
	s.assertCopied(task.ID, dstDir, files)
}

// TestCrossRegionDestinationDrainedUsesSourceLocal covers the cross-region row
// where the destination region has no schedulable Worker: destination_local
// loses its candidate, so every shard must run as source_local on the source
// region's Worker (local read, SFTP write) rather than a remote→remote copy.
func (s *E2ETestSuite) TestCrossRegionDestinationDrainedUsesSourceLocal() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "xr-drained-src") // region-a
	dstDir := filepath.Join(s.mountB, "xr-drained-dst")  // region-b
	files, paths := shardLimitTree(4)
	s.writeTree(srcDir, files)

	worker, err := s.serverClient.SetWorkerSchedulingDisabled(ctx, s.workerB, true)
	s.Require().NoError(err, "disable worker-b scheduling")
	s.Require().True(worker.SchedulingDisabled)
	s.T().Cleanup(func() {
		_, err := s.serverClient.SetWorkerSchedulingDisabled(context.Background(), s.workerB, false)
		s.Require().NoError(err, "re-enable worker-b scheduling")
	})

	// file_list carries its own paths, so creation needs no listing Worker.
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-xr-drained",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteB + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   paths,
		FilesPerShard: 1,
	})
	s.Require().NoError(err, "create cross-region task")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete on the source-side plan")

	s.assertShardsConsistent(task.ID)
	s.assertCopied(task.ID, dstDir, files)

	assigns := s.findShardAssignments(task.ID)
	s.Require().Len(assigns, len(paths), "expected one assignment per shard")
	for _, a := range assigns {
		s.Assert().Equal("source_local", a.transferMode,
			"shard %s should use the source-local plan while region-b is unavailable", a.shardID)
		s.Assert().Equal(s.workerA, a.workerID, "shard %s should run in region-a", a.shardID)
		s.Assert().False(isRemoteEndpoint(a.srcFS), "shard %s src should be local: %s", a.shardID, a.srcFS)
		s.Assert().True(isRemoteEndpoint(a.dstFS), "shard %s dst should be SFTP: %s", a.shardID, a.dstFS)
	}
}

// TestSameRegionTwoWorkersSpreadShards covers the row the suite topology does
// not have by default: region-a with two Workers. With a task limit of 1 the
// shards must spread across both same-region Workers, and every shard must stay
// direct_local — never an SFTP→SFTP copy.
func (s *E2ETestSuite) TestSameRegionTwoWorkersSpreadShards() {
	ctx := context.Background()
	const extraWorker = "e2e-worker-a2"
	extra := s.startWorker(ctx, extraWorker, regionACode)
	s.T().Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = extra.Stop(stopCtx)
		// Wait for the server to mark it offline so later cases cannot schedule
		// to a process that is gone.
		s.Assert().Eventually(func() bool {
			w, err := s.serverClient.GetWorker(stopCtx, extraWorker)
			return err == nil && w.Status == model.WorkerStatusOffline
		}, 30*time.Second, 500*time.Millisecond, "extra region-a worker should go offline")
		// Remove the registration too: TestServerHealthy asserts the topology
		// has exactly two workers, and an offline leftover would fail it.
		// Assert (not Require): Cleanup must not call FailNow.
		s.Assert().NoError(s.serverClient.DeleteWorker(stopCtx, extraWorker),
			"delete the extra worker registration")
	})
	s.Require().NoError(s.serverClient.WaitForWorkerOnline(ctx, extraWorker, 30*time.Second),
		"extra worker should come online")
	s.Require().NoError(s.serverClient.WaitForWorkerHealthy(ctx, extraWorker, 60*time.Second),
		"extra worker should become healthy")

	srcDir := filepath.Join(s.mountA1, "two-workers-src")
	dstDir := filepath.Join(s.mountA2, "two-workers-dst")
	files, paths := shardLimitTree(6) // more shards than Workers, so both must be used
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:               "e2e-two-region-workers",
		SourceFS:           remoteA + ":" + srcDir,
		DestinationFS:      remoteA + ":" + dstDir,
		FilterType:         string(model.FilterFileList),
		FilterPaths:        paths,
		FilesPerShard:      1,
		MaxShardsPerWorker: 1,
	})
	s.Require().NoError(err, "create task")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, files)

	used := map[string]bool{}
	for _, a := range s.findShardAssignments(task.ID) {
		used[a.workerID] = true
	}
	s.Assert().True(used[s.workerA], "region-a's original worker should receive shards")
	s.Assert().True(used[extraWorker], "the second region-a worker should receive shards")
}

// TestPatchedUncappedTaskRunsShardsConcurrently covers the uncapped/stored-0
// row through the only path the API offers: PATCH max_shards_per_worker=0.
// Tasks created before the default of 1 have the same stored value, which the
// scheduler treats as "no task-level limit". Worker-a is held out of scheduling
// while the task is created and patched, then released, so every shard becomes
// dispatchable at once; the bandwidth limit keeps each job alive long enough
// for the attempts to overlap.
func (s *E2ETestSuite) TestPatchedUncappedTaskRunsShardsConcurrently() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "uncapped-src")
	dstDir := filepath.Join(s.mountA2, "uncapped-dst")
	const shards = 4
	const payload = 2 << 20 // 2 MiB per shard at 1M/s, so jobs run for ~2s
	files, paths := shardLimitTreeSize(shards, payload)
	s.writeTree(srcDir, files)

	worker, err := s.serverClient.SetWorkerSchedulingDisabled(ctx, s.workerA, true)
	s.Require().NoError(err, "disable worker-a scheduling")
	s.Require().True(worker.SchedulingDisabled)
	s.T().Cleanup(func() {
		_, _ = s.serverClient.SetWorkerSchedulingDisabled(context.Background(), s.workerA, false)
	})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-uncapped",
		SourceFS:       remoteA + ":" + srcDir,
		DestinationFS:  remoteA + ":" + dstDir,
		FilterType:     string(model.FilterFileList),
		FilterPaths:    paths,
		FilesPerShard:  1,
		BWLimit:        "1M",
		OmitShardLimit: true,
	})
	s.Require().NoError(err, "create task")
	s.Require().Equal(1, task.MaxShardsPerWorker, "the task should start at the default limit")

	status, body, err := s.serverClient.PatchTask(ctx, task.ID, map[string]any{"max_shards_per_worker": 0})
	s.Require().NoError(err, "patch to uncapped")
	s.Require().Equal(200, status, "patch rejected: %s", body)

	stored, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err)
	s.Require().Equal(0, stored.MaxShardsPerWorker, "uncapped task must persist 0")

	_, err = s.serverClient.SetWorkerSchedulingDisabled(ctx, s.workerA, false)
	s.Require().NoError(err, "re-enable worker-a scheduling")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 3*time.Minute),
		"uncapped task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, files)

	attempts, err := s.dbClient.ListShardAttempts(ctx, task.ID)
	s.Require().NoError(err, "list timed shard attempts")
	s.Require().Len(attempts, shards, "each shard should have a timed attempt")
	s.Assert().Greater(maxConcurrentAttempts(attempts), 1,
		"an uncapped task on one Worker should run more than one shard at a time")
}

// maxConcurrentAttempts returns the largest number of shard attempts running at
// the same instant. End events sort before start events so back-to-back
// attempts that only touch at a boundary do not count as overlapping.
func maxConcurrentAttempts(attempts []clients.ShardAttempt) int {
	type event struct {
		at    time.Time
		delta int
	}
	events := make([]event, 0, 2*len(attempts))
	for _, a := range attempts {
		events = append(events, event{at: a.StartedAt.Time, delta: 1})
		events = append(events, event{at: a.FinishedAt.Time, delta: -1})
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].at.Equal(events[j].at) {
			return events[i].delta < events[j].delta
		}
		return events[i].at.Before(events[j].at)
	})
	current, max := 0, 0
	for _, e := range events {
		current += e.delta
		if current > max {
			max = current
		}
	}
	return max
}
