package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// PostgreSQL store: total_files is monotonic across every write path,
// mirroring the Memory implementation. The prefilled manifest denominator
// must survive lower progress samples, stale full-row rewrites, and
// attempt-scoped progress writes; a higher sample still raises it.
func TestPostgresTotalFilesMonotonic(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-mono', '', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-mono', 'task-mono', 'a:', 'b:', 'running', NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := pg.CreateShard(&model.Shard{
		ID: "shard-mono", TaskID: "task-mono", Status: model.ShardStatusRunning,
		AttemptID: "attempt-mono", TotalFiles: 1000, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	// UpdateAttemptProgress resolves the shard through shard_attempts; seed
	// the attempt row after the shard exists (FK).
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shard_attempts (attempt_id, shard_id, attempt_number, worker_id, assignment_version, scheduler_epoch, status)
		VALUES ('attempt-mono', 'shard-mono', 1, 'worker-mono', 1, 1, 'running')`); err != nil {
		t.Fatal(err)
	}
	assertTotal := func(want int64, stage string) {
		t.Helper()
		var got int64
		if err := pg.pool.QueryRow(ctx,
			`SELECT total_files FROM shards WHERE id = 'shard-mono'`).Scan(&got); err != nil {
			t.Fatalf("%s: %v", stage, err)
		}
		if got != want {
			t.Fatalf("%s: total_files = %d, want %d", stage, got, want)
		}
	}

	// A lower sample must not drag the prefilled denominator down; a higher
	// one raises it.
	if err := pg.UpdateShardProgress("shard-mono", 100, 50, 500, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(1000, "after lower sample")
	if err := pg.UpdateShardProgress("shard-mono", 200, 60, 1200, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(1200, "after higher sample")

	// A stale full-row copy (read before any sample landed) must not regress
	// the denominator.
	stale, ok := pg.GetShard("shard-mono")
	if !ok {
		t.Fatal("shard missing")
	}
	stale.TotalFiles = 0
	if err := pg.UpdateShard(stale); err != nil {
		t.Fatal(err)
	}
	assertTotal(1200, "after stale UpdateShard")

	// Attempt-scoped progress obeys the same rule.
	if err := pg.UpdateAttemptProgress("attempt-mono", 300, 70, 800, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(1200, "after lower attempt sample")
	if err := pg.UpdateAttemptProgress("attempt-mono", 400, 80, 2000, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(2000, "after higher attempt sample")
}

// A zero sample is what the Agent reports when rclone answers core/stats for a
// stats group that no longer exists — evicted by --max-stats-groups, or deleted
// while the job is still running. rclone returns HTTP 200 with every counter at
// zero, so the Agent cannot tell it apart from a job that has not started yet.
// Applying that sample would wipe the shard's accumulated bytes and files and
// collapse the whole task's progress to 0.
func TestPostgresProgressDoesNotRegressOnZeroSample(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-zero', '', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-zero', 'task-zero', 'a:', 'b:', 'running', NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := pg.CreateShard(&model.Shard{
		ID: "shard-zero", TaskID: "task-zero", Status: model.ShardStatusRunning,
		AttemptID: "attempt-zero", TotalFiles: 1000, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shard_attempts (attempt_id, shard_id, attempt_number, worker_id, assignment_version, scheduler_epoch, status)
		VALUES ('attempt-zero', 'shard-zero', 1, 'worker-zero', 1, 1, 'running')`); err != nil {
		t.Fatal(err)
	}
	if err := pg.UpdateShardProgress("shard-zero", 4096, 40, 1000, 8192, 10, now); err != nil {
		t.Fatal(err)
	}
	assertProgress := func(wantBytes, wantFiles int64, stage string) {
		t.Helper()
		var gotBytes, gotFiles int64
		if err := pg.pool.QueryRow(ctx,
			`SELECT bytes_done, files_done FROM shards WHERE id = 'shard-zero'`).Scan(&gotBytes, &gotFiles); err != nil {
			t.Fatalf("%s: %v", stage, err)
		}
		if gotBytes != wantBytes || gotFiles != wantFiles {
			t.Fatalf("%s: bytes/files = %d/%d, want %d/%d",
				stage, gotBytes, gotFiles, wantBytes, wantFiles)
		}
	}

	// The group disappeared mid-transfer: the next samples are all zero.
	if err := pg.UpdateAttemptProgress("attempt-zero", 0, 0, 0, 0, 0, now); err != nil {
		t.Fatal(err)
	}
	assertProgress(4096, 40, "after zero attempt sample")

	if err := pg.UpdateShardProgress("shard-zero", 0, 0, 1000, 8192, 0, now); err != nil {
		t.Fatal(err)
	}
	assertProgress(4096, 40, "after zero shard sample")

	// Progress still advances once real samples return.
	if err := pg.UpdateAttemptProgress("attempt-zero", 8192, 80, 1000, 8192, 20, now); err != nil {
		t.Fatal(err)
	}
	assertProgress(8192, 80, "after real sample")
}

// Durable Agent events carry the progress payload; its total_files must obey
// the GREATEST guard too, or a replayed/early sample could regress the
// prefilled manifest denominator.
func TestPostgresDurableEventTotalFilesMonotonic(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE agent_snapshots, result_sessions, worker_event_cursors, shard_events,
		         agent_commands, shard_attempts, scheduler_leases, shards, workers, tasks CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-mono', '', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-dur', 'task-dur', 'a:', 'b:', 'running', NOW(), NOW());
		INSERT INTO shards (id, task_id, status, total_files, updated_at)
		VALUES ('shard-dur', 'task-dur', 'pending', 1000, NOW())`); err != nil {
		t.Fatal(err)
	}
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: "mono-lease", Owner: "server-mono", TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateAssignmentAndCommand(ctx, CreateAssignmentAndCommandParams{
		LeaseKey: "mono-lease", LeaseOwner: "server-mono", SchedulerEpoch: lease.Epoch,
		ShardID: "shard-dur", AttemptID: "attempt-dur", AttemptNumber: 1,
		WorkerID: "worker-mono", WorkerShardLimit: 1, AssignmentVersion: 1,
		CommandID: "start-mono", CommandType: "start_copy", Payload: json.RawMessage(`{"start":true}`),
		PayloadHash: []byte("start-hash"), CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	event := func(sequence uint64, id, eventType string, payload string) AcceptDurableEventParams {
		return AcceptDurableEventParams{
			WorkerID: "worker-mono", AgentEpoch: "agent-mono", DurableSequence: sequence,
			EventID: id, EventType: eventType, AttemptID: "attempt-dur",
			AssignmentVersion: 1, SchedulerEpoch: lease.Epoch,
			Payload: json.RawMessage(payload), ReceivedAt: time.Now().UTC(),
		}
	}
	assertTotal := func(want int64, stage string) {
		t.Helper()
		var got int64
		if err := pg.pool.QueryRow(ctx,
			`SELECT total_files FROM shards WHERE id = 'shard-dur'`).Scan(&got); err != nil {
			t.Fatalf("%s: %v", stage, err)
		}
		if got != want {
			t.Fatalf("%s: total_files = %d, want %d", stage, got, want)
		}
	}

	if _, err := pg.AcceptDurableEvent(ctx, event(1, "mono-starting", "job_starting", `{}`)); err != nil {
		t.Fatal(err)
	}
	// A sample below the prefilled denominator must not regress it.
	if _, err := pg.AcceptDurableEvent(ctx, event(2, "mono-running", "job_running",
		`{"progress":{"completed_files":10,"total_files":500}}`)); err != nil {
		t.Fatal(err)
	}
	assertTotal(1000, "after lower durable sample")
	// A higher sample raises it.
	if _, err := pg.AcceptDurableEvent(ctx, event(3, "mono-running-2", "job_running",
		`{"progress":{"completed_files":20,"total_files":2000}}`)); err != nil {
		t.Fatal(err)
	}
	assertTotal(2000, "after higher durable sample")
}

// ShardDenominatorsExact drives the Task API's total_files exposure for
// settled manifests. It must stay conservative: no shards, or any shard
// without a prefilled denominator, means "not exact" — and the check must
// answer from the counter column alone (no paths/dirs decode).
func TestPostgresShardDenominatorsExact(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks CASCADE;
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, created_at, updated_at)
		VALUES ('task-den', 'task-den', 'a:', 'b:', 'running', NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	if pg.ShardDenominatorsExact("task-den") {
		t.Fatal("task without shards must not count as exact")
	}
	now := time.Now().UTC()
	if err := pg.CreateShard(&model.Shard{ID: "shard-den-1", TaskID: "task-den", Status: model.ShardStatusSucceeded, TotalFiles: 100, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateShard(&model.Shard{ID: "shard-den-2", TaskID: "task-den", Status: model.ShardStatusRunning, TotalFiles: 50, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if !pg.ShardDenominatorsExact("task-den") {
		t.Fatal("every shard prefilled should count as exact")
	}
	if _, err := pg.pool.Exec(ctx, `UPDATE shards SET total_files = 0 WHERE id = 'shard-den-2'`); err != nil {
		t.Fatal(err)
	}
	if pg.ShardDenominatorsExact("task-den") {
		t.Fatal("a zero-denominator shard must disqualify the task")
	}
}

// A file_list manifest shard knows its exact file count (the manifest line
// count), so CreateManifestShard must persist that prefill and no progress
// writer may let a transient rclone totalTransfers overshoot raise it.
func TestPostgresManifestFileListShardDenominator(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks, shard_attempts, workers CASCADE;
		INSERT INTO workers (id, rc_addr, last_seen, connection_state, scheduling_state, health_state)
		VALUES ('worker-denom', '', NOW(), 'connected', 'enabled', 'healthy');
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, filter_type, manifest_mode, manifest_state, manifest_version, created_at, updated_at)
		VALUES ('task-denom-pg', 'denom', 'a:', 'b:', 'running', 'file_list', true, 'listing', 'v1', NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	created, err := pg.CreateManifestShard(&model.Shard{
		ID: "shard-denom-pg", TaskID: "task-denom-pg", Status: model.ShardStatusRunning,
		ManifestPath: "/wd/part-000198.txt", AttemptID: "attempt-denom-pg",
		TotalFiles: 50000, UpdatedAt: now,
	}, "v1")
	if err != nil || !created {
		t.Fatalf("create manifest shard created=%t err=%v", created, err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shard_attempts (attempt_id, shard_id, attempt_number, worker_id, assignment_version, scheduler_epoch, status)
		VALUES ('attempt-denom-pg', 'shard-denom-pg', 1, 'worker-denom', 1, 1, 'running')`); err != nil {
		t.Fatal(err)
	}
	assertTotal := func(want int64, stage string) {
		t.Helper()
		var got int64
		if err := pg.pool.QueryRow(ctx,
			`SELECT total_files FROM shards WHERE id = 'shard-denom-pg'`).Scan(&got); err != nil {
			t.Fatalf("%s: %v", stage, err)
		}
		if got != want {
			t.Fatalf("%s: total_files = %d, want %d", stage, got, want)
		}
	}

	assertTotal(50000, "after prefill")
	if err := pg.UpdateAttemptProgress("attempt-denom-pg", 100, 100, 50001, 1000, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(50000, "after transient attempt-progress over-count")
	if err := pg.UpdateShardProgress("shard-denom-pg", 100, 100, 50001, 1000, 0, now); err != nil {
		t.Fatal(err)
	}
	assertTotal(50000, "after transient shard-progress over-count")

	stale, ok := pg.GetShard("shard-denom-pg")
	if !ok {
		t.Fatal("shard missing")
	}
	stale.TotalFiles = 50001
	if err := pg.UpdateShard(stale); err != nil {
		t.Fatal(err)
	}
	assertTotal(50000, "after stale full-row write")

	// A dir_list manifest counts directories, not files: it keeps sampling.
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, filter_type, manifest_mode, manifest_state, manifest_version, created_at, updated_at)
		VALUES ('task-denom-dir-pg', 'dir', 'a:', 'b:', 'running', 'dir_list', true, 'listing', 'v1', NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	if created, err := pg.CreateManifestShard(&model.Shard{
		ID: "shard-denom-dir-pg", TaskID: "task-denom-dir-pg", Status: model.ShardStatusRunning,
		ManifestPath: "/wd/dir-000001.txt", AttemptID: "attempt-denom-dir-pg", UpdatedAt: now,
	}, "v1"); err != nil || !created {
		t.Fatalf("create dir manifest shard created=%t err=%v", created, err)
	}
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO shard_attempts (attempt_id, shard_id, attempt_number, worker_id, assignment_version, scheduler_epoch, status)
		VALUES ('attempt-denom-dir-pg', 'shard-denom-dir-pg', 1, 'worker-denom', 1, 1, 'running')`); err != nil {
		t.Fatal(err)
	}
	if err := pg.UpdateAttemptProgress("attempt-denom-dir-pg", 100, 100, 123, 1000, 0, now); err != nil {
		t.Fatal(err)
	}
	var dirTotal int64
	if err := pg.pool.QueryRow(ctx,
		`SELECT total_files FROM shards WHERE id = 'shard-denom-dir-pg'`).Scan(&dirTotal); err != nil {
		t.Fatal(err)
	}
	if dirTotal != 123 {
		t.Fatalf("dir manifest total_files = %d, want sampling to reach 123", dirTotal)
	}
}

// ReconcileTaskShardCounters must trust a settled file_list manifest's line
// count over the per-shard sample sum: shards created before the prefill
// carry undershooting rclone totalTransfers and otherwise leave the task
// reporting more files done than total. dir_list manifests count directories
// in manifest_lines and keep the sampled sum, and insight tasks keep their own
// scan semantics even if a future path gives one a file_list manifest.
func TestPostgresReconcilePrefersSettledManifestLines(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks CASCADE;
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, task_type, filter_type, manifest_mode, manifest_state, manifest_lines, manifest_shards, created_at, updated_at)
		VALUES
		  ('task-filelist', 'filelist', 'a:', 'b:', 'running', 'sync', 'file_list', true, 'committed', 1000000, 2, NOW(), NOW()),
		  ('task-dirlist', 'dirlist', 'a:', 'b:', 'running', 'sync', 'dir_list', true, 'committed', 12, 2, NOW(), NOW()),
		  ('task-insight', 'insight', 'a:', '', 'running', 'insight', 'file_list', true, 'committed', 1000000, 2, NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*model.Shard{
		{ID: "filelist-1", TaskID: "task-filelist", Status: model.ShardStatusSucceeded, FilesDone: 264722, TotalFiles: 1787, UpdatedAt: now},
		{ID: "filelist-2", TaskID: "task-filelist", Status: model.ShardStatusRunning, FilesDone: 300134, TotalFiles: 6605, UpdatedAt: now},
		{ID: "dirlist-1", TaskID: "task-dirlist", Status: model.ShardStatusSucceeded, FilesDone: 100, TotalFiles: 100, UpdatedAt: now},
		{ID: "dirlist-2", TaskID: "task-dirlist", Status: model.ShardStatusRunning, FilesDone: 50, TotalFiles: 200, UpdatedAt: now},
		{ID: "insight-1", TaskID: "task-insight", Status: model.ShardStatusSucceeded, FilesDone: 100, TotalFiles: 100, UpdatedAt: now},
		{ID: "insight-2", TaskID: "task-insight", Status: model.ShardStatusRunning, FilesDone: 50, TotalFiles: 200, UpdatedAt: now},
	} {
		if err := pg.CreateShard(s); err != nil {
			t.Fatal(err)
		}
	}
	for _, taskID := range []string{"task-filelist", "task-dirlist", "task-insight"} {
		if err := pg.ReconcileTaskShardCounters(taskID); err != nil {
			t.Fatal(err)
		}
	}
	assertTotal := func(taskID string, want int64) {
		t.Helper()
		var got int64
		if err := pg.pool.QueryRow(ctx, `SELECT total_files FROM tasks WHERE id=$1`, taskID).Scan(&got); err != nil {
			t.Fatalf("%s: %v", taskID, err)
		}
		if got != want {
			t.Fatalf("%s: total_files = %d, want %d", taskID, got, want)
		}
	}
	assertTotal("task-filelist", 1000000)
	assertTotal("task-dirlist", 100+200)
	assertTotal("task-insight", 100+200)
}

// A manifest that has not committed yet has no trustworthy manifest_lines;
// keep the sampled sum during the listing window.
func TestPostgresReconcileListingManifestKeepsSampledSum(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := pg.pool.Exec(ctx, `
		TRUNCATE shards, tasks CASCADE;
		INSERT INTO tasks (id, name, source_fs, destination_fs, status, filter_type, manifest_mode, manifest_state, manifest_lines, manifest_shards, created_at, updated_at)
		VALUES ('task-listing', 'listing', 'a:', 'b:', 'running', 'file_list', true, 'listing', 1000000, 0, NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	if err := pg.CreateShard(&model.Shard{
		ID: "listing-1", TaskID: "task-listing", Status: model.ShardStatusRunning,
		FilesDone: 10, TotalFiles: 100, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pg.ReconcileTaskShardCounters("task-listing"); err != nil {
		t.Fatal(err)
	}
	var got int64
	if err := pg.pool.QueryRow(ctx, `SELECT total_files FROM tasks WHERE id='task-listing'`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != 100 {
		t.Fatalf("total_files = %d, want the sampled 100", got)
	}
}
