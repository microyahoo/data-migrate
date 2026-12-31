package store

import (
	"fmt"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestTaskMonitorBindingPG(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	task := &model.Task{ID: "monitor-binding", Name: "transfer", SourceFS: "src:", DestinationFS: "dst:", Status: model.TaskStatusPending, Owner: "test-owner", CreatedAt: now, UpdatedAt: now, IsPublic: true, ShareToken: "test-link"}
	if e := pg.CreateTask(task); e != nil {
		t.Fatal(e)
	}
	defer pg.DeleteTask(task.ID)
	identity, ok := pg.GetTaskMonitorIdentity(ctx, task.ID)
	if !ok || identity.ID != task.ID || identity.Owner != task.Owner || identity.TaskType != model.TaskTypeSync || !identity.CreatedAt.Equal(now) || !identity.IsPublic || identity.ShareToken != task.ShareToken {
		t.Fatalf("unexpected monitoring identity: %+v", identity)
	}
	run, e := pg.MonitorRun(ctx, identity, "", true)
	if e != nil || run == nil || !run.Current {
		t.Fatal(run, e)
	}
	if _, e = pg.pool.Exec(ctx, `INSERT INTO observation_executions(execution_id,task_id,task_type,started_at,ended_at,result,phase) VALUES($1,$2,'sync',now(),now(),'success','completed')`, run.ID, task.ID); e != nil {
		t.Fatal(e)
	}
	if _, e = pg.pool.Exec(ctx, `INSERT INTO workers(id,rc_addr,last_seen) VALUES('monitor-worker','',now())`); e != nil {
		t.Fatal(e)
	}
	defer pg.pool.Exec(ctx, "DELETE FROM workers WHERE id='monitor-worker'")
	if _, e = pg.pool.Exec(ctx, `INSERT INTO shards(id,task_id,status,updated_at) VALUES('monitor-shard',$1,'pending',now())`, task.ID); e != nil {
		t.Fatal(e)
	}
	defer pg.pool.Exec(ctx, "DELETE FROM shards WHERE id='monitor-shard'")
	if _, e = pg.pool.Exec(ctx, `INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status,created_at,started_at,finished_at)
	 VALUES('monitor-attempt','monitor-shard',1,'monitor-worker',1,1,'assigned',$1,NULL,NULL)`, now); e != nil {
		t.Fatal(e)
	}
	for _, state := range []struct {
		status string
		want   time.Time
	}{
		{"assigned", now},
		{"running", now.Add(time.Second)},
		{"succeeded", now.Add(2 * time.Second)},
	} {
		if state.status != "assigned" {
			if _, e = pg.pool.Exec(ctx, `UPDATE shard_attempts SET status=$1,started_at=$2,
			 finished_at=CASE WHEN $1='succeeded' THEN $3::timestamptz END WHERE attempt_id='monitor-attempt'`, state.status, now.Add(time.Second), state.want); e != nil {
				t.Fatal(e)
			}
		}
		first, last, err := pg.MonitorEventBounds(ctx, identity, run.ID)
		if err != nil || first == nil || last == nil || !first.Equal(now) || !last.Equal(state.want) {
			t.Fatalf("%s: %v %v %v", state.status, first, last, err)
		}
	}
	// All three event types tie at the inclusive window boundary, across pages.
	tiedAt := now.Add(time.Minute)
	if _, e = pg.pool.Exec(ctx, `INSERT INTO shard_attempts(attempt_id,shard_id,attempt_number,worker_id,assignment_version,scheduler_epoch,status,created_at,started_at,finished_at)
	 SELECT 'tied-'||i,'monitor-shard',i+1,'monitor-worker',1,1,'failed',$1,$1,$1 FROM generate_series(1,8) i`, tiedAt); e != nil {
		t.Fatal(e)
	}
	if _, e = pg.pool.Exec(ctx, "UPDATE shards SET status='succeeded',bytes_done=2048 WHERE task_id=$1", task.ID); e != nil {
		t.Fatal(e)
	}
	if _, e = pg.pool.Exec(ctx, "UPDATE tasks SET status='completed',bytes_done=2048,shard_bytes_done=4096 WHERE id=$1", task.ID); e != nil {
		t.Fatal(e)
	}
	completed, e := pg.MonitorRun(ctx, identity, "", true)
	if e != nil || completed == nil || completed.FinalBytes == nil || *completed.FinalBytes != 2048 {
		t.Fatal("missing final result", completed, e)
	}
	if binding, err := pg.MonitorRun(ctx, identity, run.ID, false); err != nil || binding == nil || binding.FinalBytes != nil {
		t.Fatal("non-window read included final bytes", binding, err)
	}
	first, last, e := pg.MonitorEventBounds(ctx, identity, run.ID)
	if e != nil || first == nil || last == nil || !first.Equal(now) || !last.Equal(tiedAt) {
		t.Fatal(first, last, e)
	}
	if _, e = pg.pool.Exec(ctx, "UPDATE tasks SET status='pending' WHERE id=$1", task.ID); e != nil {
		t.Fatal(e)
	}
	current, e := pg.MonitorRun(ctx, task, "", true)
	if e != nil || current == nil || current.ID == run.ID || current.FinalBytes != nil {
		t.Fatal(current, e)
	}
	old, e := pg.MonitorRun(ctx, task, run.ID, true)
	if e != nil || old == nil || old.Current || old.Finished == nil || old.FinalBytes != nil {
		t.Fatal(old, e)
	}
	page, e := pg.MonitorPastRuns(ctx, task, 0)
	if e != nil || len(page) != 1 || page[0].ID != old.ID {
		t.Fatal(page, e)
	}
	events, e := pg.MonitorEvents(ctx, task, run.ID, now.Add(-time.Second), now.Add(2*time.Second), 0)
	if e != nil || len(events) != 3 {
		t.Fatal(events, e)
	}
	for i, kind := range []string{"succeeded", "started", "assigned"} {
		if events[i].Kind != kind || events[i].Worker != "monitor-worker" || events[i].Attempt != "monitor-attempt" {
			t.Fatal(events[i])
		}
	}
	events, e = pg.MonitorEvents(ctx, task, current.ID, now.Add(-time.Second), now.Add(2*time.Second), 0)
	if e != nil || len(events) != 0 {
		t.Fatal(events, e)
	}
	for _, offset := range []int{0, 10, 20} {
		page, err := pg.MonitorEvents(ctx, task, run.ID, tiedAt, tiedAt, offset)
		if err != nil || len(page) != min(11, 24-offset) {
			t.Fatalf("events at offset %d: %v, %v", offset, page, err)
		}
		for i, event := range page {
			n := offset + i
			if event.Attempt != fmt.Sprintf("tied-%d", 1+n/3) || event.Kind != []string{"assigned", "failed", "started"}[n%3] {
				t.Fatalf("unexpected event at position %d: %+v", n, event)
			}
		}
	}
	task.Owner = "other"
	if start, end, err := pg.MonitorEventBounds(ctx, task, run.ID); err != nil || start != nil || end != nil {
		t.Fatal("foreign event bounds", start, end, err)
	}
	if rows, err := pg.MonitorEvents(ctx, task, run.ID, tiedAt, tiedAt, 0); err != nil || len(rows) != 0 {
		t.Fatal("foreign events", rows, err)
	}
	if r, e := pg.MonitorRun(ctx, task, run.ID, true); e != nil || r != nil {
		t.Fatal("foreign execution", r, e)
	}
}

func TestTaskMonitorCleanupPG(t *testing.T) {
	pg, lease, id := observationEventFixture(t)
	ctx := t.Context()
	start := time.Now().UTC().Truncate(time.Microsecond).Add(-12 * 24 * time.Hour)
	task := &model.Task{ID: id, Name: "retained transfer", Owner: "reader", CreatedAt: start, UpdatedAt: start, Status: model.TaskStatusRunning}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	// Complete two runs before projection catches up. The projector receives
	// their transitions in task version order, after the current UUID rotated.
	setStatus := func(status string) {
		t.Helper()
		if _, err := pg.pool.Exec(ctx, "UPDATE tasks SET status=$2 WHERE id=$1", id, status); err != nil {
			t.Fatal(err)
		}
	}
	setStatus("completed")
	setStatus("pending")
	setStatus("running")
	setStatus("completed")
	drainObservations(t, pg, lease)
	runs, err := pg.MonitorPastRuns(ctx, task, 0)
	if err != nil || len(runs) != 1 {
		t.Fatal(runs, err)
	}
	oldID := runs[0].ID
	current, err := pg.MonitorRun(ctx, task, "", true)
	if err != nil || current == nil || current.Number != 2 || current.Finished == nil {
		t.Fatal(current, err)
	}
	// Age the projection so the real cleanup code expires both finished runs.
	for i, runID := range []string{oldID, current.ID} {
		at := start.Add(time.Duration(i) * 24 * time.Hour)
		if _, err := pg.pool.Exec(ctx, "UPDATE observation_executions SET started_at=$2,observed_at=$2,ended_at=$3 WHERE execution_id=$1", runID, at, at.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pg.CleanupObservations(ctx, lease); err != nil {
		t.Fatal(err)
	}
	var remaining int
	if err := pg.pool.QueryRow(ctx, "SELECT count(*) FROM observation_executions WHERE task_id=$1", id).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatal(remaining, err)
	}
	for i, lookup := range []string{oldID, ""} {
		run, err := pg.MonitorRun(ctx, task, lookup, true)
		at := start.Add(time.Duration(i) * 24 * time.Hour)
		if err != nil || run == nil || run.Started == nil || !run.Started.Equal(at) || run.Finished == nil || !run.Finished.Equal(at.Add(time.Hour)) || run.Number != i+1 || run.Current != (lookup == "") {
			t.Fatalf("lookup %q: %+v, %v", lookup, run, err)
		}
	}
	runs, err = pg.MonitorPastRuns(ctx, task, 0)
	if err != nil || len(runs) != 1 || runs[0].ID != oldID {
		t.Fatal(runs, err)
	}
	setStatus("pending")
	setStatus("running")
	drainObservations(t, pg, lease)
	next, err := pg.MonitorRun(ctx, task, "", true)
	if err != nil || next == nil || next.Number != 3 {
		t.Fatal(next, err)
	}
}

func TestTaskMonitorLegacyRerunPG(t *testing.T) {
	pg, lease, id := observationEventFixture(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	task := &model.Task{ID: id, Name: "legacy", Owner: "reader", CreatedAt: now, UpdatedAt: now, Status: model.TaskStatusCompleted}
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	drainObservations(t, pg, lease)
	// Simulate the migration's binding for an already expired execution.
	if _, err := pg.pool.Exec(ctx, "UPDATE task_monitor_runs SET run_number=NULL WHERE task_id=$1", id); err != nil {
		t.Fatal(err)
	}
	legacy, err := pg.MonitorRun(ctx, task, "", true)
	if err != nil || legacy == nil || legacy.RecoveryUntil == nil || legacy.FinalBytes == nil || *legacy.FinalBytes != 0 {
		t.Fatal(legacy, err)
	}
	for _, status := range []string{"pending", "running", "completed"} {
		if _, err := pg.pool.Exec(ctx, "UPDATE tasks SET status=$2 WHERE id=$1", id, status); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pg.pool.Exec(ctx, "UPDATE tasks SET shard_bytes_done=1024 WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	pending, err := pg.MonitorRun(ctx, task, "", true)
	if err != nil || pending == nil || pending.ID == legacy.ID || pending.RecoveryUntil != nil || pending.Observed != nil {
		t.Fatal("unprojected rerun treated as historical", pending, err)
	}
	drainObservations(t, pg, lease)
	projected, err := pg.MonitorRun(ctx, task, "", true)
	if err != nil || projected == nil || projected.ID != pending.ID || projected.Started == nil || projected.Finished == nil || projected.RecoveryUntil != nil {
		t.Fatal("missing projected window", projected, err)
	}
	if projected.FinalBytes == nil || *projected.FinalBytes != 1024 {
		t.Fatal("missing shard counter fallback", projected)
	}
	previous, err := pg.MonitorRun(ctx, task, legacy.ID, true)
	if err != nil || previous == nil || previous.FinalBytes != nil {
		t.Fatal("new run's bytes leaked to prior execution", previous, err)
	}
}
