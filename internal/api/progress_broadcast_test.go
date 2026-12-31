package api

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// Requeued shards park in pending with their counters zeroed while TotalFiles
// keeps the previously observed denominator. The task-level aggregation must
// still count pending shards — otherwise the denominator collapses toward 0
// while shards wait for a worker (e.g. right after a manifest rescan), which
// is exactly the "blanking the UI's file count" regression. The prev terms
// stay in the sums to honor rows written before prev was deprecated: they are
// always 0 for shards requeued by current code and collapse to the current
// attempt's counters.
func TestBroadcastProgressAggregatesCrossAttemptFileTotals(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Owner: "owner-1", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		// Legacy row written before prev was deprecated: the aggregation
		// still reads prev + done so stored totals keep working.
		{ID: "s-done", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDonePrev: 600000, FilesDone: 400000, TotalFiles: 400000},
		// New-era running shard: counters were zeroed on requeue and the
		// live attempt's absolute write reports 50k done out of a 300k queue.
		{ID: "s-run", TaskID: task.ID, Status: model.ShardStatusRunning, FilesDone: 50000, TotalFiles: 300000},
		// Requeued shard waiting for a worker: counters zeroed, TotalFiles
		// keeps the 300k denominator. files: 0; total: 300k. The dropped
		// contribution to files is the accepted cost of the reset.
		{ID: "s-retry", TaskID: task.ID, Status: model.ShardStatusPending, TotalFiles: 300000},
		// Never started: contributes nothing to either side.
		{ID: "s-fresh", TaskID: task.ID, Status: model.ShardStatusPending},
	}
	for _, s := range shards {
		if err := st.CreateShard(s); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)

	srv.broadcastProgress(context.Background())

	select {
	case raw := <-ch:
		var env struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatal(err)
		}
		if env.Type != "task_progress" {
			t.Fatalf("event type = %s, want task_progress", env.Type)
		}
		var ev TaskProgressEvent
		if err := json.Unmarshal(env.Payload, &ev); err != nil {
			t.Fatal(err)
		}
		if ev.TaskID != task.ID {
			t.Fatalf("event task = %s, want %s", ev.TaskID, task.ID)
		}
		if ev.Files != 1050000 {
			t.Fatalf("files = %d, want 1050000 (legacy prev + live attempts, requeued shard contributes 0)", ev.Files)
		}
		if ev.TotalFiles != 1600000 {
			t.Fatalf("total_files = %d, want 1600000 (incl. pending shards' preserved denominators)", ev.TotalFiles)
		}
		if ev.Files > ev.TotalFiles {
			t.Fatalf("done %d exceeds total %d", ev.Files, ev.TotalFiles)
		}
	case <-time.After(time.Second):
		t.Fatal("no progress event published")
	}
}

// The persisted task counters must agree with the live SSE aggregation:
// pending shards' preserved denominators stay counted and the legacy prev
// terms collapse into the current attempt.
func TestReconcileTaskShardCountersAggregatesCrossAttemptFileTotals(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-2", Owner: "owner-1", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "s-done", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDonePrev: 600000, FilesDone: 400000, TotalFiles: 400000},
		{ID: "s-run", TaskID: task.ID, Status: model.ShardStatusRunning, FilesDone: 50000, TotalFiles: 300000},
		{ID: "s-retry", TaskID: task.ID, Status: model.ShardStatusPending, TotalFiles: 300000},
	}
	for _, s := range shards {
		if err := st.CreateShard(s); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ShardFilesDone != 1050000 {
		t.Fatalf("shard_files_done = %d, want 1050000", got.ShardFilesDone)
	}
	if got.TotalFiles != 1600000 {
		t.Fatalf("total_files = %d, want 1600000", got.TotalFiles)
	}
}

// broadcastEvent pulls the task_progress event for taskID off the hub and
// decodes the {type,payload} envelope.
func broadcastEvent(t *testing.T, ch <-chan []byte, taskID string) TaskProgressEvent {
	t.Helper()
	for {
		select {
		case raw := <-ch:
			var env struct {
				Type    string          `json:"type"`
				Payload json.RawMessage `json:"payload"`
			}
			if err := json.Unmarshal(raw, &env); err != nil {
				t.Fatal(err)
			}
			if env.Type != "task_progress" {
				continue
			}
			var ev TaskProgressEvent
			if err := json.Unmarshal(env.Payload, &ev); err != nil {
				t.Fatal(err)
			}
			if ev.TaskID == taskID {
				return ev
			}
		case <-time.After(time.Second):
			t.Fatalf("no progress event published for %s", taskID)
		}
	}
}

// newBroadcastTestTask builds a plain file_list scan task (explicit
// FilterPaths, no manifest import): that type keeps the original weighted
// denominator semantics — byte-first, then files, then shard counts — so
// the tests below pin that chain. The shard-ratio-only tier for
// directory-sliced tasks (all-files, dir_list, diff) is covered in
// progress_gate_test.go.
func newBroadcastTestTask(t *testing.T, st store.Store, id string, shards []*model.Shard) *Server {
	t.Helper()
	if err := st.CreateTask(&model.Task{
		ID: id, Owner: "owner-1", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, FilterPaths: []string{"/data"},
	}); err != nil {
		t.Fatal(err)
	}
	for _, s := range shards {
		if err := st.CreateShard(s); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.broadcastProgress(context.Background())
	return srv
}

// Weighted progress prefers the byte denominator when every non-terminal
// shard has sampled core/stats totals; a finished shard without a sampled
// denominator counts as fully done on both sides instead of inflating the
// percentage.
func TestBroadcastProgressPrefersByteDenominator(t *testing.T) {
	st := store.NewMemory()
	shards := []*model.Shard{
		{ID: "s1", TaskID: "task-b", Status: model.ShardStatusSucceeded, BytesDone: 100, TotalBytes: 1000, FilesDone: 80, TotalFiles: 100},
		{ID: "s2", TaskID: "task-b", Status: model.ShardStatusRunning, BytesDone: 100, TotalBytes: 400, FilesDone: 10, TotalFiles: 40},
		// Finished before the first sample arrived: no denominators, counts
		// as fully done on both sides.
		{ID: "s3", TaskID: "task-b", Status: model.ShardStatusSucceeded, BytesDone: 500, FilesDone: 50},
		// Running with only its first (empty) sample: the byte denominator
		// stays usable because the shard already reported its totals.
		{ID: "s4", TaskID: "task-b", Status: model.ShardStatusRunning, TotalBytes: 100, TotalFiles: 10},
	}
	srv := newBroadcastTestTask(t, st, "task-b", shards)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, "task-b")
	// bytes: (100+100+500)/(1000+400+500+100) = 35%; files would give 70% —
	// the assertion proves the byte branch wins.
	if ev.Pct != 35 {
		t.Fatalf("pct = %d, want 35 (byte-weighted)", ev.Pct)
	}
	if ev.Transferred != 700 || ev.Total != 2000 {
		t.Fatalf("bytes = %d/%d, want 700/2000", ev.Transferred, ev.Total)
	}
	if ev.Files != 140 || ev.TotalFiles != 200 {
		t.Fatalf("files = %d/%d, want 140/200", ev.Files, ev.TotalFiles)
	}
}

// An active shard without a sampled denominator poisons the weighted
// denominators: its unknown size is missing from the sum, so bytes/files
// could report 100% while work is still running. The percentage falls back to
// the equal-weight shard average; the aggregate values remain published.
func TestBroadcastProgressFallsBackToShardCountWhenActiveUnsampled(t *testing.T) {
	st := store.NewMemory()
	shards := []*model.Shard{
		{ID: "s1", TaskID: "task-u", Status: model.ShardStatusSucceeded, BytesDone: 100, TotalBytes: 1000, FilesDone: 80, TotalFiles: 100},
		{ID: "s2", TaskID: "task-u", Status: model.ShardStatusRunning, BytesDone: 100, TotalBytes: 400, FilesDone: 10, TotalFiles: 40},
		{ID: "s3", TaskID: "task-u", Status: model.ShardStatusSucceeded, BytesDone: 500, FilesDone: 50},
		// Running but not yet sampled: blocks both weighted denominators.
		{ID: "s4", TaskID: "task-u", Status: model.ShardStatusRunning},
	}
	srv := newBroadcastTestTask(t, st, "task-u", shards)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, "task-u")
	// The equal-weight average is (100% + 25% + 100% + 0%) / 4 = 56%; s4
	// remains in the denominator instead of disappearing from task progress.
	if ev.Pct != 56 {
		t.Fatalf("pct = %d, want 56 (equal-weight shard average with unsampled s4)", ev.Pct)
	}
	if ev.Transferred != 700 || ev.Total != 1900 {
		t.Fatalf("bytes = %d/%d, want 700/1900 (aggregates unaffected by the pct fallback)", ev.Transferred, ev.Total)
	}
}

// A succeeded file_list shard is fully processed even when rclone skipped
// all of its files: the percentage must count them, but the Files event must
// keep reporting copied files only.
func TestBroadcastProgressCountsSkippedFilesInFileListPct(t *testing.T) {
	st := store.NewMemory()
	shards := []*model.Shard{
		{ID: "skip-1", TaskID: "task-skip", Status: model.ShardStatusSucceeded, TotalFiles: 4},
		{ID: "skip-2", TaskID: "task-skip", Status: model.ShardStatusSucceeded, TotalFiles: 4},
		{ID: "skip-3", TaskID: "task-skip", Status: model.ShardStatusSucceeded, TotalFiles: 4},
		{ID: "large", TaskID: "task-skip", Status: model.ShardStatusRunning, TotalFiles: 4},
		{ID: "waiting", TaskID: "task-skip", Status: model.ShardStatusPending, TotalFiles: 4},
	}
	srv := newBroadcastTestTask(t, st, "task-skip", shards)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, "task-skip")
	if ev.Pct != 60 {
		t.Fatalf("pct = %d, want 60 (3 succeeded x 4 of 20)", ev.Pct)
	}
	if ev.Files != 0 || ev.TotalFiles != 20 {
		t.Fatalf("files = %d/%d, want 0/20 (Files stays copied)", ev.Files, ev.TotalFiles)
	}
}

// Legacy succeeded rows can carry FilesDone above a bad sampled TotalFiles.
// Both sides use the larger value so that shard contributes exactly 100% and
// cannot push the ratio above 100%.
func TestBroadcastProgressSucceededContributionIsExactlyOne(t *testing.T) {
	st := store.NewMemory()
	shards := []*model.Shard{
		{ID: "legacy", TaskID: "task-legacy", Status: model.ShardStatusSucceeded, FilesDone: 264722, TotalFiles: 1787},
	}
	srv := newBroadcastTestTask(t, st, "task-legacy", shards)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, "task-legacy")
	if ev.Pct != 100 {
		t.Fatalf("pct = %d, want 100", ev.Pct)
	}
	if ev.Files != 264722 || ev.TotalFiles != 264722 {
		t.Fatalf("files = %d/%d, want 264722/264722", ev.Files, ev.TotalFiles)
	}
}

// dir_list must keep the equal-weight shard average; the new processed-file
// tier applies to file_list only. A succeeded shard still counts as 100% in
// the average, but a skipped file inside it must not switch pct to 150/200.
func TestBroadcastProgressDirListIgnoresProcessedFileTier(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-dir", Owner: "owner-1", Status: model.TaskStatusRunning,
		FilterType: model.FilterDirList, FilterPaths: []string{"/data"},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, TotalFiles: 100},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, FilesDone: 50, TotalFiles: 100},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, task.ID)
	if ev.Pct != 75 {
		t.Fatalf("pct = %d, want 75 (succeeded 100%% + running 50%% average)", ev.Pct)
	}
	if ev.Files != 50 || ev.TotalFiles != 200 {
		t.Fatalf("files = %d/%d, want 50/200", ev.Files, ev.TotalFiles)
	}
}

// newest skipping an older source is the same succeeded/FilesDone=0 shape as
// skip: the processed-file tier must count it, while Files stays copied.
func TestBroadcastProgressNewestOlderSucceededShardCountsProcessed(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-newest", Owner: "owner-1", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, ConflictPolicy: model.ConflictNewest,
		FilterPaths: []string{"/data"},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "skipped", TaskID: task.ID, Status: model.ShardStatusSucceeded, TotalFiles: 1},
		{ID: "large", TaskID: task.ID, Status: model.ShardStatusRunning, TotalFiles: 1},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, task.ID)
	if ev.Pct != 50 {
		t.Fatalf("pct = %d, want 50 (skipped shard processed + active large)", ev.Pct)
	}
	if ev.Files != 0 || ev.TotalFiles != 2 {
		t.Fatalf("files = %d/%d, want 0/2", ev.Files, ev.TotalFiles)
	}
}

// A failed shard contributes only its copied files. If it were mistaken for
// succeeded, a partially failed task would show near 100%.
func TestBroadcastProgressFailedShardDoesNotCountSkipped(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-failed", Owner: "owner-1", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, FilterPaths: []string{"/data"},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "skipped", TaskID: task.ID, Status: model.ShardStatusSucceeded, TotalFiles: 4},
		{ID: "failed", TaskID: task.ID, Status: model.ShardStatusFailed, FilesDone: 1, TotalFiles: 4},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, task.ID)
	if ev.Pct != 62 {
		t.Fatalf("pct = %d, want 62 (4 skipped + 1 failed of 8)", ev.Pct)
	}
	if ev.Files != 1 || ev.TotalFiles != 8 {
		t.Fatalf("files = %d/%d, want 1/8", ev.Files, ev.TotalFiles)
	}
}

// A running shard's own skipped files are not known until the shard ends. The
// same shard contributes 0 while running and its whole 4 once succeeded.
func TestBroadcastProgressActiveShardSkippedFilesWaitForCompletion(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-active-skip", Owner: "owner-1", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, FilterPaths: []string{"/data"},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "skipped", TaskID: task.ID, Status: model.ShardStatusSucceeded, TotalFiles: 4},
		{ID: "mixed", TaskID: task.ID, Status: model.ShardStatusRunning, TotalFiles: 4},
	}
	for _, shard := range shards {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)

	srv.broadcastProgress(context.Background())
	first := broadcastEvent(t, ch, task.ID)
	if first.Pct != 50 {
		t.Fatalf("running pct = %d, want 50 (4/8; active skipped files unknown)", first.Pct)
	}
	if first.Files != 0 || first.TotalFiles != 8 {
		t.Fatalf("running files = %d/%d, want 0/8", first.Files, first.TotalFiles)
	}

	shards[1].Status = model.ShardStatusSucceeded
	shards[1].FilesDone = 1
	if err := st.UpdateShard(shards[1]); err != nil {
		t.Fatal(err)
	}
	srv.broadcastProgress(context.Background())
	second := broadcastEvent(t, ch, task.ID)
	if second.Pct != 100 {
		t.Fatalf("completed shard pct = %d, want 100", second.Pct)
	}
	if second.Files != 1 || second.TotalFiles != 8 {
		t.Fatalf("completed files = %d/%d, want 1/8", second.Files, second.TotalFiles)
	}
}

// file_list uses the exact file denominator: a succeeded shard contributes
// its whole assigned file set (copied + skipped) to the percentage, while the
// Files event keeps reporting copied files only.
func TestBroadcastProgressUsesExactFileListDenominator(t *testing.T) {
	st := store.NewMemory()
	shards := []*model.Shard{
		{ID: "s1", TaskID: "task-f", Status: model.ShardStatusSucceeded, FilesDone: 300, TotalFiles: 400},
		{ID: "s2", TaskID: "task-f", Status: model.ShardStatusRunning, FilesDone: 50, TotalFiles: 100},
	}
	srv := newBroadcastTestTask(t, st, "task-f", shards)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, "task-f")
	if ev.Pct != 90 {
		t.Fatalf("pct = %d, want 90 (400 processed + 50 running of 500)", ev.Pct)
	}
	if ev.Files != 350 || ev.TotalFiles != 500 {
		t.Fatalf("files = %d/%d, want 350/500", ev.Files, ev.TotalFiles)
	}
	if ev.Total != 0 {
		t.Fatalf("bytes total = %d, want 0 (no byte samples)", ev.Total)
	}
}

// No sampled denominators at all: succeeded shards count as 100% and waiting
// shards count as 0%, which is the same result as the old shard ratio.
func TestBroadcastProgressFallsBackToShardCount(t *testing.T) {
	st := store.NewMemory()
	shards := []*model.Shard{
		{ID: "s1", TaskID: "task-c", Status: model.ShardStatusSucceeded},
		{ID: "s2", TaskID: "task-c", Status: model.ShardStatusRunning},
		{ID: "s3", TaskID: "task-c", Status: model.ShardStatusPending},
	}
	srv := newBroadcastTestTask(t, st, "task-c", shards)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, "task-c")
	if ev.Pct != 33 {
		t.Fatalf("pct = %d, want 33 (1 of 3 shards done)", ev.Pct)
	}
}

func TestAverageShardTransferProgressPendingIsZero(t *testing.T) {
	shards := []*model.Shard{
		{Status: model.ShardStatusSucceeded},
		{Status: model.ShardStatusRunning, BytesDone: 50, TotalBytes: 100},
		// A stale counter must not make a requeued waiting shard contribute
		// progress to the current run.
		{Status: model.ShardStatusPending, FilesDone: 90, TotalFiles: 100},
	}
	if got := averageShardTransferProgress(shards, false); got != 50 {
		t.Fatalf("average progress = %d, want 50 (100%% + 50%% + waiting 0%%)", got)
	}
}

func TestBroadcastProgressRequeueKeepsCanonicalPct(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-requeue-pct", Owner: "owner-1", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, BytesDone: 50, TotalBytes: 100},
	}
	for _, shard := range shards {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	first := broadcastEvent(t, ch, task.ID)
	if first.Pct != 75 {
		t.Fatalf("first pct = %d, want 75", first.Pct)
	}
	shards[1].Status = model.ShardStatusPending
	shards[1].BytesDone = 0
	if err := st.UpdateShard(shards[1]); err != nil {
		t.Fatal(err)
	}
	if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
		t.Fatal(err)
	}
	srv.broadcastProgress(context.Background())
	second := broadcastEvent(t, ch, task.ID)
	if second.Pct != 75 {
		t.Fatalf("requeue pct = %d, want canonical max 75", second.Pct)
	}
	stored, ok := st.GetTask(task.ID)
	if !ok || stored.ProgressPct != 75 {
		t.Fatalf("stored progress = %#v, want 75", stored)
	}
}

func TestBroadcastProgressRunningShardCannotReach100(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-running-100", Owner: "owner-1", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "s1", TaskID: task.ID, Status: model.ShardStatusRunning,
		BytesDone: 100, TotalBytes: 100,
	}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, task.ID)
	if ev.Pct != 99 {
		t.Fatalf("running pct = %d, want 99", ev.Pct)
	}
}

// A file_list manifest task knows its exact denominator from the manifest
// split: every listed path is one file. Shards created before the per-shard
// prefill (commit 7a812f6) instead carry rclone's rolling totalTransfers,
// which can undershoot badly enough that the shard sum reports more files
// done than total. The live aggregation must prefer manifest_lines for a
// settled file_list manifest and never publish done > total.
func TestBroadcastProgressPrefersSettledManifestLines(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-manifest-denom", Owner: "owner-1", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestState: model.ManifestStateCommitted,
		ManifestLines: 1000000, ManifestShards: 2, ShardsTotal: 2,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	// Denominators are the bogus samples a pre-prefill build latched.
	shards := []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 264722, TotalFiles: 1787},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, FilesDone: 300134, TotalFiles: 6605},
	}
	for _, s := range shards {
		if err := st.CreateShard(s); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, task.ID)
	if ev.TotalFiles != 1000000 {
		t.Fatalf("total_files = %d, want the 1000000 manifest lines", ev.TotalFiles)
	}
	if ev.Files != 564856 {
		t.Fatalf("files = %d, want 564856", ev.Files)
	}
	// The succeeded shard's larger value (264722) is kept, so the manifest
	// pct stays 564856/1,000,000 = 56%; this is the visible case that the
	// manifest denominator override protects.
	if ev.Pct != 56 {
		t.Fatalf("pct = %d, want 56", ev.Pct)
	}
}

// dir_list manifests count directories in manifest_lines, not files, so their
// sampled file denominators must keep driving the aggregate.
func TestBroadcastProgressDirListManifestKeepsSampledDenominator(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-dirlist-denom", Owner: "owner-1", Status: model.TaskStatusRunning,
		FilterType: model.FilterDirList, ManifestMode: true,
		ManifestState: model.ManifestStateCommitted,
		ManifestLines: 12, ManifestShards: 2, ShardsTotal: 2,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 100, TotalFiles: 100},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, FilesDone: 50, TotalFiles: 200},
	}
	for _, s := range shards {
		if err := st.CreateShard(s); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, task.ID)
	if ev.TotalFiles != 300 {
		t.Fatalf("total_files = %d, want the 300 sampled files", ev.TotalFiles)
	}
}
