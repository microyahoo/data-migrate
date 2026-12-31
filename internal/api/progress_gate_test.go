package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// The completion gate has three layers; each alone would misfire on a real
// window, so every layer needs its own failing case:
//   - importing/canceling status: the local streaming import persists
//     ManifestShards every 100 shards, so a settled shard-count comparison
//     turns true mid-import;
//   - in-flight import goroutine: re-split windows between status promotion
//     and registry cleanup;
//   - strict equality: a late/extra shard must keep the conservative tier.
func TestManifestProgressComplete(t *testing.T) {
	for _, tc := range []struct {
		name           string
		task           model.Task
		registerImport bool
		want           bool
	}{
		{
			name: "non-manifest task is always complete",
			task: model.Task{ManifestMode: false, Status: model.TaskStatusRunning},
			want: true,
		},
		{
			name: "importing with settled shard counts is NOT complete (local incremental writes)",
			task: model.Task{ManifestMode: true, Status: model.TaskStatusImporting, ManifestShards: 100, ShardsTotal: 100},
			want: false,
		},
		{
			name: "canceling is not complete",
			task: model.Task{ManifestMode: true, Status: model.TaskStatusCanceling, ManifestShards: 100, ShardsTotal: 100},
			want: false,
		},
		{
			name:           "in-flight import goroutine is not complete",
			task:           model.Task{ManifestMode: true, Status: model.TaskStatusRunning, ManifestShards: 100, ShardsTotal: 100},
			registerImport: true,
			want:           false,
		},
		{
			name: "remote split without shards yet is not complete",
			task: model.Task{ManifestMode: true, Status: model.TaskStatusRunning},
			want: false,
		},
		{
			name: "settled split is complete",
			task: model.Task{ManifestMode: true, Status: model.TaskStatusRunning, ManifestShards: 10, ShardsTotal: 10},
			want: true,
		},
		{
			name: "late/extra shard keeps the conservative tier (strict equality)",
			task: model.Task{ManifestMode: true, Status: model.TaskStatusRunning, ManifestShards: 11, ShardsTotal: 10},
			want: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &Server{Hub: NewEventHub(nil, "")}
			if tc.registerImport {
				srv.manifestImports.Store("task-gate", &manifestImportEntry{})
				defer srv.manifestImports.Delete("task-gate")
			}
			task := tc.task
			task.ID = "task-gate"
			if got := srv.manifestProgressComplete(&task); got != tc.want {
				t.Fatalf("manifestProgressComplete = %v, want %v", got, tc.want)
			}
		})
	}
}

// While a manifest split/import is unsettled, the shard table only holds
// the shards created so far, so done/len(shards) reads 1/1 = 100% as soon
// as the first shard finishes. The honest denominators are: none (remote
// split, ManifestShards still 0), or the incrementally persisted
// ManifestShards while finished shards strictly trail it (local import).
func TestBroadcastProgressManifestUnsettledDenominatorGuard(t *testing.T) {
	build := func(t *testing.T, id string, manifestShards int, shards []*model.Shard) int {
		t.Helper()
		st := store.NewMemory()
		task := &model.Task{
			ID: id, Owner: "owner-1", Status: model.TaskStatusRunning,
			ManifestMode: true, FilterType: model.FilterFileList,
			ManifestShards: manifestShards,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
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
		ev := broadcastEvent(t, ch, id)
		return ev.Pct
	}

	t.Run("remote split: first finished shard must not read 100%", func(t *testing.T) {
		// One shard created and already done; the split has not landed
		// ManifestShards yet — the honest ratio is none (0%).
		if pct := build(t, "task-remote-1of1", 0, []*model.Shard{
			{ID: "s1", TaskID: "task-remote-1of1", Status: model.ShardStatusSucceeded},
		}); pct != 0 {
			t.Fatalf("pct = %d, want 0 (remote split unsettled: done/created-so-far would read 1/1)", pct)
		}
	})

	t.Run("local import: incrementally persisted denominator is a lower bound", func(t *testing.T) {
		// ManifestShards persisted up to 4; two of the already-created shards
		// finished. 2/4 is a true lower bound while the import keeps adding
		// shards.
		if pct := build(t, "task-import-lb", 4, []*model.Shard{
			{ID: "s1", TaskID: "task-import-lb", Status: model.ShardStatusSucceeded},
			{ID: "s2", TaskID: "task-import-lb", Status: model.ShardStatusSucceeded},
			{ID: "s3", TaskID: "task-import-lb", Status: model.ShardStatusPending},
		}); pct != 50 {
			t.Fatalf("pct = %d, want 50 (2 done / 4 persisted manifest shards)", pct)
		}
	})

	t.Run("catch-up window: finished shards reaching the persisted count stay at 0", func(t *testing.T) {
		// ManifestShards persisted up to 2 and every finished shard caught up
		// with it — cap the conservative lower-bound display below 100% while the
		// import is still adding shards.
		if pct := build(t, "task-import-catchup", 2, []*model.Shard{
			{ID: "s1", TaskID: "task-import-catchup", Status: model.ShardStatusSucceeded},
			{ID: "s2", TaskID: "task-import-catchup", Status: model.ShardStatusSucceeded},
			{ID: "s3", TaskID: "task-import-catchup", Status: model.ShardStatusPending},
		}); pct != 99 {
			t.Fatalf("pct = %d, want 99 (unsettled manifest must stay below 100%%)", pct)
		}
	})

	t.Run("in-flight import cannot publish 100% even when current shards all succeeded", func(t *testing.T) {
		st := store.NewMemory()
		task := &model.Task{
			ID: "task-import-active-all-done", Owner: "owner-1", Status: model.TaskStatusRunning,
			ManifestMode: true, FilterType: model.FilterFileList,
			ManifestShards: 2,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		for _, shard := range []*model.Shard{
			{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, TotalFiles: 1, FilesDone: 1},
			{ID: "s2", TaskID: task.ID, Status: model.ShardStatusSucceeded, TotalFiles: 1, FilesDone: 1},
		} {
			if err := st.CreateShard(shard); err != nil {
				t.Fatal(err)
			}
		}
		srv := NewServer(st, scheduler.New(st), nil, nil, nil)
		srv.manifestImports.Store(task.ID, &manifestImportEntry{})
		defer srv.manifestImports.Delete(task.ID)
		ch := srv.Hub.Subscribe()
		defer srv.Hub.Unsubscribe(ch)
		srv.broadcastProgress(context.Background())
		ev := broadcastEvent(t, ch, task.ID)
		if ev.Pct != 99 {
			t.Fatalf("pct = %d, want 99 while manifest import is still active", ev.Pct)
		}
	})
}

// While the manifest split is not settled, the byte/file denominators are
// partial samples: the first finished shard with a sampled denominator would
// otherwise read ~90% before the later shards even exist. Only shard counts
// may drive pct; the aggregate byte/file values stay published.
func TestBroadcastProgressGateHoldsUnsettledManifest(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-gate-b", Owner: "owner-1", Status: model.TaskStatusRunning,
		ManifestMode: true, FilterType: model.FilterFileList,
		// Remote split mid-flight: shards stream in but the final split
		// result (ManifestShards/ShardsTotal) has not landed yet.
		ManifestShards: 0, ShardsTotal: 0,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 900, TotalBytes: 1000, FilesDone: 90, TotalFiles: 100},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusPending, TotalFiles: 100},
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
	// bytes would say 90%; while the remote split streams shards in, the
	// created-so-far count (1 of 2 here) is not a denominator at all — with
	// one shard it would already read 1/1 = 100%. The honest ratio is none:
	// 0% until the split settles.
	if ev.Pct != 0 {
		t.Fatalf("pct = %d, want 0 (unsettled manifest: done/created-so-far can read 1/1 = 100%%)", ev.Pct)
	}
	if ev.Transferred != 900 || ev.Total != 1000 {
		t.Fatalf("bytes = %d/%d, want 900/1000 (aggregates unaffected by the gate)", ev.Transferred, ev.Total)
	}
}

// A settled file_list manifest task has the exact prefilled file denominator,
// which beats the rolling byte sample: rclone's totalBytes grows per-HEAD, so
// a byte-weighted pct can jump to ~95% while most files are still queued.
func TestBroadcastProgressFilePriorityForSettledFileListManifest(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-file-prio", Owner: "owner-1", Status: model.TaskStatusRunning,
		ManifestMode: true, FilterType: model.FilterFileList,
		ManifestShards: 2, ShardsTotal: 2,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 100, TotalBytes: 100, FilesDone: 50, TotalFiles: 100},
		// Rolling byte sample: 90% of this shard's bytes done, only 40% of
		// its files (byte denominator trails the per-file HEAD loop).
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, BytesDone: 90, TotalBytes: 100, FilesDone: 40, TotalFiles: 100},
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
	// bytes = 190/200 = 95%; processed files = (100 + 40)/200 = 70% — files
	// must win. s1 is succeeded, so its 50 skipped files count as processed.
	if ev.Pct != 70 {
		t.Fatalf("pct = %d, want 70 (file-weighted with prefilled denominator)", ev.Pct)
	}
	if ev.Files != 90 || ev.TotalFiles != 200 {
		t.Fatalf("files = %d/%d, want 90/200", ev.Files, ev.TotalFiles)
	}
}

// The file-first tier requires the aggregate denominator to be the exact
// manifest line count. A terminal shard without a sampled TotalFiles folds
// its own files_done into the aggregate ("finished is fully done"), which
// is self-consistent per shard but shrinks the denominator below the real
// manifest size and inflates the percentage. Such a set must fall back to
// the byte tier instead of claiming file precision.
func TestBroadcastProgressFileTierRequiresEveryShardDenominator(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-file-exact", Owner: "owner-1", Status: model.TaskStatusRunning,
		ManifestMode: true, FilterType: model.FilterFileList,
		ManifestShards: 2, ShardsTotal: 2,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		// Prefilled denominator: 50 of 100 manifest files done.
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 100, TotalBytes: 100, FilesDone: 50, TotalFiles: 100},
		// Finished before any file sample landed: no TotalFiles. Its own
		// files_done (40) becomes its denominator, shrinking the aggregate
		// to 140 instead of the real manifest size (>= 200).
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 50, TotalBytes: 200, FilesDone: 40},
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
	// File aggregate would read 90/140 = 64%; the sampled bytes say
	// 150/300 = 50% — the byte tier must win because the file set is not
	// fully sampled.
	if ev.Pct != 50 {
		t.Fatalf("pct = %d, want 50 (byte tier; file tier requires every shard denominator)", ev.Pct)
	}
	// Aggregates stay published for StatBox display.
	if ev.Files != 90 || ev.TotalFiles != 140 {
		t.Fatalf("files = %d/%d, want 90/140 (aggregates unaffected)", ev.Files, ev.TotalFiles)
	}
}

// dir_list manifests never get a prefilled denominator (Lines counts
// directories), so their file denominator stays a rolling sample even
// after the split settles. They join the all-files/diff tier: equal-weight
// shard average drives pct and includes waiting shards as 0%.
func TestBroadcastProgressAveragesDirListManifestShards(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-dir-prio", Owner: "owner-1", Status: model.TaskStatusRunning,
		ManifestMode: true, FilterType: model.FilterDirList,
		ManifestShards: 3, ShardsTotal: 3,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	// The pending shard is intentionally included with 0% progress. The
	// average is (100% + 90% + 0%) / 3 = 63%, rather than treating only the
	// completed shard as the denominator.
	shards := []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 100, TotalBytes: 100, FilesDone: 50, TotalFiles: 100},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, BytesDone: 90, TotalBytes: 100, FilesDone: 40, TotalFiles: 100},
		{ID: "s3", TaskID: task.ID, Status: model.ShardStatusPending, TotalBytes: 100, TotalFiles: 100},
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
	if ev.Pct != 63 {
		t.Fatalf("pct = %d, want 63 (average of 100%%, 90%% and waiting 0%%)", ev.Pct)
	}
}

// All-files tasks (no filter) shard by top-level directory listing; their
// file/byte denominators are rolling rclone samples just like dir_list.
// Equal-weight shard average drives pct and includes waiting shards.
func TestBroadcastProgressAveragesAllFilesTaskShards(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-all-prio", Owner: "owner-1", Status: model.TaskStatusRunning,
		FilterType: model.FilterAll,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shards := []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 100, TotalBytes: 100, FilesDone: 50, TotalFiles: 100},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, BytesDone: 90, TotalBytes: 100, FilesDone: 40, TotalFiles: 100},
		{ID: "s3", TaskID: task.ID, Status: model.ShardStatusPending, TotalBytes: 100, TotalFiles: 100},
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
	if ev.Pct != 63 {
		t.Fatalf("pct = %d, want 63 (average of 100%%, 90%% and waiting 0%%)", ev.Pct)
	}
}

// Insight scans retain their independent byte-weighted scan semantics rather
// than silently adopting transfer-shard averaging.
func TestBroadcastProgressInsightKeepsScanSemantics(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-insight-progress", Owner: "owner-1", Status: model.TaskStatusRunning,
		// Keep FilterFileList here intentionally: the insight task type must
		// remain authoritative even if a malformed/legacy row carries a
		// transfer filter type.
		TaskType: model.TaskTypeInsight, FilterType: model.FilterFileList,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 100, TotalBytes: 100, FilesDone: 10, TotalFiles: 100},
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusRunning, BytesDone: 50, TotalBytes: 100, FilesDone: 90, TotalFiles: 100},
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
		t.Fatalf("insight pct = %d, want 75 (byte-weighted scan semantics)", ev.Pct)
	}
}

// Task API: while the manifest split is unsettled the aggregated total_files
// is a partial denominator, so it must be exposed as 0 (omitted) and the
// frontend fallback chain falls back to shard counts. Once settled, the real
// denominator is exposed again. Covers both GET and List.
func TestTaskAPIHidesPartialManifestDenominator(t *testing.T) {
	build := func(t *testing.T, id string, status model.TaskStatus, manifestShards, shardsTotal int) (*Server, *store.Memory, *model.Task) {
		t.Helper()
		st := store.NewMemory()
		task := &model.Task{
			ID: id, Owner: "alice", Name: id, Status: status,
			ManifestMode: true, FilterType: model.FilterFileList,
			ManifestShards: manifestShards, ShardsTotal: shardsTotal,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		for i, s := range []*model.Shard{
			{ID: id + "-s1", TaskID: id, Status: model.ShardStatusSucceeded, FilesDone: 50, TotalFiles: 100},
			{ID: id + "-s2", TaskID: id, Status: model.ShardStatusPending, TotalFiles: 100},
		} {
			if i == 1 && manifestShards == 0 {
				break // remote split mid-flight: later shards do not exist yet
			}
			if err := st.CreateShard(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.ReconcileTaskShardCounters(id); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(st, scheduler.New(st), nil, nil, nil)
		return srv, st, task
	}

	getTaskBody := func(t *testing.T, srv *Server, id string) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/tasks/"+id, nil)
		req.SetPathValue("id", id)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, body = %s", rec.Code, rec.Body.String())
		}
		return rec.Body.String()
	}

	t.Run("unsettled manifest hides total_files", func(t *testing.T) {
		// Local import mid-stream: incremental ManifestShards equal
		// ShardsTotal, but the importing status must still hide the
		// partially aggregated denominator.
		srv, _, task := build(t, "task-hide", model.TaskStatusImporting, 100, 100)
		stored, _ := srv.Store.GetTask(task.ID)
		if stored.TotalFiles == 0 {
			t.Fatal("precondition: aggregated total_files should be non-zero")
		}
		if body := getTaskBody(t, srv, task.ID); strings.Contains(body, "total_files") {
			t.Fatalf("unsettled manifest leaked total_files: %s", body)
		}
		// Shard counts are zeroed as well — they are the frontend's last pct
		// fallback and would read "1 of 2 done" (or worse, 1/1 = 100%) while
		// shards are still streaming in.
		if body := getTaskBody(t, srv, task.ID); !strings.Contains(body, `"shards_total":0`) || !strings.Contains(body, `"shards_done":0`) {
			t.Fatalf("unsettled manifest kept shard fallback counts: %s", body)
		}
	})

	t.Run("mid-flight remote split hides total_files", func(t *testing.T) {
		srv, _, task := build(t, "task-hide-remote", model.TaskStatusRunning, 0, 0)
		if body := getTaskBody(t, srv, task.ID); strings.Contains(body, "total_files") {
			t.Fatalf("mid-flight manifest leaked total_files: %s", body)
		}
	})

	t.Run("settled manifest exposes total_files", func(t *testing.T) {
		srv, _, task := build(t, "task-show", model.TaskStatusRunning, 2, 2)
		if body := getTaskBody(t, srv, task.ID); !strings.Contains(body, `"total_files":200`) {
			t.Fatalf("settled manifest should expose total_files=200: %s", body)
		}
	})

	t.Run("list tasks mirrors get", func(t *testing.T) {
		srv, st, _ := build(t, "task-list-hide", model.TaskStatusImporting, 100, 100)
		settled := &model.Task{
			ID: "task-list-show", Owner: "alice", Name: "task-list-show", Status: model.TaskStatusRunning,
			ManifestMode: true, FilterType: model.FilterFileList, ManifestShards: 2, ShardsTotal: 2,
		}
		if err := st.CreateTask(settled); err != nil {
			t.Fatal(err)
		}
		for _, s := range []*model.Shard{
			{ID: "task-list-show-s1", TaskID: settled.ID, Status: model.ShardStatusSucceeded, FilesDone: 50, TotalFiles: 100},
			{ID: "task-list-show-s2", TaskID: settled.ID, Status: model.ShardStatusPending, TotalFiles: 100},
		} {
			if err := st.CreateShard(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.ReconcileTaskShardCounters(settled.ID); err != nil {
			t.Fatal(err)
		}

		req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("list status = %d", rec.Code)
		}
		var listed struct {
			Items []map[string]any `json:"items"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
			t.Fatal(err)
		}
		byID := make(map[string]map[string]any, len(listed.Items))
		for _, task := range listed.Items {
			byID[task["id"].(string)] = task
		}
		if _, leaked := byID["task-list-hide"]["total_files"]; leaked {
			t.Fatalf("unsettled task leaked total_files in list: %v", byID["task-list-hide"])
		}
		if got, ok := byID["task-list-show"]["total_files"].(float64); !ok || got != 200 {
			t.Fatalf("settled task total_files = %v, want 200", byID["task-list-show"]["total_files"])
		}
	})

	t.Run("all-files task hides rolling denominator", func(t *testing.T) {
		st := store.NewMemory()
		task := &model.Task{
			ID: "task-all-hide", Owner: "alice", Name: "task-all-hide", Status: model.TaskStatusRunning,
			FilterType: model.FilterAll,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		for _, s := range []*model.Shard{
			{ID: "task-all-hide-s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 50, TotalFiles: 100},
			{ID: "task-all-hide-s2", TaskID: task.ID, Status: model.ShardStatusRunning, FilesDone: 10, TotalFiles: 20},
		} {
			if err := st.CreateShard(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(st, scheduler.New(st), nil, nil, nil)
		stored, _ := srv.Store.GetTask(task.ID)
		if stored.TotalFiles == 0 {
			t.Fatal("precondition: aggregated total_files should be non-zero")
		}
		// The aggregate is a rolling rclone sample; the API must hide it so
		// the frontend falls back to shard counts.
		body := getTaskBody(t, srv, task.ID)
		if strings.Contains(body, "total_files") {
			t.Fatalf("all-files task leaked rolling total_files: %s", body)
		}
		// Shard counts survive: for directory-sliced tasks they are the
		// legitimate shard-ratio fallback mirroring the SSE pct tier.
		if !strings.Contains(body, `"shards_total":2`) || !strings.Contains(body, `"shards_done":1`) {
			t.Fatalf("all-files task lost its shard fallback counts: %s", body)
		}
	})

	t.Run("settled dir_list manifest hides sampled denominator", func(t *testing.T) {
		// dir_list Lines count directories; the file denominator stays a
		// rolling sample even after the split settles, so it must stay
		// hidden while the shard counts remain the honest fallback.
		st := store.NewMemory()
		task := &model.Task{
			ID: "task-dir-settled", Owner: "alice", Name: "task-dir-settled", Status: model.TaskStatusRunning,
			ManifestMode: true, FilterType: model.FilterDirList,
			ManifestShards: 2, ShardsTotal: 2,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		for _, s := range []*model.Shard{
			{ID: "task-dir-settled-s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 50, TotalFiles: 100},
			{ID: "task-dir-settled-s2", TaskID: task.ID, Status: model.ShardStatusRunning, FilesDone: 10, TotalFiles: 20},
		} {
			if err := st.CreateShard(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(st, scheduler.New(st), nil, nil, nil)
		stored, _ := srv.Store.GetTask(task.ID)
		if stored.TotalFiles == 0 {
			t.Fatal("precondition: aggregated total_files should be non-zero")
		}
		body := getTaskBody(t, srv, task.ID)
		if strings.Contains(body, "total_files") {
			t.Fatalf("settled dir_list manifest leaked sampled total_files: %s", body)
		}
		if !strings.Contains(body, `"shards_total":2`) || !strings.Contains(body, `"shards_done":1`) {
			t.Fatalf("settled dir_list manifest lost shard fallback counts: %s", body)
		}
	})

	t.Run("file_list manifest with unprefilled shards hides partial denominator", func(t *testing.T) {
		// Historical shards created before the prefill carry no TotalFiles;
		// finished-but-unsampled shards fold their own files_done into the
		// aggregate. The API must stay conservative and hide it even though
		// the split is settled — mirroring the SSE filesExact gate.
		st := store.NewMemory()
		task := &model.Task{
			ID: "task-fl-hist", Owner: "alice", Name: "task-fl-hist", Status: model.TaskStatusRunning,
			ManifestMode: true, FilterType: model.FilterFileList,
			ManifestShards: 2, ShardsTotal: 2,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		for _, s := range []*model.Shard{
			{ID: "task-fl-hist-s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 50, TotalFiles: 100},
			{ID: "task-fl-hist-s2", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 40},
		} {
			if err := st.CreateShard(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(st, scheduler.New(st), nil, nil, nil)
		stored, _ := srv.Store.GetTask(task.ID)
		if stored.TotalFiles == 0 {
			t.Fatal("precondition: aggregated total_files should be non-zero")
		}
		body := getTaskBody(t, srv, task.ID)
		if strings.Contains(body, "total_files") {
			t.Fatalf("file_list manifest with unprefilled shard leaked partial total_files: %s", body)
		}
		// Settled: shard counts remain the fallback (they are honest here).
		if !strings.Contains(body, `"shards_total":2`) {
			t.Fatalf("settled file_list manifest lost shard fallback counts: %s", body)
		}
	})

	t.Run("file_list scan exposes prefilled denominator", func(t *testing.T) {
		// Plain explicit file_list scan tasks get the prefill too, so a
		// fully-prefilled aggregate is exact and stays exposed.
		st := store.NewMemory()
		task := &model.Task{
			ID: "task-flscan", Owner: "alice", Name: "task-flscan", Status: model.TaskStatusRunning,
			FilterType: model.FilterFileList, FilterPaths: []string{"/data"},
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		for _, s := range []*model.Shard{
			{ID: "task-flscan-s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 50, TotalFiles: 100},
			{ID: "task-flscan-s2", TaskID: task.ID, Status: model.ShardStatusRunning, FilesDone: 10, TotalFiles: 20},
		} {
			if err := st.CreateShard(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(st, scheduler.New(st), nil, nil, nil)
		if body := getTaskBody(t, srv, task.ID); !strings.Contains(body, `"total_files":120`) {
			t.Fatalf("prefilled file_list scan should expose total_files=120: %s", body)
		}
	})

	t.Run("historical file_list scan with unprefilled shard hides denominator", func(t *testing.T) {
		// Shards created before the prefill carry no TotalFiles; the finished
		// sibling folds its own files_done into the aggregate, making it
		// partial. Hide it — the shard counts stay as the honest fallback.
		st := store.NewMemory()
		task := &model.Task{
			ID: "task-flscan-hist", Owner: "alice", Name: "task-flscan-hist", Status: model.TaskStatusRunning,
			FilterType: model.FilterFileList, FilterPaths: []string{"/data"},
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		for _, s := range []*model.Shard{
			{ID: "task-flscan-hist-s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 50, TotalFiles: 100},
			{ID: "task-flscan-hist-s2", TaskID: task.ID, Status: model.ShardStatusPending, FilesDone: 0},
		} {
			if err := st.CreateShard(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(st, scheduler.New(st), nil, nil, nil)
		stored, _ := srv.Store.GetTask(task.ID)
		if stored.TotalFiles == 0 {
			t.Fatal("precondition: aggregated total_files should be non-zero")
		}
		body := getTaskBody(t, srv, task.ID)
		if strings.Contains(body, "total_files") {
			t.Fatalf("file_list scan with unprefilled shard leaked partial total_files: %s", body)
		}
		// Non-manifest tasks never zero their shard fallback counts.
		if !strings.Contains(body, `"shards_total":2`) || !strings.Contains(body, `"shards_done":1`) {
			t.Fatalf("file_list scan lost its shard fallback counts: %s", body)
		}
	})

	t.Run("insight task keeps exposing counters", func(t *testing.T) {
		st := store.NewMemory()
		task := &model.Task{
			ID: "task-insight-show", Owner: "alice", Name: "task-insight-show",
			Status: model.TaskStatusRunning, TaskType: model.TaskTypeInsight,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateShard(&model.Shard{ID: "task-insight-show-s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 50, TotalFiles: 100}); err != nil {
			t.Fatal(err)
		}
		if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(st, scheduler.New(st), nil, nil, nil)
		// Insight scans are not transfers; their counters keep the previous
		// exposure semantics.
		req := httptest.NewRequest(http.MethodGet, "/api/tasks/"+task.ID, nil)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice", IsAdmin: true}))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if body := rec.Body.String(); !strings.Contains(body, `"total_files":100`) {
			t.Fatalf("insight task should keep exposing total_files=100: %s", body)
		}
	})
}

// A historical file_list manifest shard can finish before any progress sample
// arrived, leaving its total_files at 0. The task denominator now comes from
// manifest_lines, so REST and SSE must both expose it: gating the REST value
// on ShardDenominatorsExact would hide it there (the detail page falls back to
// "—") while the live stream shows the manifest line count.
func TestSettledManifestDenominatorRESTMatchesSSE(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-denom-rest", Owner: "alice", Name: "denom", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestState: model.ManifestStateCommitted,
		ManifestLines: 1000000, ManifestShards: 2, ShardsTotal: 2,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*model.Shard{
		{ID: "s1", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 264722, TotalFiles: 1787},
		// Finished before the first sample: no per-shard denominator at all.
		{ID: "s2", TaskID: task.ID, Status: model.ShardStatusSucceeded, TotalFiles: 0},
	} {
		if err := st.CreateShard(s); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
		t.Fatal(err)
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.TotalFiles != 1000000 {
		t.Fatalf("stored total_files = %d, want 1000000 manifest lines", stored.TotalFiles)
	}

	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)

	req := httptest.NewRequest(http.MethodGet, "/api/tasks/"+task.ID, nil)
	req.SetPathValue("id", task.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"total_files":1000000`) {
		t.Fatalf("REST hides the manifest denominator: %s", rec.Body.String())
	}

	srv.broadcastProgress(context.Background())
	ev := broadcastEvent(t, ch, task.ID)
	if ev.TotalFiles != 1000000 {
		t.Fatalf("SSE total_files = %d, want 1000000 (must match REST)", ev.TotalFiles)
	}
}

// The API computes a settled file_list manifest's denominator from
// manifest_lines instead of reading the denormalized tasks.total_files column.
// Between a commit and the 30s reconcile sweep that column still holds the
// previous value (and after a deploy, historical tasks hold it until the first
// sweep), so a response served in that window would otherwise disagree with
// SSE. GET and List must both expose the computed value.
func TestSettledManifestDenominatorIgnoresStalePersistedColumn(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-stale-denom", Owner: "alice", Name: "stale-denom", Status: model.TaskStatusCompleted,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestState: model.ManifestStateCommitted,
		ManifestLines: 1262581, ManifestShards: 2, ShardsTotal: 2,
		// What the row still carries until the sweep rewrites it.
		TotalFiles: 12215,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	get := func(t *testing.T, path string) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if path != "/api/tasks" {
			req.SetPathValue("id", task.ID)
		}
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, body = %s", path, rec.Code, rec.Body.String())
		}
		return rec.Body.String()
	}

	body := get(t, "/api/tasks/"+task.ID)
	if strings.Contains(body, `"total_files":12215`) {
		t.Fatalf("detail served the stale persisted denominator: %s", body)
	}
	if !strings.Contains(body, `"total_files":1262581`) {
		t.Fatalf("detail did not compute the manifest denominator: %s", body)
	}

	listed := get(t, "/api/tasks")
	if strings.Contains(listed, `"total_files":12215`) {
		t.Fatalf("list served the stale persisted denominator: %s", listed)
	}
	if !strings.Contains(listed, `"total_files":1262581`) {
		t.Fatalf("list did not compute the manifest denominator: %s", listed)
	}
}

// task_updated carries the same denominator as GET/List and task_progress.
// The frontend currently uses only the id from this event and refetches REST,
// but a stale persisted column in the payload would become a trap for any
// future consumer that caches the event body directly.
func TestTaskUpdatedCarriesManifestDenominator(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-updated-denom", Owner: "alice", Name: "updated-denom", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList, ManifestMode: true,
		ManifestState: model.ManifestStateCommitted,
		ManifestLines: 1000000, ManifestShards: 2, ShardsTotal: 2,
		TotalFiles: 12215,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)

	// The commit paths publish from inside the import goroutine, before its
	// deferred CompareAndDelete releases the registry entry. The denominator is
	// already exact at that point (manifest_state is committed), so an active
	// producer registration must not suppress the override.
	srv.manifestImports.Store(task.ID, &manifestImportEntry{})
	defer srv.manifestImports.Delete(task.ID)

	srv.publishTaskUpdated(task)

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
			if env.Type != "task_updated" {
				continue
			}
			var payload struct {
				TotalFiles int64 `json:"total_files"`
			}
			if err := json.Unmarshal(env.Payload, &payload); err != nil {
				t.Fatal(err)
			}
			if payload.TotalFiles != 1000000 {
				t.Fatalf("task_updated total_files = %d, want 1000000 manifest lines", payload.TotalFiles)
			}
			return
		case <-time.After(time.Second):
			t.Fatal("no task_updated event published")
		}
	}
}
