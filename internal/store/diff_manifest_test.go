package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestDiffManifestTaskSQLMetadataStaysAligned(t *testing.T) {
	args := diffManifestTaskArgs(&model.DiffManifestTask{})
	columnCount := strings.Count(diffManifestTaskColumns, ",") + 1
	if len(args) != columnCount {
		t.Fatalf("argument count = %d, column count = %d", len(args), columnCount)
	}

	if got, want := postgresPlaceholders(len(args)), "$1,"; !strings.HasPrefix(got, want) {
		t.Fatalf("placeholders %q do not start with %q", got, want)
	}
	if got, want := postgresPlaceholders(len(args)), fmt.Sprintf("$%d", len(args)); !strings.HasSuffix(got, want) {
		t.Fatalf("placeholders %q do not end with %q", got, want)
	}

	assignments := diffManifestTaskUpdateAssignments()
	if strings.Contains(assignments, "created_at=") {
		t.Fatalf("update assignments modify immutable created_at: %s", assignments)
	}
	// id, created_at and is_public stay out, and the archive columns are owned by
	// their column-scoped setters: a whole-row save that wrote them back would
	// undo an upload that completed in the meantime.
	mutable := diffManifestMutableColumns()
	if got, want := strings.Count(assignments, "="), len(mutable); got != want {
		t.Fatalf("assignment count = %d, want %d", got, want)
	}
	if got, want := len(diffManifestMutableArgs(&model.DiffManifestTask{})), len(mutable)+1; got != want {
		t.Fatalf("mutable argument count = %d, want %d (id + assignments)", got, want)
	}
	for column := range diffManifestArchiveColumns {
		if strings.Contains(assignments, column+"=") || strings.Contains(assignments, column+"=GREATEST") {
			t.Fatalf("full manifest update writes archive column %q: %s", column, assignments)
		}
	}
	if got, want := assignments, fmt.Sprintf("updated_at=$%d", len(mutable)+1); !strings.HasSuffix(got, want) {
		t.Fatalf("assignments %q do not end with %q", got, want)
	}
	if strings.Contains(assignments, "is_public=") {
		t.Fatalf("full manifest update can overwrite visibility: %s", assignments)
	}
}

func TestPostgresDiffManifestVisibilityRoundTrip(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.DiffManifestTask{
		ID: fmt.Sprintf("manifest-visibility-%d", now.UnixNano()), Name: "public export",
		Owner: "iam:owner", Status: model.DiffManifestPending, CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM diff_manifest_tasks WHERE id=$1", task.ID)
	})
	if got, ok := pg.GetDiffManifestTask(task.ID); !ok || got.IsPublic {
		t.Fatalf("new manifest should be private: %+v", got)
	}
	if err := pg.SetDiffManifestTaskPublic(task.ID, true); err != nil {
		t.Fatal(err)
	}
	task.Status = model.DiffManifestCompleted
	if err := pg.UpdateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	if got, ok := pg.GetDiffManifestTask(task.ID); !ok || !got.IsPublic || got.Status != model.DiffManifestCompleted {
		t.Fatalf("stale manifest update lost visibility: %+v", got)
	}
	if err := pg.SetDiffManifestTaskPublic(task.ID, false); err != nil {
		t.Fatal(err)
	}
	if got, ok := pg.GetDiffManifestTask(task.ID); !ok || got.IsPublic {
		t.Fatalf("manifest publication was not revoked: %+v", got)
	}
}

func TestDiffManifestVisibilitySurvivesStaleUpdate(t *testing.T) {
	st := NewMemory()
	task := &model.DiffManifestTask{ID: "manifest", Owner: "owner"}
	if err := st.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	stale := *task
	if err := st.SetDiffManifestTaskPublic(task.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateDiffManifestTask(&stale); err != nil {
		t.Fatal(err)
	}
	got, _ := st.GetDiffManifestTask(task.ID)
	if !got.IsPublic {
		t.Fatal("stale manifest update reverted publication")
	}
}

// A manifest that predates 000064, or one whose attrs were never archived, has
// attrs_download_updated_at = NULL. Scanning that NULL into a time.Time failed
// the whole row, which silently dropped the task from the insight list and
// turned its detail request into a 500.
func TestPostgresDiffManifestNullAttrsDownloadUpdatedAt(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.DiffManifestTask{
		ID: fmt.Sprintf("manifest-null-download-%d", now.UnixNano()), Name: "legacy export",
		Owner: "iam:owner", Status: model.DiffManifestPending, CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM diff_manifest_tasks WHERE id=$1", task.ID)
	})
	if _, err := pg.pool.Exec(context.Background(),
		"UPDATE diff_manifest_tasks SET attrs_download_updated_at = NULL WHERE id=$1", task.ID); err != nil {
		t.Fatal(err)
	}
	got, err := pg.LookupDiffManifestTask(context.Background(), task.ID)
	if err != nil {
		t.Fatalf("scan a NULL attrs_download_updated_at: %v", err)
	}
	if got == nil || !got.AttrsDownloadUpdatedAt.IsZero() {
		t.Fatalf("NULL attrs_download_updated_at = %v, want the zero time", got)
	}
	listed := false
	for _, candidate := range pg.ListDiffManifestTasks() {
		if candidate.ID == task.ID {
			listed = true
		}
	}
	if !listed {
		t.Fatal("manifest with a NULL attrs_download_updated_at disappeared from ListDiffManifestTasks")
	}
}

// The alignment test above only counts commas, so two swapped columns would
// still pass -- and a swap is exactly the bug class that already shipped once on
// this branch. This pins positions: each column must occupy the same index as
// the argument that carries its distinctive value.
func TestDiffManifestTaskColumnsMapToTheirOwnField(t *testing.T) {
	task := &model.DiffManifestTask{
		ID: "id-v", Name: "name-v", Owner: "owner-v", OwnerDisplayName: "owner-name-v",
		ParentTaskID: "parent-v", SourceFS: "source-fs-v", SourceRegion: "source-region-v",
		DestinationFS: "dest-fs-v", DestinationRegion: "dest-region-v", ManifestFS: "manifest-fs-v",
		SelectionFS: "selection-fs-v", SelectionPath: "selection-path-v", ListType: "list-type-v",
		SourceListMode: "source-mode-v", DestinationListMode: "dest-mode-v",
		SortMemory: "sort-memory-v", Status: "status-v", SourceStatus: "source-status-v",
		DestinationStatus: "dest-status-v", SourceWorkerID: "source-worker-v",
		DestinationWorkerID: "dest-worker-v", ProcessorWorkerID: "processor-worker-v",
		SourceRawPath: "source-raw-v", DestinationRawPath: "dest-raw-v", OutputPath: "output-path-v",
		SourceMissingPath: "source-missing-path-v", ExportAttrs: []string{"Path"},
		ExportHash: "hash-v", AttrsPath: "attrs-path-v", AttrsPhase: "attrs-phase-v",
		AttrsResumeReason: "resume-reason-v", AttrsIssuesError: "issues-error-v",
		LastError: "last-error-v",
		// Numeric columns get values that cannot collide with a count.
		AttrsResumeAttempts: 901, AttrsRowsDone: 902, AttrsPathsRows: 903,
		SelectionPathCount: 904, AttrsResumedRow: 905,
	}
	args := diffManifestTaskArgs(task)
	columns := strings.Split(strings.ReplaceAll(diffManifestTaskColumns, "\n", " "), ",")
	index := map[string]int{}
	for i, raw := range columns {
		index[strings.TrimSpace(raw)] = i
	}
	// Distinct values are unique in the fixture, so their position in args is
	// the position their column must occupy.
	cases := map[string]any{
		"id": "id-v", "name": "name-v", "owner": "owner-v", "owner_display_name": "owner-name-v",
		"parent_task_id": "parent-v", "source_fs": "source-fs-v", "source_region": "source-region-v",
		"destination_fs": "dest-fs-v", "destination_region": "dest-region-v", "manifest_fs": "manifest-fs-v",
		"selection_fs": "selection-fs-v", "selection_path": "selection-path-v", "list_type": "list-type-v",
		"source_list_mode": "source-mode-v", "destination_list_mode": "dest-mode-v", "sort_memory": "sort-memory-v",
		"status": "status-v", "source_status": "source-status-v", "destination_status": "dest-status-v",
		"source_worker_id": "source-worker-v", "destination_worker_id": "dest-worker-v",
		"processor_worker_id": "processor-worker-v", "source_raw_path": "source-raw-v",
		"destination_raw_path": "dest-raw-v", "output_path": "output-path-v",
		"source_missing_path": "source-missing-path-v", "export_hash": "hash-v",
		"attrs_path": "attrs-path-v", "attrs_phase": "attrs-phase-v",
		"attrs_resume_reason": "resume-reason-v", "attrs_issues_error": "issues-error-v",
		"last_error": "last-error-v", "attrs_resume_attempts": 901, "attrs_rows_done": 902,
		"attrs_paths_rows": 903, "selection_path_count": 904, "attrs_resumed_row": 905,
	}
	for column, value := range cases {
		columnIndex, ok := index[column]
		if !ok {
			t.Fatalf("column %q missing from diffManifestTaskColumns", column)
		}
		argIndex := -1
		for i, arg := range args {
			if fmt.Sprint(arg) == fmt.Sprint(value) {
				argIndex = i
				break
			}
		}
		if argIndex < 0 {
			t.Fatalf("no argument carries the value for column %q", column)
		}
		if argIndex != columnIndex {
			t.Fatalf("column %q is at index %d but its argument is at %d", column, columnIndex, argIndex)
		}
	}
}

// A new dispatch starts a new pass: the progress counters must go back to zero,
// or a retried task shows the previous attempt's high-water mark and looks
// almost finished before the first batch runs.
func TestClaimResetsAttrsProgress(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.DiffManifestTask{
		ID: fmt.Sprintf("manifest-claim-%d", now.UnixNano()), Name: "retry",
		Status: model.DiffManifestAttributing, CreatedAt: now, UpdatedAt: now,
		AttrsRowsDone: 900, AttrsPathsRows: 3,
	}
	if err := pg.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM diff_manifest_tasks WHERE id=$1", task.ID)
	})
	claimed, err := pg.ClaimDiffManifestAttrsDispatch(context.Background(), task.ID, 0, now)
	if err != nil || !claimed {
		t.Fatalf("claim = %v, err = %v", claimed, err)
	}
	got, ok := pg.GetDiffManifestTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.AttrsRowsDone != 0 || got.AttrsPathsRows != 0 {
		t.Fatalf("progress = %d/%d rows/batches after claim, want 0/0",
			got.AttrsRowsDone, got.AttrsPathsRows)
	}
	if got.AttrsDispatchVersion != 1 {
		t.Fatalf("dispatch version = %d, want 1", got.AttrsDispatchVersion)
	}
}

// A whole-row save must not touch the archive columns: the archive goroutine
// owns them, and writing a stale snapshot back would describe a finished upload
// as "uploading" again.
func TestWholeRowUpdateLeavesArchiveColumnsAlone(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := &model.DiffManifestTask{
		ID: fmt.Sprintf("manifest-archive-%d", now.UnixNano()), Name: "archive",
		Status: model.DiffManifestAttributing, CreatedAt: now, UpdatedAt: now,
	}
	if err := pg.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM diff_manifest_tasks WHERE id=$1", task.ID)
	})
	if err := pg.SetDiffManifestAttrsDownload(task.ID, model.ManifestDownloadReady, "key/x.tsv", "", &now); err != nil {
		t.Fatal(err)
	}
	// A stale snapshot: the row was read before the archive finished.
	stale := *task
	stale.AttrsDownloadStatus = ""
	stale.AttrsObjectKey = ""
	stale.Status = model.DiffManifestAttributing
	if err := pg.UpdateDiffManifestTask(&stale); err != nil {
		t.Fatal(err)
	}
	got, ok := pg.GetDiffManifestTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.AttrsDownloadStatus != model.ManifestDownloadReady || got.AttrsObjectKey != "key/x.tsv" {
		t.Fatalf("archive state = %q/%q, want ready/key/x.tsv (whole-row save clobbered it)",
			got.AttrsDownloadStatus, got.AttrsObjectKey)
	}
}

// A refused claim must leave the row exactly as it was: the SQL claim zeroes the
// row counters inside an UPDATE that also requires a resumable status, so a
// non-resumable task is never touched. The memory store used to zero first.
func TestMemoryClaimDoesNotResetTerminalTaskCounters(t *testing.T) {
	st := NewMemory()
	task := &model.DiffManifestTask{
		ID: "diff-done", Status: model.DiffManifestCompleted,
		AttrsDispatchVersion: 3, AttrsRowsDone: 91_860_23, AttrsPathsRows: 91_860_23,
	}
	if err := st.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	claimed, err := st.ClaimDiffManifestAttrsDispatch(context.Background(), task.ID, 3, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if claimed {
		t.Fatal("a completed task must not be claimed")
	}
	got, _ := st.GetDiffManifestTask(task.ID)
	if got.AttrsRowsDone != 91_860_23 || got.AttrsPathsRows != 91_860_23 {
		t.Fatalf("counters were reset on a refused claim: rows=%d paths=%d",
			got.AttrsRowsDone, got.AttrsPathsRows)
	}
	if got.AttrsDispatchVersion != 3 {
		t.Fatalf("version moved on a refused claim: %d", got.AttrsDispatchVersion)
	}
}

// The completion write mirrors applyAttrsResult: rows_done becomes the file
// count instead of keeping the live TSV-row progress.
func TestMemoryCompletionNormalisesRowsToFiles(t *testing.T) {
	st := NewMemory()
	task := &model.DiffManifestTask{
		ID: "diff-rows", Status: model.DiffManifestAttributing,
		AttrsDispatchVersion: 1, AttrsRowsDone: 16, AttrsPathsRows: 16,
	}
	if err := st.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	ok, err := st.CompleteDiffManifestAttrs(context.Background(), task.ID, 1, AttrsCompletion{
		AttrsLines: 10, DifferenceLines: 10, SourceLines: 10, CompletedAt: time.Now().UTC(),
	})
	if err != nil || !ok {
		t.Fatalf("complete = %v, %v", ok, err)
	}
	got, _ := st.GetDiffManifestTask(task.ID)
	if got.AttrsRowsDone != 10 || got.AttrsPathsRows != 10 {
		t.Fatalf("rows=%d paths=%d, want 10/10", got.AttrsRowsDone, got.AttrsPathsRows)
	}
}

// The normal completion path saves the whole row with GREATEST on the live
// counters, so the final file count needs its own assignment to move down.
func TestMemoryNormalizeDiffManifestAttrsRows(t *testing.T) {
	st := NewMemory()
	task := &model.DiffManifestTask{
		ID: "diff-norm", Status: model.DiffManifestCompleted,
		AttrsRowsDone: 16, AttrsPathsRows: 16,
	}
	if err := st.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.NormalizeDiffManifestAttrsRows(context.Background(), task.ID, 10); err != nil {
		t.Fatal(err)
	}
	got, _ := st.GetDiffManifestTask(task.ID)
	if got.AttrsRowsDone != 10 || got.AttrsPathsRows != 10 {
		t.Fatalf("rows=%d paths=%d, want 10/10", got.AttrsRowsDone, got.AttrsPathsRows)
	}

	// A task that is still running keeps its live counters: the assignment is for
	// the completed state only.
	running := &model.DiffManifestTask{ID: "diff-running", Status: model.DiffManifestAttributing, AttrsRowsDone: 16}
	if err := st.CreateDiffManifestTask(running); err != nil {
		t.Fatal(err)
	}
	if err := st.NormalizeDiffManifestAttrsRows(context.Background(), running.ID, 10); err != nil {
		t.Fatal(err)
	}
	got, _ = st.GetDiffManifestTask(running.ID)
	if got.AttrsRowsDone != 16 {
		t.Fatalf("running task rows = %d, want 16", got.AttrsRowsDone)
	}
}

// The insight artifact sweep needs the row's status and freshness for a whole
// page of job directories in one round trip; a missing ID is how it learns the
// job record was deleted.
func TestLookupDiffManifestTaskStates(t *testing.T) {
	st := NewMemory()
	now := time.Now().UTC()
	for _, task := range []*model.DiffManifestTask{
		{ID: "job-listing", Status: model.DiffManifestListing, CreatedAt: now, UpdatedAt: now},
		{ID: "job-done", Status: model.DiffManifestCompleted, CreatedAt: now, UpdatedAt: now.Add(-time.Hour)},
	} {
		if err := st.CreateDiffManifestTask(task); err != nil {
			t.Fatal(err)
		}
	}

	states, err := st.LookupDiffManifestTaskStates(context.Background(), []string{"job-listing", "job-done", "job-gone"})
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 2 {
		t.Fatalf("states = %+v, want the two existing jobs only", states)
	}
	if got := states["job-listing"]; got.Status != model.DiffManifestListing {
		t.Fatalf("job-listing status = %q, want %q", got.Status, model.DiffManifestListing)
	}
	if got := states["job-done"].UpdatedAt; !got.Equal(now.Add(-time.Hour)) {
		t.Fatalf("job-done updated_at = %v, want %v", got, now.Add(-time.Hour))
	}

	// An update is visible to the sweep: that is how a finished job starts its
	// retention clock.
	if err := st.SetDiffManifestTaskPublic("job-done", false); err != nil {
		t.Fatal(err)
	}
	task, _ := st.GetDiffManifestTask("job-done")
	task.Status, task.UpdatedAt = model.DiffManifestFailed, now.Add(-2*time.Hour)
	if err := st.UpdateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	states, err = st.LookupDiffManifestTaskStates(context.Background(), []string{"job-done"})
	if err != nil {
		t.Fatal(err)
	}
	if got := states["job-done"]; got.Status != model.DiffManifestFailed || !got.UpdatedAt.Equal(now.Add(-2*time.Hour)) {
		t.Fatalf("job-done after update = %+v, want status failed at -2h", got)
	}
}

// PostgreSQL must return the same status/updated_at the sweep relies on; a
// memory-only test would not catch a column or timestamp mapping mistake.
func TestPostgresDiffManifestTaskStatesRoundTrip(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	running := &model.DiffManifestTask{
		ID: fmt.Sprintf("job-states-running-%d", now.UnixNano()), Status: model.DiffManifestSorting,
		CreatedAt: now, UpdatedAt: now,
	}
	done := &model.DiffManifestTask{
		ID: fmt.Sprintf("job-states-done-%d", now.UnixNano()), Status: model.DiffManifestCompleted,
		CreatedAt: now, UpdatedAt: now.Add(-time.Hour),
	}
	for _, task := range []*model.DiffManifestTask{running, done} {
		if err := pg.CreateDiffManifestTask(task); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM diff_manifest_tasks WHERE id = ANY($1::text[])",
			[]string{running.ID, done.ID})
	})

	states, err := pg.LookupDiffManifestTaskStates(context.Background(),
		[]string{running.ID, done.ID, "job-states-missing"})
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 2 {
		t.Fatalf("states = %+v, want the two existing jobs only", states)
	}
	if got := states[running.ID]; got.Status != model.DiffManifestSorting || !got.UpdatedAt.Equal(now) {
		t.Fatalf("running state = %+v, want sorting at %v", got, now)
	}
	if got := states[done.ID]; got.Status != model.DiffManifestCompleted || !got.UpdatedAt.Equal(now.Add(-time.Hour)) {
		t.Fatalf("done state = %+v, want completed at -1h", got)
	}
}
