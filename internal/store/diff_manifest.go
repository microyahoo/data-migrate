package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/microyahoo/dataflux/internal/model"
)

const diffManifestTaskColumns = `id, name, owner, owner_display_name, parent_task_id, source_fs, source_region, destination_fs, destination_region, manifest_fs, selection_fs, selection_path, list_type,
 source_list_mode, destination_list_mode, list_concurrency, sort_parallel, sort_memory, status, source_status, destination_status,
 source_worker_id, destination_worker_id, processor_worker_id, source_raw_path, destination_raw_path, output_path, source_missing_path,
 source_lines, destination_lines, difference_lines, source_missing_lines, source_started_at, source_completed_at, destination_started_at, destination_completed_at,
 source_raw_bytes, destination_raw_bytes, source_upload_bytes, destination_upload_bytes, source_upload_speed, destination_upload_speed,
 source_upload_duration_ms, destination_upload_duration_ms, source_upload_job_id, destination_upload_job_id,
 raw_copy_started_at, raw_copy_completed_at, raw_copy_skipped, sort_started_at, sort_completed_at, compare_started_at, compare_completed_at,
 started_at, completed_at, last_error,
 export_attrs, export_hash, attrs_path, attrs_lines, attrs_bytes, hash_bytes, hash_errors, attrs_missing, attrs_skipped,
 attrs_started_at, attrs_completed_at, attrs_object_key, attrs_download_status, attrs_download_error, attrs_download_updated_at,
 attrs_issues_status, attrs_issues_error,
 attrs_dispatch_version, attrs_resume_attempts, attrs_interrupted_at, attrs_resumed, attrs_resumed_row, attrs_resume_reason, attrs_phase,
 attrs_rows_done, attrs_paths_rows, selection_path_count,
 is_public, created_at, updated_at`

func scanDiffManifestTask(row interface{ Scan(...any) error }) (*model.DiffManifestTask, error) {
	t := &model.DiffManifestTask{}
	var exportAttrsRaw string
	// attrs_download_updated_at is nullable because 000064 adds it to a table
	// that already has rows: every manifest that predates the column (and every
	// manifest whose attrs were never archived) is NULL. Scan through a pointer
	// and keep the zero time for NULL, matching scanTaskFields.
	var attrsDownloadUpdatedAt *time.Time
	err := row.Scan(&t.ID, &t.Name, &t.Owner, &t.OwnerDisplayName, &t.ParentTaskID, &t.SourceFS, &t.SourceRegion, &t.DestinationFS, &t.DestinationRegion, &t.ManifestFS, &t.SelectionFS, &t.SelectionPath, &t.ListType,
		&t.SourceListMode, &t.DestinationListMode, &t.ListConcurrency, &t.SortParallel, &t.SortMemory, &t.Status, &t.SourceStatus, &t.DestinationStatus,
		&t.SourceWorkerID, &t.DestinationWorkerID, &t.ProcessorWorkerID, &t.SourceRawPath, &t.DestinationRawPath, &t.OutputPath, &t.SourceMissingPath,
		&t.SourceLines, &t.DestinationLines, &t.DifferenceLines, &t.SourceMissingLines, &t.SourceStartedAt, &t.SourceCompletedAt, &t.DestinationStartedAt, &t.DestinationCompletedAt,
		&t.SourceRawBytes, &t.DestinationRawBytes, &t.SourceUploadBytes, &t.DestinationUploadBytes, &t.SourceUploadSpeed, &t.DestinationUploadSpeed,
		&t.SourceUploadDurationMS, &t.DestinationUploadDurationMS, &t.SourceUploadJobID, &t.DestinationUploadJobID,
		&t.RawCopyStartedAt, &t.RawCopyCompletedAt, &t.RawCopySkipped, &t.SortStartedAt, &t.SortCompletedAt, &t.CompareStartedAt, &t.CompareCompletedAt,
		&t.StartedAt, &t.CompletedAt, &t.LastError,
		&exportAttrsRaw, &t.ExportHash, &t.AttrsPath, &t.AttrsLines, &t.AttrsBytes, &t.HashBytes, &t.HashErrors, &t.AttrsMissing, &t.AttrsSkipped,
		&t.AttrsStartedAt, &t.AttrsCompletedAt, &t.AttrsObjectKey, &t.AttrsDownloadStatus, &t.AttrsDownloadError, &attrsDownloadUpdatedAt,
		&t.AttrsIssuesStatus, &t.AttrsIssuesError,
		&t.AttrsDispatchVersion, &t.AttrsResumeAttempts, &t.AttrsInterruptedAt, &t.AttrsResumed, &t.AttrsResumedRow, &t.AttrsResumeReason, &t.AttrsPhase,
		&t.AttrsRowsDone, &t.AttrsPathsRows, &t.SelectionPathCount,
		&t.IsPublic, &t.CreatedAt, &t.UpdatedAt)
	if attrsDownloadUpdatedAt != nil {
		t.AttrsDownloadUpdatedAt = *attrsDownloadUpdatedAt
	}
	t.ExportAttrs = decodeExportAttrs(exportAttrsRaw)
	return t, err
}

func (p *PG) CreateDiffManifestTask(t *model.DiffManifestTask) error {
	args := diffManifestTaskArgs(t)
	_, err := p.pool.Exec(context.Background(), `INSERT INTO diff_manifest_tasks (`+diffManifestTaskColumns+`) VALUES (`+postgresPlaceholders(len(args))+`)`, args...)
	return err
}

func (p *PG) GetDiffManifestTask(id string) (*model.DiffManifestTask, bool) {
	task, err := p.LookupDiffManifestTask(context.Background(), id)
	return task, err == nil && task != nil
}

func (storage *PG) LookupDiffManifestTask(ctx context.Context, id string) (*model.DiffManifestTask, error) {
	task, err := scanDiffManifestTask(storage.pool.QueryRow(ctx, `SELECT `+diffManifestTaskColumns+` FROM diff_manifest_tasks WHERE id=$1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return task, nil
}

func (p *PG) ListDiffManifestTasks() []*model.DiffManifestTask {
	rows, err := p.pool.Query(context.Background(), `SELECT `+diffManifestTaskColumns+` FROM diff_manifest_tasks ORDER BY created_at DESC`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var tasks []*model.DiffManifestTask
	for rows.Next() {
		if t, err := scanDiffManifestTask(rows); err == nil {
			tasks = append(tasks, t)
		}
	}
	return tasks
}

func (p *PG) LookupDiffManifestTaskStates(ctx context.Context, ids []string) (map[string]DiffManifestTaskState, error) {
	states := make(map[string]DiffManifestTaskState, len(ids))
	if len(ids) == 0 {
		return states, nil
	}
	rows, err := p.pool.Query(ctx, `SELECT id, status, updated_at FROM diff_manifest_tasks WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var state DiffManifestTaskState
		if err := rows.Scan(&id, &state.Status, &state.UpdatedAt); err != nil {
			return nil, err
		}
		states[id] = state
	}
	return states, rows.Err()
}

func (p *PG) UpdateDiffManifestTask(t *model.DiffManifestTask) error {
	_, err := p.pool.Exec(context.Background(),
		`UPDATE diff_manifest_tasks SET `+diffManifestTaskUpdateAssignments()+` WHERE id=$1`,
		diffManifestMutableArgs(t)...)
	return err
}

func diffManifestTaskArgs(t *model.DiffManifestTask) []any {
	return []any{t.ID, t.Name, t.Owner, t.OwnerDisplayName, t.ParentTaskID, t.SourceFS, t.SourceRegion, t.DestinationFS, t.DestinationRegion,
		t.ManifestFS, t.SelectionFS, t.SelectionPath, t.ListType, t.SourceListMode, t.DestinationListMode, t.ListConcurrency,
		t.SortParallel, t.SortMemory, t.Status, t.SourceStatus, t.DestinationStatus, t.SourceWorkerID, t.DestinationWorkerID,
		t.ProcessorWorkerID, t.SourceRawPath, t.DestinationRawPath, t.OutputPath, t.SourceMissingPath, t.SourceLines,
		t.DestinationLines, t.DifferenceLines, t.SourceMissingLines, t.SourceStartedAt, t.SourceCompletedAt, t.DestinationStartedAt,
		t.DestinationCompletedAt, t.SourceRawBytes, t.DestinationRawBytes, t.SourceUploadBytes, t.DestinationUploadBytes,
		t.SourceUploadSpeed, t.DestinationUploadSpeed, t.SourceUploadDurationMS, t.DestinationUploadDurationMS, t.SourceUploadJobID,
		t.DestinationUploadJobID, t.RawCopyStartedAt, t.RawCopyCompletedAt, t.RawCopySkipped, t.SortStartedAt, t.SortCompletedAt,
		t.CompareStartedAt, t.CompareCompletedAt, t.StartedAt, t.CompletedAt, t.LastError,
		encodeExportAttrs(t.ExportAttrs), t.ExportHash, t.AttrsPath, t.AttrsLines, t.AttrsBytes, t.HashBytes, t.HashErrors,
		t.AttrsMissing, t.AttrsSkipped, t.AttrsStartedAt, t.AttrsCompletedAt, t.AttrsObjectKey,
		t.AttrsDownloadStatus, t.AttrsDownloadError, t.AttrsDownloadUpdatedAt,
		t.AttrsIssuesStatus, t.AttrsIssuesError,
		t.AttrsDispatchVersion, t.AttrsResumeAttempts, t.AttrsInterruptedAt, t.AttrsResumed, t.AttrsResumedRow, t.AttrsResumeReason, t.AttrsPhase,
		t.AttrsRowsDone, t.AttrsPathsRows, t.SelectionPathCount,
		t.IsPublic, t.CreatedAt, t.UpdatedAt}
}

// diffManifestArchiveColumns are written ONLY through their column-scoped
// setters. The archive goroutine owns them, and a whole-row save carries the
// snapshot the caller read -- writing them back would undo an upload that
// finished in the meantime, leaving a ready object described as "uploading".
var diffManifestArchiveColumns = map[string]bool{
	"attrs_object_key":          true,
	"attrs_download_status":     true,
	"attrs_download_error":      true,
	"attrs_download_updated_at": true,
	"attrs_issues_status":       true,
	"attrs_issues_error":        true,
}

// diffManifestMutableColumns is the column set a whole-row save writes, paired
// positionally with diffManifestMutableArgs.
func diffManifestMutableColumns() []string {
	columns := strings.Split(strings.ReplaceAll(diffManifestTaskColumns, "\n", " "), ",")
	// id is immutable and created_at/is_public keep their legacy positions.
	mutable := append([]string(nil), columns[1:len(columns)-3]...)
	mutable = append(mutable, columns[len(columns)-1])
	out := make([]string, 0, len(mutable))
	for _, column := range mutable {
		column = strings.TrimSpace(column)
		if diffManifestArchiveColumns[column] {
			continue
		}
		out = append(out, column)
	}
	return out
}

// diffManifestMutableArgs mirrors diffManifestMutableColumns element for element.
func diffManifestMutableArgs(t *model.DiffManifestTask) []any {
	all := diffManifestTaskArgs(t)
	columns := strings.Split(strings.ReplaceAll(diffManifestTaskColumns, "\n", " "), ",")
	out := make([]any, 0, len(all))
	out = append(out, t.ID)
	for i := 1; i < len(all)-3; i++ {
		if diffManifestArchiveColumns[strings.TrimSpace(columns[i])] {
			continue
		}
		out = append(out, all[i])
	}
	out = append(out, t.UpdatedAt)
	return out
}

func diffManifestTaskUpdateAssignments() string {
	mutableColumns := diffManifestMutableColumns()
	assignments := make([]string, 0, len(mutableColumns))
	for i, column := range mutableColumns {
		// Monotonic columns: a whole-row save carries the value the caller read,
		// so a runner holding a stale snapshot must not push a counter back down.
		//
		//   attrs_dispatch_version -- the cross-process fence. Letting a late
		//     writer lower it makes a second claim succeed.
		//   attrs_rows_done/paths_rows -- written concurrently by the progress
		//     stream, which must stay visible to the user.
		//
		// GREATEST still consumes the placeholder, so the argument list and the
		// numbering stay aligned.
		switch column {
		case "attrs_dispatch_version", "attrs_rows_done", "attrs_paths_rows":
			assignments = append(assignments, fmt.Sprintf("%s=GREATEST(diff_manifest_tasks.%s, $%d)", column, column, i+2))
		default:
			assignments = append(assignments, column+fmt.Sprintf("=$%d", i+2))
		}
	}
	return strings.Join(assignments, ", ")
}

func postgresPlaceholders(count int) string {
	values := make([]string, count)
	for i := range values {
		values[i] = fmt.Sprintf("$%d", i+1)
	}
	return strings.Join(values, ",")
}

func (p *PG) DeleteDiffManifestTask(id string) error {
	_, err := p.pool.Exec(context.Background(), `DELETE FROM diff_manifest_tasks WHERE id=$1`, id)
	return err
}

func (m *Memory) CreateDiffManifestTask(t *model.DiffManifestTask) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.diffManifestTasks[t.ID]; ok {
		return fmt.Errorf("diff manifest task %s already exists", t.ID)
	}
	// Clone on the way in and out, matching PostgreSQL, which hands every caller a
	// freshly scanned struct.
	//
	// Storing the caller's pointer made the in-memory store semantically different
	// from production: the HTTP handler's task object WAS the stored one, so the
	// background pipeline mutating its copy raced with anything reading the same
	// task -- a list request, the resume sweep, or a test. UpdateDiffManifestTask
	// already cloned on write; reads and creates were the gap.
	m.diffManifestTasks[t.ID] = cloneDiffManifestTask(t)
	return nil
}

func (m *Memory) GetDiffManifestTask(id string) (*model.DiffManifestTask, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.diffManifestTasks[id]
	if !ok {
		return nil, false
	}
	return cloneDiffManifestTask(t), true
}

// cloneDiffManifestTask copies a task so callers never share storage.
func cloneDiffManifestTask(t *model.DiffManifestTask) *model.DiffManifestTask {
	if t == nil {
		return nil
	}
	clone := *t
	clone.ExportAttrs = append([]string(nil), t.ExportAttrs...)
	return &clone
}
func (m *Memory) ListDiffManifestTasks() []*model.DiffManifestTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.DiffManifestTask, 0, len(m.diffManifestTasks))
	for _, t := range m.diffManifestTasks {
		out = append(out, cloneDiffManifestTask(t))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out
}
func (m *Memory) UpdateDiffManifestTask(t *model.DiffManifestTask) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.diffManifestTasks[t.ID]
	if !ok {
		return fmt.Errorf("diff manifest task %s not found", t.ID)
	}
	clone := *t
	clone.IsPublic = current.IsPublic
	m.diffManifestTasks[t.ID] = &clone
	return nil
}

func (p *PG) SetDiffManifestTaskPublic(id string, isPublic bool) error {
	result, err := p.pool.Exec(context.Background(), `UPDATE diff_manifest_tasks SET is_public=$2 WHERE id=$1`, id, isPublic)
	if err == nil && result.RowsAffected() == 0 {
		return ErrTaskNotFound
	}
	return err
}

func (m *Memory) SetDiffManifestTaskPublic(id string, isPublic bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, exists := m.diffManifestTasks[id]
	if !exists {
		return ErrTaskNotFound
	}
	clone := *task
	clone.IsPublic = isPublic
	m.diffManifestTasks[id] = &clone
	return nil
}
func (m *Memory) DeleteDiffManifestTask(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.diffManifestTasks, id)
	return nil
}

// LookupDiffManifestTaskStates mirrors the PostgreSQL batch lookup: missing IDs
// are absent from the map.
func (m *Memory) LookupDiffManifestTaskStates(_ context.Context, ids []string) (map[string]DiffManifestTaskState, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	states := make(map[string]DiffManifestTaskState, len(ids))
	for _, id := range ids {
		task, ok := m.diffManifestTasks[id]
		if !ok {
			continue
		}
		states[id] = DiffManifestTaskState{Status: task.Status, UpdatedAt: task.UpdatedAt}
	}
	return states, nil
}

// encodeExportAttrs stores the normalized attribute list as a comma-joined
// string. The DB column is TEXT rather than TEXT[]: the read path is a plain
// split, and keeping it text avoids pgx's array codec differences.
func encodeExportAttrs(attrs []string) string {
	return strings.Join(attrs, ",")
}

// decodeExportAttrs restores the attribute list. An empty column decodes to nil
// so `omitempty` keeps the field out of the JSON when the task has no
// attributes.
func decodeExportAttrs(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	return strings.Split(raw, ",")
}

// SetDiffManifestAttrsDownload writes only the archive columns.
//
// A full-row UpdateDiffManifestTask would clobber columns written concurrently
// while the archive upload is in flight, so the terminal archive write is
// column-scoped, mirroring tasks.SetTaskManifestDownload.
func (p *PG) SetDiffManifestAttrsDownload(
	id string,
	status model.ManifestDownloadStatus,
	objectKey, errText string,
	updatedAt *time.Time,
) error {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE diff_manifest_tasks
		SET attrs_download_status=$2, attrs_object_key=$3,
		    attrs_download_error=$4, attrs_download_updated_at=$5
		WHERE id=$1`,
		id, string(status), objectKey, errText, updatedAt)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrTaskNotFound
	}
	return err
}

func (m *Memory) SetDiffManifestAttrsDownload(
	id string,
	status model.ManifestDownloadStatus,
	objectKey, errText string,
	updatedAt *time.Time,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok {
		return ErrTaskNotFound
	}
	clone := *task
	clone.AttrsDownloadStatus = status
	clone.AttrsObjectKey = objectKey
	clone.AttrsDownloadError = errText
	if updatedAt != nil {
		clone.AttrsDownloadUpdatedAt = *updatedAt
	} else {
		clone.AttrsDownloadUpdatedAt = time.Time{}
	}
	m.diffManifestTasks[id] = &clone
	return nil
}

// FailUploadingInsightAttrsArchives marks archives left "uploading" by a
// previous primary as failed, so a task does not stay stuck in "uploading"
// forever after a failover.
func (p *PG) FailUploadingInsightAttrsArchives(message string, now time.Time) (int, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE diff_manifest_tasks
		SET attrs_download_status=$1, attrs_download_error=$2, attrs_download_updated_at=$3
		WHERE attrs_download_status=$4`,
		string(model.ManifestDownloadFailed), message, now, string(model.ManifestDownloadUploading))
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

func (m *Memory) FailUploadingInsightAttrsArchives(message string, now time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := 0
	for id, task := range m.diffManifestTasks {
		if task.AttrsDownloadStatus != model.ManifestDownloadUploading {
			continue
		}
		clone := *task
		clone.AttrsDownloadStatus = model.ManifestDownloadFailed
		clone.AttrsDownloadError = message
		clone.AttrsDownloadUpdatedAt = now
		m.diffManifestTasks[id] = &clone
		changed++
	}
	return changed, nil
}

// ListAgentCommandsForWorker is not modelled by the in-memory store: it holds
// no Agent command rows at all (those live in Postgres in production and in the
// Agent's own SQLite on the Worker). Returning an empty set is the honest
// answer, and it makes the resume sweep a no-op under the memory store rather
// than panicking.
func (m *Memory) ListAgentCommandsForWorker(context.Context, ListAgentCommandsForWorkerParams) ([]AgentCommand, error) {
	return nil, nil
}

// ClaimDiffManifestAttrsDispatch advances attrs_dispatch_version if and only if
// it still holds the version the caller read.
//
// This is the fence the insight resume sweep needs. Two overlapping passes (or a
// sweep racing a primary handover) would both see "no runner, no active
// command" and both re-dispatch; only one may win. The version also tags the
// command, so a result produced by the superseded dispatch can be recognised
// and dropped instead of overwriting the task the new dispatch is driving.
//
// The status guard matters as much as the version: a task that moved on (or was
// cancelled) between the read and the claim must not be resurrected.
func (p *PG) ClaimDiffManifestAttrsDispatch(ctx context.Context, id string, expectedVersion uint64, now time.Time) (bool, error) {
	tag, err := p.pool.Exec(ctx, `
		UPDATE diff_manifest_tasks
		SET attrs_dispatch_version = attrs_dispatch_version + 1,
		    -- A new dispatch starts a new pass. Without this reset a retry
		    -- inherited the previous attempt's high-water mark and the progress
		    -- bar looked almost finished before the first row was written.
		    attrs_rows_done = 0,
		    attrs_paths_rows = 0,
		    updated_at = $3
		WHERE id = $1
		  AND attrs_dispatch_version = $2
		  AND status IN ('pending', 'listing', 'attributing')`, id, expectedVersion, now)
	if err != nil {
		return false, fmt.Errorf("claim diff manifest dispatch: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ClaimDiffManifestAttrsDispatch mirrors the PostgreSQL claim for the in-memory
// store, which is single-process and single-goroutine per task in tests.
func (m *Memory) ClaimDiffManifestAttrsDispatch(_ context.Context, id string, expectedVersion uint64, now time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok {
		return false, nil
	}
	if task.AttrsDispatchVersion != expectedVersion {
		return false, nil
	}
	// The status gate MUST come before the reset: the SQL claim only zeroes rows
	// inside the UPDATE whose WHERE also requires a resumable status, so a refused
	// claim leaves the row untouched. Zeroing first made a completed task report
	// attrs_rows_done = 0 in the memory store.
	if !model.IsAttrsResumableStatus(task.Status) {
		return false, nil
	}
	// Same reset as the SQL claim: a retry starts from zero again.
	task.AttrsRowsDone, task.AttrsPathsRows = 0, 0
	task.AttrsDispatchVersion++
	task.UpdatedAt = now
	return true, nil
}

// ListNonTerminalDiffManifestTasks returns the tasks that are mid-pipeline.
//
// The resume sweep only ever acts on these, and a deployment accumulates finished
// tasks forever, so scanning the whole table every five minutes would grow
// without bound. This uses diff_manifest_tasks_non_terminal_idx, which exists for
// exactly this query.
func (p *PG) ListNonTerminalDiffManifestTasks(ctx context.Context) ([]*model.DiffManifestTask, error) {
	rows, err := p.pool.Query(ctx, `SELECT `+diffManifestTaskColumns+`
		FROM diff_manifest_tasks
		WHERE status IN ('pending', 'listing', 'attributing')
		ORDER BY updated_at`)
	if err != nil {
		return nil, fmt.Errorf("list non-terminal diff manifest tasks: %w", err)
	}
	defer rows.Close()
	tasks := make([]*model.DiffManifestTask, 0, 16)
	for rows.Next() {
		task, err := scanDiffManifestTask(rows)
		if err != nil {
			return nil, fmt.Errorf("scan diff manifest task: %w", err)
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

// ListNonTerminalDiffManifestTasks is the in-memory equivalent.
func (m *Memory) ListNonTerminalDiffManifestTasks(context.Context) ([]*model.DiffManifestTask, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.DiffManifestTask, 0, len(m.diffManifestTasks))
	for _, t := range m.diffManifestTasks {
		if t.Status == model.DiffManifestPending || t.Status == model.DiffManifestListing || t.Status == model.DiffManifestAttributing {
			out = append(out, cloneDiffManifestTask(t))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.Before(out[j].UpdatedAt) })
	return out, nil
}

// AttrsCompletion is the column set the attrs phase owns on success.
//
// A dedicated struct rather than a whole *DiffManifestTask because the point of
// these updates is to NOT write columns another writer owns. Handing the store a
// full task row is how a stale snapshot rolls back attrs_object_key (the archive)
// or the download status.
type AttrsCompletion struct {
	AttrsPath       string
	AttrsLines      uint64
	AttrsBytes      uint64
	HashBytes       uint64
	HashErrors      uint64
	AttrsMissing    uint64
	AttrsSkipped    uint64
	OutputPath      string
	DifferenceLines uint64
	SourceLines     uint64
	SourceRawBytes  uint64
	Resumed         bool
	ResumedRow      uint64
	ResumeReason    string
	CompletedAt     time.Time
}

// CompleteDiffManifestAttrs writes the attrs result, fenced on the dispatch version.
//
// The fence is what makes "one runner per task" hold ACROSS processes, which the
// in-process manifestImports map cannot do. After a lease handover the demoted
// primary's runner is still alive; without this it would keep writing results and
// overwrite whatever the new primary just decided. Returning false means someone
// else owns the task now, and the loser should simply stop.
func (p *PG) CompleteDiffManifestAttrs(ctx context.Context, id string, expectedVersion uint64, c AttrsCompletion) (bool, error) {
	tag, err := p.pool.Exec(ctx, `
		UPDATE diff_manifest_tasks
		SET status='completed', attrs_phase='', source_status='completed',
		    attrs_path=$3, attrs_lines=$4, attrs_bytes=$5,
		    -- The live counter can lose the race with completion on a short pass
		    -- (the last sample arrives after the task is already terminal), and it
		    -- counts status rows that attrs_lines does not. The final row is
		    -- authoritative in both directions: assigning keeps a finished task from
		    -- reporting rows > files.
		    attrs_rows_done=$4,
		    -- Same reasoning for the paths counter: every path becomes exactly one
		    -- TSV row, so the final attrs_lines is also the paths row count.
		    attrs_paths_rows=$4,
		    hash_bytes=$6, hash_errors=$7, attrs_missing=$8, attrs_skipped=$9,
		    output_path=$10, difference_lines=$11,
		    source_lines=$12, source_raw_bytes=$13,
		    attrs_resumed=$14, attrs_resumed_row=$15, attrs_resume_reason=$16,
		    attrs_interrupted_at=NULL, attrs_completed_at=$17, completed_at=$17, updated_at=$17
		WHERE id=$1 AND attrs_dispatch_version=$2
		  AND status IN ('pending', 'listing', 'attributing')`,
		id, expectedVersion, c.AttrsPath, c.AttrsLines, c.AttrsBytes,
		c.HashBytes, c.HashErrors, c.AttrsMissing, c.AttrsSkipped,
		c.OutputPath, c.DifferenceLines,
		c.SourceLines, c.SourceRawBytes,
		c.Resumed, c.ResumedRow, c.ResumeReason,
		c.CompletedAt)
	if err != nil {
		return false, fmt.Errorf("complete diff manifest attrs: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// FailDiffManifestAttrs records a terminal failure, fenced on the dispatch version.
func (p *PG) FailDiffManifestAttrs(ctx context.Context, id string, expectedVersion uint64, message string, now time.Time) (bool, error) {
	tag, err := p.pool.Exec(ctx, `
		UPDATE diff_manifest_tasks
		SET status='failed', last_error=$3, completed_at=$4, updated_at=$4
		WHERE id=$1 AND attrs_dispatch_version=$2
		  AND status IN ('pending', 'listing', 'attributing')`,
		id, expectedVersion, message, now)
	if err != nil {
		return false, fmt.Errorf("fail diff manifest attrs: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// BumpDiffManifestAttrsAttempts records a re-dispatch, fenced on the dispatch version.
//
// Only these three columns: the attempt counter and the interruption marker. A
// whole-row write here would push back anything another writer changed since the
// sweep read its snapshot.
func (p *PG) BumpDiffManifestAttrsAttempts(ctx context.Context, id string, expectedVersion uint64, attempts int, now time.Time) (bool, error) {
	tag, err := p.pool.Exec(ctx, `
		UPDATE diff_manifest_tasks
		SET attrs_resume_attempts=$3, attrs_interrupted_at=NULL, updated_at=$4
		WHERE id=$1 AND attrs_dispatch_version=$2
		  AND status IN ('pending', 'listing', 'attributing')`,
		id, expectedVersion, attempts, now)
	if err != nil {
		return false, fmt.Errorf("bump diff manifest attrs attempts: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// CompleteDiffManifestAttrs mirrors the PostgreSQL update for the in-memory store.
func (m *Memory) CompleteDiffManifestAttrs(_ context.Context, id string, expectedVersion uint64, c AttrsCompletion) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok || task.AttrsDispatchVersion != expectedVersion {
		return false, nil
	}
	if !model.IsAttrsResumableStatus(task.Status) {
		return false, nil
	}
	task.Status = model.DiffManifestCompleted
	task.AttrsPhase = model.AttrsPhaseDone
	task.SourceStatus = model.DiffManifestSideCompleted
	task.AttrsPath, task.AttrsLines, task.AttrsBytes = c.AttrsPath, c.AttrsLines, c.AttrsBytes
	// Mirror the SQL assignment: a finished task reports files, not TSV rows, so
	// attrs_rows_done cannot exceed source_lines.
	task.AttrsRowsDone, task.AttrsPathsRows = c.AttrsLines, c.AttrsLines
	task.HashBytes, task.HashErrors = c.HashBytes, c.HashErrors
	task.AttrsMissing, task.AttrsSkipped = c.AttrsMissing, c.AttrsSkipped
	task.OutputPath, task.DifferenceLines = c.OutputPath, c.DifferenceLines
	task.SourceLines, task.SourceRawBytes = c.SourceLines, c.SourceRawBytes
	task.AttrsResumed, task.AttrsResumedRow, task.AttrsResumeReason = c.Resumed, c.ResumedRow, c.ResumeReason
	task.AttrsInterruptedAt = nil
	task.AttrsCompletedAt, task.CompletedAt, task.UpdatedAt = &c.CompletedAt, &c.CompletedAt, c.CompletedAt
	return true, nil
}

// FailDiffManifestAttrs mirrors the PostgreSQL update for the in-memory store.
func (m *Memory) FailDiffManifestAttrs(_ context.Context, id string, expectedVersion uint64, message string, now time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok || task.AttrsDispatchVersion != expectedVersion {
		return false, nil
	}
	if !model.IsAttrsResumableStatus(task.Status) {
		return false, nil
	}
	task.Status = model.DiffManifestFailed
	task.LastError = message
	task.CompletedAt, task.UpdatedAt = &now, now
	return true, nil
}

// BumpDiffManifestAttrsAttempts mirrors the PostgreSQL update for the in-memory store.
func (m *Memory) BumpDiffManifestAttrsAttempts(_ context.Context, id string, expectedVersion uint64, attempts int, now time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok || task.AttrsDispatchVersion != expectedVersion {
		return false, nil
	}
	if !model.IsAttrsResumableStatus(task.Status) {
		return false, nil
	}
	task.AttrsResumeAttempts = attempts
	task.AttrsInterruptedAt = nil
	task.UpdatedAt = now
	return true, nil
}

// RecordDiffManifestInventory stores a finished listing result.
//
// A completed inventory command already knows the local path of the raw manifest.
// Collecting it is worth a targeted write: the alternative is re-walking a tree of
// millions of entries to reproduce a file that already exists on the Worker.
func (p *PG) RecordDiffManifestInventory(ctx context.Context, id string, expectedVersion uint64, localPath string, lines, rawBytes uint64, now time.Time) (bool, error) {
	tag, err := p.pool.Exec(ctx, `
		UPDATE diff_manifest_tasks
		SET source_raw_path=$3, source_lines=$4, source_raw_bytes=$5,
		    source_status='completed', status='attributing', updated_at=$6
		WHERE id=$1 AND attrs_dispatch_version=$2 AND status IN ('pending', 'listing')`,
		id, expectedVersion, localPath, lines, rawBytes, now)
	if err != nil {
		return false, fmt.Errorf("record diff manifest inventory: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// RecordDiffManifestInventory mirrors the PostgreSQL update for the in-memory store.
func (m *Memory) RecordDiffManifestInventory(_ context.Context, id string, expectedVersion uint64, localPath string, lines, rawBytes uint64, now time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok || task.AttrsDispatchVersion != expectedVersion {
		return false, nil
	}
	if task.Status != model.DiffManifestPending && task.Status != model.DiffManifestListing {
		return false, nil
	}
	task.SourceRawPath = localPath
	task.SourceLines, task.SourceRawBytes = lines, rawBytes
	task.SourceStatus = model.DiffManifestSideCompleted
	task.Status = model.DiffManifestAttributing
	task.UpdatedAt = now
	return true, nil
}

// SetDiffManifestAttrsProgress records live attribute-pass counters.
//
// Three deliberate properties:
//
//  1. Monotonic. GREATEST keeps a reordered or duplicated sample from walking the
//     progress bar backwards. Progress is the one field where a stale write is
//     worse than no write.
//  2. Not fenced on attrs_dispatch_version. Progress is not a result: a superseded
//     dispatch's counters are still a lower bound on work done, and refusing them
//     would freeze the bar whenever a re-dispatch raced a running pass.
//  3. Only while the pass can actually be running. A sample that arrives after the
//     task completed must not resurrect counters that a resume reset.
//
// NormalizeDiffManifestAttrsRows mirrors the final assignment in
// CompleteDiffManifestAttrs for the paths that save the whole task row instead.
func (p *PG) NormalizeDiffManifestAttrsRows(ctx context.Context, id string, rows uint64) error {
	if id == "" {
		return nil
	}
	_, err := p.pool.Exec(ctx, `
		UPDATE diff_manifest_tasks
		SET attrs_rows_done=$2, attrs_paths_rows=$2
		WHERE id=$1 AND status='completed'`, id, rows)
	if err != nil {
		return fmt.Errorf("normalize diff manifest attrs rows: %w", err)
	}
	return nil
}

func (m *Memory) NormalizeDiffManifestAttrsRows(_ context.Context, id string, rows uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok || task.Status != model.DiffManifestCompleted {
		return nil
	}
	task.AttrsRowsDone, task.AttrsPathsRows = rows, rows
	return nil
}

func (p *PG) SetDiffManifestAttrsProgress(ctx context.Context, id string, rows, pathsRows, hashBytes uint64, now time.Time) error {
	if id == "" {
		return nil
	}
	_, err := p.pool.Exec(ctx, `
		UPDATE diff_manifest_tasks
		SET attrs_rows_done = GREATEST(attrs_rows_done, $2),
		    attrs_paths_rows = GREATEST(attrs_paths_rows, $3),
		    -- Live checksum bytes, so a page can show movement while one large
		    -- file is still being read. Monotonic and superseded by the final
		    -- value at completion.
		    hash_bytes = GREATEST(hash_bytes, $4),
		    updated_at = GREATEST(updated_at, $5)
		WHERE id = $1 AND status IN ('listing', 'attributing')`,
		id, rows, pathsRows, hashBytes, now)
	if err != nil {
		return fmt.Errorf("set diff manifest attrs progress: %w", err)
	}
	return nil
}

// SetDiffManifestAttrsProgress mirrors the PostgreSQL update for the in-memory store.
func (m *Memory) SetDiffManifestAttrsProgress(_ context.Context, id string, rows, pathsRows, hashBytes uint64, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok {
		return nil
	}
	if task.Status != model.DiffManifestListing && task.Status != model.DiffManifestAttributing {
		return nil
	}
	if rows > task.AttrsRowsDone {
		task.AttrsRowsDone = rows
	}
	if pathsRows > task.AttrsPathsRows {
		task.AttrsPathsRows = pathsRows
	}
	if hashBytes > task.HashBytes {
		task.HashBytes = hashBytes
	}
	if now.After(task.UpdatedAt) {
		task.UpdatedAt = now
	}
	return nil
}

// SetDiffManifestSelectionPaths stores the inline (pasted) candidate list.
//
// Separate from the row update on purpose: the array is not part of
// diffManifestTaskColumns, so it never rides along on a list query. Only the
// create path and the selection endpoint touch it.
func (p *PG) SetDiffManifestSelectionPaths(ctx context.Context, id string, paths []string) error {
	if id == "" {
		return nil
	}
	body, err := json.Marshal(paths)
	if err != nil {
		return fmt.Errorf("encode selection paths: %w", err)
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE diff_manifest_tasks
		SET selection_paths = $2::jsonb, selection_path_count = $3
		WHERE id = $1`, id, body, len(paths))
	if err != nil {
		return fmt.Errorf("set diff manifest selection paths: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// The task was deleted between create and this write. Reporting success
		// would silently drop the pasted list, which is exactly what the write
		// exists to prevent.
		return ErrTaskNotFound
	}
	return nil
}

// GetDiffManifestSelectionPaths returns the stored inline selection.
func (p *PG) GetDiffManifestSelectionPaths(ctx context.Context, id string) ([]string, error) {
	var body []byte
	err := p.pool.QueryRow(ctx,
		`SELECT selection_paths FROM diff_manifest_tasks WHERE id = $1`, id).Scan(&body)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get diff manifest selection paths: %w", err)
	}
	var paths []string
	if len(body) > 0 {
		if err := json.Unmarshal(body, &paths); err != nil {
			return nil, fmt.Errorf("decode selection paths: %w", err)
		}
	}
	return paths, nil
}

// SetDiffManifestSelectionPaths mirrors the PostgreSQL update for the in-memory store.
func (m *Memory) SetDiffManifestSelectionPaths(_ context.Context, id string, paths []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok {
		return fmt.Errorf("diff manifest task %s not found", id)
	}
	task.SelectionPaths = append([]string(nil), paths...)
	task.SelectionPathCount = len(paths)
	return nil
}

// GetDiffManifestSelectionPaths mirrors the PostgreSQL read for the in-memory store.
func (m *Memory) GetDiffManifestSelectionPaths(_ context.Context, id string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	task, ok := m.diffManifestTasks[id]
	if !ok {
		return nil, nil
	}
	return append([]string(nil), task.SelectionPaths...), nil
}

// SetDiffManifestIssuesDownload records the archive outcome for the missing
// entries side file. Column-scoped for the same reason as the attrs setter: a
// full-row write during the upload would clobber concurrent progress columns.
func (p *PG) SetDiffManifestIssuesDownload(
	id string,
	status model.ManifestDownloadStatus,
	errText string,
) error {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE diff_manifest_tasks
		SET attrs_issues_status=$2, attrs_issues_error=$3
		WHERE id=$1`, id, string(status), errText)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrTaskNotFound
	}
	return err
}

// FailUploadingInsightIssuesArchives mirrors the PostgreSQL recovery for the
// in-memory store.
func (m *Memory) FailUploadingInsightIssuesArchives(reason string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var changed int64
	for _, task := range m.diffManifestTasks {
		if task.AttrsIssuesStatus == model.ManifestDownloadUploading {
			task.AttrsIssuesStatus = model.ManifestDownloadFailed
			task.AttrsIssuesError = reason
			changed++
		}
	}
	return changed, nil
}

// SetDiffManifestIssuesDownload mirrors the PostgreSQL write for the in-memory store.
func (m *Memory) SetDiffManifestIssuesDownload(
	id string,
	status model.ManifestDownloadStatus,
	errText string,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.diffManifestTasks[id]
	if !ok {
		return ErrTaskNotFound
	}
	task.AttrsIssuesStatus = status
	task.AttrsIssuesError = errText
	return nil
}

// FailUploadingInsightIssuesArchives marks side-file archives left "uploading"
// by a previous primary as failed, mirroring the attrs recovery.
func (p *PG) FailUploadingInsightIssuesArchives(reason string) (int64, error) {
	tag, err := p.pool.Exec(context.Background(), `
		UPDATE diff_manifest_tasks
		SET attrs_issues_status=$1, attrs_issues_error=$2
		WHERE attrs_issues_status=$3`, string(model.ManifestDownloadFailed), reason, string(model.ManifestDownloadUploading))
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
