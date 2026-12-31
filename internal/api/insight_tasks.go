package api

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// insightTaskView is the common list/detail contract for all data-insight
// workflows. Capacity tasks are backed by tasks; export/diff tasks are backed
// by diff_manifest_tasks. Keeping the storage models separate avoids coupling
// the copy task state machine to the manifest state machine.
type insightTaskView struct {
	*model.Task
	ReadOnly     bool   `json:"read_only"`
	InsightKind  string `json:"insight_kind"`
	InsightStage string `json:"insight_stage,omitempty"`

	ManifestFS          string `json:"manifest_fs,omitempty"`
	ListType            string `json:"list_type,omitempty"`
	SourceRegion        string `json:"source_region,omitempty"`
	DestinationRegion   string `json:"destination_region,omitempty"`
	SourceListMode      string `json:"source_list_mode,omitempty"`
	DestinationListMode string `json:"destination_list_mode,omitempty"`
	ListConcurrency     int    `json:"list_concurrency,omitempty"`
	SortParallel        int    `json:"sort_parallel,omitempty"`
	SortMemory          string `json:"sort_memory,omitempty"`
	SourceStatus        string `json:"source_status,omitempty"`
	DestinationStatus   string `json:"destination_status,omitempty"`
	SourceWorkerID      string `json:"source_worker_id,omitempty"`
	DestinationWorkerID string `json:"destination_worker_id,omitempty"`
	ProcessorWorkerID   string `json:"processor_worker_id,omitempty"`
	SourceRawPath       string `json:"source_raw_path,omitempty"`
	DestinationRawPath  string `json:"destination_raw_path,omitempty"`
	OutputPath          string `json:"output_path,omitempty"`
	SourceMissingPath   string `json:"source_missing_path,omitempty"`
	SourceMissingLines  uint64 `json:"source_missing_lines,omitempty"`
	SourceLines         uint64 `json:"source_lines,omitempty"`
	// SelectionSource says where the candidate list came from, in the same terms
	// the create form uses: "inline" (pasted), "remote_file" (a TXT on the
	// Worker), or "all_files" (nothing to select). The content itself is
	// SelectionPathCount plus the paged selection endpoint, never inline: a
	// 200k-line paste would dwarf the rest of the response.
	SelectionSource string `json:"selection_source,omitempty"`
	// SelectionPathCount rides with the source so the detail card can label the
	// expand button without loading the list.
	SelectionPathCount int `json:"selection_path_count,omitempty"`
	// AttrsFilteredPath names the reason side file written beside the attrs TSV.
	// "已过滤 N" was a number with nothing behind it; this is where the N entries
	// and their reasons live. Derived, not stored: the Agent writes it next to
	// the artifact, so no column has to be kept in sync.
	// AttrsIssuesPath names the anomaly list. It was called AttrsMissingPath
	// when the file only held entries that produced no row; it now also carries
	// checksum failures, so "missing" was the wrong noun to grep for.
	AttrsIssuesPath        string     `json:"attrs_issues_path,omitempty"`
	DestinationLines       uint64     `json:"destination_lines,omitempty"`
	DifferenceLines        uint64     `json:"difference_lines,omitempty"`
	SourceRawBytes         uint64     `json:"source_raw_bytes,omitempty"`
	DestinationRawBytes    uint64     `json:"destination_raw_bytes,omitempty"`
	SourceStartedAt        *time.Time `json:"source_started_at,omitempty"`
	SourceCompletedAt      *time.Time `json:"source_completed_at,omitempty"`
	DestinationStartedAt   *time.Time `json:"destination_started_at,omitempty"`
	DestinationCompletedAt *time.Time `json:"destination_completed_at,omitempty"`
	RawCopyStartedAt       *time.Time `json:"raw_copy_started_at,omitempty"`
	RawCopyCompletedAt     *time.Time `json:"raw_copy_completed_at,omitempty"`
	RawCopySkipped         bool       `json:"raw_copy_skipped,omitempty"`
	SortStartedAt          *time.Time `json:"sort_started_at,omitempty"`
	SortCompletedAt        *time.Time `json:"sort_completed_at,omitempty"`
	CompareStartedAt       *time.Time `json:"compare_started_at,omitempty"`
	CompareCompletedAt     *time.Time `json:"compare_completed_at,omitempty"`
	StartedAt              *time.Time `json:"started_at,omitempty"`
	CompletedAt            *time.Time `json:"completed_at,omitempty"`

	// ---- 数据洞察导出清单的指标产物 ----
	//
	// AttrsObjectKey 不在这里：与 tasks.manifest_object_key 同规矩，对象键
	// 永不进入 API 响应，下载统一走鉴权后的 302。
	ExportAttrs  []string `json:"export_attrs,omitempty"`
	ExportHash   string   `json:"export_hash,omitempty"`
	AttrsPath    string   `json:"attrs_path,omitempty"`
	AttrsLines   uint64   `json:"attrs_lines,omitempty"`
	AttrsBytes   uint64   `json:"attrs_bytes,omitempty"`
	HashBytes    uint64   `json:"hash_bytes,omitempty"`
	HashErrors   uint64   `json:"hash_errors,omitempty"`
	AttrsMissing uint64   `json:"attrs_missing,omitempty"`
	AttrsSkipped uint64   `json:"attrs_skipped,omitempty"`
	// AttrsPathsRows is how many paths the first stream has produced, and
	// AttrsRowsDone how many TSV rows the second has written. Both are absolute and
	// reported on the Agent's 30s checkpoint cadence.
	AttrsPathsRows uint64 `json:"attrs_paths_rows,omitempty"`
	// AttrsRowsDone is live progress for the attribute pass; the denominator is
	// source_lines. Both are absolute counters pushed by the Agent, so a missing
	// sample means "no news", never "less work".
	AttrsRowsDone  uint64     `json:"attrs_rows_done,omitempty"`
	AttrsStartedAt *time.Time `json:"attrs_started_at,omitempty"`
	// AttrsResumed / AttrsResumedRow / AttrsResumeReason describe what happened
	// to the previous attempt's checkpoint. Without them the detail page cannot
	// say "续跑了 2.11M 行" or "断点被拒绝，已重跑", and a resumed task looks
	// like a slow one.
	AttrsResumed        bool       `json:"attrs_resumed,omitempty"`
	AttrsResumedRow     uint64     `json:"attrs_resumed_row,omitempty"`
	AttrsResumeReason   string     `json:"attrs_resume_reason,omitempty"`
	AttrsCompletedAt    *time.Time `json:"attrs_completed_at,omitempty"`
	AttrsDownloadStatus string     `json:"attrs_download_status,omitempty"`
	// AttrsIssuesStatus is the archive state of the anomaly file. Its
	// download link is useless without it: ready means the object exists.
	AttrsIssuesStatus  string `json:"attrs_issues_status,omitempty"`
	AttrsIssuesError   string `json:"attrs_issues_error,omitempty"`
	AttrsDownloadError string `json:"attrs_download_error,omitempty"`
	// ManifestArchiveEnabled reports whether the Server has object storage
	// configured. When false, artifacts exist only on the Worker node and no
	// download link can ever be produced, so the UI must say that instead of
	// rendering an empty cell the user reads as "still loading".
	ManifestArchiveEnabled bool `json:"manifest_archive_enabled,omitempty"`
	// ProcessorWorkerRegion is the region of the Worker that owns the artifact
	// paths. Task.SourceRegion is whatever the caller asked for and is often
	// empty; this is the region the node actually belongs to, which is what a
	// user needs when the paths are only reachable over SSH.
	ProcessorWorkerRegion string `json:"processor_worker_region,omitempty"`
}

func (s *Server) insightViewFromTask(t *model.Task) *insightTaskView {
	if t == nil {
		return nil
	}
	// 出口还原：只改调用方传入的视图副本。
	// 带来源标记的路径还原为 alias 形态。
	s.aliasTaskView(t)
	v := &insightTaskView{
		Task: t, InsightKind: "capacity",
	}
	return v
}

func (s *Server) manifestView(t *model.DiffManifestTask) *insightTaskView {
	if t == nil {
		return nil
	}
	view := manifestInsightView(s.aliasDiffManifestView(t))
	if view == nil {
		return nil
	}
	// Server-dependent fields cannot live in the pure builder: upstream made it
	// pure so the list path can call it without a Server. Stamp them here.
	view.ManifestArchiveEnabled = s.ManifestStore != nil
	view.ProcessorWorkerRegion = s.workerRegion(t.ProcessorWorkerID)
	return view
}

// displayedManifestLines is "how many files does this task represent", the number
// the list and the detail page show.
//
// An export is one side, so its own count is the answer once the attribute pass has
// finished (difference_lines holds that, and 0 is a legitimate answer: nothing came
// out). Before that, and for a diff where the interesting number is the source side,
// it falls back to source_lines. The rule used to be three assignments to the same
// variable, which made a reader track them in their head to learn the last one wins.
func displayedManifestLines(t *model.DiffManifestTask, kind string) uint64 {
	if kind == model.DiffManifestModeExport && t.Status == model.DiffManifestCompleted {
		return t.DifferenceLines
	}
	return t.SourceLines
}

func manifestInsightView(aliased *model.DiffManifestTask) *insightTaskView {
	status := model.TaskStatusRunning
	switch aliased.Status {
	case model.DiffManifestPending:
		status = model.TaskStatusPending
	case model.DiffManifestCompleted:
		status = model.TaskStatusCompleted
	case model.DiffManifestFailed:
		status = model.TaskStatusFailed
	case model.DiffManifestCanceling:
		status = model.TaskStatusCanceling
	case model.DiffManifestCanceled:
		status = model.TaskStatusCanceled
	}
	kind := model.DiffManifestModeExport
	if strings.TrimSpace(aliased.DestinationFS) != "" {
		kind = model.DiffManifestModeDiff
	}
	lines := displayedManifestLines(aliased, kind)
	base := &model.Task{
		ID: aliased.ID, Name: aliased.Name, Owner: aliased.Owner, OwnerDisplayName: aliased.OwnerDisplayName, TaskType: model.TaskTypeInsight,
		SourceFS: aliased.SourceFS, DestinationFS: aliased.DestinationFS,
		Status: status, LastError: aliased.LastError, FilesDone: int64(lines), TotalFiles: int64(lines),
		ShardFilesDone: int64(lines), LastRunAt: aliased.StartedAt,
		CreatedAt: aliased.CreatedAt, UpdatedAt: aliased.UpdatedAt,
		ProgressPct: manifestProgressPct(aliased, kind),
	}
	return &insightTaskView{
		Task: base, InsightKind: kind, InsightStage: string(aliased.Status),
		ManifestFS: aliased.ManifestFS, ListType: aliased.ListType, SourceRegion: aliased.SourceRegion,
		DestinationRegion: aliased.DestinationRegion, SourceListMode: aliased.SourceListMode,
		DestinationListMode: aliased.DestinationListMode, ListConcurrency: aliased.ListConcurrency,
		SortParallel: aliased.SortParallel, SortMemory: aliased.SortMemory,
		SourceStatus: string(aliased.SourceStatus), DestinationStatus: string(aliased.DestinationStatus),
		SourceWorkerID: aliased.SourceWorkerID, DestinationWorkerID: aliased.DestinationWorkerID,
		ProcessorWorkerID: aliased.ProcessorWorkerID, SourceRawPath: aliased.SourceRawPath,
		DestinationRawPath: aliased.DestinationRawPath, OutputPath: aliased.OutputPath,
		SourceMissingPath: aliased.SourceMissingPath, SourceMissingLines: aliased.SourceMissingLines,
		SourceLines: aliased.SourceLines, DestinationLines: aliased.DestinationLines,
		AttrsRowsDone: rowsDoneForView(aliased), AttrsPathsRows: aliased.AttrsPathsRows,
		SelectionSource:    selectionSourceOf(aliased),
		SelectionPathCount: aliased.SelectionPathCount,
		AttrsIssuesPath:    attrsIssuesPathOf(aliased),
		DifferenceLines:    aliased.DifferenceLines, SourceRawBytes: aliased.SourceRawBytes,
		DestinationRawBytes: aliased.DestinationRawBytes, SourceStartedAt: aliased.SourceStartedAt,
		SourceCompletedAt: aliased.SourceCompletedAt, DestinationStartedAt: aliased.DestinationStartedAt,
		DestinationCompletedAt: aliased.DestinationCompletedAt, RawCopyStartedAt: aliased.RawCopyStartedAt,
		RawCopyCompletedAt: aliased.RawCopyCompletedAt, RawCopySkipped: aliased.RawCopySkipped,
		SortStartedAt: aliased.SortStartedAt, SortCompletedAt: aliased.SortCompletedAt,
		CompareStartedAt: aliased.CompareStartedAt, CompareCompletedAt: aliased.CompareCompletedAt,
		StartedAt: aliased.StartedAt, CompletedAt: aliased.CompletedAt,

		// 导出清单的指标字段：缺了这一段，前端详情页拿不到 attrs_path /
		// export_attrs / hash_bytes，指标区和 MD5 一栏就永远不渲染。
		ExportAttrs:         append([]string(nil), aliased.ExportAttrs...),
		ExportHash:          aliased.ExportHash,
		AttrsPath:           aliased.AttrsPath,
		AttrsLines:          aliased.AttrsLines,
		AttrsBytes:          aliased.AttrsBytes,
		HashBytes:           aliased.HashBytes,
		HashErrors:          aliased.HashErrors,
		AttrsMissing:        aliased.AttrsMissing,
		AttrsSkipped:        aliased.AttrsSkipped,
		AttrsStartedAt:      aliased.AttrsStartedAt,
		AttrsResumed:        aliased.AttrsResumed,
		AttrsResumedRow:     aliased.AttrsResumedRow,
		AttrsResumeReason:   aliased.AttrsResumeReason,
		AttrsCompletedAt:    aliased.AttrsCompletedAt,
		AttrsDownloadStatus: string(aliased.AttrsDownloadStatus),
		AttrsIssuesStatus:   string(aliased.AttrsIssuesStatus),
		AttrsIssuesError:    aliased.AttrsIssuesError,
		AttrsDownloadError:  aliased.AttrsDownloadError,
	}
}

type insightListResponse struct {
	StatusCounts *map[string]int    `json:"status_counts,omitempty" doc:"Counts by displayed phase across all pages matching the filters except status, when requested. Canceled tasks count as failed."`
	StatusTotal  *int               `json:"status_total,omitempty" doc:"Number of tasks matching the filters except status, when requested. This feeds the status tabs' All count; total is the filtered page count."`
	Items        []*insightTaskView `json:"items"`
	Total        int                `json:"total"`
	Page         int                `json:"page"`
	Size         int                `json:"size"`
	Facets       taskListFacets     `json:"facets"`
}

func insightFacets(summary store.TaskSummary) taskListFacets {
	f := taskListFacets{Status: displayStatusCounts(summary.Statuses), Priority: map[string]int{}, Scope: map[string]int{}, Source: map[string]int{}, Dest: map[string]int{}}
	if summary.Total == 0 {
		return f
	}
	f.All, f.Priority, f.Scope, f.Source, f.Dest = summary.Total, summary.Priorities, summary.Scopes, summary.SourceRegions, summary.DestinationRegions
	for _, owner := range summary.Owners {
		f.Owners = append(f.Owners, taskOwnerFacet(owner))
	}
	return f
}

func (s *Server) handleListInsightTasks(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	params := r.URL.Query()
	page, size := normalizePage(atoiDefault(params.Get("page"), 1), atoiDefault(params.Get("size"), 10), 10)
	q := store.TaskQuery{
		InsightFacetsOnly:   params.Get("facets_only") == "true",
		IncludeStatusCounts: params.Get("include_status_counts") == "true",
		Admin:               user.IsAdmin, ViewerOwners: user.OwnerKeys(),
		Offset: taskPageOffset(page, size), Limit: size,
		Statuses: params["status"], Scopes: params["scope"], Owners: params["owner"], Priorities: params["priority"],
		SourceRegions: params["source_region"], DestinationRegions: params["dest_region"],
		MineOnly:  params.Get("mine") == "1" || params.Get("mine") == "true",
		TimeField: strings.TrimSpace(params.Get("time_field")),
		FromDate:  strings.TrimSpace(params.Get("time_from")), ToDate: strings.TrimSpace(params.Get("time_to")),
		Search: strings.TrimSpace(params.Get("q")),
	}
	result, err := s.Store.QueryInsightTasks(r.Context(), q)
	if err != nil {
		writeInsightReadError(w, "query_insight_page", err)
		return
	}
	if q.InsightFacetsOnly {
		writeJSON(w, http.StatusOK, insightFacets(result.Summary))
		return
	}
	out := insightListResponse{StatusCounts: optionalStatusCounts(q.IncludeStatusCounts, result.StatusCounts), StatusTotal: optionalStatusTotal(q.IncludeStatusCounts, result.StatusTotal), Facets: insightFacets(result.Summary), Items: make([]*insightTaskView, 0, len(result.Items)), Total: result.Total, Page: page, Size: size}
	// The same remote commonly appears on every row. Resolve each distinct
	// remote at most once per page, including missing remotes.
	remotes := make(map[string]*model.Remote)
	displayFS := func(fs string) string {
		name, path, found := strings.Cut(fs, ":")
		if !found || name == "" {
			return fs
		}
		remote, cached := remotes[name]
		if !cached {
			remote, _ = s.Store.GetRemoteByName(name)
			remotes[name] = remote
		}
		return name + ":" + remote.RestorePathAlias(path)
	}
	for _, item := range result.Items {
		if item.Capacity != nil {
			task := *item.Capacity
			task.ShareToken = ""
			task.FilterPaths = nil
			task.SourceFS = displayFS(task.SourceFS)
			task.DestinationFS = displayFS(task.DestinationFS)
			task.ManifestSource = displayFS(task.ManifestSource)
			out.Items = append(out.Items, &insightTaskView{Task: &task, InsightKind: "capacity"})
		} else {
			manifest := *item.Manifest
			manifest.SourceFS = displayFS(manifest.SourceFS)
			manifest.DestinationFS = displayFS(manifest.DestinationFS)
			manifest.ManifestFS = displayFS(manifest.ManifestFS)
			view := manifestInsightView(&manifest)
			view.ManifestArchiveEnabled = s.ManifestStore != nil
			view.ProcessorWorkerRegion = s.workerRegion(manifest.ProcessorWorkerID)
			out.Items = append(out.Items, view)
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func atoiDefault(s string, def int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
		return n
	}
	return def
}

// canManageDiffManifest decides whether user may cancel or delete one manifest.
//
// Same ownership rule as reading, MINUS the public branch: reading a public
// manifest is fine, cancelling or deleting it is not. Since the routes are
// self-service, this check is the only thing between a stranger and someone
// else's running export.
func (s *Server) canManageDiffManifest(ctx context.Context, user *auth.User, task *model.DiffManifestTask) (bool, error) {
	return s.manifestOwner(ctx, user, task)
}

// manifestOwner answers "does this user own the record", which is the whole rule
// for manage operations and the first half of the rule for reads.
//
// Internal records (a sync task's own diff precheck) inherit the parent task's
// owner: nobody is listed as their owner, and the parent's owner is who follows
// the link from the parent's page.
func (s *Server) manifestOwner(ctx context.Context, user *auth.User, task *model.DiffManifestTask) (bool, error) {
	if user == nil {
		return false, nil
	}
	if user.IsAdmin {
		return true, nil
	}
	if task.ParentTaskID != "" || strings.HasPrefix(task.Name, "internal precheck:") {
		parent, err := s.lookupTask(ctx, task.ParentTaskID)
		if err != nil {
			return false, logging.WithErrorStage("lookup_insight_parent", err)
		}
		return parent != nil && parent.Owner != "" && user.Owns(parent.Owner), nil
	}
	return task.Owner != "" && user.Owns(task.Owner), nil
}

// canReadDiffManifest decides whether user may read one diff-manifest record by
// id.
//
// Listing and reading answer different questions. The list hides the records a
// sync task produces for its own diff precheck - they are implementation
// details, not insights the user created - so 数据洞察 stays a list of real
// tasks. Reading one is different: the parent task's detail page links straight
// to the difference result it produced, and the owner who created that task must
// be able to follow the link. Applying the list's filter here as well is what
// made that link answer 404 even for the owner.
//
// Internal records therefore inherit the parent task's visibility; a diff
// manifest created on its own keeps the owner-or-public rule.
func (s *Server) canReadDiffManifest(ctx context.Context, user *auth.User, task *model.DiffManifestTask) (bool, error) {
	owned, err := s.manifestOwner(ctx, user, task)
	if err != nil || owned {
		return owned, err
	}
	return task.IsPublic, nil
}

func (s *Server) handleGetInsightTask(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	task, err := s.lookupTask(r.Context(), id)
	if err != nil {
		writeInsightReadError(w, "lookup_insight_task", err)
		return
	}
	// A capacity insight task is a real task the user created, and the list
	// already returns it by owner. Gating the detail on IsAdmin turned every such
	// row into a dead link once the page was opened to ordinary users.
	if task != nil && task.TaskType == model.TaskTypeInsight && (user.IsAdmin || (task.Owner != "" && user.Owns(task.Owner))) {
		view := s.insightViewFromTask(task)
		writeJSON(w, http.StatusOK, view)
		return
	}
	manifest, err := s.lookupDiffManifestTask(r.Context(), id)
	if err != nil {
		writeInsightReadError(w, "lookup_insight_manifest", err)
		return
	}
	if manifest != nil {
		allowed, err := s.canReadDiffManifest(r.Context(), user, manifest)
		if err != nil {
			writeInsightReadError(w, "lookup_insight_parent", err)
			return
		}
		if allowed {
			writeJSON(w, http.StatusOK, s.manifestView(manifest))
			return
		}
	}
	writeError(w, http.StatusNotFound, fmt.Errorf("insight task %s not found", id))
}

func writeInsightReadError(writer http.ResponseWriter, stage string, err error) {
	writeError(writer, http.StatusInternalServerError, &apiError{
		status: http.StatusInternalServerError, Message: "query insight task failed",
		cause: logging.WithErrorStage(stage, err),
	})
}

// workerRegion resolves a Worker's region for display. An empty result means the
// Worker is unknown (already removed, or another environment's ID); the UI then
// shows the node name alone rather than inventing a region.
func (s *Server) workerRegion(workerID string) string {
	if workerID == "" || s.Store == nil {
		return ""
	}
	worker, ok := s.Store.GetWorker(workerID)
	if !ok || worker == nil {
		return ""
	}
	return worker.Region
}

// manifestProgressPct turns the attribute pass's live counters into 0-100.
//
// Two rules that matter more than the arithmetic:
//
//   - 100 belongs to "completed" and nothing else. A pass that has written every
//     row still has to publish and archive the artifact, and a bar that hits 100%
//     and then sits there is indistinguishable from a hang.
//   - No denominator means no percentage. A file_list selection never runs the
//     listing stage, so its row total is unknown until the pass ends; reporting
//     0% for hours would be the same lie the static label used to tell. Callers
//     fall back to the raw row count in that case.
func manifestProgressPct(task *model.DiffManifestTask, kind string) int {
	if task.Status == model.DiffManifestCompleted {
		return 100
	}
	if kind != model.DiffManifestModeExport || task.SourceLines == 0 {
		return 0
	}
	done := task.AttrsRowsDone
	if done >= task.SourceLines {
		// Every row written but the task is not completed yet: merging or
		// archiving. Stay below 100 so the bar still means something.
		return 99
	}
	return int(done * 100 / task.SourceLines)
}

// attrsIssuesPathOf derives the side file the Agent writes beside the attrs TSV:
// one "path<TAB>reason" line per entry that produced no row. Empty when nothing
// was filtered, so the UI only offers a path that should exist.
func attrsIssuesPathOf(t *model.DiffManifestTask) string {
	// Checksum failures count: the file holds both kinds of anomaly, so a run
	// with only ERR: cells still produced it. Leaving them out here made the API
	// report no path for a file that existed on the Worker -- and skipped its
	// archive.
	if t.AttrsPath == "" || t.AttrsSkipped+t.AttrsMissing+t.HashErrors == 0 {
		return ""
	}
	return agentcontract.AttrsIssuesPath(t.AttrsPath)
}

// selectionSourceOf classifies how the task's candidate list was supplied.
//
// Mirrors the three shapes the create form offers. The inline case is detected
// from the COUNT, not the array: the array is not part of the row query.
func selectionSourceOf(t *model.DiffManifestTask) string {
	if t.SelectionPathCount > 0 || len(t.SelectionPaths) > 0 {
		return "inline"
	}
	if strings.TrimSpace(t.SelectionPath) != "" {
		return "remote_file"
	}
	if t.ListType == model.DiffManifestListTypeAll {
		return "all_files"
	}
	return ""
}

// rowsDoneForView is the progress numerator the detail page shows.
//
// A finished run reports attrs_lines: those rows are all done, and a task
// completed by an Agent that never sent progress samples (or one whose columns
// predate the counters) has zeros here, which the bar renders as "no data" on a
// task that in fact exported everything.
func rowsDoneForView(task *model.DiffManifestTask) uint64 {
	if task.Status == model.DiffManifestCompleted && task.AttrsLines > task.AttrsRowsDone {
		// The final row count is authoritative: a resumed run appends rows after
		// the last progress sample, and one that was cancelled mid-checkpoint can
		// stop reporting entirely. Showing a smaller number than attrs_lines makes
		// a finished task look incomplete.
		return task.AttrsLines
	}
	if task.AttrsRowsDone == 0 && task.Status == model.DiffManifestCompleted {
		return task.AttrsLines
	}
	return task.AttrsRowsDone
}
