package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
	"go.uber.org/zap"
)

// apiVersion is the OpenAPI document version for the generated spec.
const apiVersion = "1.0.0"

// apiError adapts our existing {"error": "..."} body to Huma's StatusError so
// Huma-generated validation/5xx responses serialize identically to the stdlib
// handlers that writeError produces.
type apiError struct {
	status  int
	Message string `json:"error" doc:"Human-readable error message. Every non-2xx response in this API uses this shape."`
	cause   error
}

func (e *apiError) Error() string       { return e.Message }
func (e *apiError) GetStatus() int      { return e.status }
func (failure *apiError) Unwrap() error { return failure.cause }

// statusClientClosedRequest is nginx's non-standard "client closed request".
// huma passes the code through; the client is already gone, and the point is
// only to keep cancellation from being recorded as a server-side 500.
const statusClientClosedRequest = 499

func init() {
	// Override Huma's default error constructor so framework-generated errors
	// (request validation, etc.) keep the {"error": "..."} shape the rest of the
	// API already returns. Validation errors are concatenated into the message.
	huma.NewError = func(status int, message string, errs ...error) huma.StatusError {
		if len(errs) == 0 {
			return &apiError{status: status, Message: message}
		}
		parts := make([]string, 0, len(errs)+1)
		parts = append(parts, message)
		for _, err := range errs {
			if err != nil {
				parts = append(parts, err.Error())
			}
		}
		return &apiError{status: status, Message: strings.Join(parts, ": "), cause: errors.Join(errs...)}
	}
}

// humaConfig builds the Huma config: spec at /openapi(.json|.yaml), docs at
// /api/docs. Only the error logging transformer is enabled, preserving response
// bodies without Huma's default $schema injection.
func humaConfig() huma.Config {
	cfg := huma.DefaultConfig("DataFlux API", apiVersion)
	cfg.OpenAPIPath = "/openapi"
	cfg.DocsPath = "/api/docs"
	cfg.Transformers = []huma.Transformer{func(ctx huma.Context, status string, body any) (any, error) {
		if len(status) == 3 && status[0] == '5' {
			if failure, ok := body.(error); ok {
				observability.RecordRequestError(ctx.Context(), logging.WithErrorStage(ctx.Operation().OperationID, failure))
			}
		}
		return body, nil
	}}
	cfg.CreateHooks = nil

	// DocsRenderer is intentionally left unset so /api/docs keeps Huma's
	// default Stoplight Elements UI. Each scheme below gets its own input box
	// in the "Try it" panel (dm_session for cookieAuth, a token box for
	// bearerAuth).
	cfg.Components.SecuritySchemes = map[string]*huma.SecurityScheme{
		"cookieAuth": {
			Type:        "apiKey",
			In:          "cookie",
			Name:        "dm_session",
			Description: "Session cookie set by the browser OAuth flow (/api/auth/iam/login). HttpOnly, so it cannot be copied from page JS; use bearerAuth when debugging.",
		},
		"bearerAuth": {
			Type:        "http",
			Scheme:      "bearer",
			Description: "IAM access token: from POST /api/tokens (LDAP username/password), an IAM JWT issued for DataFlux, or a PAT",
		},
	}
	// Either scheme satisfies a request.
	cfg.Security = []map[string][]string{
		{"cookieAuth": {}},
		{"bearerAuth": {}},
	}

	return cfg
}

// userFromCtx returns the authenticated user from the request context. The
// Guard middleware sets it on every request reaching a handler, so a miss means
// a route bypassed the middleware — treated as 401.
func userFromCtx(ctx context.Context) (*auth.User, *apiError) {
	u, ok := auth.FromContext(ctx)
	if !ok {
		return nil, &apiError{status: http.StatusUnauthorized, Message: "unauthorized"}
	}
	return u, nil
}

// loadOwnedTaskCtx is the ctx-based counterpart of loadOwnedTask: admins can
// manage every task; regular users can manage only their own sync tasks.
// Not-found and not-owned both surface as 404 so callers cannot probe IDs.
func (s *Server) loadOwnedTaskCtx(ctx context.Context, id string) (*model.Task, *auth.User, *apiError) {
	u, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, nil, aerr
	}
	task, ok := s.getTask(ctx, id)
	if !ok || (!u.IsAdmin && (!taskSupportsPublicVisibility(task) || !u.Owns(task.Owner))) {
		return nil, nil, &apiError{status: http.StatusNotFound, Message: fmt.Sprintf("task %s not found", id)}
	}
	return task, u, nil
}

// loadTaskForReadCtx is the ctx-based counterpart of loadTaskForRead. Owners and
// admins pass; other authenticated users can read public tasks or use a matching
// share token. shared marks non-owner/admin readers, so the caller redacts it.
func (s *Server) loadTaskForReadCtx(ctx context.Context, id, shareToken string) (task *model.Task, user *auth.User, shared bool, aerr *apiError) {
	u, uerr := userFromCtx(ctx)
	if uerr != nil {
		return nil, nil, false, uerr
	}
	t, found := s.getTaskSummary(ctx, id)
	if !found {
		return nil, nil, false, &apiError{status: http.StatusNotFound, Message: fmt.Sprintf("task %s not found", id)}
	}
	if shared, allowed := taskReadAccess(t, u, shareToken); allowed {
		return t, u, shared, nil
	}
	return nil, nil, false, &apiError{status: http.StatusNotFound, Message: fmt.Sprintf("task %s not found", id)}
}

// normalizePage mirrors parsePageQuery for typed Huma inputs: page defaults to
// 1, size to defaultSize, and size is capped at 100.
func normalizePage(page, size, defaultSize int) (int, int) {
	if page <= 0 {
		page = 1
	}
	if size <= 0 {
		size = defaultSize
	}
	if size > 100 {
		size = 100
	}
	return page, size
}

func taskPageOffset(page, size int) int {
	maxInt := int(^uint(0) >> 1)
	if page-1 > maxInt/size {
		return maxInt
	}
	return (page - 1) * size
}

// --- GET /api/tasks/{id} ---

type getTaskInput struct {
	ID    string `path:"id"`
	Share string `query:"share"`
}

type taskDetailOutput struct {
	Body taskDetailView
}

func (s *Server) humaGetTask(ctx context.Context, in *getTaskInput) (*taskDetailOutput, error) {
	task, user, shared, aerr := s.loadTaskForReadCtx(ctx, in.ID, in.Share)
	if aerr != nil {
		return nil, aerr
	}
	if task.OwnerDisplayName == "" && user != nil && user.Owns(task.Owner) && user.DisplayName != "" {
		task.OwnerDisplayName = user.DisplayName
		go func() {
			if _, err := s.Store.BackfillOwnerDisplayName(task.Owner, user.DisplayName); err != nil {
				s.log().Warn("store: backfill owner display name failed",
					zap.String("owner", task.Owner),
					logging.Err(err),
				)
			}
		}()
	}
	if shared {
		clone := *task
		clone.ShareToken = ""
		task = &clone
	}
	task = s.taskWithExposedDenominator(task)
	enrichTaskStats(task)
	{
		clone := *task
		s.addTransferTotals(ctx, []*model.Task{&clone})
		task = &clone
	}
	if task.Status == model.TaskStatusRunning || task.Status == model.TaskStatusCanceling {
		// avg_speed is a finalize-time column; while running, report the same
		// live aggregate the SSE ticker publishes.
		clone := *task
		clone.AvgSpeed = s.Store.LiveShardSpeed(task.ID)
		task = &clone
	}
	view := s.taskDetailWithCatalog(s.newRemoteCatalog(), task)
	hasLive, err := s.Store.TaskHasLiveShards(task.ID)
	if err != nil {
		return nil, internalError("load task failed", err)
	}
	view.HasLive = hasLive
	view.ReadOnly = shared
	view.MonitoringEnabled = s.monitoring.TaskEnabled && task.TaskType != model.TaskTypeInsight
	// Execution history is deliberately not loaded here. The detail endpoint is
	// polled while a task runs and is also requested by the shell for any page
	// that carries a task id, so reading history on every call meant a scan of
	// observation_executions (which is unpruned) several times a minute. The UI
	// loads it on demand from GET /api/tasks/{id}/runs instead, which already
	// returns the total alongside the page.
	return &taskDetailOutput{Body: view}, nil
}

// --- GET /api/tasks/{id}/runs ---

type listTaskRunsInput struct {
	ID    string `path:"id"`
	Share string `query:"share" doc:"Share token minted by POST /api/tasks/{id}/share. Required to read the history of a task the caller does not own and that is not published. Same rule as the task detail endpoint." example:"e3f1c0..."`
	Page  int    `query:"page" doc:"1-based page number. Page 1 is the newest execution." example:"1"`
	Size  int    `query:"size" doc:"Page size (default 10, max 100)." example:"10"`
}

type taskRunsResponse struct {
	Items []*model.TaskRun `json:"items" doc:"One page of executions, newest first. run_number counts from 1 at the newest execution and continues across pages."`
	Total int              `json:"total" doc:"Total executions recorded for the task, across all pages."`
	Page  int              `json:"page" doc:"Echo of the effective page number after defaulting."`
	Size  int              `json:"size" doc:"Echo of the effective page size after defaulting and capping."`
}

type listTaskRunsOutput struct {
	Body taskRunsResponse
}

func (s *Server) humaListTaskRuns(ctx context.Context, in *listTaskRunsInput) (*listTaskRunsOutput, error) {
	// Same visibility rule as the detail view: owners, admins, published tasks
	// and share links may read a task's execution history. The share token must
	// be forwarded here; passing "" would reject the link that just worked on
	// the detail endpoint.
	if _, _, _, aerr := s.loadTaskForReadCtx(ctx, in.ID, in.Share); aerr != nil {
		return nil, aerr
	}
	page, size := normalizePage(in.Page, in.Size, 10)
	if size > 100 {
		size = 100
	}
	runs, total, err := s.Store.ListTaskRuns(ctx, in.ID, (page-1)*size, size)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: fmt.Sprintf("list task runs: %v", err), cause: err}
	}
	return &listTaskRunsOutput{Body: taskRunsResponse{Items: runs, Total: total, Page: page, Size: size}}, nil
}

// --- GET /api/tasks/{id}/filter-paths ---

type listFilterPathsInput struct {
	ID    string `path:"id"`
	Share string `query:"share"`
	All   string `query:"all"`
	Page  int    `query:"page"`
	Size  int    `query:"size"`
}

type filterPathsOutput struct {
	Body filterPathsResponse
}

func (s *Server) humaListFilterPaths(ctx context.Context, in *listFilterPathsInput) (*filterPathsOutput, error) {
	task, _, _, aerr := s.loadTaskForReadCtx(ctx, in.ID, in.Share)
	if aerr != nil {
		return nil, aerr
	}
	total := task.FilterPathsCount
	if total == 0 {
		total = len(task.FilterPaths)
	}
	if in.All == "1" || in.All == "true" {
		paths, err := s.Store.ListTaskFilterPaths(ctx, task.ID, 0, total)
		if err != nil {
			return nil, &apiError{status: http.StatusInternalServerError, Message: "list task filter paths failed", cause: err}
		}
		return &filterPathsOutput{Body: filterPathsResponse{Items: paths, Total: total, Page: 1, Size: total}}, nil
	}
	page, size := normalizePage(in.Page, in.Size, 100)
	start := (page - 1) * size
	if start >= total {
		return &filterPathsOutput{Body: filterPathsResponse{Items: []string{}, Total: total, Page: page, Size: size}}, nil
	}
	paths, err := s.Store.ListTaskFilterPaths(ctx, task.ID, start, size)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: "list task filter paths failed", cause: err}
	}
	return &filterPathsOutput{Body: filterPathsResponse{Items: paths, Total: total, Page: page, Size: size}}, nil
}

// --- POST /api/tasks/{id}/share ---

type shareTaskInput struct {
	ID string `path:"id"`
}

type shareTaskOutput struct {
	Body shareTaskResponse
}

func (s *Server) humaShareTask(ctx context.Context, in *shareTaskInput) (*shareTaskOutput, error) {
	task, _, aerr := s.loadOwnedTaskCtx(ctx, in.ID)
	if aerr != nil {
		return nil, aerr
	}
	token, err := newShareToken()
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: fmt.Sprintf("generate share token: %v", err), cause: err}
	}
	if err := s.Store.UpdateTaskShareToken(task.ID, token, time.Now()); err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: fmt.Sprintf("save share token: %v", err), cause: err}
	}
	return &shareTaskOutput{Body: shareTaskResponse{ShareToken: token}}, nil
}

// --- POST /api/tasks/{id}/stop ---

type stopTaskInput struct {
	ID string `path:"id"`
}

type taskOutput struct {
	Body *model.Task
}

func (s *Server) humaStopTask(ctx context.Context, in *stopTaskInput) (*taskOutput, error) {
	task, _, aerr := s.loadOwnedTaskCtx(ctx, in.ID)
	if aerr != nil {
		return nil, aerr
	}
	switch task.Status {
	case model.TaskStatusCompleted, model.TaskStatusFailed, model.TaskStatusCanceled, model.TaskStatusDeleting:
		return nil, &apiError{status: http.StatusConflict, Message: fmt.Sprintf("task is already %s", task.Status)}
	}
	if task.Status != model.TaskStatusCanceling {
		task.Status = model.TaskStatusCanceling
		task.LastError = ""
		task.UpdatedAt = time.Now()
		if err := s.Store.UpdateTaskStatus(task.ID, task.Status, task.LastError, task.UpdatedAt); err != nil {
			return nil, &apiError{status: http.StatusInternalServerError, Message: err.Error(), cause: err}
		}
		s.publishTaskUpdated(task)
	}
	s.cancelAndWaitManifestImport(task.ID)
	stopped, err := s.Scheduler.StopTask(task.ID, "canceled by user")
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: fmt.Sprintf("stop task: %v", err), cause: err}
	}
	current, ok := s.getTask(ctx, task.ID)
	if !ok {
		return nil, &apiError{status: http.StatusNotFound, Message: "task not found"}
	}
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("task: cancellation requested",
		zap.Int("shards_affected", stopped),
		zap.String("status", string(current.Status)),
	)
	return &taskOutput{Body: current}, nil
}

// --- GET /api/tasks/{id}/shards ---

type listShardsInput struct {
	ID     string   `path:"id"`
	Share  string   `query:"share"`
	Page   int      `query:"page"`
	Size   int      `query:"size"`
	Status []string `query:"status,explode"`
	Path   string   `query:"path"`
	Worker string   `query:"worker"`
}

type shardListOutput struct {
	Body shardListResponse
}

func (s *Server) humaListShards(ctx context.Context, in *listShardsInput) (*shardListOutput, error) {
	task, _, _, aerr := s.loadTaskForReadCtx(ctx, in.ID, in.Share)
	if aerr != nil {
		return nil, aerr
	}
	page, size := normalizePage(in.Page, in.Size, 10)
	offset := (page - 1) * size
	pathQuery := strings.TrimSpace(in.Path)
	worker := strings.TrimSpace(in.Worker)
	shards, total, err := s.Store.ListShardSummariesByTaskPage(in.ID, offset, size, in.Status, pathQuery, worker)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: "list shards", cause: err}
	}

	out := make([]shardView, 0, len(shards))
	for _, sh := range shards {
		view := *sh
		view.Paths = nil
		view.Dirs = nil
		out = append(out, shardView{Shard: &view, FullPath: s.shardFullPath(task, sh), DestFullPath: s.shardDestFullPath(task, sh)})
	}
	hasLive, err := s.Store.TaskHasLiveShards(in.ID)
	if err != nil {
		return nil, internalError("list shards", err)
	}
	return &shardListOutput{Body: shardListResponse{
		Items:   out,
		Total:   total,
		Page:    page,
		Size:    size,
		HasLive: hasLive,
		Workers: s.shardWorkerOptions(in.ID),
	}}, nil
}

// --- GET /api/tasks/{id}/errors ---

type listTaskErrorsInput struct {
	ID      string `path:"id"`
	Share   string `query:"share"`
	ShardID string `query:"shard_id"`
	Page    int    `query:"page"`
	Size    int    `query:"size"`
}

type taskErrorsOutput struct {
	Body taskErrorHistoryResponse
}

func (s *Server) humaListTaskErrors(ctx context.Context, in *listTaskErrorsInput) (*taskErrorsOutput, error) {
	if _, _, _, aerr := s.loadTaskForReadCtx(ctx, in.ID, in.Share); aerr != nil {
		return nil, aerr
	}
	page, size := normalizePage(in.Page, in.Size, 10)
	if s.AgentHistory == nil {
		return &taskErrorsOutput{Body: taskErrorHistoryResponse{Items: []taskErrorHistoryItem{}, Page: page, Size: size}}, nil
	}
	shardID := strings.TrimSpace(in.ShardID)
	items, total, err := s.AgentHistory.ListTaskErrorEvents(ctx, store.ListTaskErrorEventsParams{
		TaskID: in.ID, ShardID: shardID, Offset: (page - 1) * size, Limit: size,
	})
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: fmt.Sprintf("list task error history: %v", err), cause: err}
	}
	responseItems := make([]taskErrorHistoryItem, 0, len(items))
	for _, item := range items {
		responseItems = append(responseItems, taskErrorHistoryItem{
			EventID: item.EventID, EventType: item.EventType, TaskID: item.TaskID,
			ShardID: item.ShardID, AttemptID: item.AttemptID, AttemptNumber: item.AttemptNumber,
			CommandID: item.CommandID, WorkerID: item.WorkerID, AgentEpoch: item.AgentEpoch,
			Stage: item.Stage, Status: item.AttemptStatus,
			Error: sanitizeErrorJSON(item.ErrorDetail), OccurredAt: item.OccurredAt,
		})
	}
	return &taskErrorsOutput{Body: taskErrorHistoryResponse{Items: responseItems, Total: total, Page: page, Size: size}}, nil
}

// --- GET /api/tasks/{id}/insight/history ---

// insightHistoryResponse is the typed replacement for the previous inline
// map[string]interface{} so the generated schema is explicit.
type insightHistoryResponse struct {
	Runs  []store.InsightRun       `json:"runs" doc:"Every finished run that has persisted snapshots, newest first. Use a run_at value as the run selector."`
	RunAt time.Time                `json:"run_at" doc:"The run these items belong to. Zero when the task has no finished run yet."`
	Items []*model.InsightSnapshot `json:"items" doc:"One page of per-directory snapshots for the selected run."`
	Total int                      `json:"total" doc:"Total snapshots in the selected run, across all pages."`
	Page  int                      `json:"page" doc:"Echo of the effective page number after defaulting."`
	Size  int                      `json:"size" doc:"Echo of the effective page size after defaulting and capping."`
}

type insightHistoryInput struct {
	ID    string `path:"id"`
	Share string `query:"share"`
	Run   string `query:"run"`
	Page  int    `query:"page"`
	Size  int    `query:"size"`
}

type insightHistoryOutput struct {
	Body insightHistoryResponse
}

func (s *Server) humaInsightHistory(ctx context.Context, in *insightHistoryInput) (*insightHistoryOutput, error) {
	task, _, _, aerr := s.loadTaskForReadCtx(ctx, in.ID, in.Share)
	if aerr != nil {
		return nil, aerr
	}
	if task.TaskType != model.TaskTypeInsight {
		return nil, &apiError{status: http.StatusBadRequest, Message: "not an insight task"}
	}
	page, size := normalizePage(in.Page, in.Size, 10)
	runs, err := s.Store.ListInsightRunsByTask(in.ID)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: fmt.Sprintf("list insight runs: %v", err), cause: err}
	}
	selectedRun := time.Time{}
	if len(runs) > 0 {
		selectedRun = runs[0].RunAt
	}
	if raw := strings.TrimSpace(in.Run); raw != "" {
		if parsed, parseErr := time.Parse(time.RFC3339Nano, raw); parseErr == nil {
			selectedRun = parsed
		}
	}
	if selectedRun.IsZero() {
		return &insightHistoryOutput{Body: insightHistoryResponse{
			Runs: runs, RunAt: selectedRun, Items: []*model.InsightSnapshot{}, Total: 0, Page: page, Size: size,
		}}, nil
	}
	items, total, err := s.Store.ListInsightSnapshotsByRun(in.ID, selectedRun, (page-1)*size, size)
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: fmt.Sprintf("list insight snapshots: %v", err), cause: err}
	}
	return &insightHistoryOutput{Body: insightHistoryResponse{
		Runs: runs, RunAt: selectedRun, Items: items, Total: total, Page: page, Size: size,
	}}, nil
}

// --- POST /api/tasks/sync ---

// createSyncTaskRequest contains only fields relevant to sync tasks.
type createSyncTaskRequest struct {
	TaskType           string   `json:"task_type,omitempty" enum:"sync" doc:"Task type; the URL path is authoritative, this field is accepted but ignored"`
	Name               string   `json:"name" doc:"Task name, up to 64 Unicode characters."`
	SourceFS           string   `json:"source_fs" doc:"Source filesystem (remote:path; a remote with params.dm_path_display accepts the alias form and is rewritten to params.dm_path_actual before validation)"`
	DestinationFS      string   `json:"destination_fs" doc:"Destination filesystem (remote:path; a remote with params.dm_path_display accepts the alias form)"`
	BWLimit            string   `json:"bw_limit,omitempty" doc:"Validated bandwidth limit per shard job (e.g. '10M', '1G'); empty, '0' or 'off' means unlimited"`
	Transfers          int      `json:"transfers,omitempty" default:"4" doc:"Number of parallel file transfers (1-64)"`
	Checkers           int      `json:"checkers,omitempty" doc:"Number of parallel checksum checkers (1-256); omitted or 0 = transfers x checkers_ratio"`
	MultiThreadStreams int      `json:"multi_thread_streams,omitempty" doc:"Multi-thread streams for individual files"`
	ConflictPolicy     string   `json:"conflict_policy,omitempty" default:"overwrite" enum:"overwrite,newest,skip,checksum" doc:"How to handle existing files"`
	DryRun             bool     `json:"dry_run,omitempty" doc:"Simulate the transfer without writing data (rclone --dry-run)"`
	FeishuNotify       bool     `json:"feishu_notify,omitempty" doc:"Send the task creator a Feishu message when the task starts running and when it finishes"`
	IsPublic           bool     `json:"is_public,omitempty" doc:"Make this sync task visible to all authenticated users; defaults to false"`
	Links              bool     `json:"links,omitempty" doc:"Copy symlinks as links (rclone --links); only for same-region filesystem sync"`
	SourcePathType     string   `json:"source_path_type,omitempty" deprecated:"true" doc:"Deprecated and ignored: it was never persisted and the scan detects single-file sources itself. Accepted only so older importers keep working; remove it from requests."`
	FilterType         string   `json:"filter_type,omitempty" default:"all" enum:"all,file_list,dir_list" doc:"Filter mode: all, file_list, or dir_list"`
	FilterPaths        []string `json:"filter_paths,omitempty" doc:"List of paths/patterns when using file_list or dir_list"`
	DirsPerShard       int      `json:"dirs_per_shard,omitempty" doc:"Batch size for dir_list sharding"`
	FilesPerShard      int      `json:"files_per_shard,omitempty" doc:"Batch size for file_list sharding"`
	CapacitySharding   bool     `json:"capacity_sharding,omitempty" doc:"Opt this sync file_list task into capacity-aware sharding: the server samples the list and picks files_per_shard so each shard carries about the configured target bytes. Rejected with 400 when combined with files_per_shard, dir_list, list_first_copy or diff_precheck. Requires the global smart_sharding switch."`
	Schedule           string   `json:"schedule,omitempty" doc:"5-field cron expression (minute hour day-of-month month day-of-week) evaluated in Asia/Shanghai time. Mutually exclusive with delay_hours. Rejected with 400 when malformed or unable to fire, and when combined with manifest_mode, list_first_copy or diff_precheck."`
	DelayHours         int      `json:"delay_hours,omitempty" doc:"Defer task start by this many hours (max 168, mutually exclusive with schedule)"`
	MinAgeDays         int      `json:"min_age_days,omitempty" doc:"Only copy files whose mtime is at least N days old"`
	MinAgeDate         string   `json:"min_age_date,omitempty" doc:"Only copy files modified before this date (RFC3339)"`
	Priority           *int     `json:"priority,omitempty" doc:"Scheduling priority (higher = earlier dispatch); omit for the sync default of 0."`
	// default:"1" documents the default in the generated OpenAPI spec. huma also
	// applies it during decoding, including when the client sends an explicit 0 —
	// measured, not assumed. That is harmless here because create treats 0 and
	// omitted identically, but do not rely on this tag to tell them apart.
	MaxShardsPerWorker int      `json:"max_shards_per_worker,omitempty" default:"1" doc:"Per-Worker shard cap. Omit or send 0 to use the server default (1). Values above your role's limit are rejected with 400; admins may set up to 100000."`
	PinnedWorkers      []string `json:"pinned_workers,omitempty" doc:"Restrict shards to these worker IDs" example:"[]"`
	ManifestMode       bool     `json:"manifest_mode,omitempty" doc:"Paths supplied via follow-up paths-file upload"`
	ListFirstCopy      bool     `json:"list_first_copy,omitempty" doc:"List source first, then produce file shards"`
	DiffPrecheck       bool     `json:"diff_precheck,omitempty" doc:"Diff before copy (requires conflict_policy=skip)"`
	ManifestStorageFS  string   `json:"manifest_storage_fs,omitempty" doc:"Storage location for manifest artifacts (legacy)"`
}

type createSyncTaskInput struct {
	Body createSyncTaskRequest
}

func (s *Server) humaCreateSyncTask(ctx context.Context, in *createSyncTaskInput) (*taskEventOutput, error) {
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	// Convert to internal createTaskRequest format
	req := createTaskRequest{
		Name:               in.Body.Name,
		TaskType:           "sync",
		SourceFS:           in.Body.SourceFS,
		DestinationFS:      in.Body.DestinationFS,
		BWLimit:            in.Body.BWLimit,
		Transfers:          in.Body.Transfers,
		Checkers:           in.Body.Checkers,
		MultiThreadStreams: in.Body.MultiThreadStreams,
		ConflictPolicy:     in.Body.ConflictPolicy,
		DryRun:             in.Body.DryRun,
		FeishuNotify:       in.Body.FeishuNotify,
		IsPublic:           in.Body.IsPublic,
		Links:              in.Body.Links,
		FilterType:         in.Body.FilterType,
		FilterPaths:        in.Body.FilterPaths,
		DirsPerShard:       in.Body.DirsPerShard,
		FilesPerShard:      in.Body.FilesPerShard,
		CapacitySharding:   in.Body.CapacitySharding,
		Schedule:           in.Body.Schedule,
		DelayHours:         in.Body.DelayHours,
		MinAgeDays:         in.Body.MinAgeDays,
		MinAgeDate:         in.Body.MinAgeDate,
		Priority:           in.Body.Priority,
		MaxShardsPerWorker: in.Body.MaxShardsPerWorker,
		PinnedWorkers:      in.Body.PinnedWorkers,
		ManifestMode:       in.Body.ManifestMode,
		ListFirstCopy:      in.Body.ListFirstCopy,
		DiffPrecheck:       in.Body.DiffPrecheck,
		ManifestStorageFS:  in.Body.ManifestStorageFS,
	}
	task, aerr := s.buildAndCreateTask(ctx, user, req)
	if aerr != nil {
		return nil, aerr
	}
	if task.IsPublic {
		s.publishTaskUpdated(task)
	}
	return &taskEventOutput{Body: s.stripFilterPaths(task)}, nil
}

// --- POST /api/tasks/landing ---

// createLandingTaskRequest is for landing tasks (filesystem or S3 → S3).
type createLandingTaskRequest struct {
	TaskType           string   `json:"task_type,omitempty" enum:"landing" doc:"Task type; the URL path is authoritative, this field is accepted but ignored"`
	Name               string   `json:"name" doc:"Task name, up to 64 Unicode characters."`
	SourceFS           string   `json:"source_fs" doc:"Source filesystem (local/S3 remote; may use the remote's params.dm_path_display form)"`
	DestinationFS      string   `json:"destination_fs,omitempty" doc:"Destination filesystem (s3 remote required). Omit or leave empty to use the source region's default landing target: <remote>:<bucket>/<region>/<task_id>"`
	BWLimit            string   `json:"bw_limit,omitempty" doc:"Validated bandwidth limit per shard job (e.g. '10M', '1G'); empty, '0' or 'off' means unlimited"`
	Transfers          int      `json:"transfers,omitempty" default:"4" doc:"Parallel transfers (1-64)"`
	Checkers           int      `json:"checkers,omitempty" doc:"Parallel checkers (1-256); omitted or 0 = transfers x checkers_ratio"`
	MultiThreadStreams int      `json:"multi_thread_streams,omitempty" doc:"Multi-thread streams"`
	ConflictPolicy     string   `json:"conflict_policy,omitempty" default:"overwrite" enum:"overwrite,newest,skip,checksum" doc:"Conflict resolution"`
	DryRun             bool     `json:"dry_run,omitempty" doc:"Simulate the transfer without writing data (rclone --dry-run)"`
	FeishuNotify       bool     `json:"feishu_notify,omitempty" doc:"Send the task creator a Feishu message when the task starts running and when it finishes"`
	IsPublic           bool     `json:"is_public,omitempty" doc:"Make this landing task visible to all authenticated users; defaults to false"`
	Links              bool     `json:"links,omitempty" doc:"Copy symlinks as links (rclone --links); only for same-region filesystem sync"`
	SourcePathType     string   `json:"source_path_type,omitempty" deprecated:"true" doc:"Deprecated and ignored: it was never persisted and the scan detects single-file sources itself. Accepted only so older importers keep working; remove it from requests."`
	FilterType         string   `json:"filter_type,omitempty" default:"all" enum:"all,file_list,dir_list" doc:"Filter mode"`
	FilterPaths        []string `json:"filter_paths,omitempty" doc:"Paths/patterns for filtering"`
	DirsPerShard       int      `json:"dirs_per_shard,omitempty" doc:"Dirs per shard"`
	FilesPerShard      int      `json:"files_per_shard,omitempty" doc:"Files per shard"`
	Schedule           string   `json:"schedule,omitempty" doc:"5-field cron expression (minute hour day-of-month month day-of-week) evaluated in Asia/Shanghai time. Mutually exclusive with delay_hours. Rejected with 400 when malformed, unable to fire, or combined with manifest_mode/list_first_copy/diff_precheck."`
	DelayHours         int      `json:"delay_hours,omitempty" doc:"Delay start (hours, max 168)"`
	MinAgeDays         int      `json:"min_age_days,omitempty" doc:"Min file age (days)"`
	MinAgeDate         string   `json:"min_age_date,omitempty" doc:"Min file modification date"`
	Priority           *int     `json:"priority,omitempty" doc:"Scheduling priority; omit for the landing default of -1 (low), so bulk landing work does not starve sync tasks. An explicit value, including 0, is honoured."`
	MaxShardsPerWorker int      `json:"max_shards_per_worker,omitempty" default:"1" doc:"Per-Worker shard cap. Omit or send 0 to use the server default (1)."`
	PinnedWorkers      []string `json:"pinned_workers,omitempty" doc:"Worker ID restrictions" example:"[]"`
	ManifestMode       bool     `json:"manifest_mode,omitempty" doc:"Upload paths separately"`
	ListFirstCopy      bool     `json:"list_first_copy,omitempty" doc:"List-then-copy mode"`
	DiffPrecheck       bool     `json:"diff_precheck,omitempty" doc:"Diff before copy"`
	ManifestStorageFS  string   `json:"manifest_storage_fs,omitempty" doc:"Manifest storage (legacy)"`
}

type createLandingTaskInput struct {
	Body createLandingTaskRequest
}

func (s *Server) humaCreateLandingTask(ctx context.Context, in *createLandingTaskInput) (*taskEventOutput, error) {
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	req := createTaskRequest{
		Name:               in.Body.Name,
		TaskType:           "landing",
		SourceFS:           in.Body.SourceFS,
		DestinationFS:      in.Body.DestinationFS,
		BWLimit:            in.Body.BWLimit,
		Transfers:          in.Body.Transfers,
		Checkers:           in.Body.Checkers,
		MultiThreadStreams: in.Body.MultiThreadStreams,
		ConflictPolicy:     in.Body.ConflictPolicy,
		DryRun:             in.Body.DryRun,
		FeishuNotify:       in.Body.FeishuNotify,
		IsPublic:           in.Body.IsPublic,
		Links:              in.Body.Links,
		FilterType:         in.Body.FilterType,
		FilterPaths:        in.Body.FilterPaths,
		DirsPerShard:       in.Body.DirsPerShard,
		FilesPerShard:      in.Body.FilesPerShard,
		Schedule:           in.Body.Schedule,
		DelayHours:         in.Body.DelayHours,
		MinAgeDays:         in.Body.MinAgeDays,
		MinAgeDate:         in.Body.MinAgeDate,
		Priority:           in.Body.Priority,
		MaxShardsPerWorker: in.Body.MaxShardsPerWorker,
		PinnedWorkers:      in.Body.PinnedWorkers,
		ManifestMode:       in.Body.ManifestMode,
		ListFirstCopy:      in.Body.ListFirstCopy,
		DiffPrecheck:       in.Body.DiffPrecheck,
		ManifestStorageFS:  in.Body.ManifestStorageFS,
	}
	task, aerr := s.buildAndCreateTask(ctx, user, req)
	if aerr != nil {
		return nil, aerr
	}
	if task.IsPublic {
		s.publishTaskUpdated(task)
	}
	return &taskEventOutput{Body: s.stripFilterPaths(task)}, nil
}

// --- POST /api/tasks/warmup ---

// createWarmupTaskRequest is for warmup tasks (S3 → local).
type createWarmupTaskRequest struct {
	TaskType           string   `json:"task_type,omitempty" enum:"warmup" doc:"Task type; the URL path is authoritative, this field is accepted but ignored"`
	Name               string   `json:"name" doc:"Task name, up to 64 Unicode characters."`
	SourceFS           string   `json:"source_fs" doc:"Source filesystem (s3 remote required; may use the remote's params.dm_path_display form)"`
	DestinationFS      string   `json:"destination_fs" doc:"Destination filesystem (local remote required; may use the remote's params.dm_path_display form)"`
	BWLimit            string   `json:"bw_limit,omitempty" doc:"Validated bandwidth limit per shard job (e.g. '10M', '1G'); empty, '0' or 'off' means unlimited"`
	Transfers          int      `json:"transfers,omitempty" default:"4" doc:"Parallel transfers (1-64)"`
	Checkers           int      `json:"checkers,omitempty" doc:"Parallel checkers (1-256); omitted or 0 = transfers x checkers_ratio"`
	MultiThreadStreams int      `json:"multi_thread_streams,omitempty" doc:"Multi-thread streams"`
	ConflictPolicy     string   `json:"conflict_policy,omitempty" default:"overwrite" enum:"overwrite,newest,skip,checksum" doc:"Conflict resolution"`
	DryRun             bool     `json:"dry_run,omitempty" doc:"Simulate the transfer without writing data (rclone --dry-run)"`
	FeishuNotify       bool     `json:"feishu_notify,omitempty" doc:"Send the task creator a Feishu message when the task starts running and when it finishes"`
	Links              bool     `json:"links,omitempty" doc:"Copy symlinks as links (rclone --links); only for same-region filesystem sync"`
	SourcePathType     string   `json:"source_path_type,omitempty" deprecated:"true" doc:"Deprecated and ignored: it was never persisted and the scan detects single-file sources itself. Accepted only so older importers keep working; remove it from requests."`
	FilterType         string   `json:"filter_type,omitempty" default:"all" enum:"all,file_list,dir_list" doc:"Filter mode"`
	FilterPaths        []string `json:"filter_paths,omitempty" doc:"Paths/patterns for filtering"`
	DirsPerShard       int      `json:"dirs_per_shard,omitempty" doc:"Dirs per shard"`
	FilesPerShard      int      `json:"files_per_shard,omitempty" doc:"Files per shard"`
	Schedule           string   `json:"schedule,omitempty" doc:"5-field cron expression (minute hour day-of-month month day-of-week) evaluated in Asia/Shanghai time. Mutually exclusive with delay_hours. Rejected with 400 when malformed, unable to fire, or combined with manifest_mode/list_first_copy/diff_precheck."`
	DelayHours         int      `json:"delay_hours,omitempty" doc:"Delay start (hours, max 168)"`
	MinAgeDays         int      `json:"min_age_days,omitempty" doc:"Min file age (days)"`
	MinAgeDate         string   `json:"min_age_date,omitempty" doc:"Min file modification date"`
	Priority           *int     `json:"priority,omitempty" doc:"Scheduling priority; omit for the warmup default of -1 (low), so bulk warmup work does not starve sync tasks. An explicit value, including 0, is honoured."`
	MaxShardsPerWorker int      `json:"max_shards_per_worker,omitempty" default:"1" doc:"Per-Worker shard cap. Omit or send 0 to use the server default (1)."`
	PinnedWorkers      []string `json:"pinned_workers,omitempty" doc:"Worker ID restrictions" example:"[]"`
	ManifestMode       bool     `json:"manifest_mode,omitempty" doc:"Upload paths separately"`
	ListFirstCopy      bool     `json:"list_first_copy,omitempty" doc:"List-then-copy mode"`
	DiffPrecheck       bool     `json:"diff_precheck,omitempty" doc:"Diff before copy"`
	ManifestStorageFS  string   `json:"manifest_storage_fs,omitempty" doc:"Manifest storage (legacy)"`
}

type createWarmupTaskInput struct {
	Body createWarmupTaskRequest
}

func (s *Server) humaCreateWarmupTask(ctx context.Context, in *createWarmupTaskInput) (*taskEventOutput, error) {
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	req := createTaskRequest{
		Name:               in.Body.Name,
		TaskType:           "warmup",
		SourceFS:           in.Body.SourceFS,
		DestinationFS:      in.Body.DestinationFS,
		BWLimit:            in.Body.BWLimit,
		Transfers:          in.Body.Transfers,
		Checkers:           in.Body.Checkers,
		MultiThreadStreams: in.Body.MultiThreadStreams,
		ConflictPolicy:     in.Body.ConflictPolicy,
		DryRun:             in.Body.DryRun,
		FeishuNotify:       in.Body.FeishuNotify,
		Links:              in.Body.Links,
		FilterType:         in.Body.FilterType,
		FilterPaths:        in.Body.FilterPaths,
		DirsPerShard:       in.Body.DirsPerShard,
		FilesPerShard:      in.Body.FilesPerShard,
		Schedule:           in.Body.Schedule,
		DelayHours:         in.Body.DelayHours,
		MinAgeDays:         in.Body.MinAgeDays,
		MinAgeDate:         in.Body.MinAgeDate,
		Priority:           in.Body.Priority,
		MaxShardsPerWorker: in.Body.MaxShardsPerWorker,
		PinnedWorkers:      in.Body.PinnedWorkers,
		ManifestMode:       in.Body.ManifestMode,
		ListFirstCopy:      in.Body.ListFirstCopy,
		DiffPrecheck:       in.Body.DiffPrecheck,
		ManifestStorageFS:  in.Body.ManifestStorageFS,
	}
	task, aerr := s.buildAndCreateTask(ctx, user, req)
	if aerr != nil {
		return nil, aerr
	}
	return &taskEventOutput{Body: s.stripFilterPaths(task)}, nil
}

// --- POST /api/tasks/insight ---

// createInsightTaskRequest is for insight tasks (source-only analysis, no destination).
type createInsightTaskRequest struct {
	TaskType           string   `json:"task_type,omitempty" enum:"insight" doc:"Task type; the URL path is authoritative, this field is accepted but ignored"`
	Name               string   `json:"name" doc:"Task name, up to 64 Unicode characters."`
	SourceFS           string   `json:"source_fs" doc:"Source filesystem to analyze (remote:path; may use the remote's params.dm_path_display form)"`
	BWLimit            string   `json:"bw_limit,omitempty" doc:"DEPRECATED for capacity insight: a scan lists directories and samples size, it moves no file bytes, so a bandwidth cap has nothing to throttle. Accepted and validated for compatibility; no effect."`
	Transfers          int      `json:"transfers,omitempty" default:"4" doc:"DEPRECATED for capacity insight: no file transfer runs, so transfer parallelism is unused. Accepted for compatibility; no effect."`
	Checkers           int      `json:"checkers,omitempty" doc:"DEPRECATED for capacity insight: no file transfer runs, so checkers are unused. Accepted for compatibility; no effect."`
	FilterType         string   `json:"filter_type,omitempty" default:"all" enum:"all,file_list,dir_list" doc:"Filter mode"`
	FilterPaths        []string `json:"filter_paths,omitempty" doc:"Paths/patterns for filtering"`
	DirsPerShard       int      `json:"dirs_per_shard,omitempty" doc:"Dirs per shard (insight always uses 1)"`
	Schedule           string   `json:"schedule,omitempty" doc:"5-field cron expression (minute hour day-of-month month day-of-week) evaluated in Asia/Shanghai time, for recurring analysis. Mutually exclusive with delay_hours. Rejected with 400 when malformed, unable to fire, or combined with manifest_mode."`
	DelayHours         int      `json:"delay_hours,omitempty" doc:"Delay start (hours, max 168)"`
	Priority           *int     `json:"priority,omitempty" doc:"Scheduling priority; omit for the insight default of 0."`
	MaxShardsPerWorker int      `json:"max_shards_per_worker,omitempty" default:"1" doc:"Per-Worker shard cap. Omit or send 0 to use the server default (1)."`
	PinnedWorkers      []string `json:"pinned_workers,omitempty" doc:"Worker ID restrictions" example:"[]"`
	ManifestMode       bool     `json:"manifest_mode,omitempty" doc:"DEPRECATED for capacity insight: a candidate path list only means something for an export/diff manifest (POST /api/insight/manifests). Accepted for compatibility."`
	ManifestStorageFS  string   `json:"manifest_storage_fs,omitempty" doc:"DEPRECATED for capacity insight, and legacy everywhere: artifacts are stored below the Worker directory now, so this is not a location. Accepted for compatibility."`
	FeishuNotify       bool     `json:"feishu_notify,omitempty" doc:"Send the task creator a Feishu message when the task starts running and when it finishes"`
	// Links is accepted only so setting it on an insight task is rejected
	// explicitly instead of being silently dropped by the JSON decoder.
	Links bool `json:"links,omitempty" doc:"DEPRECATED for capacity insight: hard links are a copy option and a capacity task copies nothing. Rejected explicitly rather than silently ignored."`
}

type createInsightTaskInput struct {
	Body createInsightTaskRequest
}

func (s *Server) humaCreateInsightTask(ctx context.Context, in *createInsightTaskInput) (*taskEventOutput, error) {
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	req := createTaskRequest{
		Name:               in.Body.Name,
		TaskType:           "insight",
		SourceFS:           in.Body.SourceFS,
		BWLimit:            in.Body.BWLimit,
		Transfers:          in.Body.Transfers,
		Checkers:           in.Body.Checkers,
		FilterType:         in.Body.FilterType,
		FilterPaths:        in.Body.FilterPaths,
		DirsPerShard:       in.Body.DirsPerShard,
		Links:              in.Body.Links,
		Schedule:           in.Body.Schedule,
		DelayHours:         in.Body.DelayHours,
		Priority:           in.Body.Priority,
		MaxShardsPerWorker: in.Body.MaxShardsPerWorker,
		PinnedWorkers:      in.Body.PinnedWorkers,
		ManifestMode:       in.Body.ManifestMode,
		ManifestStorageFS:  in.Body.ManifestStorageFS,
		FeishuNotify:       in.Body.FeishuNotify,
	}
	task, aerr := s.buildAndCreateTask(ctx, user, req)
	if aerr != nil {
		return nil, aerr
	}
	return &taskEventOutput{Body: s.stripFilterPaths(task)}, nil
}

// --- Shared output type ---

type taskEventOutput struct {
	Body taskEventView
}

// buildAndCreateTask validates a create request, persists the task, and kicks
// off any manifest/list-first/diff-precheck background work. It mirrors the
// former handleCreateTask body, returning *apiError instead of writing to w.
func (s *Server) buildAndCreateTask(ctx context.Context, user *auth.User, req createTaskRequest) (*model.Task, *apiError) {
	taskType := model.TaskType(req.TaskType)
	if taskType == "" {
		taskType = model.TaskTypeSync
	}
	if taskType != model.TaskTypeSync && taskType != model.TaskTypeLanding && !user.IsAdmin {
		return nil, &apiError{status: http.StatusForbidden, Message: "only admins can create warmup and insight tasks"}
	}
	if req.IsPublic && taskType != model.TaskTypeSync && taskType != model.TaskTypeLanding {
		return nil, badRequest("only sync and landing tasks can be created as public")
	}
	// 数据洞察只统计源端，没有目标端；其余类型都要求源/目标两端。
	if req.Name == "" || req.SourceFS == "" {
		return nil, badRequest("name and source_fs are required")
	}
	if err := model.ValidateTaskNameLength(req.Name); err != nil {
		return nil, badRequest(err.Error())
	}
	taskID := ""
	if taskType == model.TaskTypeLanding && req.DestinationFS == "" {
		// The default landing target path embeds the task ID, so allocate it
		// before resolving that path and reuse it for the persisted Task.ID.
		taskID = newID("task")
	}
	if taskType != model.TaskTypeInsight && taskType != model.TaskTypeLanding && req.DestinationFS == "" {
		return nil, badRequest("destination_fs is required")
	}
	// 路径别名入口替换（文档 D1/D2/D4）：在一切校验之前把 alias 形态换成真实
	// 形态，未命中/未配置的路径原样透传。随后的访问控制与挂载点校验都作用在
	// 替换后的真实形态上，local 远端的非法路径由既有挂载点规则 400 拒绝。
	req.SourceFS = s.aliasFSIn(req.SourceFS)
	req.DestinationFS = s.aliasFSIn(req.DestinationFS)
	// FilterPaths 内命中源远端 alias 前缀的绝对行先转真实形态，再由
	// normalizeInlineFilterPaths 以真实源根相对化。
	req.FilterPaths = s.aliasFilterPathsIn(req.SourceFS, req.FilterPaths)
	// 源/目标路径必须同时满足远端访问控制与挂载点约束：前者决定「能否使用该
	// 远端」，后者决定「能否访问该路径」，二者缺一都会让持有远端权限的调用方
	// 读写挂载点之外的数据。
	if aerr := s.validateRemoteFS(user, req.SourceFS); aerr != nil {
		return nil, aerr
	}
	destinationFromDefault := false
	if taskType == model.TaskTypeLanding && req.DestinationFS == "" {
		// Creation resolves from a fresh snapshot; it is a one-shot read, not a
		// per-row view lookup, so the per-request view catalog is not needed here.
		resolved, aerr := s.resolveLandingDefaultDestinationInCatalog(s.newRemoteCatalog(), req.SourceFS, taskID)
		if aerr != nil {
			return nil, aerr
		}
		req.DestinationFS = resolved
		destinationFromDefault = true
	}
	if req.DestinationFS != "" {
		if destinationFromDefault {
			// 区域默认归档目标端是管理员配置的归档目的地（通常 allowed_users 仅
			// 允许管理员直接使用），创建者并未选择远端。省略 destination_fs 的
			// 创建资格由 IAM dataflux_landing:Create 决定，这里只检查解析出的归档
			// 路径仍满足挂载点约束，不要求创建者在归档远端的 allowed_users 中。
			// 显式填写 destination_fs 时仍走完整的远端访问校验。
			// 该例外仅限创建；显式重跑（POST /api/tasks/{id}/scan）仍执行完整的
			// validateRemoteFS（见 humaScanTask）。分片重试与定时触发不复查目标
			// 远端白名单，这是有意的取舍（见 handleRetryShard / triggerScheduledTasks）。
			if err := s.validateFSMountPoint(req.DestinationFS); err != nil {
				return nil, badRequest(err.Error())
			}
		} else if aerr := s.validateRemoteFS(user, req.DestinationFS); aerr != nil {
			return nil, aerr
		}
	}
	// 源端选「远端根目录 + 筛选 all」等于把整个集群/整桶拷走，几乎总是误操作。
	// 对搬运数据的 sync / landing / warmup 三类生效（insight 只统计不搬运）。
	// 只拦源端；目的端由用户自行决定。上面的 aliasFSIn 已完成入口替换，
	// 因此这里拿到的是真实形态。
	syncFilterType := model.FilterType(req.FilterType)
	if syncFilterType == "" {
		syncFilterType = model.FilterAll
	}
	if err := s.validateSyncSourceScope(req.TaskType, syncFilterType, req.SourceFS); err != nil {
		return nil, badRequest(err.Error())
	}
	// Resolves the default and enforces the caller's role limit. Replaces the
	// plain range check that used to live here, so a value cannot be rejected
	// twice with two different messages.
	shardLimit, limErr := s.resolveCreateMaxShardsPerWorker(user, req.MaxShardsPerWorker)
	if limErr != nil {
		return nil, badRequest(limErr.Error())
	}
	if err := rcloneclient.ValidateBandwidthLimit(req.BWLimit); err != nil {
		return nil, badRequest(fmt.Sprintf("invalid bw_limit: %v", err))
	}
	if err := s.validatePinnedWorkers(req.PinnedWorkers); err != nil {
		return nil, &apiError{status: http.StatusConflict, Message: err.Error()}
	}
	if want, fixed := taskRemoteTypes[taskType]; fixed {
		if want.src == "" {
			// Any backend type is allowed, but the source must still name a
			// configured remote (region resolution and access checks need it).
			if _, ok := s.remoteTypeForFS(req.SourceFS); !ok {
				return nil, badRequest(fmt.Sprintf("%s task requires source_fs to reference a configured remote", taskType))
			}
		} else {
			if srcType, ok := s.remoteTypeForFS(req.SourceFS); !ok || srcType != want.src {
				return nil, badRequest(fmt.Sprintf("%s task requires source_fs to reference a %s remote", taskType, want.src))
			}
		}
		if dstType, ok := s.remoteTypeForFS(req.DestinationFS); !ok || dstType != want.dst {
			return nil, badRequest(fmt.Sprintf("%s task requires destination_fs to reference a %s remote", taskType, want.dst))
		}
	}
	ft := model.FilterType(req.FilterType)
	if ft == "" {
		ft = model.FilterAll
	}
	if req.CapacitySharding {
		if taskType != model.TaskTypeSync {
			return nil, badRequest("capacity_sharding requires a sync task")
		}
		if ft != model.FilterFileList {
			return nil, badRequest("capacity_sharding requires filter_type=file_list")
		}
		if req.FilesPerShard > 0 {
			return nil, badRequest("capacity_sharding and files_per_shard are mutually exclusive")
		}
		if req.ListFirstCopy || req.DiffPrecheck {
			return nil, badRequest("capacity_sharding is not supported with list_first_copy or diff_precheck")
		}
	}
	if req.ManifestMode && !req.ListFirstCopy && ((taskType != model.TaskTypeSync && taskType != model.TaskTypeLanding) || ft == model.FilterAll) {
		return nil, badRequest("manifest_mode requires a sync or landing task with file_list or dir_list filtering")
	}
	if req.ManifestMode && len(req.FilterPaths) > 0 {
		return nil, badRequest("manifest_mode cannot include filter_paths; upload or provide the manifest through the paths-file endpoint")
	}
	if !req.ManifestMode {
		normalized, err := normalizeInlineFilterPaths(req.FilterPaths, s.sourceFilterRoot(req.SourceFS), req.SourceFS)
		if err != nil {
			return nil, badRequest(err.Error())
		}
		if ft == model.FilterFileList && len(normalized) == 0 {
			return nil, badRequest("filter_type=file_list requires at least one filter_paths entry under the source directory")
		}
		if ft == model.FilterAll && len(normalized) > 0 {
			return nil, badRequest("filter_type=all cannot include filter_paths; use file_list or dir_list to select specific paths")
		}
		req.FilterPaths = normalized
	}
	if req.ListFirstCopy && taskType != model.TaskTypeSync {
		return nil, badRequest("list_first_copy requires a sync task")
	}
	cp := model.ConflictPolicy(req.ConflictPolicy)
	switch cp {
	case model.ConflictNewest, model.ConflictSkip, model.ConflictChecksum:
	default:
		cp = model.ConflictOverwrite
	}
	if req.DiffPrecheck && cp != model.ConflictSkip {
		return nil, badRequest("diff_precheck requires conflict_policy=skip")
	}
	if req.DiffPrecheck && taskType != model.TaskTypeSync {
		return nil, badRequest("diff_precheck requires a sync task")
	}
	if req.Transfers < 0 || req.Transfers > 64 {
		return nil, badRequest("transfers must be between 1 and 64")
	}
	if req.Checkers < 0 || req.Checkers > 256 {
		return nil, badRequest("checkers must be between 1 and 256")
	}
	if req.DiffPrecheck && ft != model.FilterAll && ft != model.FilterFileList && ft != model.FilterDirList {
		return nil, badRequest(fmt.Sprintf("unsupported diff_precheck filter_type %q", ft))
	}
	// Validate mutual exclusion before building: schedule and delay_hours cannot coexist.
	if req.Schedule != "" && req.DelayHours > 0 {
		return nil, badRequest("schedule and delay_hours are mutually exclusive")
	}
	if req.DelayHours > 168 {
		return nil, badRequest("delay_hours cannot exceed 168 (7 days)")
	}
	// Cron expressions are validated up front: a malformed value used to be
	// stored, and the task then silently never ran because cronMatches could
	// not match it. Rejecting here keeps "stored but inert" out of the data.
	if req.Schedule != "" {
		if err := validateCron(req.Schedule); err != nil {
			return nil, badRequest(fmt.Sprintf("invalid schedule %q: %v", req.Schedule, err))
		}
		// Manifest-driven tasks cannot be re-run by cron: their shards are
		// produced by a listing pass, and doScan refuses them, so a trigger
		// would leave the task stuck in running. They are re-run by resetting
		// existing shards instead, which is a manual action.
		if req.ManifestMode || req.ListFirstCopy || req.DiffPrecheck {
			return nil, badRequest("schedule is not supported for manifest_mode, list_first_copy or diff_precheck tasks; re-run them manually with POST /api/tasks/{id}/scan")
		}
	}
	now := time.Now()
	status := model.TaskStatusPending
	if req.ManifestMode || req.ListFirstCopy || req.DiffPrecheck {
		status = model.TaskStatusImporting
	}
	manifestFilterType := ft
	if req.ListFirstCopy || req.DiffPrecheck {
		// Every generated shard is a file list, even when the user selected
		// directories. Preserve the original selection in ListFirstType.
		manifestFilterType = model.FilterFileList
	}
	// An uploaded file_list is marked KnownFiles and copied with
	// --files-from-raw. That mode cannot express --min-age and cannot select
	// --links virtual entries; letting the task start would silently fall back
	// to IncludeRule on the Worker and bring the 2N-rule incident back.
	// Only the uploaded-manifest form is affected; inline paste keeps IncludeRule
	// and may still combine file_list with min_age/links.
	if req.ManifestMode && manifestFilterType == model.FilterFileList && !req.ListFirstCopy && !req.DiffPrecheck {
		if req.Links {
			return nil, badRequest("file_list does not support links; use all or dir_list")
		}
		if req.MinAgeDays > 0 || req.MinAgeDate != "" {
			return nil, badRequest("file_list does not support min_age; use all or dir_list")
		}
	}
	if taskID == "" {
		taskID = newID("task")
	}
	// Resolve the dispatch priority once, here, so every create path shares the
	// same rule: landing and warmup are bulk background work and default below
	// sync. An explicit value, including 0, wins over the type default.
	priority := model.DefaultTaskPriority(taskType)
	if req.Priority != nil {
		priority = *req.Priority
	}
	task := &model.Task{
		ID:                 taskID,
		Owner:              user.OwnershipID(),
		OwnerDisplayName:   user.DisplayName,
		Name:               req.Name,
		TaskType:           taskType,
		SourceFS:           req.SourceFS,
		DestinationFS:      req.DestinationFS,
		BWLimit:            req.BWLimit,
		Transfers:          req.Transfers,
		Checkers:           req.Checkers,
		MultiThreadStreams: req.MultiThreadStreams,
		ConflictPolicy:     cp,
		DryRun:             req.DryRun,
		IsPublic:           req.IsPublic,
		FeishuNotify:       req.FeishuNotify,
		OwnerEmail:         user.ContactEmail(),
		OwnerUsername:      normalizePoolUsername(user.Username),
		Links:              req.Links,
		FilterType:         manifestFilterType,
		FilterPaths:        req.FilterPaths,
		DirsPerShard:       req.DirsPerShard,
		FilesPerShard:      req.FilesPerShard,
		CapacitySharding:   req.CapacitySharding,
		Schedule:           req.Schedule,
		MinAgeDays:         req.MinAgeDays,
		Priority:           priority,
		MaxShardsPerWorker: shardLimit,
		PinnedWorkers:      req.PinnedWorkers,
		ManifestMode:       req.ManifestMode || req.ListFirstCopy || req.DiffPrecheck,
		ListFirstCopy:      req.ListFirstCopy,
		ListFirstType:      ft,
		DiffPrecheck:       req.DiffPrecheck,
		ManifestStorageFS:  strings.TrimSpace(req.ManifestStorageFS),
		Status:             status,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	if req.MinAgeDate != "" {
		if t, err := parseDate(req.MinAgeDate); err == nil {
			task.MinAgeDate = &t
		}
	}
	if req.DelayHours > 0 {
		scheduledStart := now.Add(time.Duration(req.DelayHours) * time.Hour)
		task.ScheduledStartAt = &scheduledStart
	}
	if task.Schedule != "" {
		// validateCron has already rejected anything that cannot fire, so this
		// always succeeds and next_run_at is never left nil for a scheduled task.
		if next, ok := cronNext(task.Schedule, now); ok {
			task.NextRunAt = &next
		}
	}
	// --links only makes sense for same-region filesystem→filesystem (direct_local).
	// Cross-region or non-filesystem tasks would either produce .rclonelink text
	// files or silently follow links, neither matching user expectations.
	if task.Links && s.Scheduler != nil && !s.Scheduler.IsDirectLocal(task) {
		return nil, badRequest("links 仅支持同 region 文件系统之间的同步任务")
	}
	// Fail fast on an infeasible transfer: two filesystem remotes in different
	// regions with no SFTP on either side have no network bridge, so no worker
	// can ever execute the shards. Insight has only a source, so skip it.
	if task.TaskType != model.TaskTypeInsight && s.Scheduler != nil && !s.Scheduler.TaskHasFeasibleTransferPlan(task) {
		return nil, badRequest("源端与目标端之间没有可用的传输通路：跨区域的两个文件系统远端至少需有一端开启 SFTP，否则无法传输")
	}
	// A pin can only restrict placement. If no pinned Worker can run any plan,
	// the task would sit in "waiting for a worker in <region>" forever; a
	// same-region filesystem pair no longer has a remote fallback that a Worker
	// in another region could execute.
	if s.Scheduler != nil && !s.Scheduler.TaskPinnableToTransferPlans(task) {
		if regions := s.Scheduler.TransferPlanRegions(task); len(regions) > 0 {
			return nil, badRequest(fmt.Sprintf(
				"固定的工作节点都不在传输方案要求的区域（需要 %s 的工作节点），任务无法被调度；请选择该 region 的工作节点或取消固定",
				strings.Join(regions, " 或 ")))
		}
		return nil, badRequest("固定的工作节点都不在传输方案要求的区域，任务无法被调度；请选择该 region 的工作节点或取消固定")
	}
	if err := s.Store.CreateTask(task); err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: err.Error(), cause: err}
	}
	if task.DiffPrecheck && !req.ManifestMode {
		if err := s.queueDiffPrecheck(ctx, task, false); err != nil {
			s.removeUnstartedTask(ctx, task.ID, err)
			return nil, internalError("start diff precheck", err)
		}
	} else if task.ListFirstCopy && !req.ManifestMode {
		// All-files and small inline selections have no separate upload, so list
		// production can start immediately after the durable importing task.
		if err := s.queueListFirstManifest(ctx, task, "", false); err != nil {
			s.removeUnstartedTask(ctx, task.ID, err)
			return nil, internalError("start list-first listing", err)
		}
	}
	return task, nil
}

// removeUnstartedTask removes a task whose creation failed before queueing
// its manifest producer, so the client can retry without creating a duplicate.
// If deletion fails, record the start error on the row as a fallback.
func (s *Server) removeUnstartedTask(ctx context.Context, taskID string, cause error) {
	if err := s.Store.DeleteTask(taskID); err != nil {
		s.logCtx(ctx).Error("create task: delete unstarted task failed",
			zap.String("task_id", taskID),
			logging.Err(err),
		)
		s.failManifestImport(taskID, cause)
	}
}

// badRequest is a terse constructor for 400 apiErrors in the migrated handlers.
func badRequest(msg string) *apiError {
	return &apiError{status: http.StatusBadRequest, Message: msg}
}

// internalError is the 500 counterpart of badRequest. msg is the fixed,
// client-facing message; err is kept as the cause so the logging transformer
// and observability hooks still see the store error. The raw error text must
// not become the message: these handlers are reachable with a share token,
// and a pgx connection error carries the host and user.
func internalError(msg string, err error) *apiError {
	return &apiError{status: http.StatusInternalServerError, Message: msg, cause: err}
}

// --- GET /api/remotes, GET /api/remotes/{id} ---

type listRemotesInput struct {
	Page int `query:"page" doc:"1-based page number (default 1)"`
	Size int `query:"size" doc:"Page size (default 10, max 100)"`
}

type listRemotesOutput struct {
	Body remoteListResponse
}

func (s *Server) humaListRemotes(ctx context.Context, in *listRemotesInput) (*listRemotesOutput, error) {
	page, size := 1, 10
	if in.Page > 0 {
		page = in.Page
	}
	if in.Size > 0 {
		size = in.Size
	}
	if size > 100 {
		size = 100
	}
	// 先按当前用户过滤再内存分页：total 必须是过滤后的总数，否则非管理员
	// 的分页会错乱。远端是管理员级的小集合，全量加载最可靠。
	u, _ := auth.FromContext(ctx)
	visible := make([]*model.Remote, 0, 8)
	for _, remote := range s.Store.ListRemotes() {
		if !remoteVisibleTo(u, remote) {
			continue
		}
		visible = append(visible, remoteForViewerCtx(ctx, remote))
	}
	total := len(visible)
	offset := (page - 1) * size
	if offset >= total {
		return &listRemotesOutput{Body: remoteListResponse{Items: []*model.Remote{}, Total: total, Page: page, Size: size}}, nil
	}
	end := offset + size
	if end > total {
		end = total
	}
	return &listRemotesOutput{Body: remoteListResponse{Items: visible[offset:end], Total: total, Page: page, Size: size}}, nil
}

type getRemoteInput struct {
	ID string `path:"id"`
}

type getRemoteOutput struct {
	Body *model.Remote
}

func (s *Server) humaGetRemote(ctx context.Context, in *getRemoteInput) (*getRemoteOutput, error) {
	remote, ok := s.getRemote(ctx, in.ID)
	if !ok {
		return nil, &apiError{status: http.StatusNotFound, Message: fmt.Sprintf("remote %s not found", in.ID)}
	}
	// TODO(remote-access): 无权访问统一 403 且错误信息带远端名，会暴露
	// 「该远端存在且受限」；当前明确不做防探测，留待后续统一策略。
	u, _ := auth.FromContext(ctx)
	if !remoteVisibleTo(u, remote) {
		return nil, &apiError{status: http.StatusForbidden, Message: fmt.Sprintf("无权访问远端 %q", remote.Name)}
	}
	return &getRemoteOutput{Body: remoteForViewerCtx(ctx, remote)}, nil
}

// --- GET /api/tasks ---

// addTransferTotals fills the lifetime transfer fields from task_runs. A
// failure only leaves them absent; the task itself is still served.
func (s *Server) addTransferTotals(ctx context.Context, tasks []*model.Task) {
	if len(tasks) == 0 {
		return
	}
	ids := make([]string, len(tasks))
	for i, t := range tasks {
		ids[i] = t.ID
	}
	totals, err := s.Store.SumTaskTransfers(ctx, ids)
	if err != nil {
		s.logCtx(ctx).Warn("tasks: sum transfer totals failed", logging.Err(err))
		return
	}
	for _, t := range tasks {
		if total, ok := totals[t.ID]; ok {
			t.FinishedRuns, t.TransferredBytes, t.TransferredFiles = total.Runs, total.Bytes, total.Files
		}
	}
}

func (s *Server) taskListViews(ctx context.Context, user *auth.User, tasks []*model.Task) []taskEventView {
	// Backfill owner_display_name for the current user's tasks that predate the
	// field: enrich in-memory now, persist in the background.
	var needBackfill bool
	for _, t := range tasks {
		if t.OwnerDisplayName == "" && user.Owns(t.Owner) && user.DisplayName != "" {
			t.OwnerDisplayName = user.DisplayName
			needBackfill = true
		}
	}
	var sessionNames map[string]string
	if user.IsAdmin && s.ResolveOwnerNames != nil {
		for _, t := range tasks {
			if t.OwnerDisplayName != "" || t.Owner == "" {
				continue
			}
			if sessionNames == nil {
				sessionNames = s.ResolveOwnerNames(ctx)
			}
			if name, ok := sessionNames[t.Owner]; ok {
				t.OwnerDisplayName = name
			}
		}
	}
	var hasInsight bool
	for _, t := range tasks {
		if t.TaskType == model.TaskTypeInsight {
			hasInsight = true
			break
		}
	}
	if hasInsight {
		if runs, err := s.Store.CountInsightRuns(); err != nil {
			s.logCtx(ctx).Warn("list tasks: count insight runs failed", logging.Err(err))
		} else {
			for _, t := range tasks {
				if t.TaskType == model.TaskTypeInsight {
					t.InsightRuns = runs[t.ID]
				}
			}
		}
	}
	s.addTransferTotals(ctx, tasks)
	for i, t := range tasks {
		t = s.taskWithExposedDenominator(t)
		tasks[i] = t
		enrichTaskStats(t)
	}
	if needBackfill && user.DisplayName != "" {
		ownershipID := user.OwnershipID()
		displayName := user.DisplayName
		go func() {
			if _, err := s.Store.BackfillOwnerDisplayName(ownershipID, displayName); err != nil {
				s.log().Warn("store: backfill owner display name failed",
					zap.String("owner", ownershipID),
					logging.Err(err),
				)
			}
			if ownershipID != user.Username {
				if _, err := s.Store.BackfillOwnerDisplayName(user.Username, displayName); err != nil {
					s.log().Warn("store: backfill owner display name failed",
						zap.String("owner", user.Username),
						zap.String("legacy", "username"),
						logging.Err(err),
					)
				}
			}
		}()
	}
	if len(sessionNames) > 0 {
		names := sessionNames
		go func() {
			if _, err := s.Store.BackfillOwnerDisplayNames(names); err != nil {
				s.log().Warn("store: batch backfill owner display names failed",
					zap.Int("owners", len(names)),
					logging.Err(err),
				)
			}
		}()
	}
	views := make([]taskEventView, 0, len(tasks))
	// One remote/region snapshot for the whole page: view construction must not
	// query the store once per task (see remoteCatalog).
	catalog := s.newRemoteCatalogBatch()
	for _, task := range tasks {
		views = append(views, s.taskViewForUserWithCatalog(catalog, task, user))
	}
	return views
}

// --- PATCH /api/tasks/{id} ---

type updateTaskInput struct {
	ID   string `path:"id"`
	Body updateTaskRequest
}

func (s *Server) humaUpdateTask(ctx context.Context, in *updateTaskInput) (*taskEventOutput, error) {
	task, user, aerr := s.loadOwnedTaskCtx(ctx, in.ID)
	if aerr != nil {
		return nil, aerr
	}
	if task.Status == model.TaskStatusDeleting {
		return nil, &apiError{status: http.StatusConflict, Message: "task deletion is still in progress"}
	}
	req := in.Body
	// Validate a replacement schedule before mutating the task, so a rejected
	// patch leaves the stored task exactly as it was. The same two rules as
	// creation apply: the expression must be able to fire, and manifest-driven
	// tasks cannot be re-run by cron.
	if req.Schedule != nil && *req.Schedule != "" {
		if err := validateCron(*req.Schedule); err != nil {
			return nil, badRequest(fmt.Sprintf("invalid schedule %q: %v", *req.Schedule, err))
		}
		if task.ManifestMode || task.ListFirstCopy || task.DiffPrecheck {
			return nil, badRequest("schedule is not supported for manifest_mode, list_first_copy or diff_precheck tasks; re-run them manually with POST /api/tasks/{id}/scan")
		}
	}
	if req.Schedule != nil {
		task.Schedule = *req.Schedule
	}
	if req.MinAgeDays != nil {
		// file_list rejects the switch from off to on (it would fall back to
		// IncludeRule), but an existing value may be kept or cleared.
		if task.ManifestMode && task.FilterType == model.FilterFileList && !task.ListFirstCopy && !task.DiffPrecheck &&
			*req.MinAgeDays > 0 && task.MinAgeDays == 0 {
			return nil, badRequest("file_list does not support min_age; use all or dir_list")
		}
		task.MinAgeDays = *req.MinAgeDays
	}
	if req.Priority != nil {
		switch task.Status {
		case model.TaskStatusCompleted, model.TaskStatusFailed, model.TaskStatusCanceled, model.TaskStatusCanceling, model.TaskStatusDeleting:
			return nil, &apiError{status: http.StatusConflict, Message: fmt.Sprintf("cannot change priority of a %s task", task.Status)}
		}
		task.Priority = *req.Priority
	}
	if req.Transfers != nil {
		// Same set as max_shards_per_worker below; deleting was already rejected at
		// the top of the handler. canceling is included because a task on its way
		// out will not dispatch another shard for the new value to apply to.
		switch task.Status {
		case model.TaskStatusCompleted, model.TaskStatusFailed, model.TaskStatusCanceled,
			model.TaskStatusCanceling:
			return nil, &apiError{status: http.StatusConflict,
				Message: fmt.Sprintf("cannot change transfers of a %s task", task.Status)}
		}
		if *req.Transfers < 1 || *req.Transfers > 64 {
			return nil, badRequest("transfers must be between 1 and 64")
		}
		task.Transfers = *req.Transfers
	}
	if req.MaxShardsPerWorker != nil {
		switch task.Status {
		case model.TaskStatusCompleted, model.TaskStatusFailed, model.TaskStatusCanceled, model.TaskStatusCanceling, model.TaskStatusDeleting:
			return nil, &apiError{status: http.StatusConflict, Message: fmt.Sprintf("cannot change shard limit of a %s task", task.Status)}
		}
		// Role limit first, then the zero rule. Doing the range check first would
		// tell a non-admin "between 0 and 100000", implying the caller may set values
		// their role cannot have.
		v := *req.MaxShardsPerWorker
		if v < 0 {
			return nil, badRequest("max_shards_per_worker must not be negative")
		}
		if !user.IsAdmin && v == 0 {
			// Zero means uncapped on PATCH, and uncapped is admin-only.
			return nil, badRequest("max_shards_per_worker 0 (uncapped) is reserved for administrators")
		}
		maxAllowed := s.maxShardsPerWorkerFor(user)
		if v > maxAllowed {
			return nil, badRequest(fmt.Sprintf(
				"max_shards_per_worker %d exceeds the maximum of %d for your account; use 1-%d",
				v, maxAllowed, maxAllowed))
		}
		task.MaxShardsPerWorker = v
	}
	if req.CapacitySharding != nil {
		// Sharding may already have happened with the creation-time setting.
		// Changing the switch here would only affect a future run, so reject it
		// instead of implying the existing shards will change.
		return nil, badRequest("capacity_sharding is fixed at task creation and cannot be changed")
	}
	if req.MinAgeDate != nil {
		if task.ManifestMode && task.FilterType == model.FilterFileList && !task.ListFirstCopy && !task.DiffPrecheck &&
			*req.MinAgeDate != "" && task.MinAgeDate == nil {
			return nil, badRequest("file_list does not support min_age; use all or dir_list")
		}
		if *req.MinAgeDate == "" {
			task.MinAgeDate = nil
		} else if t, err := parseDate(*req.MinAgeDate); err == nil {
			task.MinAgeDate = &t
		} else {
			return nil, badRequest(fmt.Sprintf("invalid min_age_date: %v", err))
		}
	}
	now := time.Now()
	if task.Schedule != "" {
		if next, ok := cronNext(task.Schedule, now); ok {
			task.NextRunAt = &next
		}
	} else {
		task.NextRunAt = nil
	}
	task.UpdatedAt = now
	// The dispatch settings are what operators tune on a running task, and the
	// handler's snapshot was read before validation. Write only those columns:
	// a full-row UpdateTask would put back status, counters and last_error from
	// that snapshot if the scheduler finalized the task in between.
	onlyDispatchSettings := (req.MaxShardsPerWorker != nil || req.Transfers != nil) &&
		req.Schedule == nil && req.MinAgeDays == nil && req.MinAgeDate == nil && req.Priority == nil
	var err error
	if onlyDispatchSettings {
		err = s.Store.SetTaskDispatchSettings(task.ID, req.MaxShardsPerWorker, req.Transfers, task.UpdatedAt)
	} else {
		err = s.Store.UpdateTask(task)
	}
	if err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: err.Error(), cause: err}
	}
	// The write may be selective and the scheduler may have finalized the task
	// since the snapshot at the top of this handler. Publish and return the
	// stored row: otherwise SSE and the response would show the pre-finalize
	// status even though the database is correct.
	if fresh, ok := s.getTask(ctx, task.ID); ok {
		task = fresh
	}
	s.publishTaskUpdated(task)
	return &taskEventOutput{Body: s.stripFilterPaths(task)}, nil
}

// --- POST /api/tasks/{id}/scan ---

type scanTaskInput struct {
	ID string `path:"id"`
}

type scanStatusResponse struct {
	Status string `json:"status" doc:"Status accepted for the requested operation, echoing the state the task is now in. A scan is queued asynchronously, so this is not a completion signal."`
}

type scanTaskOutput struct {
	Body scanStatusResponse
}

func (s *Server) humaScanTask(ctx context.Context, in *scanTaskInput) (*scanTaskOutput, error) {
	id := in.ID
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: id}).Info("scan task: queueing")
	s.scanQueueMu.Lock()
	defer s.scanQueueMu.Unlock()
	task, _, aerr := s.loadOwnedTaskCtx(ctx, id)
	if aerr != nil {
		return nil, aerr
	}
	// 重跑已有任务同样要校验路径仍落在对应 remote 的当前挂载点内：任务的
	// source_fs/destination_fs 在创建时写入并保持不变，若之后挂载点被改（如
	// /mnt/sharedfs01/public-data → /mnt/public-data），重跑不应再用旧路径执行。
	// 同时复查访问控制：远端白名单可能在上次运行后收紧了。
	user, _ := userFromCtx(ctx)
	if aerr := s.validateRemoteFS(user, task.SourceFS); aerr != nil {
		return nil, aerr
	}
	if task.DestinationFS != "" {
		// 重跑没有任何“默认目标端”豁免：landing 是 move 语义（会删除源端数据），
		// 重跑实际会删除的文件可能与首次执行完全不同，不能因为最初省略
		// destination_fs、由区域默认目标端解析得到就跳过归档远端的 allowed_users
		// 校验。无论任务最初如何创建、绑定是否仍是当前默认目标，重跑都要按当前
		// 调用者执行完整的 validateRemoteFS；无权时返回 403。
		//
		// 有意的取舍：这里只覆盖“重跑（重新扫描）”入口。按分片重试
		// （POST /api/shards/{id}/retry、POST /api/tasks/{id}/retry-failed-shards）
		// 以及定时触发的再执行不重新校验目标远端的 allowed_users，只沿用父任务
		// 的执行授权（一次性分片重试还要求父任务类型的 Create，见
		// handleRetryShard）。创建任务的人本来就经历过创建校验（省略目标端时
		// 由管理员配置的默认目标兜底），之后允许其重试自己的失败分片是产品上
		// 接受的权限模型；不要在其他入口补查 allowed_users，除非先改这个决定。
		if aerr := s.validateRemoteFS(user, task.DestinationFS); aerr != nil {
			return nil, aerr
		}
	}
	switch task.Status {
	case model.TaskStatusImporting:
		return nil, &apiError{status: http.StatusConflict, Message: "task manifest is still importing"}
	case model.TaskStatusPending:
		return &scanTaskOutput{Body: scanStatusResponse{Status: "pending"}}, nil
	case model.TaskStatusRunning:
		return nil, &apiError{status: http.StatusConflict, Message: "task is already running"}
	case model.TaskStatusCanceling:
		return nil, &apiError{status: http.StatusConflict, Message: "task cancellation is still in progress"}
	case model.TaskStatusDeleting:
		return nil, &apiError{status: http.StatusConflict, Message: "task deletion is still in progress"}
	}
	liveShards, err := s.Store.TaskHasLiveShards(id)
	if err != nil {
		return nil, internalError("check task live shards failed", err)
	}
	if liveShards {
		return nil, &apiError{status: http.StatusConflict, Message: "task has active shards, stop the task first"}
	}
	// 用户提供的清单不重新分片：把终态分片重置回 pending，由调度器重新下发。
	// 扫描生成的清单相反——它每轮都要重新列举源端，所以要走下面的 pending
	// 路径让 doScan 重建，否则上一轮之后新增的文件永远不会进入清单。
	if taskManifestIsReusable(task) {
		_, shardCount, err := s.Store.ListShardSummariesByTaskPage(id, 0, 1, nil, "", "")
		if err != nil {
			return nil, internalError("count task shards for scan", err)
		}
		if shardCount == 0 {
			// Nothing to reset: a failed manifest import never produced shards.
			// Restarting it as running with zero shards leaves the task stuck
			// in "scanning" with no dispatcher work. Generated manifests
			// (list-first and diff precheck) can be produced again from their
			// original selection; a user manifest cannot be rebuilt without a
			// new upload.
			if task.ListFirstCopy {
				selectionSource := ""
				switch source := strings.TrimSpace(task.ManifestSource); source {
				case "", listFirstSourceListing, manifestSourceScan, manifestSourceDiffPrecheck:
				default:
					selectionSource = source
				}
				if err := s.queueListFirstManifest(ctx, task, selectionSource, false); err != nil {
					if errors.Is(err, errTaskStopped) || errors.Is(err, errManifestImportBusy) {
						return nil, &apiError{status: http.StatusConflict, Message: err.Error()}
					}
					return nil, internalError("queue list-first rescan", err)
				}
				return &scanTaskOutput{Body: scanStatusResponse{Status: string(model.TaskStatusImporting)}}, nil
			}
			if task.DiffPrecheck {
				s.restoreDiffPrecheckManifestSource(task)
				if err := s.queueDiffPrecheck(ctx, task, false); err != nil {
					if errors.Is(err, errTaskStopped) || errors.Is(err, errManifestImportBusy) {
						return nil, &apiError{status: http.StatusConflict, Message: err.Error()}
					}
					return nil, internalError("queue diff precheck rescan", err)
				}
				return &scanTaskOutput{Body: scanStatusResponse{Status: string(model.TaskStatusImporting)}}, nil
			}
			return nil, &apiError{status: http.StatusConflict, Message: "task manifest has no shards; re-import the manifest before rescanning"}
		}
		retried, err := s.Store.RetryTaskShards(ctx, id, "", time.Now())
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, store.ErrTaskRetryConflict) {
				status = http.StatusConflict
			} else if errors.Is(err, store.ErrTaskNotFound) {
				status = http.StatusNotFound
			}
			return nil, &apiError{status: status, Message: err.Error(), cause: err}
		}
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: id}).Info("scan task: reset shards to pending",
			zap.Int("shards", retried.ResetCount),
		)
		s.publishTaskUpdated(retried.Task)
		s.Scheduler.RequestDispatch()
		return &scanTaskOutput{Body: scanStatusResponse{Status: "running"}}, nil
	}
	// 非清单模式：回到 pending，由 doScan 重新分片。
	task.Status = model.TaskStatusPending
	task.LastError = ""
	task.UpdatedAt = time.Now()
	if err := s.Store.UpdateTask(task); err != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: err.Error(), cause: err}
	}
	s.publishTaskUpdated(task)
	return &scanTaskOutput{Body: scanStatusResponse{Status: "pending"}}, nil
}

// --- POST /api/tasks/{id}/retry-failed-shards ---

type retryFailedShardsInput struct {
	ID string `path:"id"`
}

type retryFailedShardsResponse struct {
	RetriedShards int `json:"retried_shards" doc:"How many failed or interrupted shards were reset to pending. Zero means the task had nothing retryable left."`
	SkippedShards int `json:"skipped_shards" doc:"How many failed or interrupted shards were left alone because an independent rcd assignment owns them. They do not block the rest of the batch."`
}

type retryFailedShardsOutput struct {
	Body retryFailedShardsResponse
}

// humaRetryFailedShards retries every failed or interrupted shard of a task in
// one transaction. The detail page used to page through shards and call the
// single-shard endpoint per row, which silently only covered the page the user
// was looking at.
//
// Deliberate trade-off: like single-shard retry, bulk retry does NOT re-run the
// destination remote's allowed_users check for landing tasks. The task owner
// (authorized via Execute) may already hold retry rights for work they created;
// only POST /api/tasks/{id}/scan re-validates full destination access.
func (s *Server) humaRetryFailedShards(ctx context.Context, in *retryFailedShardsInput) (*retryFailedShardsOutput, error) {
	task, _, aerr := s.loadOwnedTaskCtx(ctx, in.ID)
	if aerr != nil {
		return nil, aerr
	}
	// The store re-validates the task state inside the transaction, so the
	// rule lives in one place; map its conflict to the operator-facing text.
	retried, err := s.Store.RetryTaskFailedShards(ctx, task.ID, time.Now())
	if err != nil {
		switch {
		case errors.Is(err, store.ErrTaskRetryConflict):
			return nil, &apiError{status: http.StatusConflict, Message: fmt.Sprintf("task %s cannot be retried in its current state; it may be canceled, canceling or deleting, or its scan manifest was reverted (re-run the task in the last case)", task.ID), cause: err}
		case errors.Is(err, store.ErrTaskNotFound):
			return nil, &apiError{status: http.StatusNotFound, Message: err.Error(), cause: err}
		}
		return nil, &apiError{status: http.StatusInternalServerError, Message: err.Error(), cause: err}
	}
	if retried.ResetCount > 0 {
		s.publishTaskUpdated(retried.Task)
		s.Scheduler.RequestDispatch()
	}
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("task: retried failed shards",
		zap.Int("shards", retried.ResetCount),
		zap.Int("skipped_shards", retried.SkippedCount))
	return &retryFailedShardsOutput{Body: retryFailedShardsResponse{
		RetriedShards: retried.ResetCount,
		SkippedShards: retried.SkippedCount,
	}}, nil
}

// --- GET /api/fs/stat ---

// fsStatInput are the query parameters of the path-existence probe. The
// frontend uses this while filling in a sync task's source/destination: before
// submitting it checks whether the chosen path exists and whether it is a file
// or a directory.
//
// fs and remote follow rclone's "root + relative subpath" split:
//   - the directory browser sends fs="&lt;remote&gt;:" plus remote="&lt;sub path&gt;";
//   - path validation (checkPath) puts the whole path in fs and leaves remote empty.
//
// Exactly one of the two carries the sub path, so the server converts the alias
// form only at the position that has one (see aliasFSStat). Unlike the listing
// endpoints, bucket backends preserve remote's trailing slash: they use it to
// tell a same-named object from a prefix directory. Other backends still trim
// that slash like the listing endpoints. A full-path POSIX "file.txt/" stays a
// literal ENOTDIR probe (it was already inconclusive before transient stat and
// the picker never adds that slash to a local file).
type fsStatInput struct {
	FS     string `query:"fs" required:"true" doc:"Filesystem to probe, as remote:path. Send either the bare root plus remote, or the full path with remote empty (e.g. 'nas:/data/set'). Required." example:"nas:/data/set"`
	Region string `query:"region" required:"true" doc:"Scheduling region to serve the probe from; must be a known region and must match the remote's params.dm_region when it sets one. Required (the endpoint rejects an empty value)." example:"idc"`
	Remote string `query:"remote" doc:"Sub path below fs, relative to the remote root. Leave empty when fs already carries the full path; when set, fs must be a bare 'remote:' root." example:"data/set"`
}

// fsStatOutput reports existence, and only for an existing path whether it is a
// directory. A missing path returns exists=false with no is_dir field, so
// callers cannot mistake "absent" for "not a directory".
type fsStatOutput struct {
	Body fsStatResponse
}

type fsStatResponse struct {
	Exists bool `json:"exists" doc:"Whether the path exists."`
	// Pointer so a regular file reports "is_dir": false while a missing path
	// omits the field entirely, matching the previous response shape.
	IsDir *bool `json:"is_dir,omitempty" doc:"Whether the existing path is a directory (file when false). Omitted when exists is false."`
}

const fsStatProbeBudget = 5 * time.Second

// logStatProbeFailure records why a probe could not answer. The HTTP metrics
// log only carries the status code, so without this line an operator cannot
// tell an Agent command timeout from a worker-side failure or an access
// rejection. Timeouts are the endpoint's designed outcome (the picker renders
// them as "unknown"), so they stay at debug; anything else is worth a warning.
func (s *Server) logStatProbeFailure(ctx context.Context, selection *listWorkerSelection, route, fs, remote string, err error) {
	// The routing fields make a failed probe on a cross-region fallback tellable
	// from a same-region failure; without them both lines look identical.
	fields := append([]zap.Field{
		zap.String("route", route),
		zap.String("fs", fs),
		zap.String("remote", remote),
	}, browseSelectionFields(selection)...)
	if errors.Is(err, context.DeadlineExceeded) {
		s.logCtx(ctx).Debug("fs stat: probe timed out", append(fields, logging.Err(err))...)
		return
	}
	s.logCtx(ctx).Warn("fs stat: probe failed", append(fields, logging.Err(err))...)
}

// fsStatProbeError turns a failed probe into the API error the picker renders
// as "unknown" (never as "does not exist").
func fsStatProbeError(err error) *apiError {
	if errors.Is(err, context.DeadlineExceeded) {
		return &apiError{status: http.StatusGatewayTimeout, Message: "path probe timed out; confirm the path manually or retry"}
	}
	if errors.Is(err, errStatQueryUnsupported) {
		return &apiError{status: http.StatusServiceUnavailable, Message: "Agent does not support fs/stat path probes; upgrade the Agent on this Worker"}
	}
	return &apiError{status: http.StatusBadGateway, Message: err.Error()}
}

func (s *Server) humaFsStat(ctx context.Context, in *fsStatInput) (*fsStatOutput, error) {
	fs := strings.TrimSpace(in.FS)
	if fs == "" {
		return nil, &apiError{status: http.StatusBadRequest, Message: "fs parameter is required"}
	}
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	region := strings.TrimSpace(in.Region)
	if region == "" {
		return nil, &apiError{status: http.StatusBadRequest, Message: "region parameter is required"}
	}
	if !s.regionExists(region) {
		return nil, &apiError{status: http.StatusBadRequest, Message: fmt.Sprintf("region %q does not exist", region)}
	}

	// 入口替换：remote 非空时只替换 remote，否则替换 fs 的路径部分（空路径 =
	// 别名根）。bucket 后端的 remote 尾斜杠必须保留：stat 用尾斜杠区分同名对象
	// 与前缀目录，剪掉会让 split 形态与完整路径形态对同一目标给出相反的 is_dir。
	// 非 bucket 后端由 aliasFSStat 按 aliasFSBrowse 裁掉 remote 尾斜杠：旧 split
	// 形态在本地探测的是文件本身，保留 "/" 会让 os.Lstat 报 ENOTDIR（UNKNOWN →
	// 502）。完整路径形态的 "/" 在 fs 字符串里，不在这里重写，改造前同样 502。
	fs, remote := s.aliasFSStat(fs, in.Remote)
	// 拆成 rclone 的「根 + 相对子路径」两段。canStatLocally 依赖 statFS 的
	// 根形态（"name:" 或裸路径）判断是否引用了远端，所以这个拆分不能内联。
	statFS, statRemote := splitWholePath(fs, remote)
	// 访问控制与挂载点约束都必须作用于**完整目标路径**：fs 可能只是
	// "name:"，真正的路径在 remote 里，只校验 fs 会被 fs=name: + remote=/etc 绕过。
	if aerr := s.validateRemoteFS(user, joinStatFS(statFS, statRemote)); aerr != nil {
		return nil, aerr
	}

	selection, err := s.schedulableClientForFS(statFS, region)
	if err != nil {
		return nil, &apiError{status: http.StatusServiceUnavailable, Message: err.Error(), cause: err}
	}

	// The probe is interactive (the form re-checks as the user types). Bound it
	// tightly: the caller renders a probe error as "unknown", never as "does
	// not exist".
	ctx, cancel := context.WithTimeout(ctx, fsStatProbeBudget)
	defer cancel()

	// A worker-local path is answered by a POSIX stat on the Worker itself.
	// rclone would answer it too, but only by enumerating the parent directory
	// when the target is missing — seconds on a large mount, for a question the
	// kernel answers in microseconds.
	route := "rclone"
	localPath := ""
	if s.canStatLocally(statFS, selection) {
		if path, ok := localStatPathForWorker(selection.FS, statRemote); ok {
			route = "local"
			localPath = path
		}
		// Otherwise the path still carries a remote name; fall through to rclone
		// rather than guess: a POSIX stat would report "absent" for data on
		// another host.
	}

	// The probe is identical-key heavy (the picker re-probes a path as the user
	// types, and the SSE stream nudges a refresh): coalesce concurrent probes of
	// the same worker+route+path and serve repeats from a short TTL. Routing and
	// access checks still run per request; only the post-routing probe is cached.
	key := fsStatKey{workerID: selection.Worker.ID, route: route, statFS: statFS, statRemote: statRemote}
	result, err := s.fsStatCache.load(ctx, key, func(probeCtx context.Context) (fsStatResult, error) {
		baseFields := []zap.Field{
			zap.String("fs", fs),
			zap.String("resolved_fs", selection.FS),
			zap.String("remote", statRemote),
		}
		baseFields = append(baseFields, browseSelectionFields(selection)...)
		probeFields := func(routeName string, extra ...zap.Field) []zap.Field {
			fields := make([]zap.Field, 0, 1+len(baseFields)+len(extra))
			fields = append(fields, zap.String("route", routeName))
			fields = append(fields, baseFields...)
			fields = append(fields, extra...)
			return fields
		}

		var (
			pathResult *agentv1.StatPathResult
			statErr    error
			probe      func(context.Context) (*agentv1.StatPathResult, error)
		)
		started := time.Now()
		if route == "local" {
			// The route is worth a log line: it is the whole point of this
			// endpoint having two paths, and it is the only way to tell from
			// production whether the fast path is actually being taken.
			s.logCtx(probeCtx).Debug("fs stat: probing", probeFields("local", zap.String("path", localPath))...)
			probe = func(ctx context.Context) (*agentv1.StatPathResult, error) {
				return s.probeLocalStat(ctx, selection, localPath)
			}
		} else {
			s.logCtx(probeCtx).Debug("fs stat: probing", probeFields("rclone")...)
			probe = func(ctx context.Context) (*agentv1.StatPathResult, error) {
				return s.probeRcloneStat(ctx, selection, statFS, statRemote)
			}
		}
		pathResult, statErr = probe(probeCtx)
		if statErr != nil {
			s.logStatProbeFailure(probeCtx, selection, route, statFS, statRemote, statErr)
			return fsStatResult{}, fsStatProbeError(statErr)
		}
		completed := []zap.Field{
			zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
			zap.String("state", pathResult.GetState().String()),
			zap.Bool("is_dir", pathResult.GetIsDir()),
		}
		if route == "local" {
			completed = append(completed, zap.String("path", localPath))
		}
		s.logCtx(probeCtx).Debug("fs stat: probe completed", probeFields(route, completed...)...)
		out, mapErr := mapStatPathResult(pathResult)
		if mapErr != nil {
			return fsStatResult{}, mapErr
		}
		if route == "rclone" && !out.Body.Exists {
			if remoteType, _ := s.remoteTypeForFS(statFS); remoteType == "s3" {
				s.logCtx(probeCtx).Debug("fs stat: s3 path does not exist", probeFields("rclone",
					zap.String("remote_type", remoteType),
					zap.String("username", user.Username),
					zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
				)...)
			}
		}
		return fsStatResult{exists: out.Body.Exists, isDir: out.Body.IsDir != nil && *out.Body.IsDir}, nil
	})
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled):
			// The caller went away mid-probe (blur, navigation, tab close).
			// Cancellation is a designed outcome, not a server fault: answer 499
			// and keep it out of the error log/metrics instead of letting huma
			// turn the bare context error into a 500.
			observability.MarkExpectedHTTPError(ctx)
			return nil, &apiError{status: statusClientClosedRequest, Message: "path probe canceled"}
		case errors.Is(err, context.DeadlineExceeded):
			return nil, fsStatProbeError(err)
		}
		return nil, err
	}
	if !result.exists {
		return &fsStatOutput{Body: fsStatResponse{Exists: false}}, nil
	}
	isDir := result.isDir
	return &fsStatOutput{Body: fsStatResponse{Exists: true, IsDir: &isDir}}, nil
}

// insightArtifactDoc is the shared contract for an export manifest's artifacts.
//
// It is one constant rather than four copies because the same facts have to hold
// on every operation that mentions them: which file an artifact is, what shape
// it has, and what its status column means. Copies drift.
// insightCreateParamsDoc is the request-field reference shared by both creation
// endpoints. createInsightTask documents the same manifest contract, so a caller
// deciding between the two APIs does not have to switch pages.
const insightCreateParamsDoc = `Request fields that shape the artifacts:
- export_attrs: subset of path, type, size, modify_time, access_time, change_time. Empty means "path only". Any other value is rejected with 400 -- status is an implicit column and cannot be requested.
- export_hash: empty (off) or "md5sum". Anything else is rejected.
- list_type: it decides what the candidate list is, and therefore which listing work runs.

| list_type | candidate list | use when |
|---|---|---|
| all_files | none; the Worker walks source_fs recursively | "export this whole directory" |
| dir_list | directories from selection_paths or manifest_fs | "export these subdirectories" |
| file_list | files from selection_paths or manifest_fs | "export exactly these files" (the list is the caller's assertion) |

- selection_paths (inline) or manifest_fs (a TXT the Worker can read): exactly one is required for dir_list and file_list; all_files takes neither. Each line is either relative to source_fs or an absolute path under it; an absolute path outside source_fs is reported as an outside_root row rather than dropped. An inline list is persisted and readable through /api/insight/tasks/{id}/selection; a remote TXT is not. Inline limits: 200000 lines or 4 MiB, whichever is hit first.
- export_attrs accepts Path, Type, Size, ModifyTime, AccessTime, ChangeTime. Name and CreationTime are rejected with 400: Path already contains the basename, and none of the three production filesystems provides STATX_BTIME, so CreationTime would be an empty column.

Attribute collection requires a local-type source remote and a same-region Worker with local mount access; S3 sources and cross-region SFTP selects are rejected with 400, and a Worker whose agent predates the attribute phase with 503. Without export_attrs and export_hash, and for list types other than file_list, no attribute pass runs at all and output_path is the listing itself.`

const insightArtifactDoc = `**Artifacts.** An export manifest writes its products on the Worker that ran the attribute pass. The Server stores paths and archive state, never file contents.

| artifact | field | written when | format |
|---|---|---|---|
| result manifest | output_path (source_raw_path for the listed side) | always | one relative path per line |
| attribute TSV | attrs_path | export_attrs or export_hash was requested, or list_type=file_list | TSV with header |
| anomaly list | attrs_issues_path | attrs_missing + attrs_skipped + hash_errors > 0 | path&lt;TAB&gt;reason&lt;TAB&gt;detail |
| metadata | beside attrs, &lt;name&gt;.attrs.meta.json | with the TSV | JSON |

The path list is one relative path per line and contains ok rows only: downstream copy executes it, so an entry that produced no file can never appear there. The metadata sidecar records the column order verbatim (including status), the row counters, the time layout and the concurrency, so a consumer can validate the TSV before parsing it.

Rows follow the candidate list exactly, in its order, anomalies included: every line has a row at its own position, so an entry that produced no file sits where its line was rather than in a block at the top. Note that a file_list selection (pasted or uploaded as a TXT) is normalised, de-duplicated and sorted during the materialize phase -- sort -u is what makes it unique -- so those rows come out sorted, not in the order they were pasted. Consumers that need a different order sort the artifact.

Downloads are Server-issued redirects (302) to a public object URL; the object key never reaches the client. Each one requires object storage to be configured and the artifact to be archived: 409 while the upload is in flight, 409 with the recorded reason after it failed, and 404 when there is nothing to download. Without object storage these endpoints answer 404 and the file is only available on the Worker at the path in attrs_path; the Server never proxies file contents.

**Attribute TSV format.** The header is the requested attribute columns in a fixed order (path, type, size, mtime, atime, ctime), followed by md5 when export_hash was requested. Cells are tab separated with backslash escaping; one row per line.

Times are UTC at whole-second precision (2006-01-02T15:04:05Z) and empty when the filesystem does not provide them. Sub-second precision is deliberately dropped: it is not comparable across filesystems and the diff compares at second granularity anyway.

The md5 cell is 32 lowercase hex characters, or ERR:&lt;code&gt;[:&lt;detail&gt;]:
- ERR:checksum_unstable -- the file reported a size its content did not match (procfs/sysfs/rpc_pipefs style virtual file). Its digest can never be computed; re-running will not help.
- ERR:checksum_changed -- size or mtime moved while the digest was computed. Re-running may succeed.
- ERR:read_failed:&lt;detail&gt; -- the read failed (EIO, EACCES, vanished mid-read).

**status column.** The TSV always carries an implicit status column, placed right after path (column 1 is path everywhere in this API), that is not part of export_attrs and cannot be requested. Every input line gets a row, including the ones that produced no file: for file_list the list is the user's assertion, and in the walking modes an entry can still vanish or change type between listing and the attribute pass. The cost is about 3 bytes per row (~2% of the artifact at 30M rows); the alternative was a shape that depended on list_type, so a consumer had to know which one it was holding before it could read a row.

| status | meaning | in the path list |
|---|---|---|
| ok | regular file, attributes present and checksum computed when requested | yes |
| missing | path does not exist (or vanished between listing and this pass) | no |
| non_regular | directory, symlink, socket, FIFO or device | no |
| stat_failed | lstat failed for a reason other than "not found" (EACCES, EIO, ENAMETOOLONG) | no |
| outside_root | resolved outside the source root | no |
| checksum_unstable | virtual file: no stable digest exists, and re-running will not help | yes |
| checksum_changed | size or mtime moved while the digest was computed | yes |
| read_failed | the read failed; the anomaly file carries the reason | yes |

Rows with a status other than ok carry the path and leave every other cell empty. Invariants: the path-list artifact contains ok rows only (downstream copy executes it), attrs_lines and difference_lines count ok rows only, and attrs_missing/attrs_skipped are still reported so a run can be summarized without parsing the TSV.`

// insightArtifactDownloadDoc is the "how do I actually get the file" half. It is
// appended only to the two download operations: the same text on create/detail
// would describe an endpoint the caller is not looking at.
// TODO(insight-sharing): public insight manifests are planned. When
// POST /api/tasks/{id}/visibility starts accepting is_public=true for a
// diff_manifest_task, three places must change together: that handler's guard,
// canReadDiffManifest's IsPublic branch (which already exists and is currently
// unreachable), and the "cannot be published" sentence below.
const insightArtifactDownloadDoc = `**Downloading.** Both artifact endpoints answer 302 to a public object URL. The redirect is only issued once the archive is ready -- the task payload reports it in attrs_download_status and attrs_issues_status -- and everything else is answered in place: 409 while the upload is running, 409 with the recorded reason after it failed, 404 when the task produced no such artifact or the caller cannot read it.

Follow the redirect (the session cookie is only needed for the first hop):

    curl -L -OJ -b cookies.txt \
      https://host/api/insight/manifests/<id>/attrs-file

Or read the Location header and fetch the object directly. That hop is public by design, which is what lets a browser save the file without carrying credentials:

    loc=$(curl -s -o /dev/null -D - -b cookies.txt \
      https://host/api/insight/manifests/<id>/attrs-file \
      | grep -i '^location:' | tr -d '\r' | cut -d' ' -f2)
    curl -o source-files.attrs.tsv "$loc"

Check the archive state first when the task may still be uploading:

    curl -s -b cookies.txt https://host/api/insight/tasks/<id> \
      | jq '{attrs_download_status, attrs_issues_status}'

The same steps work for /issues-file (the file name differs). A manifest task cannot be published today -- only sync and landing tasks can, and POST /api/tasks/{id}/visibility rejects is_public=true for insight -- so ?share= does not apply here: access is the owner, an admin, or (once sharing exists) any logged-in reader.`

// insightStatusDoc explains the two status vocabularies and the progress bar.
// Appended only to the operations that return a manifest, not to the download
// endpoints where the caller already knows what it asked for.
const insightStatusDoc = `**Task status.** status collapses the phases into the five values the task list understands; insight_stage carries the precise phase.

| insight_stage | status | meaning |
|---|---|---|
| pending | pending | queued; no Worker has picked it up |
| listing | running | walking the source (and the destination, for mode=diff) |
| sorting | running | sorting the listings (mode=diff only) |
| attributing | running | computing attributes and checksums (export with export_attrs/export_hash, or any file_list) |
| comparing | running | comparing the two listings (mode=diff only) |
| completed | completed | artifacts written; archiving may still be in flight |
| failed | failed | terminal; last_error says why |
| canceling | canceling | cancellation requested, pipeline unwinding |
| canceled | canceled | terminal |

progress_pct is 100 only for completed, and 0 when there is no denominator (every mode=diff task, or an export whose listing has produced no rows yet). Otherwise it is attrs_rows_done / source_lines, capped at 99 so a bar below 100 still means "not finished" while the artifacts merge and archive.

A task reaches completed BEFORE its archive finishes: attrs_download_status and attrs_issues_status move from uploading to ready (or failed) afterwards. A client that offers a download button must keep polling until neither is uploading.

attributing is not always forward progress: a timeout or an Agent restart keeps the task there with attrs_interrupted_at set and attrs_resume_reason explaining the retry, because the checkpoint on the Worker is reused rather than the run being restarted.`

// --- passthrough operations (dynamic status / multipart / streaming) ---
//
// delete, paths-file, and insight CSV export do not fit Huma's typed JSON
// model: delete returns 202-or-204 dynamically, paths-file accepts both
// multipart and urlencoded bodies with large-file disk spill, and the CSV
// export streams a text/csv body with custom headers. Each is registered as a
// Huma operation (so it appears in /openapi.json) but runs its original stdlib
// handler verbatim via humago.Unwrap — Huma's func-body output form writes
// nothing itself, so there is zero behavior change.

type passthroughInput struct {
	ID string `path:"id"`
}

type passthroughOutput struct {
	Body func(huma.Context)
}

func (s *Server) humaDeleteTask(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleDeleteTask(w, r)
	}}, nil
}

func (s *Server) humaUploadPathsFile(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleUploadPathsFile(w, r)
	}}, nil
}

func (s *Server) humaExportInsightCSV(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleExportInsightCSV(w, r)
	}}, nil
}

func (s *Server) humaDownloadManifestFile(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleDownloadManifestFile(w, r)
	}}, nil
}

func (s *Server) humaDownloadInsightIssuesFile(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleDownloadInsightIssuesFile(w, r)
	}}, nil
}

// passthroughRootInput is for passthrough operations on a collection route: no
// path parameter, and no declared body, so Huma does not try to decode one.
type passthroughRootInput struct{}

func (s *Server) humaCreateInsightManifest(_ context.Context, _ *passthroughRootInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleCreateInsightManifest(w, r)
	}}, nil
}

func (s *Server) humaListInsightSelection(_ context.Context, in *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleInsightSelectionPaths(w, r)
	}}, nil
}

func (s *Server) humaGetInsightTask(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleGetInsightTask(w, r)
	}}, nil
}

func (s *Server) humaDownloadInsightAttrsFile(_ context.Context, _ *passthroughInput) (*passthroughOutput, error) {
	return &passthroughOutput{Body: func(hctx huma.Context) {
		r, w := humago.Unwrap(hctx)
		s.handleDownloadInsightAttrsFile(w, r)
	}}, nil
}

// registerTaskOperations registers the migrated task routes on the Huma API.
// Huma owns these paths on the shared mux, so their mux.HandleFunc lines are
// removed from Routes().
func (s *Server) registerTaskOperations(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "getTask",
		Method:      http.MethodGet,
		Path:        "/api/tasks/{id}",
		Summary:     "Get task detail",
		Tags:        []string{"tasks"},
		Description: `Returns a task by ID. The response includes source_fs and destination_fs fields, which are matched against remotes by mount_points or params.root prefix. The scheduler uses each matched remote's params.dm_region (idc, volcengine, aliyun, tencent) to assign workers in the same region for direct local-path access. When no same-region worker is available, the scheduler requires the remote to have SFTP mapping configured in its params for cross-region transfer.

Task status values: pending, importing (manifest upload in progress), running, completed, failed, canceled, canceling, deleting.`,
	}, s.humaGetTask)
	huma.Register(api, huma.Operation{
		OperationID: "listTaskRuns", Method: http.MethodGet, Path: "/api/tasks/{id}/runs",
		Summary: "List task executions", Tags: []string{"tasks"},
		Description: `Pages through a task's execution history, newest first.

The task detail response carries only latest_run and run_count so its payload stays small; call this endpoint when the history is expanded. History is read from the durable observation log, so it survives the per-run reset of the task counters and shards, and it reaches back to the task's first execution.

Records an execution per run that reached a terminal state, plus one row for a run still in flight. Entries carry the outcome (success, failed, canceled, running), start and finish times and the duration, but no transfer volume: the observation history does not record bytes or file counts, and each run rebuilds its shards.`,
	}, s.humaListTaskRuns)
	huma.Register(api, huma.Operation{
		OperationID: "listTaskFilterPaths", Method: http.MethodGet, Path: "/api/tasks/{id}/filter-paths",
		Summary: "List task filter paths", Tags: []string{"tasks"},
		Description: `Pages through the task's filter paths, for file_list and dir_list tasks whose path list is too large to inline in the task response.

Use ?all=true to fetch the whole list in one response instead of paging. Paths are relative to the task's source root unless the task stored absolute paths.`,
	}, s.humaListFilterPaths)
	huma.Register(api, huma.Operation{
		OperationID: "shareTask", Method: http.MethodPost, Path: "/api/tasks/{id}/share",
		Summary: "Mint a read-only share token", Tags: []string{"tasks"},
		Description: `Mints (or returns the existing) read-only share credential for a task.

Append it to a read as ?share=&lt;token&gt; to view the task without being the owner; the response then carries read_only=true and omits the token itself. The token is independent of is_public: unpublishing a task does not invalidate links already handed out, so revoke them by re-minting or deleting the task. Owner or admin only.`,
	}, s.humaShareTask)
	huma.Register(api, huma.Operation{
		OperationID: "setTaskVisibility", Method: http.MethodPut, Path: "/api/tasks/{id}/visibility",
		Summary: "Publish or unpublish a task for authenticated users", Tags: []string{"tasks"},
		Description: `Publishes a task to every authenticated user, or withdraws it.

A published task appears in other users' task lists and can be read, but only its owner and admins can stop, edit or delete it; those readers see read_only=true. is_public must be sent explicitly as true or false -- an absent or null value is a 400 rather than an accidental false.

Visibility and share links are independent: unpublishing hides the task from lists and normal reads, while links already minted keep working. Only sync and landing tasks can be published; warmup, insight tasks and internal precheck tasks return 400.`,
		SkipValidateBody: true,
	}, s.humaSetTaskVisibility)
	huma.Register(api, huma.Operation{
		OperationID: "stopTask", Method: http.MethodPost, Path: "/api/tasks/{id}/stop",
		Summary: "Stop a running task", Tags: []string{"tasks"},
		Description: `Requests cancellation of a task's in-flight work.

The task moves to canceling and then to canceled once every active attempt has reported; it is not stopped synchronously. Poll the task until status reaches canceled. Already-transferred data is left in place.

Returns 409 when the task is already terminal (completed, failed, canceled or deleting), so stopping is not idempotent -- treat that 409 as "already stopped". Owner or admin only.`,
	}, s.humaStopTask)
	huma.Register(api, huma.Operation{
		OperationID: "retryFailedShards", Method: http.MethodPost, Path: "/api/tasks/{id}/retry-failed-shards",
		Summary: "Retry every failed shard of a task", Tags: []string{"tasks"},
		Description: `Resets all failed or interrupted shards of the task back to pending in one transaction and wakes the dispatcher.

Use this instead of paging GET /api/tasks/{id}/shards and calling POST /api/shards/{id}/retry per row: a page only carries the shards it returned, while this covers the whole task. Succeeded, pending and running shards are left alone. A failed or completed task moves back to running and its aggregate counters reset; a running task keeps its live progress.

Shards protected by an independent rcd assignment are excluded and reported as skipped_shards, so one protected shard does not block the rest of the batch. A task with nothing retryable returns retried_shards=0 (and possibly skipped_shards>0) with the rest unchanged. Rejected with 409 when the task is canceled, canceling or deleting, or when its scan manifest was reverted (re-run the task to rebuild it). Owner or admin only; IAM requires dataflux_task:Execute on the task resource.`,
	}, s.humaRetryFailedShards)
	huma.Register(api, huma.Operation{
		OperationID: "listTaskShards", Method: http.MethodGet, Path: "/api/tasks/{id}/shards",
		Summary: "List task shards", Tags: []string{"tasks"},
		Description: `Pages through the task's shards, the unit of parallel work and retry.

Filter by status, by the Worker that owns them, or by path prefix to find a specific shard. The response also reports has_live: when it is false every shard is terminal and the task's progress will not change further.

Inline paths/dirs are omitted to keep responses bounded. Share-token access works here.`,
	}, s.humaListShards)
	huma.Register(api, huma.Operation{
		OperationID: "getShard", Method: http.MethodGet, Path: "/api/shards/{id}",
		Summary: "Get shard details", Tags: []string{"shards"},
		Description: "Returns a single shard's status, assignment, persisted progress and latest error. Inline paths and directories are omitted. Uses the parent task's visibility rules, including authenticated share access. Historical attempts are not loaded.",
	}, s.humaGetShard)
	huma.Register(api, huma.Operation{
		OperationID: "listTaskErrors", Method: http.MethodGet, Path: "/api/tasks/{id}/errors",
		Summary: "List task error history", Tags: []string{"tasks"},
		Description: `Returns the task's recorded failure events, newest first, with the shard, attempt and Worker that reported each one.

Use this after a task reports status=failed: the task's last_error holds only the most recent reason, while this endpoint keeps the history across retries. Pass an item's attempt_id to the shard logs endpoint for the underlying rclone output.`,
	}, s.humaListTaskErrors)
	huma.Register(api, huma.Operation{
		OperationID: "getInsightHistory", Method: http.MethodGet, Path: "/api/tasks/{id}/insight/history",
		Summary: "List insight run history", Tags: []string{"tasks"},
		Description: `Returns the runs a task has completed (each with its totals) plus one page of per-directory snapshots for a selected run.

Defaults to the most recent run; pass ?run=&lt;run_at&gt; to inspect an earlier one. Returns 400 for a task that is not an insight task.`,
	}, s.humaInsightHistory)

	// Create endpoints split by task type
	huma.Register(api, huma.Operation{
		OperationID: "createSyncTask", Method: http.MethodPost, Path: "/api/tasks/sync",
		Summary: "Create a sync task", Tags: []string{"tasks"},
		Description: `Create a bidirectional or unidirectional data sync task between two filesystems.

To copy a large path list from a local file, create the task with manifest_mode=true and filter_type=file_list, then upload the list. The task is held in "importing" until the upload is processed, so it is not dispatched yet. Call these in order:

1. POST /api/tasks/sync with JSON: manifest_mode=true, filter_type=file_list, plus the usual source_fs, destination_fs and other fields. Do not send filter_paths; it cannot be combined with manifest_mode.
2. POST /api/tasks/{id}/paths-file as multipart/form-data with two fields: list_type=file_list and file=@&lt;list.txt&gt; (one path per line). The field order does not matter, but list_type must be present and spelled exactly as shown.
3. GET /api/tasks/{id} and poll until status is no longer "importing" before checking shards.

Recommended settings:
- max_shards_per_worker: 1. Each Worker runs one shard at a time, so a large list does not overload a single Worker's rclone.
- transfers (1-64, default 4): parallel file transfers per shard. Raise it according to network and storage throughput.
- checkers (1-256): parallel checksum checkers. Omit it to use transfers x checkers_ratio, or set it explicitly when you tune it; raise it together with transfers.

Pitfalls:
- filter_type in step 1 and list_type in step 2 must agree. Omitting list_type makes the server split the list as directories ("dir_list"), which produces shards with "(+N)" prefixes and wrong paths.
- The upload only works for a task created with manifest_mode=true (otherwise 409), and only while the task has no active shards.
- Upload returns 202 immediately; the import continues in the background, so a 202 does not mean shards exist.
- The file part is limited to 10 GiB.

Parameter reference (all fields optional except name, source_fs and destination_fs):

Paths
- source_fs / destination_fs: "remote:path". The remote must be visible to the caller and, for a local filesystem remote, path must fall under one of its mount_points. A remote that configures params.dm_path_display accepts the display form, which the server rewrites to params.dm_path_actual before validating and storing.

Data movement
- conflict_policy (default overwrite): overwrite = re-transfer everything (rclone --ignore-times); newest = copy only when the source is newer (--update); skip = leave existing destination files alone (--ignore-existing); checksum = overwrite when MD5 differs (--checksum). A filesystem remote with SFTP enabled turns hash probing off by default for throughput; a checksum task re-enables it for its own copy (a per-job connection-string override) instead of silently degrading the comparison to size-only.
- bw_limit: per-shard bandwidth cap such as "10M", "1G". Empty, "0" or "off" means unlimited.
- transfers (1-64, default 4): parallel file transfers inside one shard.
- checkers (1-256): parallel checksum checkers; omit to derive from transfers x checkers_ratio.
- multi_thread_streams: split individual large files into N streams; useful for a single huge file on a fast link.
- links: copy symbolic links as links (rclone --links). Only supported for same-region filesystem sync tasks; other combinations are rejected at creation time.
- dry_run: run the full pipeline without writing anything, for a sizing rehearsal.

Path selection
- filter_type (default all): all = copy the whole tree; file_list = only the exact paths in filter_paths; dir_list = everything under the directories in filter_paths.
- filter_paths: the list backing file_list / dir_list. Paths may be relative to the source root; absolute paths under the source are relativized by the server.
- dirs_per_shard / files_per_shard: batch size when splitting a dir_list / file_list into shards.
- manifest_mode: create the task in "importing" state and supply the path list afterwards via POST /api/tasks/{id}/paths-file. Must not be combined with filter_paths, and needs a sync or landing task with file_list or dir_list filtering (list_first_copy relaxes the filter requirement).
- list_first_copy: list the source first and then produce file shards from the result; avoids guessing shard boundaries for huge trees. Sync tasks only.
- diff_precheck: run a diff before copying, so only missing or changed files move. Requires a sync task with conflict_policy=skip; works with any filter_type.

Scheduling
- schedule: 5-field cron expression (minute hour day-of-month month day-of-week) for recurring runs. Mutually exclusive with delay_hours. Rejected with 400 when the expression is malformed or can never fire.
- delay_hours: defer the first dispatch by up to 168 hours. Mutually exclusive with schedule.
- priority: dispatch order among queued tasks; higher runs earlier. When omitted, sync and insight use 0 while landing and warmup use -1 (low), so bulk landing/warmup work is dispatched behind sync instead of competing with it. An explicit value, including 0, is honoured.
- pinned_workers: restrict the task's shards to these worker IDs. Unknown, offline, or scheduling-disabled workers are rejected with 409.
- max_shards_per_worker: per-worker shard cap for this task (0 = uncapped). Useful with manifest_mode so one worker is not handed the whole list.

Time zone
- The expression is evaluated in the scheduling server's local time zone, which deployment pins to Asia/Shanghai. "0 2 * * *" means 02:00 China Standard Time (UTC+8), not 02:00 UTC.
- Cron fields carry no time-zone suffix and the control plane uses a single zone for every task. A server started without TZ set falls back to the container default (UTC), which shifts every schedule by the zone offset.
- next_run_at and last_run_at are absolute timestamps in the JSON payload, so clients may render them in any zone. Only the expression itself is zone-bound.

Supported syntax
- "*" any value, "N" exact value, "*/N" every Nth value, "N-M" inclusive range, and comma-separated lists combining those forms.
- Day-of-week uses 0-7 with Sunday as 0. Names ("MON"), seconds, "@daily" macros and combined step/range forms such as "1-5/2" are not supported; they are rejected as invalid.
- day-of-month and day-of-week must both match for a run to fire. Unlike Vixie cron there is no either-field OR semantics, so "0 2 1 * 0" fires only on the 1st of the month when it is also a Sunday.

Recurring-run semantics
- The scheduler polls once a minute and triggers at most once per occurrence. A task that is still running, importing or canceling is skipped, so a long run never overlaps itself: the missed occurrence is not queued, it is dropped and next_run_at moves on.
- Every trigger re-runs the task end to end: shards from the previous run are deleted and rebuilt from a fresh source listing (see POST /api/tasks/{id}/scan). bytes_done, files_done, avg_speed and progress_pct reset at the start of each run, next_run_at advances to the following occurrence, and last_run_at records the trigger time.
- min_age_days is re-evaluated at each dispatch, so a recurring task picks up newly eligible files instead of re-copying the same set.
- dry_run persists across runs: a scheduled task created with dry_run=true dry-runs every occurrence until the flag is cleared.

Scheduling restrictions
- schedule is accepted on plain sync tasks. A task created with manifest_mode, list_first_copy or diff_precheck is rejected with 400, because re-running one has to reset its existing shards rather than regenerate the listing; drive those manually with POST /api/tasks/{id}/scan. A schedule stored on such a task by an older build is ignored by the scheduler rather than executed.
- schedule and delay_hours are mutually exclusive within one request; send one or the other.
- A malformed expression fails the request instead of being stored. Older builds persisted the value and the task then silently never ran.

Filtering by file age
- min_age_days: only copy files not modified for at least N days. Evaluated relative to the dispatch time, so a recurring task re-evaluates on every run; takes precedence over min_age_date.
- min_age_date: only copy files modified before this timestamp (RFC3339). Legacy alternative to min_age_days.

Visibility
- is_public: publish the task to all authenticated users. Owners and admins keep write access; others see it read-only.`,
		DefaultStatus: http.StatusCreated, MaxBodyBytes: maxInlineTaskRequestBytes,
	}, s.humaCreateSyncTask)
	huma.Register(api, huma.Operation{
		OperationID: "createLandingTask", Method: http.MethodPost, Path: "/api/tasks/landing",
		Summary: "Create a landing task", Tags: []string{"tasks"},
		Description:   "Create a landing task (local or S3 source → S3) with direction fixed to a_to_b. destination_fs may be omitted when the source region has a default landing target; the server resolves it as <remote>:<bucket>/<source_region>/<task_id>. Set is_public=true to make the task visible read-only to all authenticated users, like a sync task.",
		DefaultStatus: http.StatusCreated, MaxBodyBytes: maxInlineTaskRequestBytes,
	}, s.humaCreateLandingTask)
	huma.Register(api, huma.Operation{
		OperationID: "createWarmupTask", Method: http.MethodPost, Path: "/api/tasks/warmup",
		Summary: "Create a warmup task", Tags: []string{"tasks"},
		Description:   "Create a warmup task (S3 → local) with direction fixed to b_to_a",
		DefaultStatus: http.StatusCreated, MaxBodyBytes: maxInlineTaskRequestBytes,
	}, s.humaCreateWarmupTask)
	huma.Register(api, huma.Operation{
		OperationID: "createInsightTask", Method: http.MethodPost, Path: "/api/tasks/insight",
		Summary: "Create a capacity insight task", Tags: []string{"tasks"},
		Description: `**This endpoint creates a CAPACITY insight task** -- a source-only scan that lists directories and samples their size. It does not export files, does not produce an attribute manifest and has no destination.

To build an export (attribute) manifest or a diff manifest, use **POST /api/insight/manifests** (operation createInsightManifest). Its documentation follows in full here, so you can decide which API you need without switching tabs.

` + insightCreateParamsDoc + `

` + insightArtifactDoc + insightStatusDoc + `

**Fields that do nothing for a capacity task.** The schema is shared with the sync/landing/export shapes, so these are accepted and validated but have no effect on a scan:

- bw_limit: a capacity scan moves no file bytes, so a bandwidth cap has nothing to throttle.
- transfers / checkers: no file transfer runs; transfer parallelism is unused. Listing concurrency lives on the manifest API as list_concurrency.
- manifest_mode / manifest_storage_fs: uploading a candidate list only means something for an export/diff manifest (POST /api/insight/manifests). manifest_storage_fs is legacy metadata from before artifacts were stored below the Worker directory.
- links: hard links are a copy option and a capacity task copies nothing; sending it is rejected explicitly rather than ignored.`,
		DefaultStatus: http.StatusCreated, MaxBodyBytes: maxInlineTaskRequestBytes,
	}, s.humaCreateInsightTask)

	huma.Register(api, huma.Operation{
		OperationID: "listTasks", Method: http.MethodGet, Path: "/api/tasks",
		Summary: "List tasks", Tags: []string{"tasks"},
		Description: `Returns one page of task summaries, plus facet counts computed over everything the caller can see.

To poll a task's state:
1. Read status. It is the only field you need to branch on: pending / importing / running / canceling / deleting are non-terminal, so keep polling; completed / failed / canceled are terminal, so stop and read last_error when it is failed.
2. For progress while running, read progress_pct (0-100, monotonic within a run). Prefer it over deriving a ratio from shards_done/shards_total, which can lag and are 0 until the task has been split.
3. When status is importing, the manifest is still being split; manifest_produced_shards versus manifest_shards shows that phase. Shards do not run until it commits.
4. Use updated_at as a cheap change cursor: any status or progress change bumps it, so you can skip re-rendering unchanged tasks.

Notes on filtering:
- Facet counts (facets) ignore the filters and pagination, so they can drive filter UI without a second request.
- facets.status reports derived phases (waiting, scanning, running, completed, failed) rather than raw status values; the status query parameter accepts both forms.
- Non-admins see their own tasks plus tasks published with is_public. read_only marks the latter.

Pagination defaults to page 1 / size 10 and size is capped at 100.`,
	}, s.humaListTasks)
	huma.Register(api, huma.Operation{
		OperationID: "listTaskPage", Method: http.MethodGet, Path: "/api/tasks/list/page",
		Summary: "List a page of tasks without facet counts", Tags: []string{"tasks"},
		Description: "Returns one filtered page and its matching total. Use GET /api/tasks/list/facets separately for global filter counts.",
	}, s.humaListTaskPage)
	huma.Register(api, huma.Operation{
		OperationID: "listTaskFacets", Method: http.MethodGet, Path: "/api/tasks/list/facets",
		Summary: "Get filter counts for visible tasks", Description: "Returns task list facets scoped to the authenticated viewer and supplied list filters, ignoring pagination.", Tags: []string{"tasks"},
	}, s.humaTaskFacets)
	huma.Register(api, huma.Operation{
		OperationID: "taskStats", Method: http.MethodGet, Path: "/api/tasks/stats",
		Summary: "Get aggregate task counts", Tags: []string{"tasks"},
		Description: `Returns headline counts for a dashboard: how many tasks the caller can see, how many are in flight, and the per-type breakdown.

Unlike facets on the task list this is a single aggregate, so it is cheap enough to poll for a badge. Scoped to what the caller may see: their own tasks plus any published with is_public, or every task for an admin.`,
	}, s.humaTaskStats)
	huma.Register(api, huma.Operation{
		OperationID: "updateTask", Method: http.MethodPatch, Path: "/api/tasks/{id}",
		Summary: "Update a task", Tags: []string{"tasks"},
		Description: `Patches the scheduling controls of an existing task: cron schedule, min-age filter, priority and the per-Worker shard cap.

Only the fields present in the body change; omitting a field leaves the current value, and sending an empty string or 0 clears it. Paths, filters and task type cannot be changed after creation.

Sending schedule re-evaluates the cron expression against Asia/Shanghai local time and recomputes next_run_at immediately; an explicit empty string clears both the schedule and next_run_at. The same restrictions as creation apply: a malformed expression, or one that can never fire, returns 400 and leaves the task unchanged, and a task created with manifest_mode, list_first_copy or diff_precheck rejects a non-empty schedule because its re-run path resets shards rather than regenerating the listing.

Changing priority or max_shards_per_worker on a completed, failed, canceled or canceling task returns 409, because neither would take effect.`,
	}, s.humaUpdateTask)
	huma.Register(api, huma.Operation{
		OperationID: "scanTask", Method: http.MethodPost, Path: "/api/tasks/{id}/scan",
		Summary: "Rescan a task", Tags: []string{"tasks"},
		Description: `Re-runs a finished task: the source is listed again and fresh shards are produced.

The scan is queued asynchronously, so the response only acknowledges the request; poll the task until it leaves pending and watch progress_epoch change to know a new run started. Rejected with 409 while the task is still running, canceling or deleting. Owner or admin only.`,
	}, s.humaScanTask)
	huma.Register(api, huma.Operation{
		OperationID: "deleteTask", Method: http.MethodDelete, Path: "/api/tasks/{id}",
		Summary: "Delete a task", Tags: []string{"tasks"},
		Description: `Deletes a task and its shards.

Deletion is not immediate: the task first moves to "deleting" while active Worker attempts report, then the rows are removed. The response reflects that, so a client should keep polling the task (or retry the delete) until it is gone because an in-flight delete returns 202 with the tombstone task.

Owner or admin only; a non-owner gets 404, not 403, so IDs cannot be probed.`,
	}, s.humaDeleteTask)
	huma.Register(api, huma.Operation{
		OperationID: "uploadPathsFile", Method: http.MethodPost, Path: "/api/tasks/{id}/paths-file",
		Summary: "Upload a manifest paths file", Tags: []string{"tasks"},
		Description: `Attach the path list to a task created with manifest_mode=true. Returns 202 Accepted with status "importing". The import runs in the background: poll GET /api/tasks/{id} until status is no longer "importing" before reading shards.

Request body is multipart/form-data with three fields. Field order does not matter; a field name that is missing or misspelled falls back to its default (list_type defaults to dir_list), so check the names carefully:

1. list_type (required): "file_list" or "dir_list". Must match the task's filter_type. If it is missing or misspelled the server silently uses dir_list, which splits file paths as directories.
2. file: the manifest text file, one path per line (max 10 GiB). Use either file or source_fs.
3. source_fs: alternative to file, a remote path such as "remote:path/list.txt".

Rules:
- The task must have manifest_mode=true, otherwise 409.
- A task with active shards cannot be re-uploaded (409); stop it first.
- list_type is not part of the task JSON; it is only read from this request.
- A new upload replaces the previous shards.`,
	}, s.humaUploadPathsFile)
	// The multipart schema is documentation only. It must be attached after
	// registration: a non-string schema in Operation.RequestBody makes Huma read
	// the whole body and parse it by Content-Type, which fails for
	// multipart/form-data ("unknown content type") and would also buffer the
	// upload in memory instead of streaming it in handleUploadPathsFile.
	api.OpenAPI().Paths["/api/tasks/{id}/paths-file"].Post.RequestBody = pathsFileRequestBody()
	huma.Register(api, huma.Operation{
		OperationID: "exportInsightCSV", Method: http.MethodGet, Path: "/api/tasks/{id}/insight/export.csv",
		Summary: "Export insight snapshot as CSV", Tags: []string{"tasks"},
		Description: `Downloads the latest insight run as text/csv, one row per directory with its byte and file totals, sorted by size.

Returns 409 when the task has no completed run with persisted snapshots yet, so poll the task status or the insight history before exporting.`,
	}, s.humaExportInsightCSV)
	huma.Register(api, huma.Operation{
		OperationID: "downloadManifestFile", Method: http.MethodGet, Path: "/api/tasks/{id}/manifest-file",
		Summary: "Download a locally uploaded manifest file", Tags: []string{"tasks"},
		Description: `Redirects to the public object URL for the manifest a user uploaded through POST /api/tasks/{id}/paths-file.

Returns 409 while the archive upload is still running or failed, and 404 when the task's manifest came from a remote path or the feature is not configured. The redirect location is public; the caller still needs read access to the task (owner, admin, public task or a valid ?share= token).`,
	}, s.humaDownloadManifestFile)
	huma.Register(api, huma.Operation{
		OperationID: "createInsightManifest", Method: http.MethodPost, Path: "/api/insight/manifests",
		Summary: "Create an export or diff manifest", Tags: []string{"insight"},
		Description: `Creates a data-insight manifest and returns 202 with the task. mode=export produces an attribute manifest; mode=diff compares two sides.

` + insightCreateParamsDoc + `

` + insightArtifactDoc + insightStatusDoc,
	}, s.humaCreateInsightManifest)

	huma.Register(api, huma.Operation{
		OperationID: "listInsightSelection", Method: http.MethodGet, Path: "/api/insight/tasks/{id}/selection",
		Summary: "Page through a pasted candidate list", Tags: []string{"insight"},
		Description: `Returns one page of the inline (pasted) candidate list a manifest was created with.

The content is never inlined in the task payload -- a 200k-line paste is megabytes and the detail page would pay for it on every poll. selection_path_count on the task says how many there are, so a client can show "N paths" before deciding to page through them.

Only lists created inline are stored. A list read from a remote file has no content here; read the file at selection_path instead.

Query: ?page (1-based, default 1) and ?size (default 200, maximum 1000). The body is {"total": int, "page": int, "size": int, "items": [string]} where items are the paths in the order they were pasted.`,
	}, s.humaListInsightSelection)

	huma.Register(api, huma.Operation{
		OperationID: "downloadInsightAttrsFile", Method: http.MethodGet, Path: "/api/insight/manifests/{id}/attrs-file",
		Summary: "Download an exported attribute manifest", Tags: []string{"insight"},
		Description: `Redirects to the public object URL for the attribute TSV of an export manifest (attrs_path).

Returns 404 when the task produced no attribute artifact -- including the passthrough branch, where output_path points at the listing itself -- and when no attribute TSV was requested.

` + insightArtifactDoc + insightArtifactDownloadDoc,
	}, s.humaDownloadInsightAttrsFile)
	huma.Register(api, huma.Operation{
		OperationID: "downloadInsightIssuesFile", Method: http.MethodGet, Path: "/api/insight/manifests/{id}/issues-file",
		Summary: "Download the anomaly list", Tags: []string{"insight"},
		Description: `Redirects to the public object URL for the anomaly file (attrs_issues_path): one "path&lt;TAB&gt;reason&lt;TAB&gt;detail" line per entry that did not come out clean.

Two kinds of anomaly share that one file, because they answer the same question -- what should I look at after this run:
- an entry that produced no row: missing, non_regular, stat_failed, outside_root;
- an entry that produced a row but could not be checksummed: checksum_unstable (a virtual file, which no re-run can fix), checksum_changed (modified while it was read) and read_failed (the detail says why).

So it answers both "why is attrs_lines smaller than my list" and "which rows are ERR:" without opening the TSV. The TSV itself carries the same information: one row per input line, with the status column first.

Returns 404 when the run had no anomalies (the file is not written then) and when object storage is not configured.

` + insightArtifactDoc + insightArtifactDownloadDoc,
	}, s.humaDownloadInsightIssuesFile)
	huma.Register(api, huma.Operation{
		OperationID: "getInsightTask", Method: http.MethodGet, Path: "/api/insight/tasks/{id}",
		Summary: "Get an export or diff manifest", Tags: []string{"insight"},
		Description: `Returns one data-insight manifest with the fields the detail page needs: status, stage, progress, counters, artifact paths and archive state.

Distinguish three kinds of path. The result manifest (output_path) is the file the task exists to produce. The attribute TSV (attrs_path) adds the requested attributes behind a leading status column. The anomaly list (attrs_issues_path) explains every entry that did not come out clean -- one that produced no row, or one whose checksum failed; it is absent when the run had neither. They live on the processor Worker and are downloaded through the attrs-file and issues-file endpoints.

Counters: attrs_lines counts rows that name a real file. attrs_missing and attrs_skipped count entries that produced no row -- for file_list they also appear as status rows in the TSV, and in every mode they appear in the side file. hash_errors counts rows whose md5 cell is ERR:.

` + insightArtifactDoc + insightStatusDoc,
	}, s.humaGetInsightTask)

	huma.Register(api, huma.Operation{
		OperationID: "listRemotes",
		Method:      http.MethodGet,
		Path:        "/api/remotes",
		Summary:     "List remotes",
		Tags:        []string{"remotes"},
		Description: "Returns all configured storage remotes. Each remote's params.dm_region identifies the region (idc, volcengine, aliyun, tencent) where the storage is located. The scheduler uses dm_region to match remotes with workers in the same region for local-path access, falling back to SFTP cross-region transfer when no same-region worker is available.",
	}, s.humaListRemotes)
	huma.Register(api, huma.Operation{
		OperationID: "getRemote",
		Method:      http.MethodGet,
		Path:        "/api/remotes/{id}",
		Summary:     "Get a remote",
		Tags:        []string{"remotes"},
		Description: "Returns a single remote by ID. The params.dm_region field (idc, volcengine, aliyun, tencent) indicates the remote's physical region. Workers in the same region can access the remote's paths directly; cross-region access requires SFTP mapping configured in the remote's params.",
	}, s.humaGetRemote)
	huma.Register(api, huma.Operation{
		OperationID: "listRemoteDefaults",
		Method:      http.MethodGet,
		Path:        "/api/remote-defaults",
		Summary:     "List server-provided remote parameter defaults",
		Tags:        []string{"remotes"},
		Description: `Returns the rclone parameter defaults the server offers for each backend type, from the [remote_defaults.*] sections of the server configuration.

The remote form renders one switch per candidate. Accepting a candidate writes it into the remote's params; declining it records the key in params.dm_defaults_disabled, so the decision stays visible and can be changed later. Existing remotes are never modified by a configuration change: send defaults_disabled on update to turn a default off or on after the fact.

Backend types are reported by effective rclone type, so a filesystem remote with SFTP enabled is offered the sftp candidates.`,
	}, s.humaListRemoteDefaults)
}

// registerFsOperations registers the filesystem-browsing operations that the
// sync-task form calls while the user picks paths. GET /api/fs/stat lives here;
// list-dirs and list-files are still served by their stdlib handlers on the mux.
func (s *Server) registerFsOperations(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "statFs",
		Method:      http.MethodGet,
		Path:        "/api/fs/stat",
		Summary:     "Check whether a path exists",
		Tags:        []string{"fs"},
		Description: `Probes a path and reports whether it exists and whether it is a directory.

Two routes answer the probe, chosen by where the data lives:
- A worker-local path (a local remote, or a filesystem remote with SFTP enabled served by a same-region Worker) is answered with a POSIX stat on that Worker. A missing path costs one syscall.
- Everything else (S3 and other network backends, a cross-region SFTP remote) goes through rclone's operations/stat, which behaves the same for VFS-style and bucket-style remotes.

The split matters because rclone resolves a missing path by enumerating its parent directory: on a mount with hundreds of thousands of entries that turns a microsecond question into a multi-second one, and the probe budget then reports a timeout.

The form uses this twice: while browsing a remote to decide whether an entry is a folder, and before submitting a sync task to confirm the chosen source/destination path is usable.

How to address a path:
- Directory browsing sends fs="&lt;remote&gt;:" plus remote="&lt;sub path&gt;".
- Path validation sends the whole path in fs (e.g. "nas:/data/set") and leaves remote empty.
When remote is set, fs must be the bare "remote:" root; when remote is empty the sub path is split out of fs.

A remote configured with params.dm_path_display accepts the display form here and is rewritten to params.dm_path_actual before the probe, so the answer reflects the real storage path.

Responses: 200 with {"exists":false} when the path is definitively absent, or 200 with {"exists":true,"is_dir":&lt;bool&gt;} when it exists. 400 for a missing fs/region, an unknown region, or a path outside the remote's mount_points, 403 when the caller may not use that remote, 502 when the probe is inconclusive (a permission error, a transport failure), 504 when the probe timed out, 503 when no worker can serve the remote's region or the Worker's Agent does not support transient stat probes.

A symlink is reported by what it points at: a link to a directory is a directory. A dangling link still exists, matching rclone. A permission error is never reported as exists=false — callers must render it as "unknown" rather than telling the user the path is gone.

Scope: the probe is confined to the remote's configured mount_points. A path outside them is rejected rather than resolved, and ".." segments are resolved before that check, so they cannot be used to escape. The same restriction applies to list-dirs, list-files and to the manifest source of a task.`,
	}, s.humaFsStat)
}

// pathsFileRequestBody documents the paths-file multipart form. See the note
// at its call site for why it is not part of the huma.Operation literal.
func pathsFileRequestBody() *huma.RequestBody {
	return &huma.RequestBody{
		Required: true,
		Content: map[string]*huma.MediaType{
			"multipart/form-data": {
				Schema: &huma.Schema{
					Type:     "object",
					Required: []string{"list_type"},
					Properties: map[string]*huma.Schema{
						"list_type": {
							Type:        "string",
							Enum:        []any{"file_list", "dir_list"},
							Description: "Must match the task's filter_type. Required: if omitted or misspelled the server silently uses dir_list.",
						},
						"file": {
							Type:        "string",
							Format:      "binary",
							Description: "Manifest text file, one path per line (max 10 GiB). Each line must be a UTF-8 path of at most 4 KiB with no NUL byte; any other content fails the import. Use either file or source_fs.",
						},
						"source_fs": {
							Type:        "string",
							Description: "Alternative to file: a remote path such as remote:path/list.txt.",
						},
						"region": {
							Type:        "string",
							Description: "DEPRECATED: unused parameter, do not use. The region is determined by the source_fs remote's dm_region.",
						},
					},
				},
			},
		},
	}
}

// NewHumaAPI mounts the Huma adapter on the given mux and registers the task
// and filesystem operations. Returning the API lets tests inspect the spec.
func (s *Server) NewHumaAPI(mux *http.ServeMux) huma.API {
	api := humago.New(mux, humaConfig())
	s.registerTaskOperations(api)
	s.registerFsOperations(api)
	s.registerWorkerUpgrade(api)
	s.registerWorkerUpgradeBatches(api)
	s.documentPoolOperations(api)
	documentRCDResolutionOperations(api)
	return api
}

// --- GET /api/remote-defaults ---

type remoteDefaultsCandidate struct {
	Key         string `json:"key" doc:"rclone parameter name, e.g. disable_hashcheck. Accepting the candidate writes key=value into the remote's params."`
	Value       string `json:"value" doc:"Value written into params when the operator accepts this default."`
	Label       string `json:"label" doc:"Short Chinese label for the switch. Falls back to the raw key for a parameter this build has no wording for."`
	Description string `json:"description,omitempty" doc:"What accepting the default trades off, shown under the switch."`
}

type remoteDefaultsTypeView struct {
	Type       string                    `json:"type" doc:"Effective rclone backend type (s3 or sftp). A filesystem remote with SFTP enabled is offered the sftp candidates, because that is how it is pushed to Workers."`
	Candidates []remoteDefaultsCandidate `json:"candidates" doc:"Defaults offered for this backend type. Empty types are omitted from the response."`
}

type remoteDefaultsResponse struct {
	// Types lists only backends that have at least one candidate, so the console
	// does not render an empty section for a backend nobody configured.
	Types []remoteDefaultsTypeView `json:"types" doc:"Backend types that have at least one candidate. A type with no candidates is omitted rather than sent empty."`
}

type listRemoteDefaultsOutput struct {
	Body remoteDefaultsResponse
}

// humaListRemoteDefaults exposes the configured candidates so the console can
// offer them per key. Admin-only: the values are backend tuning parameters.
func (s *Server) humaListRemoteDefaults(ctx context.Context, _ *struct{}) (*listRemoteDefaultsOutput, error) {
	user, aerr := userFromCtx(ctx)
	if aerr != nil {
		return nil, aerr
	}
	if !user.IsAdmin {
		return nil, &apiError{status: http.StatusForbidden, Message: "only admins can read remote parameter defaults"}
	}
	response := remoteDefaultsResponse{Types: []remoteDefaultsTypeView{}}
	for _, backendType := range []string{"s3", "sftp"} {
		candidates := s.remoteDefaults.Candidates(backendType)
		if len(candidates) == 0 {
			continue
		}
		view := remoteDefaultsTypeView{Type: backendType, Candidates: make([]remoteDefaultsCandidate, 0, len(candidates))}
		for _, candidate := range candidates {
			view.Candidates = append(view.Candidates, remoteDefaultsCandidate{
				Key: candidate.Key, Value: candidate.Value,
				Label: candidate.Label, Description: candidate.Description,
			})
		}
		response.Types = append(response.Types, view)
	}
	return &listRemoteDefaultsOutput{Body: response}, nil
}
