package api

import (
	"encoding/json"
	"regexp"
	"time"

	"github.com/microyahoo/dataflux/internal/errtext"
	"github.com/microyahoo/dataflux/internal/model"
)

type taskErrorHistoryResponse struct {
	Items []taskErrorHistoryItem `json:"items" doc:"One page of error events, newest first."`
	Total int                    `json:"total" doc:"Total number of error events for the task, across all pages."`
	Page  int                    `json:"page" doc:"Echo of the effective page number after defaulting."`
	Size  int                    `json:"size" doc:"Echo of the effective page size after defaulting and capping."`
}

type taskErrorHistoryItem struct {
	EventID       string         `json:"event_id" doc:"Unique identifier of this error event."`
	EventType     string         `json:"event_type" doc:"Kind of failure event, e.g. a shard attempt failure or a command failure."`
	TaskID        string         `json:"task_id" doc:"Task the event belongs to."`
	ShardID       string         `json:"shard_id" doc:"Shard that failed. Empty when the failure was not shard-scoped."`
	AttemptID     string         `json:"attempt_id" doc:"Execution attempt that failed; pass it to the shard logs endpoint for that attempt's output."`
	AttemptNumber int            `json:"attempt_number" doc:"1-based attempt counter within the shard, so a retries history reads in order."`
	CommandID     string         `json:"command_id,omitempty" doc:"Agent command that carried the failure. Diagnostic."`
	WorkerID      string         `json:"worker_id" doc:"Worker that reported the failure."`
	AgentEpoch    string         `json:"agent_epoch,omitempty" doc:"Agent session epoch that reported the failure. Diagnostic."`
	Stage         string         `json:"stage,omitempty" doc:"Pipeline stage that failed (e.g. building the file list, transferring, verifying)."`
	Status        string         `json:"status,omitempty" doc:"Status recorded with the event, when it differs from the shard's final state."`
	Error         map[string]any `json:"error" doc:"Structured error payload from the Worker: message plus rclone category, status code and sample paths where available."`
	OccurredAt    time.Time      `json:"occurred_at" doc:"When the failure happened."`
}

type taskDetailView struct {
	MonitoringEnabled bool `json:"monitoring_enabled,omitempty" doc:"Native transfer history is available for this reader."`
	*model.Task
	ReadOnly bool `json:"read_only" doc:"True when the caller may read this task but not modify it (a public task they do not own, or a share-link visitor)."`
	// HasLive is filled by the handler (humaGetTask) from the live-shard read;
	// taskDetail leaves it at the zero value. A new caller must set it, because
	// false reads as "no shard is polling" and stops the UI's refresh loop.
	HasLive bool `json:"has_live" doc:"Whether this task currently has any pending, assigned, dispatched, running, or unknown shard. False also covers tasks with no shards and does not imply success."`
	// SourceRemote / DestinationRemote describe the remotes the task's fs specs
	// point at, resolved server-side against the whole remote table so a
	// published task stays legible to readers who may not use those remotes.
	// Same non-sensitive name/type/region shape as the list view.
	SourceRemote      *remoteRef `json:"source_remote,omitempty" doc:"Remote referenced by source_fs, if any. Present even when the caller may not use that remote."`
	DestinationRemote *remoteRef `json:"destination_remote,omitempty" doc:"Remote referenced by destination_fs, if any. Present even when the caller may not use that remote."`
	// DestinationFromDefault 仅用于前端展示（默认解析出的归档目标端默认隐藏，
	// 点击后才查看）。它按当前绑定实时计算，不持久化，也不参与任何权限判断。
	DestinationFromDefault bool           `json:"destination_from_default,omitempty" doc:"True when destination_fs currently equals the path resolved from the source region's default landing target. Derived on every read, display-only; never an access-control exemption."`
	FilterPathsCount       int            `json:"filter_paths_count,omitempty" doc:"How many paths the task's filter selects. Present when filter_paths is omitted or truncated; use the filter-paths endpoint to page through large lists."`
	ErrorDetail            map[string]any `json:"error_detail,omitempty" doc:"Structured detail of the latest failure (rclone category, status code, sample paths), when one was recorded."`
	ErrorWorkerID          string         `json:"error_worker_id,omitempty" doc:"Worker that reported the latest failure."`
	ErrorShardID           string         `json:"error_shard_id,omitempty" doc:"Shard that reported the latest failure."`
	ErrorAttemptID         string         `json:"error_attempt_id,omitempty" doc:"Attempt that reported the latest failure; use it with the shard logs endpoint."`
	ErrorOccurredAt        *time.Time     `json:"error_occurred_at,omitempty" doc:"When the latest failure happened."`
	// LatestRun is just the most recent execution, enough to render the
	// collapsed history row. The full history is paged through
	// GET /api/tasks/{id}/runs so the detail payload stays small on a task
	// that has run thousands of times.
	LatestRun *model.TaskRun `json:"latest_run,omitempty" doc:"Most recent execution, or omitted when the task has no recorded history. Page the full history with GET /api/tasks/{id}/runs."`
	// RunCount is the total number of recorded executions, so the collapsed row
	// can say how much history exists without fetching it.
	RunCount int `json:"run_count,omitempty" doc:"Total recorded executions across all pages. Zero when the task has never run."`
}

func (s *Server) taskDetail(task *model.Task) taskDetailView {
	return s.taskDetailWithCatalog(s.newRemoteCatalog(), task)
}

// taskDetailWithCatalog is taskDetail against one request-scoped remote
// catalog, avoiding per-lookup store queries for the remote refs and the
// derived destination_from_default hint.
func (s *Server) taskDetailWithCatalog(c *remoteCatalog, task *model.Task) taskDetailView {
	if task == nil {
		return taskDetailView{}
	}
	// Task detail includes FilterPaths for copy/edit workflows, but only when
	// reasonably sized. The dedicated filter-paths endpoint serves large lists.
	viewTask := *task
	// 出口还原（D6）：复制任务预填依赖本响应，带来源标记的路径还原为 alias 形态。
	s.aliasTaskViewWithCatalog(c, &viewTask)
	count := max(viewTask.FilterPathsCount, len(viewTask.FilterPaths))
	view := taskDetailView{
		Task:                   &viewTask,
		FilterPathsCount:       count,
		SourceRemote:           s.remoteRefForFSFrom(c, viewTask.SourceFS),
		DestinationRemote:      s.remoteRefForFSFrom(c, viewTask.DestinationFS),
		DestinationFromDefault: s.landingDestinationFromDefault(c, task),
	}
	if shard := s.Store.LatestShardError(task.ID); shard != nil {
		detail := sanitizeErrorMap(shard.ErrorDetail)
		if detail == nil {
			detail = map[string]any{"user_message": errtext.Redact(shard.LastError)}
		}
		occurredAt := shard.UpdatedAt
		view.ErrorDetail = detail
		view.ErrorWorkerID = shard.WorkerID
		view.ErrorShardID = shard.ID
		view.ErrorAttemptID = shard.AttemptID
		view.ErrorOccurredAt = &occurredAt
	}
	return view
}

var sensitiveKey = regexp.MustCompile(`(?i)(access[_-]?key|secret|password|passwd|credential|authorization|token|cookie|session|private[_-]?key|\bpass\b)`)

func sanitizeErrorJSON(raw json.RawMessage) map[string]any {
	var detail map[string]any
	if len(raw) == 0 || json.Unmarshal(raw, &detail) != nil {
		return map[string]any{"user_message": "工作节点操作失败。"}
	}
	clean := sanitizeErrorMap(detail)
	if clean == nil {
		return map[string]any{"user_message": "工作节点操作失败。"}
	}
	return clean
}

// sanitizeErrorMap exposes only the documented ErrorDetail fields. Unknown
// fields are dropped so future Agent payload additions fail closed.
func sanitizeErrorMap(detail map[string]any) map[string]any {
	if len(detail) == 0 {
		return nil
	}
	out := make(map[string]any, 7)
	for _, key := range []string{"code", "category", "stage", "user_message", "technical_message", "retryable"} {
		value, ok := detail[key]
		if !ok {
			continue
		}
		if text, ok := value.(string); ok {
			value = errtext.Redact(text)
		}
		out[key] = value
	}
	if metadata, ok := detail["metadata"].(map[string]any); ok {
		clean := make(map[string]any, len(metadata))
		for key, value := range metadata {
			if sensitiveKey.MatchString(key) {
				clean[key] = "[REDACTED]"
				continue
			}
			if text, ok := value.(string); ok {
				clean[key] = errtext.Redact(text)
			}
		}
		if len(clean) > 0 {
			out["metadata"] = clean
		}
	}
	return out
}
