package model

import (
	"strings"
	"time"
)

type DiffManifestStatus string

const (
	DiffManifestPending DiffManifestStatus = "pending"
	DiffManifestListing DiffManifestStatus = "listing"
	DiffManifestSorting DiffManifestStatus = "sorting"
	// DiffManifestAttributing is the export_attrs phase: the Worker lstats every
	// listed path and writes the attribute TSV. Export manifests use it instead
	// of sorting; diff manifests run it after comm on the both-sides set.
	DiffManifestAttributing DiffManifestStatus = "attributing"
	DiffManifestComparing   DiffManifestStatus = "comparing"
	DiffManifestCompleted   DiffManifestStatus = "completed"
	DiffManifestFailed      DiffManifestStatus = "failed"
	DiffManifestCanceling   DiffManifestStatus = "canceling"
	DiffManifestCanceled    DiffManifestStatus = "canceled"
)

type DiffManifestSideStatus string

const (
	DiffManifestSidePending   DiffManifestSideStatus = "pending"
	DiffManifestSideListing   DiffManifestSideStatus = "listing"
	DiffManifestSideUploading DiffManifestSideStatus = "uploading"
	DiffManifestSideCompleted DiffManifestSideStatus = "completed"
	DiffManifestSideFailed    DiffManifestSideStatus = "failed"
	DiffManifestSideCanceled  DiffManifestSideStatus = "canceled"
)

const (
	DiffManifestListLocal     = "native_local"
	DiffManifestListRcloneLSF = "rclone_lsf"
	DiffManifestListTypeAll   = "all_files"
	DiffManifestListTypeFiles = "file_list"
	DiffManifestListTypeDirs  = "dir_list"
)

// DiffManifestMode* are the two shapes a manifest task can take. Export is the
// one-sided form (source only) used by the data-insight export; diff compares
// source against destination.
const (
	DiffManifestModeDiff   = "diff"
	DiffManifestModeExport = "export"
)

// DiffManifestTask is the durable pre-processing job that produces a large
// source-minus-destination manifest for a later sync task.
type DiffManifestTask struct {
	ID                string `json:"id"`
	Name              string `json:"name"`
	Owner             string `json:"owner,omitempty"`
	OwnerDisplayName  string `json:"owner_display_name,omitempty"`
	IsPublic          bool   `json:"is_public"`
	ParentTaskID      string `json:"parent_task_id,omitempty"`
	SourceFS          string `json:"source_fs"`
	SourceRegion      string `json:"source_region"`
	DestinationFS     string `json:"destination_fs"`
	DestinationRegion string `json:"destination_region"`
	// ManifestFS is an optional user-provided candidate manifest. Generated
	// inventories and results live under agent.worker_dir.
	ManifestFS string `json:"manifest_fs"`
	// SelectionFS/SelectionPath are reserved for storing the parsed candidate
	// manifest location separately from the original request value.
	SelectionFS   string `json:"selection_fs,omitempty"`
	SelectionPath string `json:"selection_path,omitempty"`
	// SelectionPaths is the inline (pasted) candidate list. Default and
	// preference are deliberately not serialised: it can be megabytes, and the
	// detail view must not carry it. SelectionPathCount is what the view shows;
	// the content comes from the paged selection endpoint.
	//
	// It is also NOT in diffManifestTaskColumns -- loading it on every list query
	// would pay that cost for rows nobody is looking at.
	SelectionPaths              []string               `json:"-"`
	SelectionPathCount          int                    `json:"selection_path_count,omitempty"`
	ListType                    string                 `json:"list_type"`
	SourceListMode              string                 `json:"source_list_mode"`
	DestinationListMode         string                 `json:"destination_list_mode"`
	ListConcurrency             int                    `json:"list_concurrency"`
	SortParallel                int                    `json:"sort_parallel"`
	SortMemory                  string                 `json:"sort_memory"`
	Status                      DiffManifestStatus     `json:"status"`
	SourceStatus                DiffManifestSideStatus `json:"source_status"`
	DestinationStatus           DiffManifestSideStatus `json:"destination_status"`
	SourceWorkerID              string                 `json:"source_worker_id,omitempty"`
	DestinationWorkerID         string                 `json:"destination_worker_id,omitempty"`
	ProcessorWorkerID           string                 `json:"processor_worker_id,omitempty"`
	SourceRawPath               string                 `json:"source_raw_path,omitempty"`
	DestinationRawPath          string                 `json:"destination_raw_path,omitempty"`
	OutputPath                  string                 `json:"output_path,omitempty"`
	SourceMissingPath           string                 `json:"source_missing_path,omitempty"`
	SourceLines                 uint64                 `json:"source_lines,omitempty"`
	DestinationLines            uint64                 `json:"destination_lines,omitempty"`
	DifferenceLines             uint64                 `json:"difference_lines,omitempty"`
	SourceMissingLines          uint64                 `json:"source_missing_lines,omitempty"`
	SourceRawBytes              uint64                 `json:"source_raw_bytes,omitempty"`
	DestinationRawBytes         uint64                 `json:"destination_raw_bytes,omitempty"`
	SourceUploadBytes           uint64                 `json:"source_upload_bytes,omitempty"`
	DestinationUploadBytes      uint64                 `json:"destination_upload_bytes,omitempty"`
	SourceUploadSpeed           float64                `json:"source_upload_speed,omitempty"`
	DestinationUploadSpeed      float64                `json:"destination_upload_speed,omitempty"`
	SourceUploadDurationMS      int64                  `json:"source_upload_duration_ms,omitempty"`
	DestinationUploadDurationMS int64                  `json:"destination_upload_duration_ms,omitempty"`
	SourceUploadJobID           int64                  `json:"source_upload_job_id,omitempty"`
	DestinationUploadJobID      int64                  `json:"destination_upload_job_id,omitempty"`
	SourceStartedAt             *time.Time             `json:"source_started_at,omitempty"`
	SourceCompletedAt           *time.Time             `json:"source_completed_at,omitempty"`
	DestinationStartedAt        *time.Time             `json:"destination_started_at,omitempty"`
	DestinationCompletedAt      *time.Time             `json:"destination_completed_at,omitempty"`
	RawCopyStartedAt            *time.Time             `json:"raw_copy_started_at,omitempty"`
	RawCopyCompletedAt          *time.Time             `json:"raw_copy_completed_at,omitempty"`
	RawCopySkipped              bool                   `json:"raw_copy_skipped"`
	SortStartedAt               *time.Time             `json:"sort_started_at,omitempty"`
	SortCompletedAt             *time.Time             `json:"sort_completed_at,omitempty"`
	CompareStartedAt            *time.Time             `json:"compare_started_at,omitempty"`
	CompareCompletedAt          *time.Time             `json:"compare_completed_at,omitempty"`
	StartedAt                   *time.Time             `json:"started_at,omitempty"`
	CompletedAt                 *time.Time             `json:"completed_at,omitempty"`
	LastError                   string                 `json:"last_error,omitempty"`

	// ---- 数据洞察导出清单的属性产物 ----
	//
	// ExportAttrs 是已规范化、按 canonical 列序的数组。DB 里存逗号串只是存储
	// 细节，不能泄露到 JSON 契约 —— 否则同一个字段名在请求里是数组、响应里是
	// 字符串。ExportHash 是枚举（"" = 关闭，"md5sum" = 算 MD5），不是 bool：
	// 后续换算法（sha256/crc64）只需新增枚举值，协议形状不变。
	ExportAttrs []string `json:"export_attrs,omitempty"`
	ExportHash  string   `json:"export_hash,omitempty"`

	// AttrsPath 是工作节点上 source-files.attrs.tsv 的绝对路径。
	AttrsPath string `json:"attrs_path,omitempty"`
	// AttrsLines 是数据行数，不含表头。
	AttrsLines uint64 `json:"attrs_lines,omitempty"`
	// AttrsBytes 是 attrs 文件的字节数，含表头。
	AttrsBytes uint64 `json:"attrs_bytes,omitempty"`
	// HashBytes 是实际读取并哈希的字节数。
	HashBytes uint64 `json:"hash_bytes,omitempty"`
	// HashErrors 是内容读取失败的文件数（单元格写 ERR:，任务继续）。
	HashErrors uint64 `json:"hash_errors,omitempty"`
	// AttrsMissing 是 stat 返回 ENOENT 被过滤的条目数。
	AttrsMissing uint64 `json:"attrs_missing,omitempty"`
	// AttrsSkipped 是绝对路径前缀校验失败被过滤的条目数。
	AttrsSkipped     uint64     `json:"attrs_skipped,omitempty"`
	AttrsStartedAt   *time.Time `json:"attrs_started_at,omitempty"`
	AttrsCompletedAt *time.Time `json:"attrs_completed_at,omitempty"`

	// ---- 断点续跑（见 tmp/docs/export-attrs-resume-plan.md） ----
	//
	// AttrsDispatchVersion is bumped by the atomic claim that precedes a
	// re-dispatch. It does double duty: it stops two sweeps from dispatching the
	// same task at once, and it fences the LATE result of the command it
	// superseded -- an old command whose result event finally arrives must not
	// overwrite the task the new command is driving.
	AttrsDispatchVersion uint64 `json:"-"`
	// AttrsResumeAttempts bounds re-dispatches. The delivery layer's retry_count
	// cannot: every Agent reconnect resets it to zero, so a long-lived task could
	// retry forever.
	AttrsResumeAttempts int `json:"attrs_resume_attempts,omitempty"`
	// AttrsInterruptedAt records a RECOVERABLE interruption (timeout or process
	// death) as opposed to a failure. Non-nil means "the sweep may re-dispatch
	// this"; the task keeps its attributing status so nothing treats it as done.
	AttrsInterruptedAt *time.Time `json:"attrs_interrupted_at,omitempty"`
	// AttrsPhase separates collecting from merging without a new task status.
	// Empty is the normal collecting phase.
	AttrsPhase string `json:"attrs_phase,omitempty"`

	// AttrsResumed / AttrsResumedRow / AttrsResumeReason are the user-visible
	// outcome of the last attempt: whether it continued from a checkpoint, from
	// which row, and if not, why. The reason is a stable string from the Agent's
	// whitelist; the Server only relays it.
	// AttrsRowsDone / AttrsPathsRows are live counters pushed by the Agent on the
	// best-effort channel on the checkpoint cadence. Absolute, never deltas, so a
	// dropped sample costs freshness rather than accuracy.
	//
	// AttrsRowsDone counts TSV rows written; AttrsPathsRows counts the paths the
	// first stream produced for the second to consume. The denominator is
	// SourceLines, which the listing stage persists; a file_list selection has no
	// listing stage, so its total stays 0 until the pass ends and only the raw row
	// count is meaningful.
	AttrsRowsDone  uint64 `json:"attrs_rows_done,omitempty"`
	AttrsPathsRows uint64 `json:"attrs_paths_rows,omitempty"`

	AttrsResumed      bool   `json:"attrs_resumed,omitempty"`
	AttrsResumedRow   uint64 `json:"attrs_resumed_row,omitempty"`
	AttrsResumeReason string `json:"attrs_resume_reason,omitempty"`

	// AttrsDownloadStatus 是归档到对象存储的状态（复用 tasks 的枚举）。
	AttrsDownloadStatus ManifestDownloadStatus `json:"attrs_download_status,omitempty"`
	AttrsDownloadError  string                 `json:"attrs_download_error,omitempty"`
	// AttrsObjectKey 是对象存储的 key。Internal: never serialized —— 与
	// tasks.manifest_object_key 同规矩，下载统一走鉴权后的 302。
	AttrsObjectKey string `json:"-"`
	// AttrsDownloadUpdatedAt 围栏主备切换后的残留上传。
	AttrsDownloadUpdatedAt time.Time `json:"-"`

	// AttrsIssuesStatus 是异常清单（未产出文件 + 校验失败）的归档状态。对象键不存在这里：
	// 它由 attrs_object_key 的目录 + 固定文件名推导，因为名字是 Server 自己定的。
	AttrsIssuesStatus ManifestDownloadStatus `json:"attrs_issues_status,omitempty"`
	AttrsIssuesError  string                 `json:"attrs_issues_error,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Attrs phase values for DiffManifestTask.AttrsPhase.
//
// The phase is a SUB-STEP of attributing, not a task status: giving it its own
// status would touch the frontend label table, the resume sweep's status filter
// and the timeout path, all for a window that lasts seconds.
//
// There is deliberately no "merge" value: the rows are appended to the final
// artifacts as they are produced, so there is no step the Server could observe
// between collecting and done. A phase value nothing can set would only make
// readers believe a state exists.
const (
	// AttrsPhaseCollect is the normal phase: build the path list, then stat and
	AttrsPhaseCollect = "collect"
	// AttrsPhaseDone means the attrs phase finished and the task completed.
	AttrsPhaseDone = ""
)

// NeedsAttrsPhase reports whether the export pipeline must run the
// export_attrs phase instead of publishing the raw inventory as-is.
//
// The rule lives here, not in the API handler, so the runner, the creation-time
// validator and (later) the diff manifest all ask the same question. It has two
// inputs on purpose:
//
//   - an explicit attribute or hash request always needs the phase;
//   - file_list needs it even with no attributes, because the candidate list
//     must be filtered down to entries that still exist.
//
// Attribute-less all_files/dir_list export is the only shape that skips it: the
// inventory already is "relative to source root, existing files only", so the
// lstat pass would burn 150-600s on 30M files to produce the same paths.
func (t *DiffManifestTask) NeedsAttrsPhase() bool {
	return NeedsAttrsPhase(t.ListType, t.ExportAttrs, t.ExportHash)
}

// NeedsAttrsPhase is the package-level form of DiffManifestTask.NeedsAttrsPhase.
// Creation-time validation asks the question before a task exists, so the rule
// has to be callable from a bare request too.
func NeedsAttrsPhase(listType string, attrs []string, hash string) bool {
	if listType == DiffManifestListTypeFiles {
		return true
	}
	return len(attrs) > 0 || strings.TrimSpace(hash) != ""
}

// IsAttrsResumableStatus reports whether a task is in a state the export-attrs
// resume logic may act on.
//
// pending is included on purpose: a task is INSERTed as pending and only becomes
// listing once its runner goroutine starts. A crash in that window -- or between
// the insert and the goroutine -- leaves a row no runner will ever touch, and
// leaving pending out would make it permanently invisible to the sweep that exists
// to find exactly that.
func IsAttrsResumableStatus(status DiffManifestStatus) bool {
	switch status {
	case DiffManifestPending, DiffManifestListing, DiffManifestAttributing:
		return true
	default:
		return false
	}
}
