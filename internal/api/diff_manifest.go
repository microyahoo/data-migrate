package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"go.uber.org/zap"
)

type buildDiffManifestRequest struct {
	Mode                string `json:"mode"`
	Name                string `json:"name"`
	SourceFS            string `json:"source_fs"`
	SourceRegion        string `json:"source_region"`
	DestinationFS       string `json:"destination_fs"`
	DestinationRegion   string `json:"destination_region"`
	ManifestFS          string `json:"manifest_fs"`
	ListType            string `json:"list_type"`
	SourceListMode      string `json:"source_list_mode"`
	DestinationListMode string `json:"destination_list_mode"`
	ListConcurrency     int    `json:"list_concurrency"`
	SortParallel        int    `json:"sort_parallel"`
	SortMemory          string `json:"sort_memory"`

	// ExportAttrs / ExportHash 只对 mode=export 有意义。
	//
	// ExportAttrs 是数组进数组出（DB 里存逗号串只是存储细节，不能泄露到
	// JSON 契约）。ExportHash 是枚举而非 bool：默认 "" = 关闭、不读文件内容，
	// "md5sum" = 算 MD5。用枚举是为了后续换算法（sha256/crc64）时不改 wire format。
	ExportAttrs []string `json:"export_attrs"`
	ExportHash  string   `json:"export_hash"`

	// SelectionPaths 是内联的候选清单（每行一个相对/绝对路径），与
	// ManifestFS 二选一。粘贴清单走这里，避免为一份小清单创建远端文件。
	//
	// 只有 file_list / dir_list 有意义：all_files 没有候选清单。
	SelectionPaths []string `json:"selection_paths"`
}

// maxInlineSelectionPaths bounds the pasted-list transport.
//
// The list travels inside one Agent command, which is capped by
// server.max_envelope_bytes (4 MiB by default). 200k paths at ~100 bytes each
// is ~20 MiB, so the count cap alone is not the real limit -- the byte cap
// below is. Both exist so a caller gets a clear 400 instead of a command that
// the Agent control plane refuses at publish time.
//
// maxInlineSelectionBytes is deliberately BELOW the envelope limit. The guard
// in agentserver measures the whole ConnectResponse, not just this slice:
// the Envelope wrapper, the Command oneof and this message's other fields (fs,
// job_id, manifest_path, sort_parallel, ...) add framing on top. Budgeting the
// full 4 MiB here would accept a selection that then fails at dispatch with
// errCommandTooLarge -- a 202 followed by an opaque runtime failure, which is
// exactly the diagnostic this validation exists to prevent.
const (
	maxInlineSelectionPaths = 200_000
	// 64 KiB of headroom covers that framing with a wide margin: the fixed
	// fields are a few hundred bytes and never scale with the list.
	maxInlineSelectionBytes = 4<<20 - 64<<10
)

// normalizeSelectionPaths trims, drops blanks and comments, and enforces the
// transport bounds. It returns the paths in input order; de-duplication happens
// on the Worker (sort -u in the materialize phase), because 30M paths would not
// fit in Server memory.
func normalizeSelectionPaths(in []string) ([]string, *apiError) {
	out := make([]string, 0, len(in))
	total := 0
	for _, raw := range in {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		total += len(line) + 1
		if total > maxInlineSelectionBytes {
			return nil, &apiError{status: http.StatusRequestEntityTooLarge,
				Message: fmt.Sprintf("粘贴清单超过 %d KiB 上限，请改用远端 TXT 文件", maxInlineSelectionBytes>>10)}
		}
		out = append(out, line)
	}
	if len(out) > maxInlineSelectionPaths {
		return nil, &apiError{status: http.StatusRequestEntityTooLarge,
			Message: fmt.Sprintf("粘贴清单超过 %d 行上限，请改用远端 TXT 文件", maxInlineSelectionPaths)}
	}
	return out, nil
}

// normalizeExportAttrs de-duplicates, case-folds and reorders the requested
// attributes into canonical order.
//
// The vocabulary itself lives in agentcontract, which the Agent also reads. It
// previously existed here AND there AND in a .proto comment, with nothing
// keeping the three in sync; the Agent silently dropped names it did not know,
// so a drift produced a narrower artifact with no error anywhere.
func normalizeExportAttrs(in []string) ([]string, error) {
	return agentcontract.NormalizeAttrs(in)
}

func (s *Server) handleBuildDiffManifest(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	s.createDiffManifestTask(w, r)
}

// handleCreateInsightManifest exposes the durable manifest workflows from the
// data-insight UI to administrators.
// handleCreateInsightManifest is gated by dataflux_insight:Create (see
// permissionForRequest); the handler itself does not add a role check.
// createDiffManifestTask re-reads the user, validates every filesystem against their
// remote visibility and stamps the owner from the session, so a caller can only
// build a manifest for remotes they can reach.
func (s *Server) handleCreateInsightManifest(w http.ResponseWriter, r *http.Request) {
	s.createDiffManifestTask(w, r)
}

func (s *Server) createDiffManifestTask(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	var req buildDiffManifestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, 400, err)
		return
	}
	if err := model.ValidateTaskNameLength(req.Name); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if s.AgentCommands == nil {
		writeError(w, 503, fmt.Errorf("Agent command gateway is not configured"))
		return
	}
	req.Mode = strings.TrimSpace(req.Mode)
	if req.Mode == "" {
		req.Mode = model.DiffManifestModeDiff
	}
	if req.Mode != model.DiffManifestModeDiff && req.Mode != model.DiffManifestModeExport {
		writeError(w, http.StatusBadRequest, fmt.Errorf("mode must be diff or export"))
		return
	}
	req.SourceFS, req.DestinationFS, req.ManifestFS = strings.TrimSpace(req.SourceFS), strings.TrimSpace(req.DestinationFS), strings.TrimSpace(req.ManifestFS)
	if req.SourceFS == "" || (req.Mode == model.DiffManifestModeDiff && req.DestinationFS == "") {
		writeError(w, http.StatusBadRequest, fmt.Errorf("source_fs is required; destination_fs is required for diff mode"))
		return
	}
	// 入口替换：alias 形态 → 真实形态（在远端可见性校验与工作节点选择之前）。
	s.aliasFSFieldsIn(&req.SourceFS, &req.DestinationFS, &req.ManifestFS)
	// 创建入口由 IAM 动作控制（dataflux_insight:Create），不再有管理员前置判断，
	// 所以远端访问控制与挂载点约束必须在每次创建时生效：只校验访问控制会让持有
	// 任一远端权限的调用方读写该远端挂载点之外的路径。
	for _, fs := range []string{req.SourceFS, req.DestinationFS, req.ManifestFS} {
		if fs == "" {
			continue
		}
		if aerr := s.validateRemoteFS(user, fs); aerr != nil {
			writeError(w, aerr.status, aerr)
			return
		}
	}
	if req.ListType != model.DiffManifestListTypeFiles && req.ListType != model.DiffManifestListTypeDirs && req.ListType != model.DiffManifestListTypeAll {
		writeError(w, 400, fmt.Errorf("list_type must be file_list, dir_list or all_files"))
		return
	}
	// 粘贴清单：与 manifest_fs 二选一。
	//
	// all_files 没有候选清单，传了就是调用方搞错了 list_type。
	if len(req.SelectionPaths) > 0 && req.ListType == model.DiffManifestListTypeAll {
		writeError(w, 400, fmt.Errorf("selection_paths is only valid for file_list and dir_list"))
		return
	}
	if len(req.SelectionPaths) > 0 && req.ManifestFS != "" {
		writeError(w, 400, fmt.Errorf("manifest_fs and selection_paths are mutually exclusive"))
		return
	}
	inline, aerr := normalizeSelectionPaths(req.SelectionPaths)
	if aerr != nil {
		writeError(w, aerr.status, aerr)
		return
	}
	req.SelectionPaths = inline
	if req.ListConcurrency <= 0 {
		req.ListConcurrency = 32
	}
	if req.SortParallel <= 0 {
		req.SortParallel = 32
	}
	if req.SortMemory == "" {
		req.SortMemory = "4G"
	}
	if req.SourceListMode != "" && !validDiffListMode(req.SourceListMode) {
		writeError(w, 400, fmt.Errorf("unsupported list mode"))
		return
	}
	src, err := s.schedulableClientForFS(req.SourceFS, req.SourceRegion)
	if err != nil {
		writeError(w, 503, fmt.Errorf("select source Worker: %w", err))
		return
	}
	if req.SourceListMode == "" {
		req.SourceListMode = diffListModeForFS(src.FS)
	}
	if err := s.validateExportAttrsRequest(&req, src); err != nil {
		writeError(w, err.status, err)
		return
	}
	var dst *listWorkerSelection
	if req.Mode == model.DiffManifestModeDiff {
		if req.DestinationListMode != "" && !validDiffListMode(req.DestinationListMode) {
			writeError(w, 400, fmt.Errorf("unsupported destination list mode"))
			return
		}
		dst, err = s.schedulableClientForFS(req.DestinationFS, req.DestinationRegion)
		if err != nil {
			writeError(w, 503, fmt.Errorf("select destination Worker: %w", err))
			return
		}
		if req.DestinationListMode == "" {
			req.DestinationListMode = diffListModeForFS(dst.FS)
		}
	}
	stagingFS, manifestPath := "", ""
	if req.ListType != model.DiffManifestListTypeAll && len(req.SelectionPaths) == 0 {
		if req.ManifestFS == "" {
			writeError(w, http.StatusBadRequest, fmt.Errorf("manifest_fs or selection_paths is required for file_list and dir_list"))
			return
		}
		stagingFS, manifestPath, err = s.resolveDiffSelectionForWorkers(r.Context(), req.ManifestFS, src.Worker, dst)
		if err != nil {
			writeError(w, 400, err)
			return
		}
	}
	now := time.Now().UTC()
	id := newID("diff")
	manifestFS := req.ManifestFS
	if stagingFS != "" {
		manifestFS = remotePathForLog(stagingFS, manifestPath)
	}
	task := &model.DiffManifestTask{ID: id, Name: req.Name, Owner: user.OwnershipID(), OwnerDisplayName: user.DisplayName, SourceFS: req.SourceFS, SourceRegion: req.SourceRegion, DestinationFS: req.DestinationFS, DestinationRegion: req.DestinationRegion, ManifestFS: manifestFS, ListType: req.ListType, SourceListMode: req.SourceListMode, DestinationListMode: req.DestinationListMode, ListConcurrency: req.ListConcurrency, SortParallel: req.SortParallel, SortMemory: req.SortMemory, Status: model.DiffManifestPending, SourceStatus: model.DiffManifestSidePending, DestinationStatus: model.DiffManifestSidePending, SourceWorkerID: src.Worker.ID, CreatedAt: now, UpdatedAt: now,
		// 属性列必须从请求拷进任务：runExportManifestTask 读的是 t.ExportAttrs，
		// 漏了这一步会让 attrs 阶段按「空列表」跑成只有 path 一列，且非 file_list
		// 的任务还会误走直通分支。
		ExportAttrs: append([]string(nil), req.ExportAttrs...),
		ExportHash:  req.ExportHash,
	}
	task.SelectionFS, task.SelectionPath = stagingFS, manifestPath
	if req.Mode == model.DiffManifestModeExport {
		task.DestinationStatus = model.DiffManifestSideCompleted
		task.ProcessorWorkerID = src.Worker.ID
	} else {
		task.DestinationWorkerID = dst.Worker.ID
	}
	if err := s.Store.CreateDiffManifestTask(task); err != nil {
		writeError(w, 500, err)
		return
	}
	// Persist the pasted list. Without it the detail page cannot say what the
	// task was asked to export, and a copied task has nothing to refill from --
	// which is exactly how a copy ended up exporting zero files.
	if len(req.SelectionPaths) > 0 {
		if err := s.Store.SetDiffManifestSelectionPaths(r.Context(), task.ID, req.SelectionPaths); err != nil {
			// The task already runs from the in-memory copy; failing the request
			// now would leave an orphan task behind. Record and continue.
			logging.FromContextWithOf(r.Context(), s.log(), logging.LogContext{TaskID: task.ID}).Warn(
				"manifest create: persist inline selection failed", logging.Err(err))
		} else {
			task.SelectionPathCount = len(req.SelectionPaths)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	entry := &manifestImportEntry{cancel: cancel, done: done}
	s.manifestImports.Store(task.ID, entry)
	// Reply before the asynchronous runner mutates its task snapshot；响应用视图
	// 还原（与列表/详情同一口径），不修改后台任务对象。
	writeJSON(w, http.StatusAccepted, s.aliasDiffManifestView(task))
	go func() {
		defer close(done)
		defer cancel()
		defer s.manifestImports.CompareAndDelete(task.ID, entry)
		if req.Mode == model.DiffManifestModeExport {
			s.runExportManifestTask(ctx, task, src, stagingFS, manifestPath, req.SelectionPaths)
		} else {
			s.runDiffManifestTaskContext(ctx, task, src, dst, stagingFS, manifestPath, req.SelectionPaths)
		}
	}()
}
func validDiffListMode(v string) bool {
	return v == model.DiffManifestListLocal || v == model.DiffManifestListRcloneLSF
}

func diffListModeForFS(fs string) string {
	if filepath.IsAbs(strings.TrimSpace(fs)) {
		return model.DiffManifestListLocal
	}
	return model.DiffManifestListRcloneLSF
}
func (s *Server) handleListDiffManifests(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	s.writeDiffManifestTasks(w)
}
func (s *Server) handleGetDiffManifest(w http.ResponseWriter, r *http.Request) {
	if _, ok := requireAdmin(w, r); !ok {
		return
	}
	task, err := s.lookupDiffManifestTask(r.Context(), r.PathValue("id"))
	if err != nil {
		writeManifestReadError(w, err)
		return
	}
	if task == nil {
		writeError(w, 404, fmt.Errorf("diff manifest task %s not found", r.PathValue("id")))
		return
	}
	writeJSON(w, 200, task)
}

func writeManifestReadError(writer http.ResponseWriter, err error) {
	writeError(writer, http.StatusInternalServerError, &apiError{
		status: http.StatusInternalServerError, Message: "query manifest task failed",
		cause: logging.WithErrorStage("lookup_diff_manifest", err),
	})
}

func (s *Server) writeDiffManifestTasks(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, map[string]any{"items": s.Store.ListDiffManifestTasks()})
}

func splitDiffManifestFSPath(spec string) (string, string) {
	spec = strings.TrimSpace(spec)
	if i := strings.IndexByte(spec, ':'); i > 0 {
		return spec[:i+1], strings.TrimSpace(spec[i+1:])
	}
	return "/", strings.TrimLeft(spec, "/")
}

// runExportManifestTask is the single-sided form of a diff manifest. The
// source Worker lists the requested files, sorts and de-duplicates them, then
// retains the result below its worker_dir.
// parent must not carry a TaskID for a different task: FromContextWith lets
// existing context values win, so a foreign ID would hide t.ID in every log.
// inline carries a pasted selection. It is non-nil only when the caller used
// selection_paths instead of manifest_fs; the two are mutually exclusive.
func (s *Server) runExportManifestTask(parent context.Context, t *model.DiffManifestTask, src *listWorkerSelection, stagingFS, manifestPath string, inline []string) {
	now := time.Now().UTC()
	t.Status = model.DiffManifestListing
	t.StartedAt, t.SourceStartedAt, t.UpdatedAt = &now, &now, now
	t.SourceStatus = model.DiffManifestSideListing
	s.saveDiffManifestTask(t, "export listing started")
	logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("manifest export: dispatch source list",
		zap.String("worker_id", src.Worker.ID),
		zap.String("region", src.Worker.Region),
		zap.String("fs", src.FS),
		zap.String("list_mode", t.SourceListMode),
		zap.String("list_type", t.ListType),
		zap.String("raw_path", "insight-tasks/"+t.ID+"/source/inventory.raw.txt"),
	)

	ctx, cancel := context.WithTimeout(parent, manifestBuildBudget)
	defer cancel()

	// file_list 跳过 list：用户已经给了文件清单，视为存在。改用
	// build_diff_inventory 的 materialize 子阶段只物化 selection（并 sort -u
	// 去重），拿到绝对路径后直接进 attrs 阶段。
	listPath := ""
	if t.ListType == model.DiffManifestListTypeFiles {
		materializeCommand := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, Action: &agentv1.Command_BuildDiffInventory{BuildDiffInventory: &agentv1.BuildDiffInventory{
			ManifestFs:          stagingFS,
			ManifestPath:        manifestPath,
			ListType:            t.ListType,
			JobId:               t.ID,
			RemoteConfigVersion: src.Worker.EffectiveConfigVersion,
			Phase:               agentcontract.DiffInventoryPhaseMaterialize,
			SortParallel:        uint32(t.SortParallel),
			SortMemory:          t.SortMemory,
			// 粘贴清单直接内联下发；远端 TXT 走 manifest_fs。
			SelectionPaths: append([]string(nil), inline...),
		}}}
		if len(inline) == 0 {
			materializeCommand.GetBuildDiffInventory().LocalManifestPath = s.selectionLocalPath(parent, stagingFS, manifestPath, src.Worker)
		}
		var materialized agentv1.DiffInventoryResult
		if err := s.executeDiffCommand(ctx, src.Worker.ID, "build_diff_inventory", materializeCommand, &materialized); err != nil {
			done := time.Now().UTC()
			t.Status, t.SourceStatus, t.LastError, t.CompletedAt, t.SourceCompletedAt, t.UpdatedAt = model.DiffManifestFailed, model.DiffManifestSideFailed, err.Error(), &done, &done, done
			logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("manifest export: materialize selection failed",
				zap.String("worker_id", src.Worker.ID),
				logging.Err(err),
			)
			s.saveDiffManifestTask(t, "export materialize failed")
			return
		}
		listPath = materialized.LocalPath
		t.SourceRawPath = listPath
		// source_lines 的语义是「源端有多少个存在的文件」，file_list 要等
		// attrs 阶段过滤完才知道，所以这里先留 0（与旧管线在列举前一致）。
		// DifferenceLines 同理，见下方 attrs 结果处理。
		materializedAt := time.Now().UTC()
		t.SourceStatus, t.SourceCompletedAt = model.DiffManifestSideCompleted, &materializedAt
		s.saveDiffManifestTask(t, "export selection materialized")
	} else {
		selectionFS, selectionPath := stagingFS, manifestPath
		listCommand := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, Action: &agentv1.Command_BuildDiffInventory{BuildDiffInventory: &agentv1.BuildDiffInventory{Fs: src.FS, ManifestFs: selectionFS, ManifestPath: selectionPath, ListType: t.ListType, StagingPath: "raw/source.txt", JobId: t.ID, RemoteConfigVersion: src.Worker.EffectiveConfigVersion, ListMode: t.SourceListMode, ListConcurrency: uint32(t.ListConcurrency), Phase: agentcontract.DiffInventoryPhaseList, SelectionPaths: append([]string(nil), inline...)}}}
		var inventory agentv1.DiffInventoryResult
		if len(inline) == 0 {
			listCommand.GetBuildDiffInventory().LocalManifestPath = s.selectionLocalPath(parent, stagingFS, manifestPath, src.Worker)
		}
		if err := s.executeDiffCommand(ctx, src.Worker.ID, "build_diff_inventory", listCommand, &inventory); err != nil {
			done := time.Now().UTC()
			t.Status, t.SourceStatus, t.LastError, t.CompletedAt, t.SourceCompletedAt, t.UpdatedAt = model.DiffManifestFailed, model.DiffManifestSideFailed, err.Error(), &done, &done, done
			logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("manifest export: source listing failed",
				zap.String("worker_id", src.Worker.ID),
				logging.Err(err),
			)
			s.saveDiffManifestTask(t, "export listing failed")
			return
		}
		listPath = inventory.LocalPath
		listedAt := time.Now().UTC()
		t.SourceLines, t.SourceRawBytes = inventory.Lines, inventory.RawBytes
		t.SourceRawPath = inventory.LocalPath
		t.SourceMissingPath, t.SourceMissingLines = inventory.MissingPath, inventory.MissingLines
		t.SourceStatus, t.SourceCompletedAt = model.DiffManifestSideCompleted, &listedAt
		s.saveDiffManifestTask(t, "export listing complete")
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("manifest export: source listing completed",
			zap.String("worker_id", src.Worker.ID),
			zap.Uint64("lines", inventory.Lines),
			zap.Uint64("bytes", inventory.RawBytes),
		)
	}

	// 直通分支：无 attrs、无 hash、非 file_list 时 inventory.raw.txt 已经是
	// 「相对源根 + 只含存在文件」的形态，直接把它作为交付物即可 —— 不做 lstat
	// 遍历（30M 文件要 150-600 s，换零信息），也不拷贝。
	//
	// 注意：此时 output_path 指向 .../processor/inventory.raw.txt，不是
	// .../processor/source-files.txt。下游按 output_path 取，不要按文件名猜。
	if !t.NeedsAttrsPhase() {
		done := time.Now().UTC()
		t.OutputPath = listPath
		// 直通把 inventory.raw.txt 直接作为交付物，所以结果行数就是它的行数。
		// manifestView 对导出清单用 DifferenceLines 当「文件数」，漏掉这一行会
		// 让已完成的导出任务在列表里显示 0 个文件。
		t.DifferenceLines = t.SourceLines
		// The source side is finished: leaving it at "listing" makes the detail page
		// report "源端列举状态: listing" for a task that completed.
		t.SourceStatus = model.DiffManifestSideCompleted
		t.Status, t.CompletedAt, t.UpdatedAt = model.DiffManifestCompleted, &done, done
		s.saveDiffManifestTask(t, "export completed (passthrough)")
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("manifest export: completed (passthrough)",
			zap.String("worker_id", src.Worker.ID),
			zap.String("output_path", listPath),
		)
		return
	}

	// attrs 阶段。
	s.runExportAttrsStage(ctx, t, src, listPath)

	// 归档（失败不影响终态）。
	s.archiveInsightAttrs(ctx, t, src.Worker)
}

// runExportManifestAttrsOnly re-runs just the attrs stage for a task that is
// already in attributing.
//
// It exists for the resume sweep: after a Server restart the inventory is still
// on the Worker (the listing stage completed and recorded it), so re-listing
// would re-walk a tree of millions of entries to reproduce a file that already
// exists. The Agent resumes from its own checkpoint, so the attrs stage is the
// only one that has to run again.
func (s *Server) runExportManifestAttrsOnly(parent context.Context, t *model.DiffManifestTask, src *listWorkerSelection) {
	// Registration is the CALLER's job (see redispatchInsightTask), matching how
	// the create-task path does it: the entry carries the cancel func and the done
	// channel that insight_cancel.go waits on. Registering here would either
	// duplicate that or -- worse -- replace the caller's entry, leaving the cancel
	// path holding a channel nobody closes.
	if t.SourceRawPath == "" {
		// Nothing to attribute: the listing stage never recorded an inventory, so
		// this is a task that has not produced anything yet. Fall back to the full
		// pipeline instead of failing here.
		s.runExportManifestTask(parent, t, src, t.SelectionFS, t.SelectionPath, nil)
		return
	}
	ctx, cancel := context.WithTimeout(parent, manifestBuildBudget)
	defer cancel()
	s.runExportAttrsStage(ctx, t, src, t.SourceRawPath)
	s.archiveInsightAttrs(ctx, t, src.Worker)
}

// runExportAttrsStage dispatches the export_attrs phase and applies its result.
//
// Shared by the normal pipeline and the resume sweep so the two cannot disagree
// about what a result means (see applyAttrsResult).
func (s *Server) runExportAttrsStage(
	ctx context.Context,
	t *model.DiffManifestTask,
	src *listWorkerSelection,
	listPath string,
) {
	// Own budget: the parent context covers the whole pipeline, whose listing
	// stage may legitimately take many hours. The attrs phase has a known bound,
	// so it gets its own ceiling (see exportAttrsBudget).
	ctx, cancel := context.WithTimeout(ctx, exportAttrsBudget)
	defer cancel()

	attrsStarted := time.Now().UTC()
	t.Status, t.AttrsStartedAt, t.UpdatedAt = model.DiffManifestAttributing, &attrsStarted, attrsStarted
	t.AttrsPhase = model.AttrsPhaseCollect
	s.saveDiffManifestTask(t, "export attrs started")
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Info("manifest export: dispatch export attrs",
		zap.String("worker_id", src.Worker.ID),
		zap.Strings("attrs", t.ExportAttrs),
		zap.String("hash", t.ExportHash),
		zap.String("source_root", src.FS),
		zap.String("source_root_display", s.displayPathForResolved(src.FS)),
		zap.String("manifest_path", listPath),
		zap.Uint64("dispatch_version", t.AttrsDispatchVersion),
	)

	attrsCommand := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, Action: &agentv1.Command_BuildDiffManifest{BuildDiffManifest: &agentv1.BuildDiffManifest{
		ManifestPath:        listPath,
		JobId:               t.ID,
		RemoteConfigVersion: src.Worker.EffectiveConfigVersion,
		Phase:               agentcontract.DiffManifestPhaseExportAttrs,
		ListType:            t.ListType,
		ExportAttrs:         append([]string(nil), t.ExportAttrs...),
		ExportHash:          t.ExportHash,
		HashConcurrency:     uint32(s.exportAttrConcurrency()),
		SourceRoot:          src.FS,
		SourceRootDisplay:   s.displayPathForResolved(src.FS),
		DispatchVersion:     t.AttrsDispatchVersion,
		// Named, not implied: the diff manifest runs this phase once per side in the
		// same job directory, and each side must own its artifacts and checkpoint.
		OutPrefix: agentcontract.OutPrefixSource,
	}}}
	var attrs agentv1.DiffManifestResult
	attrsErr := s.executeDiffCommand(ctx, src.Worker.ID, "build_diff_manifest", attrsCommand, &attrs)
	done := time.Now().UTC()
	// completed_at is set per branch below. Setting it here stamped a finish time
	// on a task that stays `attributing` for a retry, and the detail view shows
	// that field.
	t.UpdatedAt = done

	// A late result from a superseded dispatch must not overwrite the task the
	// current dispatch is driving (see ClaimDiffManifestAttrsDispatch).
	if attrs.DispatchVersion != 0 && attrs.DispatchVersion != t.AttrsDispatchVersion {
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Warn(
			"manifest export: ignoring result from a superseded dispatch",
			zap.Uint64("result_dispatch_version", attrs.DispatchVersion),
			zap.Uint64("task_dispatch_version", t.AttrsDispatchVersion))
		return
	}
	if attrs.Executed != nil && !attrs.GetExecuted() {
		// Another execution held the same (job, phase, prefix); this command
		// produced nothing. Never write zeros onto the task.
		//
		// What happens next depends on whether anything will retry:
		//
		//   export: the resume sweep re-dispatches it, so leaving the task
		//           attributing is correct -- the live command's result will be
		//           collected by the next pass.
		//
		//   diff:   there is no sweep for diff tasks (it skips anything with a
		//           DestinationWorkerID), so returning quietly would leave the task
		//           attributing forever -- the exact bug this recovery work exists
		//           to fix, reached through a different door. Fail it loudly instead
		//           so the operator sees it. This is temporary: when diff gets its
		//           own dispatcher, this branch becomes "leave it for the sweep"
		//           like the export path.
		if t.DestinationWorkerID != "" {
			done := time.Now().UTC()
			t.Status = model.DiffManifestFailed
			t.LastError = "另一条命令正在执行同一 stage；差异清单暂无自动重试，请重新运行任务"
			t.CompletedAt, t.UpdatedAt = &done, done
			s.saveDiffManifestTask(t, "export attrs skipped: no recovery path for diff tasks")
			logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Warn(
				"diff manifest attrs skipped by the process mutex; failing because no retry path exists",
				zap.String("worker_id", src.Worker.ID))
			return
		}
		t.LastError = "本阶段正由另一条命令执行，本次跳过"
		interrupted := time.Now().UTC()
		t.AttrsInterruptedAt = &interrupted
		t.CompletedAt, t.AttrsCompletedAt = nil, nil
		s.saveDiffManifestTask(t, "export attrs skipped: already running")
		return
	}
	if attrsErr != nil {
		if isResumableAttrsError(attrsErr) {
			// Timeout or process death: keep attributing so the sweep can retry.
			// The checkpoint lives on the Worker, so a retry continues rather
			// than restarting.
			t.AttrsInterruptedAt = &done
			t.CompletedAt, t.AttrsCompletedAt = nil, nil
			t.LastError = "属性采集被中断（超时或 Agent 重启），将在下一轮重试（已保留断点）"
			s.saveDiffManifestTask(t, "export attrs interrupted; awaiting resume")
			logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Warn(
				"manifest export: export attrs interrupted, awaiting resume",
				zap.String("worker_id", src.Worker.ID),
				logging.Err(attrsErr))
			return
		}
		t.Status, t.LastError = model.DiffManifestFailed, attrsErr.Error()
		t.CompletedAt, t.AttrsCompletedAt = &done, &done
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Error("manifest export: export attrs failed",
			zap.String("worker_id", src.Worker.ID),
			logging.Err(attrsErr),
		)
		s.saveDiffManifestTask(t, "export attrs failed")
		return
	}
	s.applyAttrsResult(t, &attrs)
	t.AttrsPhase = model.AttrsPhaseDone
	t.SourceStatus = model.DiffManifestSideCompleted
	t.Status = model.DiffManifestCompleted
	t.CompletedAt, t.AttrsCompletedAt = &done, &done
	s.saveDiffManifestTask(t, "export attrs complete")
	// The whole-row save keeps the greater counter on purpose (a concurrent
	// progress sample must not be lost), so the final file count needs its own
	// targeted write. Without it a finished task with anomalies reports more rows
	// than the list had lines.
	if err := s.Store.NormalizeDiffManifestAttrsRows(ctx, t.ID, t.AttrsLines); err != nil {
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Warn(
			"manifest export: normalize attrs rows failed", logging.Err(err))
	}
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Info("manifest export: completed",
		zap.String("worker_id", src.Worker.ID),
		zap.Uint64("lines", t.AttrsLines),
		zap.Uint64("bytes", t.AttrsBytes),
		zap.Uint64("hash_bytes", t.HashBytes),
		zap.Uint64("hash_errors", t.HashErrors),
		zap.Uint64("missing", t.AttrsMissing),
		zap.Uint64("skipped", t.AttrsSkipped),
		zap.Bool("resumed", t.AttrsResumed),
		zap.Uint64("resumed_from_row", t.AttrsResumedRow),
		zap.String("resume_reason", t.AttrsResumeReason),
		zap.String("attrs_path", t.AttrsPath),
		zap.String("output_path", t.OutputPath),
	)
}

// isResumableAttrsError separates an INTERRUPTION from a FAILURE.
//
// A timeout or a dead Agent is recoverable: the checkpoint is on the Worker's
// disk, so the next dispatch continues instead of restarting. An invalid
// argument or a corrupt manifest is not, and retrying it would just burn another
// budget.
func isResumableAttrsError(err error) bool {
	if err == nil {
		return false
	}
	// A user cancel is not an interruption. The cancel path owns the status
	// transition; writing "interrupted, will retry" here would only be saved from
	// causing damage by the canceling short-circuit in saveDiffManifestTask, and a
	// correctness guarantee that depends on another function's guard is not one.
	if errors.Is(err, context.Canceled) {
		return false
	}
	// A deadline is our own budget expiring. The Agent keeps its checkpoint, so a
	// retry continues instead of restarting.
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// Only markers the Agent emits deliberately, by name.
	//
	// Deliberately NOT "unavailable" or "connection": those read as transient but
	// are equally what a revoked permission, an unmounted path or a bad rclone
	// remote looks like from here. Retrying those burns 3 attempts x 6h -- 18h of
	// a progress bar that will not move, before the user is told anything. If a
	// transient network drop should be retryable, the Agent must say so with an
	// explicit code; guessing from a substring gets the classification backwards
	// in exactly the case that matters.
	message := strings.ToLower(err.Error())
	for _, marker := range []string{
		"job_interrupted",
		"result_lost",
		"agent_restart",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

func (s *Server) runDiffManifestTask(t *model.DiffManifestTask, src, dst *listWorkerSelection, stagingFS, manifestPath string) {
	s.runDiffManifestTaskContext(context.Background(), t, src, dst, stagingFS, manifestPath, nil)
}

// parent must not carry a TaskID for a different task; see runExportManifestTask.
func (s *Server) runDiffManifestTaskContext(parent context.Context, t *model.DiffManifestTask, src, dst *listWorkerSelection, stagingFS, manifestPath string, inline []string) {
	now := time.Now().UTC()
	logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: start",
		zap.String("source_worker_id", src.Worker.ID),
		zap.String("source_fs", src.FS),
		zap.String("destination_worker_id", dst.Worker.ID),
		zap.String("destination_fs", dst.FS),
		zap.String("staging_path", remotePathForLog(stagingFS, manifestPath)),
	)
	t.Status = model.DiffManifestListing
	t.StartedAt = &now
	t.SourceStatus = model.DiffManifestSideListing
	t.DestinationStatus = model.DiffManifestSideListing
	t.SourceStartedAt = &now
	t.DestinationStartedAt = &now
	t.UpdatedAt = now
	s.saveDiffManifestTask(t, "listing started")
	ctx, cancel := context.WithTimeout(parent, manifestBuildBudget)
	defer cancel()
	stopCancellation := context.AfterFunc(parent, func() {
		s.cancelManifestOperationWorkers(t.ID, "parent sync task canceled", src.Worker.ID, dst.Worker.ID)
	})
	defer stopCancellation()
	processor, err := s.prepareDiffProcessor(ctx, t, src, dst)
	if err != nil {
		t.Status = model.DiffManifestFailed
		t.LastError = err.Error()
		t.CompletedAt = &now
		t.UpdatedAt = now
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("diff manifest: processor preflight failed before listing", logging.Err(err))
		s.saveDiffManifestTask(t, "processor selection failed")
		return
	}
	t.ProcessorWorkerID = processor.ID
	t.RawCopySkipped = src.Worker.Region == dst.Worker.Region
	logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: processor selected",
		zap.String("worker_id", processor.ID),
		zap.String("region", processor.Region),
		zap.Bool("raw_copy_skipped", t.RawCopySkipped),
	)
	t.UpdatedAt = now
	s.saveDiffManifestTask(t, "processor selected")
	type inventoryOutcome struct {
		source bool
		result *agentv1.DiffInventoryResult
		err    error
	}
	listOutcomes := make(chan inventoryOutcome, 2)
	runList := func(source bool, side *listWorkerSelection, mode string) {
		role := "destination"
		if source {
			role = "source"
		}
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: dispatch list",
			zap.String("side", role),
			zap.String("worker_id", side.Worker.ID),
			zap.String("region", side.Worker.Region),
			zap.String("fs", side.FS),
			zap.String("list_mode", mode),
			zap.String("raw_path", "insight-tasks/"+t.ID+"/"+role+"/inventory.raw.txt"),
		)
		selectionFS, selectionPath := stagingFS, manifestPath
		cmd := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, Action: &agentv1.Command_BuildDiffInventory{BuildDiffInventory: &agentv1.BuildDiffInventory{Fs: side.FS, ManifestFs: selectionFS, ManifestPath: selectionPath, ListType: t.ListType, StagingPath: "raw/" + role + ".txt", JobId: t.ID, RemoteConfigVersion: side.Worker.EffectiveConfigVersion, ListMode: mode, ListConcurrency: uint32(t.ListConcurrency), Phase: agentcontract.DiffInventoryPhaseList}}}
		cmd.GetBuildDiffInventory().SelectionPaths = append([]string(nil), inline...)
		cmd.GetBuildDiffInventory().LocalManifestPath = s.selectionLocalPath(parent, stagingFS, manifestPath, side.Worker)
		result := &agentv1.DiffInventoryResult{}
		err := s.executeDiffCommand(ctx, side.Worker.ID, "build_diff_inventory", cmd, result)
		listOutcomes <- inventoryOutcome{source: source, result: result, err: err}
	}
	go runList(true, src, t.SourceListMode)
	go runList(false, dst, t.DestinationListMode)
	var sr, dr *agentv1.DiffInventoryResult
	handleList := func(outcome inventoryOutcome) {
		done := time.Now().UTC()
		if outcome.source {
			sr = outcome.result
			if outcome.err != nil {
				t.SourceStatus = model.DiffManifestSideFailed
				t.SourceCompletedAt = &done
				logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("diff manifest: source list failed",
					zap.String("worker_id", src.Worker.ID),
					logging.Err(outcome.err),
				)
			} else {
				t.SourceLines, t.SourceRawBytes, t.SourceRawPath = sr.Lines, sr.RawBytes, sr.LocalPath
				t.SourceMissingPath, t.SourceMissingLines = sr.MissingPath, sr.MissingLines
				t.SourceStatus, t.SourceCompletedAt = model.DiffManifestSideCompleted, &done
				logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: source list completed",
					zap.String("worker_id", src.Worker.ID),
					zap.Uint64("lines", sr.Lines),
					zap.Uint64("bytes", sr.RawBytes),
					zap.String("raw_path", sr.LocalPath),
				)
			}
		} else {
			dr = outcome.result
			if outcome.err != nil {
				t.DestinationStatus = model.DiffManifestSideFailed
				t.DestinationCompletedAt = &done
				logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("diff manifest: destination list failed",
					zap.String("worker_id", dst.Worker.ID),
					logging.Err(outcome.err),
				)
			} else {
				t.DestinationLines, t.DestinationRawBytes, t.DestinationRawPath = dr.Lines, dr.RawBytes, dr.LocalPath
				t.DestinationStatus, t.DestinationCompletedAt = model.DiffManifestSideCompleted, &done
				logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: destination list completed",
					zap.String("worker_id", dst.Worker.ID),
					zap.Uint64("lines", dr.Lines),
					zap.Uint64("bytes", dr.RawBytes),
					zap.String("raw_path", dr.LocalPath),
				)
			}
		}
		t.UpdatedAt = done
		s.saveDiffManifestTask(t, "inventory progress")
	}
	failFast := func(stage string, cause error) {
		cancel()
		done := time.Now().UTC()
		retryable := isRetryableDiffManifestFailure(cause)
		t.Status = model.DiffManifestFailed
		t.LastError = fmt.Sprintf("%s failed: %v; retryable=%t", stage, cause, retryable)
		t.CompletedAt, t.UpdatedAt = &done, done
		if t.SourceStatus != model.DiffManifestSideCompleted && t.SourceStatus != model.DiffManifestSideFailed && t.SourceStatus != model.DiffManifestSideCanceled {
			t.SourceStatus, t.SourceCompletedAt = model.DiffManifestSideCanceled, &done
		}
		if t.DestinationStatus != model.DiffManifestSideCompleted && t.DestinationStatus != model.DiffManifestSideFailed && t.DestinationStatus != model.DiffManifestSideCanceled {
			t.DestinationStatus, t.DestinationCompletedAt = model.DiffManifestSideCanceled, &done
		}
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("diff manifest: fail-fast; canceling active operations",
			zap.String("stage", stage),
			zap.Bool("retryable", retryable),
			logging.Err(cause),
		)
		s.saveDiffManifestTask(t, "fail-fast cancellation requested")
		go s.cancelManifestOperationWorkers(t.ID, stage, src.Worker.ID, dst.Worker.ID, processor.ID)
	}
	for range 2 {
		var outcome inventoryOutcome
		select {
		case outcome = <-listOutcomes:
		case <-ctx.Done():
			failFast("listing", ctx.Err())
			return
		}
		handleList(outcome)
		if outcome.err != nil {
			stage := "destination listing"
			if outcome.source {
				stage = "source listing"
			}
			failFast(stage, outcome.err)
			return
		}
	}
	// Each phase owns its timestamp; reusing a variable would mutate an earlier
	// timestamp through the pointer already stored on the task.
	copyStarted := time.Now().UTC()
	t.RawCopyStartedAt = &copyStarted
	t.UpdatedAt = copyStarted
	s.saveDiffManifestTask(t, "raw inventory transfer started")
	staged, err := s.stageDiffInputs(ctx, t, src.Worker, dst.Worker, processor, sr.LocalPath, dr.LocalPath, false)
	copyDone := time.Now().UTC()
	t.RawCopyCompletedAt, t.UpdatedAt = &copyDone, copyDone
	if err != nil {
		failFast("raw inventory transfer", err)
		return
	}
	sortStarted := time.Now().UTC()
	t.Status = model.DiffManifestSorting
	t.SortStartedAt = &sortStarted
	t.UpdatedAt = sortStarted
	s.saveDiffManifestTask(t, "sorting started")
	sortCommand := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, Action: &agentv1.Command_BuildDiffManifest{BuildDiffManifest: &agentv1.BuildDiffManifest{ManifestPath: staged.SourceRawPath, TargetInventoryPath: staged.DestinationRawPath, JobId: t.ID, RemoteConfigVersion: processor.EffectiveConfigVersion, SortParallel: uint32(t.SortParallel), SortMemory: t.SortMemory, Phase: agentcontract.DiffManifestPhaseSort}}}
	logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: dispatch sorting",
		zap.String("worker_id", processor.ID),
		zap.String("source_raw_path", staged.SourceRawPath),
		zap.String("destination_raw_path", staged.DestinationRawPath),
	)
	var sorted agentv1.DiffManifestResult
	if err := s.executeDiffCommand(ctx, processor.ID, "build_diff_manifest", sortCommand, &sorted); err != nil {
		end := time.Now().UTC()
		t.Status, t.LastError, t.CompletedAt, t.UpdatedAt = model.DiffManifestFailed, err.Error(), &end, end
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("diff manifest: sorting failed",
			zap.String("worker_id", processor.ID),
			logging.Err(err),
		)
		s.saveDiffManifestTask(t, "sorting failed")
		return
	}
	if sorted.SourceSortedPath == "" || sorted.DestinationSortedPath == "" {
		end := time.Now().UTC()
		t.Status, t.LastError, t.CompletedAt, t.UpdatedAt = model.DiffManifestFailed, "processor did not return sorted inventory paths; upgrade dataflux-agent", &end, end
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("diff manifest: sorting failed; processor returned no sorted inventory paths",
			zap.String("worker_id", processor.ID),
		)
		s.saveDiffManifestTask(t, "sorting result invalid")
		return
	}
	sortedAt := time.Now().UTC()
	t.SortCompletedAt = &sortedAt
	t.Status = model.DiffManifestComparing
	t.CompareStartedAt = &sortedAt
	t.UpdatedAt = sortedAt
	s.saveDiffManifestTask(t, "sorting complete; comparing started")
	compareCommand := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, Action: &agentv1.Command_BuildDiffManifest{BuildDiffManifest: &agentv1.BuildDiffManifest{ManifestPath: sorted.SourceSortedPath, TargetInventoryPath: sorted.DestinationSortedPath, JobId: t.ID, RemoteConfigVersion: processor.EffectiveConfigVersion, Phase: agentcontract.DiffManifestPhaseCompare}}}
	logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: dispatch comparison",
		zap.String("worker_id", processor.ID),
		zap.String("source_sorted_path", sorted.SourceSortedPath),
		zap.String("destination_sorted_path", sorted.DestinationSortedPath),
	)
	var out agentv1.DiffManifestResult
	err = s.executeDiffCommand(ctx, processor.ID, "build_diff_manifest", compareCommand, &out)
	end := time.Now().UTC()
	t.CompareCompletedAt = &end
	t.CompletedAt = &end
	t.UpdatedAt = end
	if err != nil {
		t.Status = model.DiffManifestFailed
		t.LastError = err.Error()
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Error("diff manifest: comparison failed",
			zap.String("worker_id", processor.ID),
			logging.Err(err),
		)
	} else {
		t.Status = model.DiffManifestCompleted
		t.DifferenceLines = out.DifferenceLines
		t.OutputPath = out.OutputPath
		logging.FromContextWithOf(parent, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: completed",
			zap.String("worker_id", processor.ID),
			zap.Uint64("source_lines", t.SourceLines),
			zap.Uint64("destination_lines", t.DestinationLines),
			zap.Uint64("difference_lines", out.DifferenceLines),
			zap.String("output_path", out.OutputPath),
		)
	}
	s.saveDiffManifestTask(t, "comparison finished")
}

func isRetryableDiffManifestFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	message := strings.ToLower(err.Error())
	for _, marker := range []string{
		"specified file list", "invalid manifest path", "unsupported diff", "requires an absolute",
		"not a directory", "not a regular file", "directory or missing", "manifest_fs must",
	} {
		if strings.Contains(message, marker) {
			return false
		}
	}
	return true
}

func (s *Server) cancelManifestOperationWorkers(jobID, reason string, workerIDs ...string) {
	if s.AgentCommands == nil {
		return
	}
	seen := make(map[string]struct{}, len(workerIDs))
	for _, workerID := range workerIDs {
		if workerID == "" {
			continue
		}
		if _, ok := seen[workerID]; ok {
			continue
		}
		seen[workerID] = struct{}{}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := s.executeDiffCommand(ctx, workerID, "cancel_manifest_operation", &agentv1.Command{
			Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
			Action: &agentv1.Command_CancelManifestOperation{CancelManifestOperation: &agentv1.CancelManifestOperation{JobId: jobID, Reason: reason}},
		}, nil)
		cancel()
		if err != nil {
			s.log().Error("diff manifest: cancel command failed",
				zap.String("task_id", jobID),
				zap.String("worker_id", workerID),
				zap.String("reason", reason),
				logging.Err(err),
			)
			continue
		}
		s.log().Info("diff manifest: cancel command acknowledged",
			zap.String("task_id", jobID),
			zap.String("worker_id", workerID),
			zap.String("reason", reason),
		)
	}
}

func (s *Server) saveDiffManifestTask(t *model.DiffManifestTask, reason string) {
	s.insightManifestMu.Lock()
	defer s.insightManifestMu.Unlock()
	if current, ok := s.Store.GetDiffManifestTask(t.ID); ok && (current.Status == model.DiffManifestCanceled || current.Status == model.DiffManifestCanceling) {
		// Late listing/sorting results cannot overwrite cancellation or its times.
		return
	}
	s.log().Info("diff manifest: state changed",
		zap.String("task_id", t.ID),
		zap.String("status", string(t.Status)),
		zap.String("source_status", string(t.SourceStatus)),
		zap.String("destination_status", string(t.DestinationStatus)),
		zap.String("reason", reason),
	)
	if err := s.Store.UpdateDiffManifestTask(t); err != nil {
		s.log().Error("diff manifest: persist state failed",
			zap.String("task_id", t.ID),
			zap.String("reason", reason),
			zap.String("status", string(t.Status)),
			logging.Err(err),
		)
		return
	}
	if s.Hub != nil && t.ParentTaskID == "" && !strings.HasPrefix(t.Name, "internal precheck:") {
		switch t.Status {
		case model.DiffManifestCompleted, model.DiffManifestFailed, model.DiffManifestCanceled:
			s.Hub.Publish(EventTaskUpdated, s.stripFilterPathsEvent(s.manifestView(t).Task))
		}
	}
}

func remotePathForLog(fs, path string) string {
	if strings.TrimSpace(fs) == "" {
		return path
	}
	return fs + path
}
func (s *Server) executeDiffCommand(ctx context.Context, workerID, commandType string, command *agentv1.Command, target any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.applyManifestRootToCommand(command, workerID); err != nil {
		return err
	}
	jobID := ""
	if action := command.GetBuildDiffInventory(); action != nil {
		jobID = action.GetJobId()
	} else if action := command.GetBuildDiffManifest(); action != nil {
		jobID = action.GetJobId()
	}
	if task, ok := s.Store.GetDiffManifestTask(jobID); ok && (task.Status == model.DiffManifestCanceling || task.Status == model.DiffManifestCanceled) {
		return context.Canceled
	}
	out, err := s.AgentCommands.Execute(ctx, workerID, "worker", commandType, command)
	if err != nil {
		return err
	}
	if target == nil {
		return nil // Cancellation acknowledges success without a result payload.
	}
	if len(out.ResultData) == 0 {
		return fmt.Errorf("工作节点未返回 %s 结果", commandType)
	}
	if err := json.Unmarshal(out.ResultData, target); err != nil {
		return fmt.Errorf("decode %s result: %w", commandType, err)
	}
	return nil
}

// exportHashAlgorithms is the set of content-hash implementations an export may
// request. Adding sha256/crc64 later means one entry here plus the Agent-side
// switch: the wire field is already an enum-shaped string and the DB column is
// TEXT, so neither the protocol nor the schema moves.
var exportHashAlgorithms = map[string]struct{}{
	"md5sum": {},
}

// validateExportAttrsRequest enforces the data-insight export attribute
// contract. It runs after the source Worker is selected because the capability
// checks need the resolved selection.
//
// Only mode=export reaches those checks. The attrs phase is a diff-manifest v2
// feature, and gating a diff+file_list task on the local-mount and export_attrs
// capability would break combinations that work today.
func (s *Server) validateExportAttrsRequest(req *buildDiffManifestRequest, src *listWorkerSelection) *apiError {
	attrsRequested := len(req.ExportAttrs) > 0 || strings.TrimSpace(req.ExportHash) != ""

	// 1) 属性只对导出清单有意义。差异清单的 attrs 是 v2（§4.10 只出计划）。
	if req.Mode != model.DiffManifestModeExport {
		if attrsRequested {
			return &apiError{status: http.StatusBadRequest,
				Message: "export_attrs/export_hash are only supported for mode=export"}
		}
		return nil
	}

	// 2) 枚举白名单。Name/CreationTime/Inode/Mode/NLink/Extension 与其它未知值
	//    同等对待，不做特殊提示。空请求保持为空，见 normalizeExportAttrs。
	normalized, err := normalizeExportAttrs(req.ExportAttrs)
	if err != nil {
		return &apiError{status: http.StatusBadRequest, Message: err.Error()}
	}
	req.ExportAttrs = normalized

	// 3) hash 是枚举，不是 bool。
	req.ExportHash = strings.ToLower(strings.TrimSpace(req.ExportHash))
	if req.ExportHash != "" {
		if _, ok := exportHashAlgorithms[req.ExportHash]; !ok {
			return &apiError{status: http.StatusBadRequest,
				Message: fmt.Sprintf("unsupported export_hash %q; supported: md5sum", req.ExportHash)}
		}
	}

	if !model.NeedsAttrsPhase(req.ListType, req.ExportAttrs, req.ExportHash) {
		return nil
	}

	// 4) 只有 local 类型的远端能在工作节点上 POSIX stat。纯 S3 走 rclone，
	//    拿不到 atime/ctime。
	remoteName := remoteNameOfSpec(req.SourceFS)
	remote, ok := s.Store.GetRemoteByName(remoteName)
	if !ok || remote.Type != "local" {
		return &apiError{status: http.StatusBadRequest,
			Message: "导出指标（ExportAttrs）当前仅支持 local 类型远端；S3 等对象存储的指标采集尚未实现（TODO）。"}
	}

	// 5) 跨 region 的工作节点只能通过 SFTP 看到数据，无法 POSIX stat。
	if !src.LocalPath {
		return &apiError{status: http.StatusBadRequest,
			Message: "导出指标需要源端同地域工作节点本地挂载；当前仅能通过 SFTP 访问，请选择同地域工作节点或等待 S3 支持。"}
	}

	// 6) 老 Agent 没有 export_attrs phase。这是硬 503 —— 能力表里的 optional
	//    只影响健康判定，不影响门禁。
	if !workerHasCapability(src.Worker, "export_attrs") {
		return &apiError{status: http.StatusServiceUnavailable,
			Message: fmt.Sprintf("工作节点 %s 的 dataflux-agent 版本过旧，不支持导出指标；请升级 dataflux-agent", src.Worker.ID)}
	}
	return nil
}

// exportAttrConcurrency resolves the worker count for the export_attrs phase.
//
// Concurrency is across files only -- a single file's checksum is inherently
// serial -- but that is exactly the shape of this workload: lstat-and-optionally
// hash over millions of independent files. On a network filesystem every lstat
// is a metadata RPC, so the phase is latency-bound and the pool is what hides
// it.
func (s *Server) exportAttrConcurrency() int {
	if s.ExportAttrConcurrency > 0 {
		return s.ExportAttrConcurrency
	}
	return config.DefaultExportAttrConcurrency
}

// displayPathForResolved maps a resolved absolute path back to its display form
// when the covering local remote has a path alias configured. It returns "" when
// no alias applies, which tells the Agent that absolute input must be validated
// against the actual root alone.
//
// The Agent needs both forms: a user-uploaded file list may name paths in either
// shape, and resolveAttrPath takes the longest matching prefix.
func (s *Server) displayPathForResolved(resolved string) string {
	resolved = strings.TrimSpace(resolved)
	if !filepath.IsAbs(resolved) {
		return ""
	}
	bestRoot := ""
	bestDisplay := ""
	for _, remote := range s.Store.ListRemotes() {
		if remote == nil || remote.Type != "local" || remote.Params == nil {
			continue
		}
		for _, root := range localRemoteRoots(remote) {
			if _, ok := pathBelowRoot(resolved, root); !ok {
				continue
			}
			display := remote.RestorePathAlias(resolved)
			if display == resolved {
				continue
			}
			// Prefer the most specific covering root, mirroring
			// localRegionForResolvedPath.
			if len(root) > len(bestRoot) {
				bestRoot, bestDisplay = root, display
			}
		}
	}
	return bestDisplay
}

// handleInsightSelectionPaths serves the pasted candidate list, one page at a time.
//
// The list can be 200k lines, so it is never part of the task view: the detail
// page shows a count and fetches the content only when the user expands it.
func (s *Server) handleInsightSelectionPaths(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	task, err := s.lookupDiffManifestTask(r.Context(), r.PathValue("id"))
	if err != nil {
		writeManifestReadError(w, err)
		return
	}
	if task == nil {
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest not found"))
		return
	}
	allowed, err := s.canReadDiffManifest(r.Context(), user, task)
	if err != nil || !allowed {
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest not found"))
		return
	}
	page, size := 1, 200
	if v := strings.TrimSpace(r.URL.Query().Get("page")); v != "" {
		if parsed, convErr := strconv.Atoi(v); convErr == nil && parsed > 0 {
			page = parsed
		}
	}
	if v := strings.TrimSpace(r.URL.Query().Get("size")); v != "" {
		if parsed, convErr := strconv.Atoi(v); convErr == nil && parsed > 0 && parsed <= 1000 {
			size = parsed
		}
	}
	paths, err := s.Store.GetDiffManifestSelectionPaths(r.Context(), task.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	total := len(paths)
	// Clamp before multiplying: (page-1)*size wraps negative for a huge page,
	// which used to slice-panic instead of returning an empty page.
	if page > total/size+1 {
		page = total/size + 1
	}
	start := (page - 1) * size
	if start > total {
		start = total
	}
	end := start + size
	if end > total {
		end = total
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total": total,
		"page":  page,
		"size":  size,
		"items": paths[start:end],
	})
}
