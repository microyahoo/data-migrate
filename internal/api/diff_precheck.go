package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"go.uber.org/zap"
)

// queueDiffPrecheck publishes the listing state and registers an in-process
// placeholder synchronously, then starts the background diff precheck. The
// placeholder keeps the orphan sweep from skipping a task that is genuinely
// listing; after a crash it is lost with the process, so the sweep fails the
// import as an interrupted listing instead of leaving it stuck in importing.
func (s *Server) queueDiffPrecheck(ctx context.Context, task *model.Task, replaced bool) error {
	if task == nil {
		return errors.New("diff precheck task is required")
	}
	done := make(chan struct{})
	placeholder := &manifestImportEntry{cancel: func() {}, done: done}
	if _, loaded := s.manifestImports.LoadOrStore(task.ID, placeholder); loaded {
		close(done)
		return fmt.Errorf("%w: task %s is already importing a manifest", errManifestImportBusy, task.ID)
	}
	if task.ManifestSource == "" {
		task.ManifestSource = manifestSourceDiffPrecheck
	}
	task.ManifestState = model.ManifestStateListing
	task.ManifestFileName = ""
	task.ManifestVersion = ""
	task.ManifestLines = 0
	task.ManifestShards = 0
	task.ManifestProducedShards = 0
	task.ManifestCommitMarker = ""
	task.ManifestProducerWorkerID = ""
	task.DiffPrecheckTaskID = ""
	task.DiffPrecheckMissingPath = ""
	task.DiffPrecheckMissingLines = 0
	task.LastError = ""
	task.Status = model.TaskStatusImporting
	task.UpdatedAt = time.Now()
	epoch, written, err := s.Store.UpdateTaskForManifestImport(task, replaced)
	if err != nil {
		s.manifestImports.CompareAndDelete(task.ID, placeholder)
		close(done)
		return fmt.Errorf("persist diff precheck state: %w", err)
	}
	if !written {
		s.manifestImports.CompareAndDelete(task.ID, placeholder)
		close(done)
		return errTaskStopped
	}
	task.ProgressEpoch = epoch
	task.ProgressPct = 0
	s.publishTaskUpdated(task)
	go func() {
		defer close(done)
		defer s.manifestImports.CompareAndDelete(task.ID, placeholder)
		s.startDiffPrecheckReserved(context.WithoutCancel(ctx), task, placeholder)
	}()
	return nil
}

// restoreDiffPrecheckManifestSource restores the selection source stored on
// the previous internal diff task before split overwrote task.ManifestSource
// with the diff output path. Rescanning a failed split must list the original
// selection again, not treat the old diff output as a user selection.
func (s *Server) restoreDiffPrecheckManifestSource(task *model.Task) {
	if task == nil || !task.DiffPrecheck || task.DiffPrecheckTaskID == "" {
		return
	}
	child, ok := s.Store.GetDiffManifestTask(task.DiffPrecheckTaskID)
	if !ok {
		return
	}
	if source := strings.TrimSpace(child.ManifestFS); source != "" {
		task.ManifestSource = source
	}
}

// startDiffPrecheck reuses the established two-sided diff-manifest pipeline
// for --ignore-existing tasks. It intentionally runs before copy: unlike a
// plain source listing, source-minus-destination needs both inventories and a
// completed sort/comm phase before any file can be dispatched safely.
//
// Raw inventories stay in each region's worker_dir and are explicitly staged
// onto the processor through RC copyfile before sort/compare.
func (s *Server) startDiffPrecheck(ctx context.Context, task *model.Task) {
	s.startDiffPrecheckReserved(ctx, task, nil)
}

// startDiffPrecheckReserved takes over an optional placeholder registered by
// queueDiffPrecheck. A removed placeholder means cancellation or replacement
// won the race, so the attempt aborts before scheduling any work.
func (s *Server) startDiffPrecheckReserved(ctx context.Context, task *model.Task, reserved *manifestImportEntry) {
	if task == nil {
		return
	}
	// Register the in-process producer before persisting the listing state.
	// The orphan sweep treats importing/running + listing + 0 shards with no
	// registration as an orphan, so a live producer must be visible before
	// that state exists. Worker IDs are added after selection; cancellation
	// uses the context until then.
	ctx, cancel := context.WithCancel(ctx)
	var done <-chan struct{}
	var closeDone chan struct{}
	if reserved != nil {
		done = reserved.done
	} else {
		closeDone = make(chan struct{})
		done = closeDone
	}
	entry := &manifestImportEntry{cancel: cancel, done: done}
	if reserved != nil {
		if !s.manifestImports.CompareAndSwap(task.ID, reserved, entry) {
			cancel()
			return
		}
	} else if _, loaded := s.manifestImports.LoadOrStore(task.ID, entry); loaded {
		cancel()
		return
	}
	handedOff := false
	// The entry is re-registered once worker selection completes. Track the
	// current registration so cleanup only removes our own entry; deleting by
	// key could unregister a newer producer.
	currentEntry := entry
	defer func() {
		cancel()
		if !handedOff {
			s.manifestImports.CompareAndDelete(task.ID, currentEntry)
		}
		if closeDone != nil {
			close(closeDone)
		}
	}()
	if current, ok := s.Store.GetTask(task.ID); ok {
		previousVersion := current.ManifestVersion
		if current.ManifestSource == "" {
			current.ManifestSource = manifestSourceDiffPrecheck
		}
		current.ManifestState = model.ManifestStateListing
		current.ManifestProducedShards = 0
		current.ManifestShards = 0
		current.LastError = ""
		current.UpdatedAt = time.Now()
		written, err := s.Store.UpdateTaskIfManifestVersion(current, previousVersion)
		if err != nil {
			s.failOwnedManifestImport(task.ID, currentEntry, fmt.Errorf("persist diff precheck state: %w", err))
			return
		}
		if !written {
			s.logCtx(ctx).Warn("diff precheck: start state ignored after cancellation or replacement")
			return
		}
		s.publishTaskUpdated(current)
	}
	if ctx.Err() != nil {
		return
	}
	sourceFS, destinationFS := task.SourceFS, task.DestinationFS
	src, err := s.schedulableClientForFS(sourceFS, "")
	if err != nil {
		s.failOwnedManifestImport(task.ID, currentEntry, fmt.Errorf("select diff source Worker: %w", err))
		return
	}
	dst, err := s.schedulableClientForFS(destinationFS, "")
	if err != nil {
		s.failOwnedManifestImport(task.ID, currentEntry, fmt.Errorf("select diff destination Worker: %w", err))
		return
	}
	listType := string(task.ListFirstType)
	if listType == "" || listType == string(model.FilterAll) {
		listType = model.DiffManifestListTypeAll
	}
	selectionFS, selectionPath := "", ""
	if listType != model.DiffManifestListTypeAll && len(task.FilterPaths) == 0 {
		selectionFS, selectionPath, err = s.resolveDiffSelection(ctx, task.ManifestSource)
		if err != nil {
			s.failOwnedManifestImport(task.ID, currentEntry, err)
			return
		}
		task.ManifestSource = remotePathForLog(selectionFS, selectionPath)
		if current, ok := s.Store.GetTask(task.ID); ok {
			previousVersion := current.ManifestVersion
			current.ManifestSource = task.ManifestSource
			current.UpdatedAt = time.Now()
			written, err := s.Store.UpdateTaskIfManifestVersion(current, previousVersion)
			if err != nil {
				s.failOwnedManifestImport(task.ID, currentEntry, fmt.Errorf("persist manifest transport source: %w", err))
				return
			}
			if !written {
				return
			}
		}
	}
	if ctx.Err() != nil {
		return
	}
	// Publish the selected workers for cancellation. A stop/delete that
	// removed the registration while we were selecting already canceled ctx;
	// the check above keeps this from resurrecting an entry for a canceled
	// task. The cancellation can still land between that check and this
	// write, so verify again and drop the entry before creating any diff
	// task.
	replaced := &manifestImportEntry{
		cancel: cancel, done: done, workerIDs: []string{src.Worker.ID, dst.Worker.ID},
	}
	s.manifestImports.Store(task.ID, replaced)
	currentEntry = replaced
	if ctx.Err() != nil {
		s.manifestImports.CompareAndDelete(task.ID, currentEntry)
		return
	}

	now := time.Now().UTC()
	diffTask := &model.DiffManifestTask{
		ID:                  newID("diff"),
		Name:                "internal precheck: " + task.Name,
		Owner:               task.Owner,
		ParentTaskID:        task.ID,
		SourceFS:            sourceFS,
		SourceRegion:        src.Worker.Region,
		DestinationFS:       destinationFS,
		DestinationRegion:   dst.Worker.Region,
		ManifestFS:          task.ManifestSource,
		SelectionFS:         selectionFS,
		SelectionPath:       selectionPath,
		ListType:            listType,
		SourceListMode:      diffListModeForFS(src.FS),
		DestinationListMode: diffListModeForFS(dst.FS),
		ListConcurrency:     32,
		SortParallel:        32,
		SortMemory:          "4G",
		Status:              model.DiffManifestPending,
		SourceStatus:        model.DiffManifestSidePending,
		DestinationStatus:   model.DiffManifestSidePending,
		SourceWorkerID:      src.Worker.ID,
		DestinationWorkerID: dst.Worker.ID,
		CreatedAt:           now,
		UpdatedAt:           now,
	}
	if err := s.Store.CreateDiffManifestTask(diffTask); err != nil {
		s.failOwnedManifestImport(task.ID, currentEntry, fmt.Errorf("create internal diff precheck: %w", err))
		return
	}
	current, ok := s.Store.GetTask(task.ID)
	if !ok || current.Status != model.TaskStatusImporting {
		return
	}
	previousVersion := current.ManifestVersion
	current.DiffPrecheckTaskID = diffTask.ID
	current.UpdatedAt = time.Now()
	written, err := s.Store.UpdateTaskIfManifestVersion(current, previousVersion)
	if err != nil {
		s.failOwnedManifestImport(task.ID, currentEntry, err)
		return
	}
	if !written {
		done := time.Now().UTC()
		diffTask.Status, diffTask.CompletedAt, diffTask.UpdatedAt = model.DiffManifestCanceled, &done, done
		s.saveDiffManifestTask(diffTask, "parent task canceled before diff precheck start")
		return
	}
	s.publishTaskUpdated(current)
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("diff precheck: start",
		zap.String("diff_task_id", diffTask.ID),
		zap.String("source_worker_id", src.Worker.ID),
		zap.String("destination_worker_id", dst.Worker.ID),
		zap.String("artifact_path", "insight-tasks/"+diffTask.ID),
	)
	// runDiffManifestTask owns its own timeout and fail-fast Agent cancellation.
	// The registry above adds cancellation when the parent sync task is stopped.
	s.runDiffManifestTaskContext(ctx, diffTask, src, dst, selectionFS, selectionPath, task.FilterPaths)
	if ctx.Err() != nil {
		if child, ok := s.Store.GetDiffManifestTask(diffTask.ID); ok {
			done := time.Now().UTC()
			child.Status, child.CompletedAt, child.UpdatedAt = model.DiffManifestCanceled, &done, done
			s.saveDiffManifestTask(child, "parent task canceled")
		}
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Warn("diff precheck: canceled",
			zap.String("diff_task_id", diffTask.ID),
		)
		return
	}
	completed, ok := s.Store.GetDiffManifestTask(diffTask.ID)
	if !ok || completed.Status != model.DiffManifestCompleted {
		err := errors.New("internal diff precheck did not complete")
		if completed != nil && strings.TrimSpace(completed.LastError) != "" {
			err = errors.New(completed.LastError)
		}
		s.failOwnedManifestImport(task.ID, currentEntry, fmt.Errorf("diff precheck failed: %w", err))
		return
	}
	current, ok = s.Store.GetTask(task.ID)
	if !ok || current.Status != model.TaskStatusImporting {
		return
	}
	previousVersion = current.ManifestVersion
	current.DiffPrecheckMissingPath = completed.SourceMissingPath
	current.DiffPrecheckMissingLines = int64(completed.SourceMissingLines)
	current.UpdatedAt = time.Now()
	written, err = s.Store.UpdateTaskIfManifestVersion(current, previousVersion)
	if err != nil {
		s.failOwnedManifestImport(task.ID, currentEntry, err)
		return
	}
	if !written {
		return
	}
	task = current
	if completed.DifferenceLines == 0 {
		s.completeEmptyDiffPrecheck(ctx, task, currentEntry)
		return
	}
	// Hand the result to SplitManifest on the processor Agent. Cross-region
	// copy Workers stage each generated shard through the SFTP mapping.
	// Drop the diff registry first because that path creates its own cancellable
	// entry for the split operation.
	selection := completed.OutputPath
	_, ok = s.Store.GetWorker(completed.ProcessorWorkerID)
	if !ok {
		s.failOwnedManifestImport(task.ID, currentEntry, errors.New("diff processor disappeared"))
		return
	}
	// The diff processor already owns the completed output path. Do not run a
	// second preflight that assumes the producer's worker_dir is readable from
	// the processor. The actual split Worker is the processor, and subsequent
	// copy shards use the normal region/SFTP manifest handoff in the scheduler.
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("diff precheck: result is local to processor; skip producer worker_dir preflight",
		zap.String("processor_worker_id", completed.ProcessorWorkerID),
	)
	if ctx.Err() != nil {
		return
	}
	// Keep the diff registration in the map until the split installs its own,
	// otherwise the worker selection inside handleManifestSplitOnWorker opens
	// the same orphan-sweep window this producer just closed at startup.
	handedOff = true
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("diff precheck: complete; splitting into copy shards",
		zap.String("diff_task_id", completed.ID),
		zap.Uint64("files", completed.DifferenceLines),
		zap.String("selection", selection),
	)
	s.handleManifestSplitOnWorker(ctx, &manifestSplitResponse{server: s, taskID: task.ID}, task, selection, model.FilterFileList, "", completed.ProcessorWorkerID, false, "")
	// The split replaces our entry before it returns. If it returned before
	// registering (for example a validation error), drop ours so a later
	// sweep can recover the task. CompareAndDelete leaves the split's own
	// registration untouched.
	s.manifestImports.CompareAndDelete(task.ID, currentEntry)
}

// completeEmptyDiffPrecheck completes a precheck whose source-minus-destination
// diff is empty. No shard is created in that case. The completion is
// conditional on the task still being live so a concurrent Stop cannot be
// overwritten back to completed.
func (s *Server) completeEmptyDiffPrecheck(ctx context.Context, task *model.Task, owned *manifestImportEntry) {
	if task == nil {
		return
	}
	end := time.Now()
	previousVersion := task.ManifestVersion
	task.ManifestLines = 0
	task.ManifestShards = 0
	task.Status = model.TaskStatusCompleted
	task.LastError = ""
	task.UpdatedAt = end
	written, err := s.Store.UpdateTaskIfManifestVersion(task, previousVersion)
	if err != nil {
		s.failOwnedManifestImport(task.ID, owned, fmt.Errorf("complete empty diff precheck: %w", err))
		return
	}
	if !written {
		s.logCtx(ctx).Warn("diff precheck: empty completion ignored after cancellation or replacement")
		return
	}
	if updated, ok := s.Store.GetTask(task.ID); ok {
		s.publishTaskUpdated(updated)
	}
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID}).Info("diff precheck: completed with no source-only files")
}
