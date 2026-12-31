package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"go.uber.org/zap"
)

// listFirstSourceListing is the Task.ManifestSource value recorded when a
// list-first task builds its shards from the task's own source selection
// (whole source or inline filter paths) rather than a user-named manifest.
const listFirstSourceListing = "source listing"

// listFirstManifestInput selects the manifest producer. A named local selection
// manifest pins production to its own region so that worker can read the TXT
// directly while listing a network source. Other selection sources retain the
// portable SFTP/object transport contract.
func (s *Server) listFirstManifestInput(ctx context.Context, sourceFS, selectionSource string) (*listWorkerSelection, string, string, string, error) {
	if localPath, localRegion, ok := s.localManifestPath(selectionSource); ok && localRegion != "" {
		// The selection manifest is an absolute path in its own region's mount
		// namespace: only a Worker there can read it locally. Anywhere else it
		// has to travel over the remote's SFTP transport.
		selection, err := s.schedulableClientForFSStrictRegion(selectionSource, localRegion)
		if err == nil {
			// Re-resolve FS for the source filesystem on the Worker chosen for the
			// selection manifest, and take the local-path flag with it. Both come
			// from the same decision, so updating only FS would leave the selection
			// claiming a locality that belongs to a different filesystem.
			selection.FS, selection.LocalPath = s.listFSForWorker(sourceFS, selection.Worker.Region)
			return selection, "", localPath, selectionSource, nil
		}
		// No Worker in the selection manifest's region: read the manifest over
		// its SFTP transport instead of handing a local path to a Worker that
		// cannot see it.
		selectionFS, selectionPath, resolveErr := s.resolveDiffSelection(ctx, selectionSource)
		if resolveErr != nil {
			return nil, "", "", "", fmt.Errorf("select local selection Worker for list-first copy: %w", resolveErr)
		}
		sourceSelection, sourceErr := s.schedulableClientForFS(sourceFS, "")
		if sourceErr != nil {
			return nil, "", "", "", fmt.Errorf("select source Worker for list-first copy: %w", sourceErr)
		}
		return sourceSelection, selectionFS, selectionPath, remotePathForLog(selectionFS, selectionPath), nil
	}

	selection, err := s.schedulableClientForFS(sourceFS, "")
	if err != nil {
		return nil, "", "", "", fmt.Errorf("select source Worker for list-first copy: %w", err)
	}
	if selectionSource == "" {
		return selection, "", "", "", nil
	}
	selectionFS, selectionPath, err := s.resolveDiffSelection(ctx, selectionSource)
	if err != nil {
		return nil, "", "", "", err
	}
	if selectionFS == "" || selectionPath == "" {
		return nil, "", "", "", fmt.Errorf("invalid list-first selection source %q", selectionSource)
	}
	return selection, selectionFS, selectionPath, remotePathForLog(selectionFS, selectionPath), nil
}

// queueListFirstManifest publishes the listing state and registers an
// in-process placeholder synchronously, then starts the background listing.
//
// The placeholder keeps sweepOrphanedManifestImports from treating a normal
// rescan as a lost producer while the background goroutine selects a Worker.
// If the Server dies before the background handler takes over, both the
// registry entry and the goroutine are gone and the durable importing+listing
// row is failed by the sweep as an interrupted listing, so the task can be
// rescanned. Writing the state after returning would leave a restart stuck in
// importing without any producer to recover.
func (s *Server) queueListFirstManifest(ctx context.Context, task *model.Task, selectionSource string, replaced bool) error {
	if task == nil {
		return errors.New("list-first task is required")
	}
	done := make(chan struct{})
	placeholder := &manifestImportEntry{cancel: func() {}, done: done}
	if _, loaded := s.manifestImports.LoadOrStore(task.ID, placeholder); loaded {
		close(done)
		return fmt.Errorf("%w: task %s is already listing its source", errManifestImportBusy, task.ID)
	}
	task.ManifestMode = true
	task.ManifestState = model.ManifestStateListing
	task.ManifestFileName = ""
	task.ManifestVersion = ""
	task.ManifestLines = 0
	task.ManifestShards = 0
	task.ManifestProducedShards = 0
	task.ManifestCommitMarker = ""
	task.ManifestProducerWorkerID = ""
	task.Status = model.TaskStatusImporting
	task.LastError = ""
	task.UpdatedAt = time.Now()
	epoch, written, err := s.Store.UpdateTaskForManifestImport(task, replaced)
	if err != nil {
		s.manifestImports.CompareAndDelete(task.ID, placeholder)
		close(done)
		return fmt.Errorf("persist list-first listing state: %w", err)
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
		s.startListFirstManifestReserved(context.WithoutCancel(ctx), task, selectionSource, placeholder)
	}()
	return nil
}

// startListFirstManifest starts listing for a task that has crossed the durable
// importing barrier. Agent events create regular file-list shards as they are
// committed, so the scheduler can consume them without a Server-side data relay.
func (s *Server) startListFirstManifest(ctx context.Context, task *model.Task, selectionSource string) {
	s.startListFirstManifestReserved(ctx, task, selectionSource, nil)
}

// startListFirstManifestReserved is startListFirstManifest with an optional
// placeholder registered by queueListFirstManifest. Taking over with
// CompareAndSwap means a concurrent cancellation or replacement that removed
// the placeholder aborts this attempt before it can dispatch work.
func (s *Server) startListFirstManifestReserved(ctx context.Context, task *model.Task, selectionSource string, reserved *manifestImportEntry) {
	if task == nil {
		return
	}
	if s.AgentCommands == nil {
		s.failOwnedManifestImport(task.ID, reserved, errors.New("Agent command gateway is not configured"))
		return
	}
	sourceFS := task.SourceFS
	selection, selectionFS, selectionPath, selectionTransport, err := s.listFirstManifestInput(ctx, sourceFS, selectionSource)
	if err != nil {
		s.failOwnedManifestImport(task.ID, reserved, err)
		return
	}
	listType := task.ListFirstType
	if listType == "" {
		listType = model.FilterAll
	}
	if listType != model.FilterAll && listType != model.FilterFileList && listType != model.FilterDirList {
		s.failOwnedManifestImport(task.ID, reserved, fmt.Errorf("unsupported list-first selection type %q", listType))
		return
	}

	// A producer attempt owns an immutable artifact namespace. Never reuse it on
	// retries: restarted Agents must not overwrite shard files already seen by
	// the Server.
	version := newID("manifest")
	selectionLocal := s.selectionLocalPath(ctx, selectionFS, selectionPath, selection.Worker)

	ctx, cancel := context.WithTimeout(context.Background(), manifestBuildBudget)
	var done <-chan struct{}
	var closeDone chan struct{}
	if reserved != nil {
		done = reserved.done
	} else {
		closeDone = make(chan struct{})
		done = closeDone
	}
	entry := &manifestImportEntry{cancel: cancel, done: done, workerIDs: []string{selection.Worker.ID}, operationID: agentcontract.ManifestOperationID(task.ID, version)}
	if reserved != nil {
		if !s.manifestImports.CompareAndSwap(task.ID, reserved, entry) {
			cancel()
			return
		}
	} else if _, loaded := s.manifestImports.LoadOrStore(task.ID, entry); loaded {
		cancel()
		return
	}
	defer func() {
		// The command is synchronous from the Server's perspective, while shards
		// arrive independently through best-effort events.
		cancel()
		s.manifestImports.CompareAndDelete(task.ID, entry)
		if closeDone != nil {
			close(closeDone)
		}
	}()

	current, ok := s.Store.GetTask(task.ID)
	if !ok || current.Status == model.TaskStatusCanceling || current.Status == model.TaskStatusCanceled || current.Status == model.TaskStatusDeleting {
		return
	}
	previousVersion := current.ManifestVersion
	current.ManifestMode = true
	current.ManifestSource = listFirstSourceListing
	if selectionSource != "" {
		current.ManifestSource = selectionTransport
	}
	current.ManifestFileName = ""
	current.ManifestLines = 0
	current.ManifestShards = 0
	current.ManifestProducedShards = 0
	current.ManifestVersion = version
	current.ManifestState = model.ManifestStateListing
	current.ManifestCommitMarker = ""
	current.ManifestProducerWorkerID = selection.Worker.ID
	current.Status = model.TaskStatusImporting
	current.LastError = ""
	current.UpdatedAt = time.Now()
	written, err := s.Store.UpdateTaskIfManifestVersion(current, previousVersion)
	if err != nil {
		s.logCtx(ctx).Error("list-first task: persist start state failed", logging.Err(err))
		s.failOwnedManifestImport(task.ID, entry, fmt.Errorf("persist list-first state: %w", err))
		return
	}
	if !written {
		s.logCtx(ctx).Warn("list-first task: start state ignored after cancellation or replacement")
		return
	}
	s.publishTaskUpdated(current)

	entriesPerShard := current.FilesPerShard
	if entriesPerShard <= 0 {
		entriesPerShard = defaultFilesPerShard
	}
	// Native local listing uses the high-concurrency walker from diff manifests.
	// rclone_lsf is selected for non-local remotes and streams stdout directly.
	listMode := model.DiffManifestListRcloneLSF
	if strings.HasPrefix(selection.FS, "/") {
		listMode = model.DiffManifestListLocal
	}
	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_BuildListManifest{BuildListManifest: &agentv1.BuildListManifest{
			Fs:                  selection.FS,
			TaskId:              current.ID,
			ManifestVersion:     version,
			ListType:            string(listType),
			SelectionFs:         selectionFS,
			SelectionPath:       selectionPath,
			LocalSelectionPath:  selectionLocal,
			SelectionPaths:      append([]string(nil), current.FilterPaths...),
			EntriesPerShard:     uint32(entriesPerShard),
			ListConcurrency:     32,
			ListMode:            listMode,
			RemoteConfigVersion: selection.Worker.EffectiveConfigVersion,
		}},
	}
	manifestRoot, rootErr := s.regionManifestDir(selection.Worker.Region)
	if rootErr != nil {
		s.failOwnedManifestImport(current.ID, entry, fmt.Errorf("load region manifest_dir: %w", rootErr))
		return
	}
	rawRoot := "worker_dir"
	if manifestRoot != "" {
		rawRoot = manifestRoot
	}
	s.logCtx(ctx).Info("list-first task: dispatch source listing",
		zap.String("worker_id", selection.Worker.ID),
		zap.String("region", selection.Worker.Region),
		zap.String("fs", selection.FS),
		zap.String("selection_type", string(listType)),
		zap.String("selection_source", selectionSource),
		zap.String("raw_path", rawRoot+"/sync-tasks/"+current.ID+"/manifests/"+version),
		zap.Int("entries_per_shard", entriesPerShard),
	)
	var result agentv1.ListManifestResult
	if err := s.executeDiffCommand(ctx, selection.Worker.ID, "build_list_manifest", command, &result); err != nil {
		if errors.Is(err, context.Canceled) {
			s.logCtx(ctx).Warn("list-first task: source listing canceled")
			return
		}
		s.logCtx(ctx).Error("list-first task: source listing failed",
			zap.String("worker_id", selection.Worker.ID),
			logging.Err(err),
		)
		s.failOwnedManifestImport(current.ID, entry, fmt.Errorf("source listing failed: %w", err))
		return
	}
	if result.GetShardCount() == 0 || result.GetCommitMarker() == "" {
		s.failOwnedManifestImport(current.ID, entry, errors.New("source listing produced no manifest shards"))
		return
	}
	if len(result.GetShards()) != int(result.GetShardCount()) {
		s.failOwnedManifestImport(current.ID, entry, errors.New("incomplete list-first shard summary; upgrade dataflux-agent"))
		return
	}
	if err := s.reconcileManifestShards(current.ID, version, result.GetShards()); err != nil {
		s.failOwnedManifestImport(current.ID, entry, err)
		return
	}
	now := time.Now()
	// TODO(manifest-integrity): Agent-reported totals are diagnostic only.
	// Before marking a manifest committed, verify the immutable commit marker,
	// shard indexes, sizes and checksums from the artifact store without routing
	// artifact bytes through the Server process.
	committed, err := s.Store.CommitTaskManifest(current.ID, version, int(result.GetTotalLines()), int(result.GetShardCount()), result.GetCommitMarker(), now)
	if err != nil {
		s.failOwnedManifestImport(current.ID, entry, fmt.Errorf("persist list-first manifest info: %w", err))
		return
	}
	if !committed {
		s.logCtx(ctx).Warn("list-first task: completion ignored; cancellation/deletion or a newer manifest version won")
		return
	}
	// The task is already running here: reconcileManifestShards above writes the
	// shards one by one through HandleManifestShardWritten, and the first of
	// those promotes the task (and wakes the dispatcher) before this line runs.
	// The call stays conditional rather than unconditional so that a future
	// reconcile that stops promoting, or a commit reached without it, still
	// leaves the task runnable instead of stuck in "importing".
	if _, err := s.Store.PromoteImportingToRunning(current.ID, now, now); err != nil {
		s.failOwnedManifestImport(current.ID, entry, fmt.Errorf("commit list-first manifest: %w", err))
		return
	}
	if updated, ok := s.Store.GetTask(current.ID); ok {
		_ = s.Store.ReconcileTaskShardCounters(current.ID)
		s.publishTaskUpdated(updated)
	}
	s.logCtx(ctx).Info("list-first task: listing committed",
		zap.String("worker_id", selection.Worker.ID),
		zap.Uint64("lines", result.GetTotalLines()),
		zap.Uint32("shards", result.GetShardCount()),
		zap.String("checksum", result.GetManifestChecksum()),
		zap.String("marker", result.GetCommitMarker()),
	)
}
