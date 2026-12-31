package api

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"go.uber.org/zap"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
)

// defaultUploadedFilesPerShard keeps an uploaded file_list spread over enough
// Workers. The Agent's manifest default (500k) would leave a 3.7M-line list on
// eight shards and make one retry re-check about 460k files.
const defaultUploadedFilesPerShard = 100_000

// selectUploadedManifestWorker picks the Agent that splits an uploaded
// manifest. It needs manifest_upload_fetch_v1 and, when the task's transfer
// plans name regions, must run in one of them. A region with a configured
// manifest_dir additionally requires manifest_dir_v1 so the Agent honours
// SplitManifest.manifest_dir.
func (s *Server) selectUploadedManifestWorker(task *model.Task) (*listWorkerSelection, error) {
	var regions []string
	if s.Scheduler != nil {
		regions = s.Scheduler.TransferPlanRegions(task)
	}
	// Read the region settings once instead of querying per Worker, and fail
	// rather than silently treating a database error as "unconfigured".
	dirs, err := s.Store.ListRegionManifestDirs()
	if err != nil {
		return nil, fmt.Errorf("load region manifest_dir: %w", err)
	}
	var best *model.Worker
	for _, worker := range s.Store.ListWorkers() {
		if worker.Status != model.WorkerStatusOnline || worker.SchedulingDisabled || !workerHasActiveConnection(worker) {
			continue
		}
		if !workerHasCapability(worker, agentcontract.ManifestUploadFetchCapability) {
			continue
		}
		if len(task.PinnedWorkers) > 0 && !slices.Contains(task.PinnedWorkers, worker.ID) {
			continue
		}
		if len(regions) > 0 && !slices.Contains(regions, worker.Region) {
			continue
		}
		if strings.TrimSpace(dirs[worker.Region]) != "" &&
			!workerHasCapability(worker, agentcontract.ManifestDirCapability) {
			continue
		}
		if best == nil || worker.ActiveShards < best.ActiveShards {
			best = worker
		}
	}
	if best == nil {
		if len(regions) > 0 {
			return nil, fmt.Errorf("no online Agent in regions %s supports uploaded manifest splits (%s); upgrade the Agents there",
				strings.Join(regions, ", "), agentcontract.ManifestUploadFetchCapability)
		}
		return nil, fmt.Errorf("no online Agent supports uploaded manifest splits (%s); upgrade the Agents",
			agentcontract.ManifestUploadFetchCapability)
	}
	return &listWorkerSelection{Client: s.clientForWorker(best), Worker: best, Region: best.Region}, nil
}

// importUploadedManifest splits the uploaded manifest on the selected Agent.
// The Agent fetches the bytes through FetchManifest using the open descriptor
// registered here, so the archive may unlink the path at any time.
func (s *Server) importUploadedManifest(ctx context.Context, task *model.Task, manifest *os.File, size int64,
	selection *listWorkerSelection, listType model.FilterType) (shardCount, lineCount int, err error) {
	if err := s.Store.DeleteShardsByTask(task.ID); err != nil {
		return 0, 0, fmt.Errorf("clear old manifest shards: %w", err)
	}
	sourceRoot := s.sourceFilterRoot(task.SourceFS)
	planned := 0
	if listType == model.FilterFileList {
		planned = s.planUploadedManifest(ctx, task, manifest, sourceRoot, listType)
	}
	entries := planned
	if entries <= 0 {
		if listType == model.FilterDirList {
			entries = task.DirsPerShard
			if entries <= 0 {
				entries = defaultDirsPerShardManifest
			}
		} else {
			entries = task.FilesPerShard
			if entries <= 0 {
				entries = defaultUploadedFilesPerShard
			}
		}
	}
	mw, ok := selection.Client.(manifestWorker)
	if !ok {
		return 0, 0, fmt.Errorf("selected Agent %s does not support remote manifest splitting", selection.Worker.ID)
	}

	outputDir, err := s.regionManifestDir(selection.Worker.Region)
	if err != nil {
		return 0, 0, fmt.Errorf("load region manifest_dir: %w", err)
	}
	uploadID := newID("upload")
	source := &manifestUploadSource{
		uploadID: uploadID, taskID: task.ID, workerID: selection.Worker.ID,
		file: manifest, size: size, done: make(chan struct{}),
	}
	if err := s.registerManifestUploadSource(source); err != nil {
		return 0, 0, err
	}
	defer s.unregisterManifestUploadSource(uploadID)

	request := &agentv1.SplitManifest{
		TaskId: task.ID, ManifestVersion: task.ManifestVersion, ListType: string(listType),
		EntriesPerShard: uint32(entries), SourceRoot: sourceRoot,
		RemoteConfigVersion: selection.Worker.EffectiveConfigVersion,
		UploadId:            uploadID, UploadSize: uint64(size),
		ManifestDir: outputDir,
	}
	s.logCtx(ctx).Info("upload paths: splitting uploaded manifest on Agent",
		zap.String("task_id", task.ID),
		zap.String("worker_id", selection.Worker.ID),
		zap.String("region", selection.Worker.Region),
		zap.Int64("bytes", size),
		zap.Int("entries_per_shard", entries),
		zap.String("upload_id", uploadID))
	result, splitErr := mw.SplitManifest(ctx, request)
	if splitErr != nil {
		return 0, 0, splitErr
	}
	if result == nil || len(result.GetShards()) == 0 {
		if result != nil && result.GetTotalLines() == 0 {
			return 0, 0, errors.New("manifest is empty")
		}
		return 0, 0, fmt.Errorf("Agent split returned no shards")
	}
	if result.GetCommitMarker() == "" {
		return 0, 0, fmt.Errorf("Agent split returned no commit marker")
	}
	shardCount = len(result.GetShards())
	lineCount = int(result.GetTotalLines())
	if err := s.reconcileManifestShards(task.ID, task.ManifestVersion, result.GetShards()); err != nil {
		return shardCount, lineCount, err
	}
	committed, err := s.commitRemoteSplit(task.ID, task.ManifestVersion, result)
	if err != nil {
		return shardCount, lineCount, err
	}
	if !committed {
		// Cancellation, deletion or a newer manifest version won the race; the
		// caller must not report a completed import.
		return shardCount, lineCount, errManifestImportSuperseded
	}
	return shardCount, lineCount, nil
}

// errManifestImportSuperseded reports that the import finished but its commit
// was superseded; the task's current state belongs to someone else.
var errManifestImportSuperseded = errors.New("manifest import superseded")
