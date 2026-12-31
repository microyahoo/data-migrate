package api

import (
	"context"
	"strings"
	"time"

	"go.uber.org/zap"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

const (
	// One round a day: deleting unreferenced versions and expired job artifacts
	// is not time-critical, and a round walks every configured root.
	manifestDirGCInterval     = 24 * time.Hour
	manifestDirGCInitialDelay = 5 * time.Minute
	manifestDirGCScanLimit    = 2000
	// insightDirRetention is how long a terminal diff/export job keeps its
	// insight-tasks/<job> artifacts under the shared manifest root. Running jobs
	// are never swept; the clock starts from the record's UpdatedAt once the job
	// is completed, failed or canceled.
	insightDirRetention = 7 * 24 * time.Hour
)

// runManifestDirGC periodically deletes manifest version directories no task
// references. The judgement is purely by reference: a directory is deleted only
// when its task is gone or its manifest_version has advanced.
func (s *Server) runManifestDirGC(ctx context.Context) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(manifestDirGCInitialDelay):
	}
	s.reconcileManifestDirs(ctx)
	ticker := time.NewTicker(manifestDirGCInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcileManifestDirs(ctx)
		}
	}
}

// reconcileManifestDirs runs one round for every region that configures a
// manifest_dir, using any online Agent in that region that advertises
// manifest_dir_gc_v1.
func (s *Server) reconcileManifestDirs(ctx context.Context) {
	dirs, err := s.Store.ListRegionManifestDirs()
	if err != nil {
		s.logCtx(ctx).Error("manifest gc: load region manifest dirs failed; skipping round", zap.Error(err))
		return
	}
	for region, dir := range dirs {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		if chosen := s.pickGCWorker(region, agentcontract.ManifestDirGCCapability); chosen != nil {
			s.reconcileManifestDirGroup(ctx, chosen, dir)
		}
		if chosen := s.pickGCWorker(region, agentcontract.InsightDirGCCapability); chosen != nil {
			s.reconcileInsightTaskDirs(ctx, chosen, dir)
		}
	}
}

// pickGCWorker chooses the least busy online Worker in the region that
// advertises capability. Distinct capabilities can pick distinct Workers, so a
// partially upgraded region still reconciles whatever it can.
func (s *Server) pickGCWorker(region, capability string) *model.Worker {
	var chosen *model.Worker
	for _, worker := range s.Store.ListWorkers() {
		if worker.Region != region || worker.Status != model.WorkerStatusOnline ||
			worker.SchedulingDisabled || !workerHasActiveConnection(worker) {
			continue
		}
		if !workerHasCapability(worker, capability) {
			continue
		}
		if chosen == nil || worker.ActiveShards < chosen.ActiveShards {
			chosen = worker
		}
	}
	return chosen
}

// reconcileInsightTaskDirs deletes <root>/insight-tasks/<job> once the job
// record is gone or the job has been terminal for longer than
// insightDirRetention. Unlike manifest versions, insight artifacts are not
// referenced by a live record, so age is the only bound on their growth.
func (s *Server) reconcileInsightTaskDirs(ctx context.Context, worker *model.Worker, root string) {
	gc, ok := s.clientForWorker(worker).(manifestGCWorker)
	if !ok {
		return
	}
	now := time.Now().UTC()
	after := ""
	for page := 0; page < 1000; page++ {
		result, err := gc.ScanInsightTaskDirs(ctx, root, after, manifestDirGCScanLimit)
		if err != nil {
			s.logCtx(ctx).Warn("insight gc: scan failed",
				zap.String("worker_id", worker.ID),
				zap.String("region", worker.Region),
				zap.String("manifest_dir", root),
				zap.String("after", after),
				zap.Error(err))
			return
		}
		entries := result.GetEntries()
		if len(entries) > 0 {
			ids := make([]string, 0, len(entries))
			for _, entry := range entries {
				ids = append(ids, entry.GetJobId())
			}
			// One batch lookup per page, same as the manifest sweep: a database
			// outage must abort the round instead of looking like deleted jobs.
			states, err := s.Store.LookupDiffManifestTaskStates(ctx, ids)
			if err != nil {
				s.logCtx(ctx).Error("insight gc: job lookup failed; aborting this round",
					zap.String("region", worker.Region),
					zap.String("manifest_dir", root),
					zap.Error(err))
				return
			}
			for _, entry := range entries {
				state, exists := states[entry.GetJobId()]
				if insightDirRetained(exists, state, now) {
					continue
				}
				if _, err := gc.DeleteInsightTaskDir(ctx, root, entry.GetJobId()); err != nil {
					s.logCtx(ctx).Warn("insight gc: delete failed; next round retries",
						zap.String("job_id", entry.GetJobId()),
						zap.String("path", entry.GetPath()),
						zap.Error(err))
				}
			}
		}
		after = result.GetNextAfter()
		if after == "" {
			return
		}
	}
}

// insightDirRetained answers whether this job's artifacts must survive the
// round. A missing record means the user deleted the job: no row, no owner, no
// reason to keep the files. An existing record is kept while the job can still
// write, and for insightDirRetention after it stops writing.
func insightDirRetained(exists bool, state store.DiffManifestTaskState, now time.Time) bool {
	if !exists {
		return false
	}
	switch state.Status {
	case model.DiffManifestCompleted, model.DiffManifestFailed, model.DiffManifestCanceled:
		return now.Sub(state.UpdatedAt) < insightDirRetention
	}
	return true
}

func (s *Server) reconcileManifestDirGroup(ctx context.Context, worker *model.Worker, root string) {
	gc, ok := s.clientForWorker(worker).(manifestGCWorker)
	if !ok {
		return
	}
	after := ""
	for page := 0; page < 1000; page++ {
		result, err := gc.ScanManifestDirs(ctx, root, after, manifestDirGCScanLimit)
		if err != nil {
			s.logCtx(ctx).Warn("manifest gc: scan failed",
				zap.String("worker_id", worker.ID),
				zap.String("region", worker.Region),
				zap.String("manifest_dir", root),
				zap.String("after", after),
				zap.Error(err))
			return
		}
		// A page can be empty while more task directories remain (the Agent
		// pages by task directory, and some tasks have no manifest versions).
		// Only next_after decides whether to continue.
		var entries []*agentv1.ManifestDirEntry
		for _, entry := range result.GetEntries() {
			if manifestVersionName(entry.GetVersion()) {
				entries = append(entries, entry)
			}
		}
		if len(entries) > 0 {
			ids := make([]string, 0, len(entries))
			seen := make(map[string]struct{}, len(entries))
			for _, entry := range entries {
				if _, ok := seen[entry.GetTaskId()]; ok {
					continue
				}
				seen[entry.GetTaskId()] = struct{}{}
				ids = append(ids, entry.GetTaskId())
			}
			// One batch lookup per page: per-entry lookups would turn reconciliation
			// into the table scan it is meant to avoid. Any error aborts the round
			// without deleting anything, because a database outage must never look
			// like "every task is gone".
			versions, err := s.Store.LookupTaskVersions(ctx, ids)
			if err != nil {
				s.logCtx(ctx).Error("manifest gc: task lookup failed; aborting this round",
					zap.String("region", worker.Region),
					zap.String("manifest_dir", root),
					zap.Error(err))
				return
			}
			for _, entry := range entries {
				version, exists := versions[entry.GetTaskId()]
				if exists && version == entry.GetVersion() {
					continue
				}
				if _, err := gc.DeleteManifestDir(ctx, root, entry.GetTaskId(), entry.GetVersion()); err != nil {
					s.logCtx(ctx).Warn("manifest gc: delete failed; next round retries",
						zap.String("task_id", entry.GetTaskId()),
						zap.String("manifest_version", entry.GetVersion()),
						zap.String("path", entry.GetPath()),
						zap.Error(err))
				}
			}
		}
		after = result.GetNextAfter()
		if after == "" {
			return
		}
	}
}

// manifestVersionName matches the version directories GC manages
// ("manifest_<digits>"). Other entries below manifests/ (such as the
// size-probe directory used when a region reuses worker_dir as its root) are
// left alone.
func manifestVersionName(version string) bool {
	const prefix = "manifest_"
	rest, ok := strings.CutPrefix(version, prefix)
	if !ok || rest == "" {
		return false
	}
	for _, r := range rest {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
