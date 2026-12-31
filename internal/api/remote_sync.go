package api

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/microyahoo/dataflux/internal/errtext"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/util"
	"go.uber.org/zap"
)

const remoteSyncBatchTimeout = 5 * time.Minute

// remoteNeedsRCloneConfig reports whether a remote must push an rclone backend
// to Workers. A pure filesystem remote (Type "local" without SFTP) is accessed
// by absolute path and needs none; S3 and a filesystem remote with SFTP enabled
// both do. Keep this in sync with the push/skip conditions in
// applyRemoteSnapshotToAgent and remoteRCParams.
func remoteNeedsRCloneConfig(r *model.Remote) bool {
	return r != nil && (r.Type != "local" || r.FileSystemSFTPEnabled())
}

func (s *Server) newRemoteSync(remote *model.Remote) *model.RemoteSync {
	now := time.Now().UTC()
	result := &model.RemoteSync{
		ID: newRemoteID(), Status: model.RemoteSyncRunning,
		StartedAt: now, Deadline: now.Add(remoteSyncBatchTimeout),
		Workers: []model.RemoteSyncWorker{},
	}
	if !remoteNeedsRCloneConfig(remote) {
		result.Status = model.RemoteSyncSucceeded
		result.FinishedAt = &now
		return result
	}
	for _, worker := range s.Store.ListWorkers() {
		status := model.RemoteSyncRunning
		if worker.Status != model.WorkerStatusOnline || worker.ConnectionState != "connected" {
			status = model.RemoteSyncSkipped
		}
		result.Workers = append(result.Workers, model.RemoteSyncWorker{WorkerID: worker.ID, Status: status})
	}
	return result
}

func (s *Server) startRemoteSync(remote *model.Remote) {
	if !remoteNeedsRCloneConfig(remote) {
		s.enqueueLocalMountRefreshForRemote(remote)
		return
	}
	// A filesystem remote with SFTP enabled still needs a worker-local mount
	// probe in addition to pushing its rclone sftp backend.
	if remote.Type == "local" {
		s.enqueueLocalMountRefreshForRemote(remote)
	}
	// Own the snapshot: neither HTTP serialization nor Store reads may share
	// the result slice mutated by background delivery.
	remote = util.MustDeepCopy(remote)
	go s.runRemoteSync(remote)
}

func (s *Server) runRemoteSync(remote *model.Remote) {
	batch := remote.Sync
	ctx, cancel := context.WithDeadline(context.Background(), batch.Deadline)
	defer cancel()
	s.logCtx(ctx).Info("remote sync: background start",
		zap.String("remote", remote.Name),
		zap.String("remote_id", remote.ID),
		zap.String("operation", batch.ID),
		zap.Int("workers", len(batch.Workers)),
		zap.Time("deadline", batch.Deadline),
	)
	var mu sync.Mutex
	persist := func() {
		// Serialize progress writes so slower writes cannot roll back a newer
		// result. Storage also fences this operation against subsequent saves.
		updated, err := s.Store.UpdateRemoteSync(remote.ID, batch)
		if err != nil {
			s.logCtx(ctx).Error("remote sync: persist failed",
				zap.String("remote_id", remote.ID),
				zap.String("operation", batch.ID),
				logging.Err(err),
			)
		} else if !updated {
			cancel()
		}
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	for n := 0; n < remoteConfigPushConcurrency; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				workerID := batch.Workers[i].WorkerID
				status, message := model.RemoteSyncSucceeded, ""
				worker, exists := s.Store.GetWorker(workerID)
				if !exists || worker.ConnectionState != "connected" || worker.Status != model.WorkerStatusOnline {
					status = model.RemoteSyncSkipped
				} else {
					workerCtx, workerCancel := context.WithTimeout(ctx, remoteConfigPushTimeout)
					started := time.Now()
					s.logCtx(ctx).Debug("remote sync: applying",
						zap.String("remote", remote.Name),
						zap.String("operation", batch.ID),
						zap.String("worker_id", workerID),
					)
					err := s.applyRemoteSnapshotToAgent(workerCtx, worker)
					workerCancel()
					if err != nil {
						status, message = model.RemoteSyncFailed, err.Error()
						if errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
							status = model.RemoteSyncTimedOut
						}
					}
					resultFields := []zap.Field{
						zap.String("remote", remote.Name),
						zap.String("operation", batch.ID),
						zap.String("worker_id", workerID),
						zap.String("status", string(status)),
						zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
					}
					if message != "" {
						resultFields = append(resultFields, zap.String("error", errtext.Redact(message)))
					}
					switch status {
					case model.RemoteSyncSucceeded:
						s.logCtx(ctx).Info("remote sync: result", resultFields...)
					case model.RemoteSyncFailed:
						s.logCtx(ctx).Error("remote sync: result", resultFields...)
					default:
						s.logCtx(ctx).Warn("remote sync: result", resultFields...)
					}
				}
				mu.Lock()
				batch.Workers[i].Status, batch.Workers[i].Error = status, message
				persist()
				mu.Unlock()
			}
		}()
	}
	for i := range batch.Workers {
		// Read under the same lock as result updates; a queued index is sent once.
		mu.Lock()
		skipped := batch.Workers[i].Status == model.RemoteSyncSkipped
		mu.Unlock()
		if skipped {
			s.logCtx(ctx).Debug("remote sync: skip worker",
				zap.String("remote", remote.Name),
				zap.String("operation", batch.ID),
				zap.String("worker_id", batch.Workers[i].WorkerID),
				zap.String("reason", "offline"),
			)
			continue
		}
		select {
		case jobs <- i:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	now := time.Now().UTC()
	batch.Status, batch.FinishedAt = model.RemoteSyncSucceeded, &now
	for i := range batch.Workers {
		status := batch.Workers[i].Status
		if status == model.RemoteSyncRunning {
			batch.Workers[i].Status = model.RemoteSyncTimedOut
			batch.Workers[i].Error = "同步批次超时"
			status = model.RemoteSyncTimedOut
		}
		if status == model.RemoteSyncFailed && batch.Status != model.RemoteSyncTimedOut {
			batch.Status = model.RemoteSyncFailed
		}
		if status == model.RemoteSyncTimedOut {
			batch.Status = model.RemoteSyncTimedOut
		}
	}
	persist()
	s.logCtx(ctx).Info("remote sync: background finished",
		zap.String("remote", remote.Name),
		zap.String("operation", batch.ID),
		zap.String("status", string(batch.Status)),
		zap.Float64("elapsed_ms", float64(time.Since(batch.StartedAt))/float64(time.Millisecond)),
	)
}
