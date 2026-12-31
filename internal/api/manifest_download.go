package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/manifeststore"
	"github.com/microyahoo/dataflux/internal/model"
	"go.uber.org/zap"
)

const manifestUploadTimeout = 6 * time.Hour

type manifestUploadEntry struct {
	cancel context.CancelFunc
	done   chan struct{}
	// objectKey is the key this attempt writes; it becomes the task's key only
	// if the attempt succeeds.
	objectKey string
	// previousKey is the task's persisted key when this attempt started. It is
	// what an interrupted attempt must restore, not the key it never wrote.
	previousKey string
	tempPath    string
	startedAt   time.Time
}

func (s *Server) manifestUploadRetryDelay(attempt int) time.Duration {
	if s.manifestUploadBackoff != nil {
		if attempt < len(s.manifestUploadBackoff) {
			return s.manifestUploadBackoff[attempt]
		}
		return 0
	}
	return time.Duration(1<<attempt) * 2 * time.Second
}

// startManifestUpload archives the local manifest copy in the background.
// It does not touch the import, which keeps reading the same file.
//
// Archiving is deliberately independent of the task's run state: cancelling or
// stopping a task does not stop the upload, because the archive describes the
// manifest the task was created from and stays downloadable. Only task
// deletion, a re-upload and primary loss stop it. Do not "fix" this by tying
// the upload to the run lifecycle.
//
// It reports whether an attempt actually took ownership of tempPath. False
// means no archive will ever read the file, so the caller's import remains its
// last reader and must leave the removal to cleanupManifestTemp: the import
// reads that copy through the descriptor it already holds and removes it when
// it exits.
//
// Callers must serialize starts with cancelAndWaitManifestUpload; lifecycle
// helpers (clear/delete/cleanup) must do the same before touching the task's
// archive columns.
func (s *Server) startManifestUpload(task *model.Task, reader io.ReaderAt, size int64, tempPath string, closeReader func()) (started bool) {
	if task == nil {
		if closeReader != nil {
			closeReader()
		}
		return false
	}
	if s.ManifestStore == nil {
		if closeReader != nil {
			closeReader()
		}
		return false
	}
	key, err := manifeststore.NewObjectKey(s.ManifestKeyPrefix, task.ID, task.ManifestFileName)
	if err != nil {
		if closeReader != nil {
			closeReader()
		}
		s.log().Error("manifest download: generate object key failed",
			zap.String("task_id", task.ID),
			logging.Err(err),
		)
		_ = s.setManifestDownloadState(task.ID, model.ManifestDownloadFailed, task.ManifestObjectKey, "", "清单文件归档配置错误，请重新上传清单")
		return false
	}

	budget := manifestUploadTimeout
	if s.manifestUploadBudget > 0 {
		budget = s.manifestUploadBudget
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	entry := manifestUploadEntry{
		cancel:      cancel,
		done:        make(chan struct{}),
		objectKey:   key,
		previousKey: task.ManifestObjectKey,
		tempPath:    tempPath,
		startedAt:   time.Now(),
	}
	if existing, loaded := s.manifestUploads.LoadOrStore(task.ID, entry); loaded {
		// A previous entry survived (e.g. cancelAndWaitManifestUpload timed
		// out). Starting a second writer would orphan it.
		cancel()
		if closeReader != nil {
			closeReader()
		}
		logFields := []zap.Field{zap.String("task_id", task.ID)}
		if existingEntry, ok := existing.(manifestUploadEntry); ok {
			logFields = append(logFields,
				zap.String("existing_object_key", existingEntry.objectKey),
				zap.String("existing_previous_key", existingEntry.previousKey),
				zap.String("existing_temp_path", existingEntry.tempPath),
				zap.Time("existing_started_at", existingEntry.startedAt))
		}
		s.log().Warn("manifest download: upload already in flight; not starting another", logFields...)
		// This attempt never owned its file: no entry was installed for it, so
		// the import still has to read it for its own split (and for the
		// file_list smart-shard plan), and removes it when it exits.
		_ = s.setManifestDownloadState(task.ID, model.ManifestDownloadFailed, task.ManifestObjectKey, "", "清单文件上传失败，请重新上传清单")
		if existingEntry, ok := existing.(manifestUploadEntry); ok && existingEntry.tempPath != tempPath {
			s.removeManifestTemp(task.ID, existingEntry.tempPath)
		}
		return false
	}

	taskID := task.ID
	fileName := task.ManifestFileName
	oldKey := task.ManifestObjectKey
	acl := s.ManifestACL
	objectStore := s.ManifestStore

	go func() {
		defer close(entry.done)
		defer cancel()
		defer func() {
			if current, ok := s.manifestUploads.Load(taskID); ok {
				if currentEntry, ok := current.(manifestUploadEntry); ok && currentEntry.objectKey == key {
					s.manifestUploads.Delete(taskID)
				}
			}
		}()
		if closeReader != nil {
			defer closeReader()
		}

		opts := manifeststore.UploadOptions{
			ContentType:        "text/plain; charset=utf-8",
			ContentDisposition: manifeststore.ObjectContentDisposition(fileName),
			CacheControl:       "public, max-age=31536000, immutable",
			ACL:                acl,
		}
		const attempts = 3
		var uploadErr error
		for attempt := 0; attempt < attempts; attempt++ {
			uploadErr = objectStore.Upload(ctx, key, reader, size, opts)
			if uploadErr == nil || ctx.Err() != nil {
				break
			}
			// The backoff schedule only separates attempts; sleeping after the
			// last one would just delay the terminal write.
			if attempt == attempts-1 {
				break
			}
			if delay := s.manifestUploadRetryDelay(attempt); delay > 0 {
				select {
				case <-time.After(delay):
				case <-ctx.Done():
				}
			}
		}

		if err := ctx.Err(); err != nil {
			// Abort any object this attempt managed to create.
			_ = s.deleteManifestObject(key)
			// On cancellation (re-upload, task deletion, lease loss) the
			// canceller owns the task state. Only the deadline is ours alone;
			// without this write the task would stay "uploading" — with no
			// retry entry point — until the next primary takeover.
			if errors.Is(err, context.DeadlineExceeded) {
				applied, serr := s.setManifestDownloadStateIfCurrent(taskID, entry.startedAt,
					model.ManifestDownloadFailed, oldKey, "", "清单文件上传超时，请重新上传清单")
				if serr != nil {
					// The task stays "uploading" (the write never landed) and no
					// other owner exists, so drop the copy now rather than leave
					// an orphan; the next primary takeover resolves the state.
					s.log().Error("manifest download: persist deadline failure",
						zap.String("task_id", taskID),
						logging.Err(serr),
					)
				}
				if serr != nil || applied {
					s.removeManifestTemp(taskID, tempPath)
				}
			}
			return
		}
		// Both terminal writes are fenced on entry.startedAt: a clear (the task
		// switched to a remote manifest) or a newer upload may have taken the
		// task over while this one was in flight, and its state must win.
		if uploadErr != nil {
			s.log().Error("manifest download: upload failed",
				zap.String("task_id", taskID),
				logging.Err(uploadErr),
			)
			// When the write does not apply the attempt was superseded and no
			// longer owns the task: touch nothing, notably not the old key, which
			// the state that superseded this attempt now controls. The temp file
			// is left alone too: a newer attempt may be reading the same path.
			applied, writeErr := s.setManifestDownloadStateIfCurrent(taskID, entry.startedAt,
				model.ManifestDownloadFailed, oldKey, "", "清单文件上传失败，请重新上传清单")
			if writeErr != nil {
				// The task stays "uploading" in the database with no in-process
				// owner, so nobody else will clear this copy. Drop it now instead
				// of leaving an orphan on this Pod; the next primary takeover
				// still has to resolve the stale status.
				s.log().Error("manifest download: persist failed state",
					zap.String("task_id", taskID),
					logging.Err(writeErr),
				)
				s.removeManifestTemp(taskID, tempPath)
				return
			}
			if applied {
				s.removeManifestTemp(taskID, tempPath)
			}
			return
		}
		applied, writeErr := s.setManifestDownloadStateIfCurrent(taskID, entry.startedAt,
			model.ManifestDownloadReady, key, "", "")
		if writeErr != nil {
			s.log().Error("manifest download: persist ready state",
				zap.String("task_id", taskID),
				logging.Err(writeErr),
			)
			_ = s.deleteManifestObject(key)
			s.removeManifestTemp(taskID, tempPath)
			return
		}
		if !applied {
			// A clear or newer upload superseded this attempt; the object it
			// just wrote would never be referenced, so drop it.
			_ = s.deleteManifestObject(key)
			return
		}
		if oldKey != "" && oldKey != key {
			if err := s.deleteManifestObject(oldKey); err != nil {
				s.log().Error("manifest download: delete replaced object failed",
					zap.String("task_id", taskID),
					zap.String("object_key", oldKey),
					logging.Err(err),
				)
			}
		}
		s.removeManifestTemp(taskID, tempPath)
	}()
	return true
}

// removeManifestTemp deletes the local copy of an uploaded manifest. The DB
// column is cleared by the caller together with the delete: a failed archive
// upload is retried by uploading the manifest again, not by keeping the file
// around on one Pod's disk.
func (s *Server) removeManifestTemp(taskID, tempPath string) {
	if tempPath == "" {
		return
	}
	if err := os.Remove(tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		s.log().Error("manifest download: remove temp failed",
			zap.String("task_id", taskID),
			zap.String("path", tempPath),
			logging.Err(err),
		)
	}
}

func (s *Server) setManifestDownloadState(taskID string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string) error {
	now := time.Now()
	if err := s.Store.SetTaskManifestDownload(taskID, status, objectKey, tempPath, errText, &now); err != nil {
		return err
	}
	if task, ok := s.Store.GetTask(taskID); ok {
		task.ManifestDownloadStatus = status
		task.ManifestObjectKey = objectKey
		task.ManifestUploadTempPath = tempPath
		task.ManifestDownloadError = errText
		task.ManifestDownloadUpdatedAt = now
		s.publishTaskUpdated(task)
	}
	return nil
}

// setManifestDownloadStateIfCurrent is setManifestDownloadState fenced on the
// attempt that started at or before fence: it applies only while that attempt
// still owns the task's uploading state. It returns whether the write applied.
func (s *Server) setManifestDownloadStateIfCurrent(taskID string, fence time.Time, status model.ManifestDownloadStatus, objectKey, tempPath, errText string) (bool, error) {
	now := time.Now()
	applied, err := s.Store.SetTaskManifestDownloadIfCurrent(taskID, status, objectKey, tempPath, errText, fence, now)
	if err != nil || !applied {
		return false, err
	}
	if task, ok := s.Store.GetTask(taskID); ok {
		task.ManifestDownloadStatus = status
		task.ManifestObjectKey = objectKey
		task.ManifestUploadTempPath = tempPath
		task.ManifestDownloadError = errText
		task.ManifestDownloadUpdatedAt = now
		s.publishTaskUpdated(task)
	}
	return true, nil
}

// cancelAndWaitManifestUpload stops one task's upload and waits for its
// goroutine, so a new upload cannot race the previous writer. It returns the
// temp path the cancelled attempt was reading, if there was one.
//
// The caller owns that path afterwards: the cancelled attempt's goroutine does
// not remove it (on cancellation it deliberately leaves task state to the
// canceller), and every caller goes on to either replace the task's archive
// state or clear it, so the column stops referencing the file as well. Without
// the caller removing it, each re-upload or switch to a remote manifest leaks
// one manifest-sized file on this Pod's disk.
func (s *Server) cancelAndWaitManifestUpload(taskID string) (tempPath string, cancelled bool) {
	value, ok := s.manifestUploads.LoadAndDelete(taskID)
	if !ok {
		return "", false
	}
	entry, ok := value.(manifestUploadEntry)
	if !ok {
		return "", false
	}
	entry.cancel()
	select {
	case <-entry.done:
	case <-time.After(30 * time.Second):
		s.log().Warn("manifest download: upload did not stop within 30s", zap.String("task_id", taskID))
	}
	return entry.tempPath, true
}

// discardManifestUploadTemp removes the local copy of a cancelled archive
// upload together with the DB column, so a later cleanup pass cannot try to
// stat a path that no longer exists.
func (s *Server) discardManifestUploadTemp(taskID, tempPath string) {
	if tempPath == "" {
		return
	}
	if task, ok := s.Store.GetTask(taskID); ok && task.ManifestUploadTempPath == tempPath {
		if err := s.Store.SetTaskManifestDownload(taskID, task.ManifestDownloadStatus,
			task.ManifestObjectKey, "", task.ManifestDownloadError, nil); err != nil {
			s.log().Error("manifest download: clear temp path failed",
				zap.String("task_id", taskID),
				zap.String("path", tempPath),
				logging.Err(err),
			)
		} else {
			task.ManifestUploadTempPath = ""
			s.publishTaskUpdated(task)
		}
	}
	s.removeManifestTemp(taskID, tempPath)
}

// StopManifestUploads cancels every in-flight archive upload and marks the
// interrupted tasks failed. It runs on lease loss and process shutdown.
func (s *Server) StopManifestUploads(ctx context.Context, reason string) int {
	type pending struct {
		taskID string
		entry  manifestUploadEntry
	}
	var entries []pending
	s.manifestUploads.Range(func(key, value any) bool {
		taskID, ok := key.(string)
		entry, entryOK := value.(manifestUploadEntry)
		if !ok || !entryOK {
			return true
		}
		entry.cancel()
		entries = append(entries, pending{taskID: taskID, entry: entry})
		return true
	})
	for _, item := range entries {
		select {
		case <-item.entry.done:
		case <-ctx.Done():
			// We could not confirm the upload goroutine exited. Leave the
			// outcome to the next primary's RecoverInterruptedManifestDownloads:
			// writing here could race a later ready transition.
			s.log().Warn("manifest download: upload did not stop in time before ctx deadline, skipping", zap.String("task_id", item.taskID))
			// Drop the registry entry so a later attempt can start, but only
			// if it is still this attempt: a replacement may have registered
			// itself while we waited, and deleting it would orphan it.
			if current, ok := s.manifestUploads.Load(item.taskID); ok {
				if currentEntry, ok := current.(manifestUploadEntry); ok && currentEntry.objectKey == item.entry.objectKey {
					s.manifestUploads.Delete(item.taskID)
				}
			}
			continue
		}
		// Fence the failure on this attempt atomically. A newer upload can
		// register between the stop wait and this write; an unfenced
		// GetTask-then-Set pair would clobber that newer attempt's state.
		applied, err := s.setManifestDownloadStateIfCurrent(item.taskID, item.entry.startedAt,
			model.ManifestDownloadFailed, item.entry.previousKey, "", reason)
		if err != nil {
			// The goroutine has already exited (we waited on entry.done), so no
			// attempt owns the copy: drop it even though the state write failed.
			s.log().Error("manifest download: mark interrupted upload failed",
				zap.String("task_id", item.taskID),
				logging.Err(err),
			)
			s.removeManifestTemp(item.taskID, item.entry.tempPath)
			continue
		}
		if applied {
			// This Pod stopped owning the upload (lease loss or shutdown), so
			// the local copy cannot back a retry on whichever Pod serves the
			// task next. Drop it rather than leave it on this disk.
			s.removeManifestTemp(item.taskID, item.entry.tempPath)
		}
	}
	return len(entries)
}

// RecoverInterruptedManifestDownloads marks uploads left in "uploading" by a
// previous primary as failed. Only a new primary calls it.
func (s *Server) RecoverInterruptedManifestDownloads() int {
	changed, err := s.Store.FailUploadingManifestDownloads("清单文件上传被中断，请重新上传清单", time.Now())
	if err != nil {
		s.log().Error("manifest download: recover interrupted uploads failed", logging.Err(err))
		return 0
	}
	return changed
}

func (s *Server) deleteManifestObject(key string) error {
	if s.ManifestStore == nil || key == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return s.ManifestStore.Delete(ctx, key)
}

func (s *Server) deleteManifestArtifacts(task *model.Task) {
	if task == nil {
		return
	}
	if err := s.deleteManifestObject(task.ManifestObjectKey); err != nil {
		s.log().Error("manifest download: delete object failed",
			zap.String("task_id", task.ID),
			zap.String("object_key", task.ManifestObjectKey),
			logging.Err(err),
		)
	}
	if task.ManifestUploadTempPath != "" {
		if err := os.Remove(task.ManifestUploadTempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			s.log().Error("manifest download: remove temp failed",
				zap.String("task_id", task.ID),
				zap.String("path", task.ManifestUploadTempPath),
				logging.Err(err),
			)
		}
	}
}

// cleanupManifestTemp removes the local copy once the import and every archive
// attempt that could read it are done. A failed archive is retried by uploading
// the manifest again, so the file is not kept.
//
// archiveStarted is false when this upload never launched an archive attempt
// (archiving disabled, stat/open failure, or the uploading-state write failed).
// Nothing else owns the file then, and the import was its last reader (it
// reads the open descriptor it received, never the path) - so it is removed
// here at import end rather than in the handler.
func (s *Server) cleanupManifestTemp(ctx context.Context, taskID, tempPath string, archiveStarted bool, reason string) {
	if tempPath == "" {
		return
	}
	// Without an archive attempt nothing can read this copy again: the import is
	// over and both the download and the retry entry points are disabled.
	if !archiveStarted || s.ManifestStore == nil {
		s.removeManifestTemp(taskID, tempPath)
		return
	}
	// An in-flight upload owns the file and removes it itself.
	if _, ok := s.manifestUploads.Load(taskID); ok {
		return
	}
	task, ok := s.Store.GetTask(taskID)
	if ok && (task.ManifestDownloadStatus == model.ManifestDownloadReady ||
		task.ManifestDownloadStatus == model.ManifestDownloadFailed) {
		s.removeManifestTemp(taskID, tempPath)
		return
	}
	keepManifestUploadTemp(s.log(), ctx, taskID, tempPath, reason)
}

// resetManifestArchive clears the local-manifest archive columns on an
// in-memory task about to be persisted. Callers still call
// clearManifestDownload after persistence: a full-row write can be clobbered
// by a concurrent column-scoped update, and the old object still has to be
// deleted.
//
// Retiring the archive here is intentional: switching a task to a remote
// manifest retires the local upload's archive even if the remote split later
// fails, because keeping a download link for a manifest the task no longer
// uses would be misleading. Do not move the clear after the split.
func resetManifestArchive(task *model.Task) {
	task.ManifestDownloadStatus = model.ManifestDownloadNone
	task.ManifestObjectKey = ""
	task.ManifestUploadTempPath = ""
	task.ManifestDownloadError = ""
	task.ManifestDownloadUpdatedAt = time.Time{}
}

// clearManifestDownload removes archive state when a task switches to a
// remote manifest, which is no longer the locally uploaded file.
func (s *Server) clearManifestDownload(taskID, oldObjectKey string) {
	if taskID == "" {
		return
	}
	if err := s.Store.SetTaskManifestDownload(taskID, model.ManifestDownloadNone, "", "", "", nil); err != nil {
		s.log().Error("manifest download: clear state failed",
			zap.String("task_id", taskID),
			logging.Err(err),
		)
	}
	if oldObjectKey != "" {
		if err := s.deleteManifestObject(oldObjectKey); err != nil {
			s.log().Error("manifest download: delete replaced object failed",
				zap.String("task_id", taskID),
				zap.String("object_key", oldObjectKey),
				logging.Err(err),
			)
		}
	}
}

func (s *Server) handleDownloadManifestFile(w http.ResponseWriter, r *http.Request) {
	task, _, _, ok := s.loadTaskForRead(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	if s.ManifestStore == nil || task.ManifestSource != "" || task.ManifestFileName == "" {
		writeError(w, http.StatusNotFound, fmt.Errorf("task %s has no locally uploaded manifest", task.ID))
		return
	}
	switch task.ManifestDownloadStatus {
	case model.ManifestDownloadReady:
		if task.ManifestObjectKey == "" {
			writeError(w, http.StatusConflict, fmt.Errorf("清单文件下载暂不可用，请稍后重试"))
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, manifeststore.ObjectURL(s.ManifestPublicBaseURL, task.ManifestObjectKey), http.StatusFound)
	case model.ManifestDownloadUploading:
		writeError(w, http.StatusConflict, fmt.Errorf("清单文件上传中，请稍后重试"))
	case model.ManifestDownloadFailed:
		message := task.ManifestDownloadError
		if message == "" {
			message = "清单文件上传失败，请重新上传清单"
		}
		writeError(w, http.StatusConflict, fmt.Errorf("%s", message))
	default:
		writeError(w, http.StatusConflict, fmt.Errorf("清单文件下载不可用"))
	}
}
