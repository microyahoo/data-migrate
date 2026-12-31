package api

import (
	"context"
	"fmt"
	"net/http"
	pathpkg "path"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/manifeststore"
	"github.com/microyahoo/dataflux/internal/model"
	"go.uber.org/zap"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

// This file owns the archive half of the data-insight export: pushing the
// attribute TSV from the Worker to the object store and serving it back.
//
// The transfer deliberately stays on the Worker. Reading the TSV back through
// the control plane would cost one round trip per 4 MiB (readFileChunkSize),
// i.e. ~900 round trips for a 3-5 GiB file, and manager.Uploader needs
// io.ReaderAt so a chunked stream cannot be fed to it without buffering the
// whole file in the Server process.
//
// The archive is a post-completion side effect: a failure records
// attrs_download_status=failed and leaves the task completed, because the
// primary artifact (the Worker-side path) is already deliverable. This mirrors
// manifest-download-design.md §3.

// internalArchiveRemoteName is the rclone remote the Server injects into every
// Worker's config snapshot so a Worker can copy straight to the object store.
//
// It is not in Store.ListRemotes(), so no user-facing API can read or write it.
// It does carry the object store credentials, which is the main security-surface
// change of this design and is documented in docs/remote-access-control.md.
const internalArchiveRemoteName = "dm-manifest-archive"

// InternalArchiveRemote builds the rclone S3 remote pushed to every Worker.
//
// Parameters follow rclone's s3 backend. force_path_style is on because the
// stores this ships against (MinIO, Ceph RGW) reject virtual-host addressing,
// and acl is public-read so the 302 download works without an out-of-band bucket
// policy -- see docs/remote-access-control.md before changing either.
func InternalArchiveRemote(cfg config.ManifestStoreConfig) *agentv1.RemoteConfig {
	if !cfg.Enabled() {
		return nil
	}
	params := map[string]string{
		"endpoint":          cfg.Endpoint,
		"region":            cfg.Region,
		"access_key_id":     cfg.AccessKeyID,
		"secret_access_key": cfg.SecretAccessKey,
	}
	if cfg.ACL != "" {
		params["acl"] = cfg.ACL
	}
	if cfg.ForcePathStyle {
		params["force_path_style"] = "true"
	}
	return &agentv1.RemoteConfig{Name: internalArchiveRemoteName, Type: "s3", Parameters: params}
}

// insightAttrsArchiveBudget bounds the archive transfer.
//
// It MUST be passed explicitly. agentserver.Execute defaults the command
// deadline to five minutes when the caller's context has none, which would cut
// a multi-gigabyte TSV off mid-transfer.
const insightAttrsArchiveBudget = 2 * time.Hour

// archiveInsightAttrs copies the attribute TSV to the object store.
//
// It never changes the task's terminal status: only attrs_download_status moves.
func (s *Server) archiveInsightAttrs(ctx context.Context, t *model.DiffManifestTask, worker *model.Worker) {
	if s.ManifestStore == nil || t == nil || t.AttrsPath == "" || worker == nil {
		// Object storage is not configured, or there is no attribute artifact:
		// the Worker-side path is the whole deliverable.
		return
	}
	bucket := s.ManifestArchiveBucket
	if bucket == "" {
		s.setAttrsDownload(t, model.ManifestDownloadFailed, "", "对象存储桶未配置，属性清单无法归档")
		return
	}
	// The object key's tail must be the file actually uploaded, not a literal.
	//
	// These were two different values: the key said "source-files.attrs.tsv"
	// while the CopyFile pushed filepath.Base(t.AttrsPath). Today they coincide
	// because the single-sided export hard-codes that name -- but the moment the
	// diff manifest archives "source.both-files.attrs.tsv", the object key and
	// its contents would disagree, and the download would serve one file under
	// the other's name.
	objectName := filepath.Base(t.AttrsPath)
	key, err := manifeststore.NewObjectKey(s.ManifestKeyPrefix+"/insight-attrs", t.ID, objectName)
	if err != nil {
		s.setAttrsDownload(t, model.ManifestDownloadFailed, "", "属性清单归档配置错误，请重跑任务")
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Error("archive insight attrs: generate object key failed",
			zap.String("worker_id", worker.ID),
			logging.Err(err),
		)
		return
	}

	s.setAttrsDownload(t, model.ManifestDownloadUploading, key, "")
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: archive attrs start",
		zap.String("worker_id", worker.ID),
		zap.String("object_key", key),
		zap.String("source_path", t.AttrsPath),
	)

	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_CopyFile{CopyFile: &agentv1.CopyFile{
			SourceFs:            filepath.Dir(t.AttrsPath),
			SourceRemote:        filepath.Base(t.AttrsPath),
			DestinationFs:       internalArchiveRemoteName + ":",
			DestinationRemote:   bucket + "/" + key,
			RemoteConfigVersion: worker.EffectiveConfigVersion,
			// job_id 让 CancelManifestOperation 能停掉在跑的归档。
			JobId: t.ID,
		}},
	}
	upCtx, cancel := context.WithTimeout(ctx, insightAttrsArchiveBudget)
	defer cancel()
	started := time.Now()
	if err := s.executeDiffCommand(upCtx, worker.ID, "copy_file", command, nil); err != nil {
		s.setAttrsDownload(t, model.ManifestDownloadFailed, key, "属性清单归档失败："+err.Error())
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Error("diff manifest: archive attrs failed",
			zap.String("worker_id", worker.ID),
			zap.String("object_key", key),
			logging.Err(err),
		)
		return
	}
	s.setAttrsDownload(t, model.ManifestDownloadReady, key, "")
	s.archiveInsightIssues(ctx, t, worker, key)
	logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Info("diff manifest: archive attrs completed",
		zap.String("worker_id", worker.ID),
		zap.String("object_key", key),
		zap.Float64("elapsed_ms", float64(time.Since(started))/float64(time.Millisecond)),
	)
}

// setAttrsDownload persists the archive state on the in-memory task and in the
// store. The column-scoped write keeps a concurrent full-row update from
// clobbering it.
func (s *Server) setAttrsDownload(t *model.DiffManifestTask, status model.ManifestDownloadStatus, objectKey, errText string) {
	if t == nil {
		return
	}
	now := time.Now().UTC()
	t.AttrsDownloadStatus = status
	t.AttrsObjectKey = objectKey
	t.AttrsDownloadError = errText
	t.AttrsDownloadUpdatedAt = now
	if err := s.Store.SetDiffManifestAttrsDownload(t.ID, status, objectKey, errText, &now); err != nil {
		logging.FromContextWithOf(context.Background(), s.log(), logging.LogContext{TaskID: t.ID}).Error("archive insight attrs: persist state failed",
			zap.String("status", string(status)),
			logging.Err(err),
		)
	}
}

// RecoverInterruptedInsightAttrsArchives marks archives left "uploading" by a
// previous primary as failed. Without it a task would stay in "uploading" with
// no retry entry point until the next takeover.
func (s *Server) RecoverInterruptedInsightAttrsArchives() int {
	changed, err := s.Store.FailUploadingInsightAttrsArchives("属性清单归档被中断，请重跑任务", time.Now().UTC())
	if err != nil {
		s.log().Error("archive insight attrs: recover interrupted uploads failed", logging.Err(err))
		return 0
	}
	if issues, err := s.Store.FailUploadingInsightIssuesArchives("异常清单归档被中断，请重跑任务"); err != nil {
		s.log().Error("archive anomaly list: recover interrupted uploads failed", logging.Err(err))
	} else {
		changed += int(issues)
	}
	return changed
}

// handleDownloadInsightAttrsFile redirects to the public object URL for the
// archived attribute TSV.
//
// It mirrors handleDownloadManifestFile: the key never reaches the client, and
// the redirect is only issued for a ready archive.
func (s *Server) handleDownloadInsightAttrsFile(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	task, err := s.lookupDiffManifestTask(r.Context(), r.PathValue("id"))
	if err != nil {
		writeManifestReadError(w, err)
		return
	}
	if task == nil || task.ParentTaskID != "" {
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest %s not found", r.PathValue("id")))
		return
	}
	// Same read rule as the anomaly-list download and the rest of the insight
	// API: the owner or a public task. This used to be admin-only, which made the
	// two download buttons on one page disagree -- an owner could fetch the side
	// file and get 404 on the attribute TSV.
	if allowed, authErr := s.canReadDiffManifest(r.Context(), user, task); authErr != nil || !allowed {
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest %s not found", task.ID))
		return
	}
	if s.ManifestStore == nil || task.AttrsPath == "" {
		writeError(w, http.StatusNotFound, fmt.Errorf("task %s has no attribute manifest", task.ID))
		return
	}
	switch task.AttrsDownloadStatus {
	case model.ManifestDownloadReady:
		if task.AttrsObjectKey == "" {
			writeError(w, http.StatusConflict, fmt.Errorf("属性清单下载暂不可用，请稍后重试"))
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, manifeststore.ObjectURL(s.ManifestPublicBaseURL, task.AttrsObjectKey), http.StatusFound)
	case model.ManifestDownloadUploading:
		writeError(w, http.StatusConflict, fmt.Errorf("属性清单上传中，请稍后重试"))
	case model.ManifestDownloadFailed:
		message := task.AttrsDownloadError
		if message == "" {
			message = "属性清单归档失败，请重跑任务"
		}
		writeError(w, http.StatusConflict, fmt.Errorf("%s", message))
	default:
		writeError(w, http.StatusConflict, fmt.Errorf("属性清单下载不可用"))
	}
}

// issuesArchiveObjectName is the object name of the side file that explains
// which listing entries produced no row.
//
// Fixed rather than generated: the Server chooses it, so the download handler can
// derive the key from the attrs key's directory instead of storing a second key.
const issuesArchiveObjectName = "manifest-issues.tsv"

// issuesObjectKeyFor derives the side file's object key from the attrs key.
func issuesObjectKeyFor(attrsKey string) string {
	if attrsKey == "" {
		return ""
	}
	return pathpkg.Join(pathpkg.Dir(attrsKey), issuesArchiveObjectName)
}

// archiveInsightIssues pushes the anomaly list to the object store.
//
// It runs after the attribute TSV is archived because it needs that object key:
// both live in the same directory, which is what lets the download endpoint
// derive this key instead of persisting it. A failure is recorded and never
// touches the task's terminal status, exactly like the attrs archive: the
// Worker-side path is still deliverable.
func (s *Server) archiveInsightIssues(
	ctx context.Context,
	t *model.DiffManifestTask,
	worker *model.Worker,
	attrsKey string,
) {
	if s.ManifestStore == nil || t == nil || worker == nil {
		return
	}
	issuesPath := attrsIssuesPathOf(t)
	if issuesPath == "" {
		// Nothing was filtered, so the Agent never wrote the file.
		return
	}
	key := issuesObjectKeyFor(attrsKey)
	if key == "" {
		s.setIssuesDownload(t, model.ManifestDownloadFailed, "对象存储键不可用，异常清单无法归档")
		return
	}
	s.setIssuesDownload(t, model.ManifestDownloadUploading, "")
	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_CopyFile{CopyFile: &agentv1.CopyFile{
			SourceFs:            filepath.Dir(issuesPath),
			SourceRemote:        filepath.Base(issuesPath),
			DestinationFs:       internalArchiveRemoteName + ":",
			DestinationRemote:   s.ManifestArchiveBucket + "/" + key,
			RemoteConfigVersion: worker.EffectiveConfigVersion,
			JobId:               t.ID,
		}},
	}
	upCtx, cancel := context.WithTimeout(ctx, insightAttrsArchiveBudget)
	defer cancel()
	if err := s.executeDiffCommand(upCtx, worker.ID, "copy_file", command, nil); err != nil {
		s.setIssuesDownload(t, model.ManifestDownloadFailed, "异常清单归档失败："+err.Error())
		logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: t.ID}).Warn(
			"diff manifest: archive the anomaly list failed", logging.Err(err))
		return
	}
	s.setIssuesDownload(t, model.ManifestDownloadReady, "")
}

// setIssuesDownload persists the side file's archive state.
func (s *Server) setIssuesDownload(t *model.DiffManifestTask, status model.ManifestDownloadStatus, errText string) {
	if t == nil {
		return
	}
	t.AttrsIssuesStatus = status
	t.AttrsIssuesError = errText
	if err := s.Store.SetDiffManifestIssuesDownload(t.ID, status, errText); err != nil {
		logging.FromContextWithOf(context.Background(), s.log(), logging.LogContext{TaskID: t.ID}).Error(
			"archive anomaly list: persist state failed", logging.Err(err))
	}
}

// handleDownloadInsightIssuesFile redirects to the archived side file.
func (s *Server) handleDownloadInsightIssuesFile(w http.ResponseWriter, r *http.Request) {
	user, ok := requireUser(w, r)
	if !ok {
		return
	}
	task, err := s.lookupDiffManifestTask(r.Context(), r.PathValue("id"))
	if err != nil {
		writeManifestReadError(w, err)
		return
	}
	if task == nil || task.ParentTaskID != "" {
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest %s not found", r.PathValue("id")))
		return
	}
	allowed, err := s.canReadDiffManifest(r.Context(), user, task)
	if err != nil || !allowed {
		writeError(w, http.StatusNotFound, fmt.Errorf("insight manifest %s not found", task.ID))
		return
	}
	// Same preconditions as the attribute download: without a store and the
	// attrs object key there is no directory to derive the issues key from, and
	// ObjectURL would happily redirect to the bare bucket root.
	if s.ManifestStore == nil || task.AttrsObjectKey == "" {
		writeError(w, http.StatusConflict, fmt.Errorf("异常清单下载暂不可用，请稍后重试"))
		return
	}
	switch task.AttrsIssuesStatus {
	case model.ManifestDownloadReady:
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, manifeststore.ObjectURL(s.ManifestPublicBaseURL, issuesObjectKeyFor(task.AttrsObjectKey)), http.StatusFound)
	case model.ManifestDownloadUploading:
		writeError(w, http.StatusConflict, fmt.Errorf("异常清单上传中，请稍后重试"))
	case model.ManifestDownloadFailed:
		message := task.AttrsIssuesError
		if message == "" {
			message = "异常清单归档失败"
		}
		writeError(w, http.StatusConflict, fmt.Errorf("%s", message))
	default:
		writeError(w, http.StatusNotFound, fmt.Errorf("task %s has no anomaly list", task.ID))
	}
}
