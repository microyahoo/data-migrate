package api

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/microyahoo/dataflux/internal/logging"
	"go.uber.org/zap"
)

// uploadTempDir is where browser-uploaded manifests are buffered during import.
func (s *Server) uploadTempDir() string {
	if dir := strings.TrimSpace(s.UploadTempDir); dir != "" {
		return dir
	}
	return os.TempDir()
}

// createManifestUpload creates the single on-disk copy of a browser upload.
// The file is removed once the archive reaches a terminal state (ready or
// failed) or archiving is disabled; a failed archive is retried by uploading
// the manifest again, not by keeping this copy. See cleanupManifestTemp.

func (s *Server) createManifestUpload(taskID string) (*os.File, error) {
	if err := validateArtifactID("task ID", taskID); err != nil {
		return nil, err
	}
	dir := s.uploadTempDir()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create manifest upload directory %s: %w", dir, err)
	}
	return os.CreateTemp(dir, "dataflux-manifest-"+taskID+"-*")
}

// keepManifestUploadTemp logs a manifest upload temp file that is no longer
// needed instead of removing it.
//
// TODO: remove these files (or add a periodic cleanup) once the retention
// policy for upload temp files is decided. lg is the caller's injected logger.
func keepManifestUploadTemp(lg *zap.Logger, ctx context.Context, taskID, path, reason string) {
	if lg == nil {
		lg = zap.NewNop()
	}
	logging.FromContextWithOf(ctx, lg, logging.LogContext{TaskID: taskID}).Warn("upload paths: manifest upload temp kept",
		zap.String("reason", reason),
		zap.String("path", path),
	)
}

func validateArtifactID(kind, value string) error {
	value = strings.TrimSpace(value)
	if value == "" || value == "." || value == ".." || strings.ContainsAny(value, "/\\") {
		return fmt.Errorf("invalid %s %q", kind, value)
	}
	return nil
}
