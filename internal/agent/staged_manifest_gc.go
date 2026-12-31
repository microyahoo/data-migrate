package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// stagedManifestMetadata is the part of the staging provenance file the sweep
// needs: where the staged copy was written.
type stagedManifestMetadata struct {
	StagedManifestPath string `json:"staged_manifest_path"`
}

// PruneStagedManifests deletes staged manifest copies under
// worker_dir/sync-tasks/<task>/staged-manifests once they are older than the
// attempt-log retention.
//
// Nothing else removes these files: every copy attempt that cannot read the
// producer's shard locally stages one part plus one metadata file, and without
// a sweep they accumulate for the life of the Worker. The metadata file's
// mtime decides the age because it is written here at staging time, while the
// part is copied by rclone and keeps the source manifest's (often much older)
// mtime. The part path is taken from the metadata and only a path directly
// inside the parts directory is deleted; anything else is left for inspection.
//
// Off by default: DATAFLUX_AGENT_STAGED_MANIFEST_GC=true enables it.
func (e *Executor) PruneStagedManifests(ctx context.Context, now time.Time) (int, error) {
	if !e.cfg.StagedManifestGC || e.cfg.AttemptLogRetention <= 0 {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	root := strings.TrimSpace(e.cfg.WorkerDir)
	if root == "" {
		return 0, nil
	}
	tasksDir := filepath.Join(root, syncTasksWorkDirectory)
	tasks, err := os.ReadDir(tasksDir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read task directory %s: %w", tasksDir, err)
	}
	cutoff := now.Add(-e.cfg.AttemptLogRetention)
	removed := 0
	var failures []error
	for _, task := range tasks {
		if !task.IsDir() {
			continue
		}
		stagedBase := filepath.Join(tasksDir, task.Name(), stagedManifestsWorkDirectory)
		partsDir := filepath.Join(stagedBase, stagedManifestPartsWorkDirectory)
		metadataDir := filepath.Join(stagedBase, stagedManifestMetadataWorkDirectory)
		entries, err := os.ReadDir(metadataDir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("read staged metadata %s: %w", metadataDir, err))
			continue
		}
		for _, entry := range entries {
			if !entry.Type().IsRegular() {
				continue
			}
			metadataPath := filepath.Join(metadataDir, entry.Name())
			info, err := entry.Info()
			if err != nil || !info.ModTime().Before(cutoff) {
				continue
			}
			body, err := os.ReadFile(metadataPath)
			if err != nil {
				failures = append(failures, fmt.Errorf("read staged metadata %s: %w", metadataPath, err))
				continue
			}
			var metadata stagedManifestMetadata
			if err := json.Unmarshal(body, &metadata); err != nil {
				// Not written by this Agent; keep it for inspection.
				continue
			}
			part := strings.TrimSpace(metadata.StagedManifestPath)
			if part == "" || filepath.Dir(part) != partsDir {
				continue
			}
			if err := os.Remove(part); err != nil && !errors.Is(err, os.ErrNotExist) {
				failures = append(failures, fmt.Errorf("remove staged manifest %s: %w", part, err))
				continue
			} else if err == nil {
				removed++
			}
			if err := os.Remove(metadataPath); err != nil {
				failures = append(failures, fmt.Errorf("remove staged metadata %s: %w", metadataPath, err))
				continue
			}
			removed++
		}
		// Pruning now-empty directories is best effort: a concurrent staging
		// write makes Remove fail on a non-empty directory, which is exactly the
		// behavior we want.
		_ = os.Remove(partsDir)
		_ = os.Remove(metadataDir)
		_ = os.Remove(stagedBase)
	}
	return removed, errors.Join(failures...)
}
