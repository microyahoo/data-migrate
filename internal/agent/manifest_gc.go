package agent

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

const defaultManifestScanLimit = 2000

// scanManifestDirs lists task/version directories below the Agent's manifest
// root. Task IDs are paged lexicographically so the Server can reconcile a
// large history in bounded results.
func (e *Executor) scanManifestDirs(action *agentv1.ScanManifestDirs) (any, error) {
	root := strings.TrimSpace(action.GetRoot())
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("scan manifest dirs requires an absolute root, got %q", root)
	}
	base := filepath.Join(root, syncTasksWorkDirectory)
	entries, err := os.ReadDir(base)
	if errors.Is(err, os.ErrNotExist) {
		return &agentv1.ScanManifestDirsResult{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read manifest root %s: %w", base, err)
	}
	limit := int(action.GetLimit())
	if limit <= 0 {
		limit = defaultManifestScanLimit
	}
	after := action.GetAfter()
	// ReadDir returns names sorted, so paging by the last task ID is stable.
	var tasks []string
	for _, entry := range entries {
		if !entry.IsDir() || entry.Name() <= after {
			continue
		}
		tasks = append(tasks, entry.Name())
	}
	next := ""
	if len(tasks) > limit {
		next = tasks[limit-1]
		tasks = tasks[:limit]
	}
	result := &agentv1.ScanManifestDirsResult{NextAfter: next}
	for _, taskID := range tasks {
		manifestsDir := filepath.Join(base, taskID, "manifests")
		versions, verr := os.ReadDir(manifestsDir)
		if errors.Is(verr, os.ErrNotExist) {
			continue
		}
		if verr != nil {
			return nil, fmt.Errorf("read manifest versions %s: %w", manifestsDir, verr)
		}
		for _, version := range versions {
			if !version.IsDir() {
				continue
			}
			result.Entries = append(result.Entries, &agentv1.ManifestDirEntry{
				TaskId:  taskID,
				Version: version.Name(),
				Path:    filepath.Join(manifestsDir, version.Name()),
			})
		}
	}
	return result, nil
}

// scanInsightTaskDirs lists job directories below <root>/insight-tasks. The
// Server owns the retention rule; the Agent only reports what exists, paging by
// job ID so a large history stays in bounded results.
func (e *Executor) scanInsightTaskDirs(action *agentv1.ScanInsightTaskDirs) (any, error) {
	root := strings.TrimSpace(action.GetRoot())
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("scan insight task dirs requires an absolute root, got %q", root)
	}
	base := filepath.Join(root, insightTasksWorkDirectory)
	entries, err := os.ReadDir(base)
	if errors.Is(err, os.ErrNotExist) {
		return &agentv1.ScanInsightTaskDirsResult{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read insight task root %s: %w", base, err)
	}
	limit := int(action.GetLimit())
	if limit <= 0 {
		limit = defaultManifestScanLimit
	}
	after := action.GetAfter()
	// ReadDir returns names sorted, so paging by the last job ID is stable.
	var jobs []string
	for _, entry := range entries {
		if !entry.IsDir() || entry.Name() <= after {
			continue
		}
		jobs = append(jobs, entry.Name())
	}
	next := ""
	if len(jobs) > limit {
		next = jobs[limit-1]
		jobs = jobs[:limit]
	}
	result := &agentv1.ScanInsightTaskDirsResult{NextAfter: next, Entries: make([]*agentv1.InsightTaskDirEntry, 0, len(jobs))}
	for _, jobID := range jobs {
		result.Entries = append(result.Entries, &agentv1.InsightTaskDirEntry{
			JobId: jobID,
			Path:  filepath.Join(base, jobID),
		})
	}
	return result, nil
}

// deleteInsightTaskDir removes one job's artifacts. The job ID is validated so
// a malformed or forged command cannot escape the insight-tasks directory.
func (e *Executor) deleteInsightTaskDir(action *agentv1.DeleteInsightTaskDir) (any, error) {
	jobID := action.GetJobId()
	if err := validateWorkPathID("insight task ID", jobID); err != nil {
		return nil, err
	}
	root := strings.TrimSpace(action.GetRoot())
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("delete insight task dir requires an absolute root, got %q", root)
	}
	dir := filepath.Join(root, insightTasksWorkDirectory, jobID)
	if err := os.RemoveAll(dir); err != nil {
		return nil, fmt.Errorf("delete insight task dir %s: %w", dir, err)
	}
	return &agentv1.DeleteInsightTaskDirResult{Deleted: true}, nil
}

// deleteManifestDir removes one version directory. Both IDs are validated so a
// malformed or forged command cannot escape the manifest root.
func (e *Executor) deleteManifestDir(action *agentv1.DeleteManifestDir) (any, error) {
	taskID := action.GetTaskId()
	version := action.GetVersion()
	if err := validateWorkPathID("manifest task ID", taskID); err != nil {
		return nil, err
	}
	if err := validateWorkPathID("manifest version", version); err != nil {
		return nil, err
	}
	root := strings.TrimSpace(action.GetRoot())
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("delete manifest dir requires an absolute root, got %q", root)
	}
	dir := filepath.Join(root, syncTasksWorkDirectory, taskID, "manifests", version)
	if err := os.RemoveAll(dir); err != nil {
		return nil, fmt.Errorf("delete manifest version %s: %w", dir, err)
	}
	// Prune the now-empty manifests/ directory. The task directory itself is
	// kept: removing it could race a concurrent re-upload whose MkdirAll has
	// created the task directory but not yet its manifests/ child.
	_ = os.Remove(filepath.Join(root, syncTasksWorkDirectory, taskID, "manifests"))
	return &agentv1.DeleteManifestDirResult{Deleted: true}, nil
}
