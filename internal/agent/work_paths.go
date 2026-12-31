package agent

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	syncTasksWorkDirectory              = "sync-tasks"
	stagedManifestsWorkDirectory        = "staged-manifests"
	stagedManifestPartsWorkDirectory    = "parts"
	stagedManifestMetadataWorkDirectory = "metadata"
	insightTasksWorkDirectory           = "insight-tasks"
)

func validateWorkPathID(kind, value string) error {
	value = strings.TrimSpace(value)
	if value == "" || strings.ContainsAny(value, "/\\") || value == "." || value == ".." {
		return fmt.Errorf("invalid %s %q", kind, value)
	}
	return nil
}

func (e *Executor) ensureWorkerSubdirectory(parts ...string) (string, error) {
	if strings.TrimSpace(e.cfg.WorkerDir) == "" {
		return "", fmt.Errorf("Agent worker_dir is not configured")
	}
	dir := filepath.Join(append([]string{e.cfg.WorkerDir}, parts...)...)
	mode := os.FileMode(0750)
	if e.cfg.IndependentRCD {
		mode = 0770
	}
	if err := os.MkdirAll(dir, mode); err != nil {
		return "", fmt.Errorf("create Agent working directory %s: %w", dir, err)
	}
	return dir, nil
}

func (e *Executor) syncManifestWorkDir(taskID, version string) (string, error) {
	if err := validateWorkPathID("sync task ID", taskID); err != nil {
		return "", err
	}
	if err := validateWorkPathID("manifest version", version); err != nil {
		return "", err
	}
	return e.ensureWorkerSubdirectory(syncTasksWorkDirectory, taskID, "manifests", version)
}

// ensureManifestRootSubdirectory creates parts below a command-supplied
// manifest root. A configured root must already exist and be a directory: the
// Agent never creates it, so a Worker whose shared mount is missing fails
// clearly instead of silently writing to its local disk. An empty root keeps
// the artifact below worker_dir.
func (e *Executor) ensureManifestRootSubdirectory(root string, parts ...string) (string, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return e.ensureWorkerSubdirectory(parts...)
	}
	if !filepath.IsAbs(root) {
		return "", fmt.Errorf("manifest root %q is not absolute", root)
	}
	info, err := os.Stat(root)
	if err != nil {
		return "", fmt.Errorf("manifest root %s is not accessible on this Worker (is the shared storage mounted?): %w", root, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("manifest root %s is not a directory", root)
	}
	dir := filepath.Join(append([]string{root}, parts...)...)
	mode := os.FileMode(0750)
	if e.cfg.IndependentRCD {
		mode = 0770
	}
	if err := os.MkdirAll(dir, mode); err != nil {
		return "", fmt.Errorf("create Agent manifest directory %s: %w", dir, err)
	}
	return dir, nil
}

// manifestTaskWorkDir returns the version directory for a manifest task
// (uploaded or remote splits, list-first and scan manifests).
func (e *Executor) manifestTaskWorkDir(root, taskID, version string) (string, error) {
	if err := validateWorkPathID("sync task ID", taskID); err != nil {
		return "", err
	}
	if err := validateWorkPathID("manifest version", version); err != nil {
		return "", err
	}
	return e.ensureManifestRootSubdirectory(root, syncTasksWorkDirectory, taskID, "manifests", version)
}

func (e *Executor) stagedManifestWorkDirs(taskID string) (partsDir, metadataDir string, err error) {
	if err := validateWorkPathID("sync task ID", taskID); err != nil {
		return "", "", err
	}
	partsDir, err = e.ensureWorkerSubdirectory(syncTasksWorkDirectory, taskID, stagedManifestsWorkDirectory, stagedManifestPartsWorkDirectory)
	if err != nil {
		return "", "", err
	}
	metadataDir, err = e.ensureWorkerSubdirectory(syncTasksWorkDirectory, taskID, stagedManifestsWorkDirectory, stagedManifestMetadataWorkDirectory)
	if err != nil {
		return "", "", err
	}
	return partsDir, metadataDir, nil
}

func (e *Executor) insightTaskWorkDir(root, jobID, stage string) (string, error) {
	if err := validateWorkPathID("insight task ID", jobID); err != nil {
		return "", err
	}
	if err := validateWorkPathID("insight task stage", stage); err != nil {
		return "", err
	}
	return e.ensureManifestRootSubdirectory(root, insightTasksWorkDirectory, jobID, stage)
}
