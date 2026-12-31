package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func stagedDirs(workDir, taskID string) (parts, metadata string) {
	base := filepath.Join(workDir, syncTasksWorkDirectory, taskID, stagedManifestsWorkDirectory)
	return filepath.Join(base, stagedManifestPartsWorkDirectory), filepath.Join(base, stagedManifestMetadataWorkDirectory)
}

// writeStagedPair mimics stageManifest: metadata is written locally at staging
// time, while the part comes from rclone and keeps the source manifest's
// (possibly much older) modification time.
func writeStagedPair(t *testing.T, workDir, taskID, attemptID string, stagedAt, partModified time.Time) (part, meta string) {
	t.Helper()
	partsDir, metadataDir := stagedDirs(workDir, taskID)
	for _, dir := range []string{partsDir, metadataDir} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	part = filepath.Join(partsDir, "part-000001-"+attemptID+".txt")
	meta = filepath.Join(metadataDir, "part-000001-"+attemptID+".json")
	if err := os.WriteFile(part, []byte("a.txt\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"attempt_id":%q,"staged_manifest_path":%q}`, attemptID, part)
	if err := os.WriteFile(meta, []byte(body), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(part, partModified, partModified); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(meta, stagedAt, stagedAt); err != nil {
		t.Fatal(err)
	}
	return part, meta
}

func TestPruneStagedManifestsDeletesByMetadataAge(t *testing.T) {
	workDir := t.TempDir()
	exec := newManifestDirExecutor(t, workDir, t.TempDir())
	exec.cfg.AttemptLogRetention = 7 * 24 * time.Hour
	exec.cfg.StagedManifestGC = true
	now := time.Now().UTC()

	// Staged eight days ago. The part's mtime is the source manifest's, which is
	// even older; the metadata write time is what decides.
	oldPart, oldMeta := writeStagedPair(t, workDir, "task-old", "attempt-old", now.Add(-8*24*time.Hour), now.Add(-30*24*time.Hour))
	freshPart, freshMeta := writeStagedPair(t, workDir, "task-fresh", "attempt-fresh", now.Add(-time.Hour), now.Add(-30*24*time.Hour))

	// A metadata entry whose recorded part path is outside the staging directory
	// must never cause a delete outside it.
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("keep\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	_, metadataDir := stagedDirs(workDir, "task-escape")
	if err := os.MkdirAll(metadataDir, 0o750); err != nil {
		t.Fatal(err)
	}
	escapeMeta := filepath.Join(metadataDir, "part-000001-attempt-escape.json")
	escapeBody := fmt.Sprintf(`{"staged_manifest_path":%q}`, outside)
	if err := os.WriteFile(escapeMeta, []byte(escapeBody), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(escapeMeta, now.Add(-8*24*time.Hour), now.Add(-8*24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	removed, err := exec.PruneStagedManifests(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 2 {
		t.Fatalf("removed = %d, want the expired part and metadata", removed)
	}
	for _, path := range []string{oldPart, oldMeta} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s still exists: %v", path, err)
		}
	}
	for _, path := range []string{freshPart, freshMeta, outside, escapeMeta} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s must remain: %v", path, err)
		}
	}
}

func TestPruneStagedManifestsPrunesEmptyDirs(t *testing.T) {
	workDir := t.TempDir()
	exec := newManifestDirExecutor(t, workDir, t.TempDir())
	exec.cfg.AttemptLogRetention = 7 * 24 * time.Hour
	exec.cfg.StagedManifestGC = true
	now := time.Now().UTC()
	_, meta := writeStagedPair(t, workDir, "task-old", "attempt-old", now.Add(-8*24*time.Hour), now.Add(-8*24*time.Hour))
	if err := os.Remove(filepath.Join(filepath.Dir(meta), "..", stagedManifestPartsWorkDirectory, "part-000001-attempt-old.txt")); err != nil {
		t.Fatal(err)
	}

	if _, err := exec.PruneStagedManifests(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	stagedBase := filepath.Join(workDir, syncTasksWorkDirectory, "task-old", stagedManifestsWorkDirectory)
	if _, err := os.Stat(stagedBase); !os.IsNotExist(err) {
		t.Fatalf("empty staged-manifests directory was not pruned: %v", err)
	}
	if _, err := os.Stat(filepath.Join(workDir, syncTasksWorkDirectory, "task-old")); err != nil {
		t.Fatalf("task directory must be kept: %v", err)
	}
}

func TestPruneStagedManifestsDoesNothingWhenDisabled(t *testing.T) {
	workDir := t.TempDir()
	exec := newManifestDirExecutor(t, workDir, t.TempDir())
	exec.cfg.AttemptLogRetention = 7 * 24 * time.Hour
	now := time.Now().UTC()
	part, meta := writeStagedPair(t, workDir, "task-old", "attempt-old", now.Add(-8*24*time.Hour), now.Add(-8*24*time.Hour))

	removed, err := exec.PruneStagedManifests(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 0 {
		t.Fatalf("removed = %d with the cleanup disabled", removed)
	}
	for _, path := range []string{part, meta} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s must remain while the cleanup is disabled: %v", path, err)
		}
	}
}
