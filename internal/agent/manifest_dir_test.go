package agent

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

type stubManifestFetcher struct {
	data      []byte
	err       error
	failAfter int
	gotTask   string
	gotUpload string
}

func (f *stubManifestFetcher) FetchManifest(_ context.Context, taskID, uploadID string, w io.Writer) (int64, error) {
	f.gotTask, f.gotUpload = taskID, uploadID
	data := f.data
	if f.failAfter > 0 && f.failAfter < len(data) {
		data = data[:f.failAfter]
	}
	n, err := w.Write(data)
	if err != nil {
		return int64(n), err
	}
	if f.err != nil {
		return int64(n), f.err
	}
	return int64(n), nil
}

func newManifestDirExecutor(t *testing.T, workDir, manifestDir string) *Executor {
	t.Helper()
	exec, err := NewExecutor(context.Background(), openExecutorState(t), &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "epoch-1", RcloneInstanceID: "rclone-1",
		WorkerDir: workDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	return exec
}

func TestSplitManifestUploadUsesManifestDir(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	manifestDir := t.TempDir()
	exec := newManifestDirExecutor(t, workDir, manifestDir)

	manifest := "a.txt\nb.txt\nsub/\nsub/c.txt\n"
	fetcher := &stubManifestFetcher{data: []byte(manifest)}
	exec.SetManifestFetcher(fetcher)

	result, err := exec.splitManifest(ctx, &agentv1.SplitManifest{
		TaskId: "task-upload", ManifestVersion: "v1", ListType: "file_list",
		UploadId: "upload-1", UploadSize: uint64(len(manifest)), EntriesPerShard: 2, ManifestDir: manifestDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if fetcher.gotTask != "task-upload" || fetcher.gotUpload != "upload-1" {
		t.Fatalf("fetched task/upload = %q/%q", fetcher.gotTask, fetcher.gotUpload)
	}
	split, ok := result.(*agentv1.ManifestSplitResult)
	if !ok {
		t.Fatalf("result type %T", result)
	}
	if split.TotalLines != 3 {
		t.Fatalf("total lines = %d, want 3 (directory entry dropped)", split.TotalLines)
	}
	if len(split.Shards) == 0 {
		t.Fatal("no shards written")
	}
	versionDir := filepath.Join(manifestDir, "sync-tasks", "task-upload", "manifests", "v1")
	for _, shard := range split.Shards {
		if !strings.HasPrefix(shard.Path, versionDir+string(os.PathSeparator)) {
			t.Fatalf("shard %s is outside the manifest dir %s", shard.Path, versionDir)
		}
	}
	if _, err := os.Stat(filepath.Join(versionDir, "selection.txt")); err != nil {
		t.Fatalf("selection.txt not written under manifest_dir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(workDir, "sync-tasks", "task-upload")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worker_dir must not hold the upload split: %v", err)
	}
}

func TestSplitManifestUploadFallsBackToWorkerDir(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	exec := newManifestDirExecutor(t, workDir, "")
	manifest := "a.txt\n"
	exec.SetManifestFetcher(&stubManifestFetcher{data: []byte(manifest)})

	if _, err := exec.splitManifest(ctx, &agentv1.SplitManifest{
		TaskId: "task-fallback", ManifestVersion: "v1", ListType: "file_list",
		UploadId: "upload-1", UploadSize: uint64(len(manifest)),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(workDir, "sync-tasks", "task-fallback", "manifests", "v1", "selection.txt")); err != nil {
		t.Fatalf("selection.txt not written under worker_dir: %v", err)
	}
}

func TestSplitManifestUploadRejectsShortBody(t *testing.T) {
	ctx := context.Background()
	manifestDir := t.TempDir()
	exec := newManifestDirExecutor(t, t.TempDir(), manifestDir)
	exec.SetManifestFetcher(&stubManifestFetcher{data: []byte("a.txt\nb.txt\n")})

	_, err := exec.splitManifest(ctx, &agentv1.SplitManifest{
		TaskId: "task-short", ManifestVersion: "v1", ListType: "file_list",
		UploadId: "upload-1", UploadSize: 4096, ManifestDir: manifestDir,
	})
	if err == nil || !strings.Contains(err.Error(), "expected 4096") {
		t.Fatalf("err = %v, want a byte-count mismatch", err)
	}
	versionDir := filepath.Join(manifestDir, "sync-tasks", "task-short", "manifests", "v1")
	if _, statErr := os.Stat(filepath.Join(versionDir, "selection.txt")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("partial upload must be removed, stat err = %v", statErr)
	}
}

func TestSplitManifestUploadRequiresFetcher(t *testing.T) {
	exec := newManifestDirExecutor(t, t.TempDir(), t.TempDir())
	_, err := exec.splitManifest(context.Background(), &agentv1.SplitManifest{
		TaskId: "task-no-fetch", ManifestVersion: "v1", ListType: "file_list",
		UploadId: "upload-1",
	})
	if err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Fatalf("err = %v, want a disconnected fetcher error", err)
	}
}

func TestScanAndDeleteManifestDirs(t *testing.T) {
	manifestDir := t.TempDir()
	exec := newManifestDirExecutor(t, t.TempDir(), manifestDir)
	for _, dir := range []string{
		filepath.Join(manifestDir, "sync-tasks", "task-a", "manifests", "v1"),
		filepath.Join(manifestDir, "sync-tasks", "task-a", "manifests", "v2"),
		filepath.Join(manifestDir, "sync-tasks", "task-b", "manifests", "v1"),
	} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}

	first, err := exec.scanManifestDirs(&agentv1.ScanManifestDirs{Root: manifestDir, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	page := first.(*agentv1.ScanManifestDirsResult)
	if page.GetNextAfter() != "task-a" {
		t.Fatalf("next_after = %q, want task-a", page.GetNextAfter())
	}
	if len(page.GetEntries()) != 2 {
		t.Fatalf("first page entries = %d, want task-a's two versions", len(page.GetEntries()))
	}

	second, err := exec.scanManifestDirs(&agentv1.ScanManifestDirs{Root: manifestDir, After: page.GetNextAfter(), Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	page = second.(*agentv1.ScanManifestDirsResult)
	if page.GetNextAfter() != "" || len(page.GetEntries()) != 1 || page.GetEntries()[0].GetTaskId() != "task-b" {
		t.Fatalf("second page = %+v", page)
	}

	if _, err := exec.deleteManifestDir(&agentv1.DeleteManifestDir{Root: manifestDir, TaskId: "../escape", Version: "v1"}); err == nil {
		t.Fatal("delete must reject a path outside the manifest root")
	}
	if _, err := exec.deleteManifestDir(&agentv1.DeleteManifestDir{Root: manifestDir, TaskId: "task-a", Version: "v1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(manifestDir, "sync-tasks", "task-a", "manifests", "v1")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("v1 still exists: %v", err)
	}
	if _, err := os.Stat(filepath.Join(manifestDir, "sync-tasks", "task-a", "manifests", "v2")); err != nil {
		t.Fatalf("v2 must remain: %v", err)
	}
	if _, err := exec.deleteManifestDir(&agentv1.DeleteManifestDir{Root: manifestDir, TaskId: "task-b", Version: "v1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(manifestDir, "sync-tasks", "task-b", "manifests")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty manifests directory must be pruned after its last version is deleted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(manifestDir, "sync-tasks", "task-b")); err != nil {
		t.Fatalf("task directory is kept to avoid racing a concurrent re-upload: %v", err)
	}
}

func TestSplitManifestUploadFailsWhenManifestRootMissing(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "not-mounted")
	exec := newManifestDirExecutor(t, t.TempDir(), t.TempDir())
	manifest := "a.txt\n"
	exec.SetManifestFetcher(&stubManifestFetcher{data: []byte(manifest)})

	_, err := exec.splitManifest(ctx, &agentv1.SplitManifest{
		TaskId: "task-missing-root", ManifestVersion: "v1", ListType: "file_list",
		UploadId: "upload-1", UploadSize: uint64(len(manifest)), ManifestDir: root,
	})
	if err == nil || !strings.Contains(err.Error(), "is not accessible on this Worker") {
		t.Fatalf("err = %v, want a missing-mount error", err)
	}
	if _, statErr := os.Stat(root); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("Agent must not create the configured manifest root: %v", statErr)
	}
}

func TestInsightTaskWorkDirUsesManifestRoot(t *testing.T) {
	workDir := t.TempDir()
	manifestDir := t.TempDir()
	exec := newManifestDirExecutor(t, workDir, manifestDir)

	dir, err := exec.insightTaskWorkDir(manifestDir, "job-1", "source")
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(manifestDir, "insight-tasks", "job-1", "source")
	if dir != want {
		t.Fatalf("work dir = %q, want %q", dir, want)
	}

	// An empty root keeps the artifact below worker_dir.
	dir, err = exec.insightTaskWorkDir("", "job-1", "source")
	if err != nil {
		t.Fatal(err)
	}
	want = filepath.Join(workDir, "insight-tasks", "job-1", "source")
	if dir != want {
		t.Fatalf("fallback work dir = %q, want %q", dir, want)
	}
}

func TestScanAndDeleteInsightTaskDirs(t *testing.T) {
	manifestDir := t.TempDir()
	exec := newManifestDirExecutor(t, t.TempDir(), manifestDir)
	for _, dir := range []string{
		filepath.Join(manifestDir, "insight-tasks", "job-a", "source"),
		filepath.Join(manifestDir, "insight-tasks", "job-b", "processor"),
	} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	// Only directories are jobs; a stray file must not show up as one.
	if err := os.WriteFile(filepath.Join(manifestDir, "insight-tasks", "stray.txt"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}

	first, err := exec.scanInsightTaskDirs(&agentv1.ScanInsightTaskDirs{Root: manifestDir, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	page := first.(*agentv1.ScanInsightTaskDirsResult)
	if page.GetNextAfter() != "job-a" || len(page.GetEntries()) != 1 || page.GetEntries()[0].GetJobId() != "job-a" {
		t.Fatalf("first page = %+v", page)
	}
	if want := filepath.Join(manifestDir, "insight-tasks", "job-a"); page.GetEntries()[0].GetPath() != want {
		t.Fatalf("path = %q, want %q", page.GetEntries()[0].GetPath(), want)
	}

	second, err := exec.scanInsightTaskDirs(&agentv1.ScanInsightTaskDirs{Root: manifestDir, After: page.GetNextAfter(), Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	page = second.(*agentv1.ScanInsightTaskDirsResult)
	if page.GetNextAfter() != "" || len(page.GetEntries()) != 1 || page.GetEntries()[0].GetJobId() != "job-b" {
		t.Fatalf("second page = %+v", page)
	}

	// A root without insight-tasks is an empty sweep, not an error: regions
	// that have not run an export/diff yet must not fail the round.
	empty, err := exec.scanInsightTaskDirs(&agentv1.ScanInsightTaskDirs{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if got := empty.(*agentv1.ScanInsightTaskDirsResult); len(got.GetEntries()) != 0 || got.GetNextAfter() != "" {
		t.Fatalf("empty root = %+v", got)
	}

	if _, err := exec.deleteInsightTaskDir(&agentv1.DeleteInsightTaskDir{Root: manifestDir, JobId: "../escape"}); err == nil {
		t.Fatal("delete must reject a job ID that escapes the insight-tasks directory")
	}
	if _, err := exec.deleteInsightTaskDir(&agentv1.DeleteInsightTaskDir{Root: manifestDir, JobId: "job-a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(manifestDir, "insight-tasks", "job-a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("job-a still exists: %v", err)
	}
	if _, err := os.Stat(filepath.Join(manifestDir, "insight-tasks", "job-b")); err != nil {
		t.Fatalf("job-b must remain: %v", err)
	}
}
