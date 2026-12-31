package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func writeTestFile(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, make([]byte, size), 0o640); err != nil {
		t.Fatal(err)
	}
}

func trimmedRoot(dir string) string {
	return strings.TrimPrefix(filepath.ToSlash(dir), "/")
}

func TestScanManifestSampleMatchesSplitFilter(t *testing.T) {
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "a.bin"), 100)
	writeTestFile(t, filepath.Join(dir, "sub", "b.bin"), 50)
	manifest := filepath.Join(dir, "manifest.txt")
	lines := strings.Join([]string{
		"",
		"# comment",
		filepath.Join(dir, "a.bin"),
		filepath.Join(dir, "sub", "b.bin"),
		"/outside/ignored.bin",
		filepath.Join(dir, "missing.bin"),
	}, "\n")
	if err := os.WriteFile(manifest, []byte(lines), 0o640); err != nil {
		t.Fatal(err)
	}

	sample, err := scanManifestSample(context.Background(), manifest, trimmedRoot(dir), "file_list", 10, 7)
	if err != nil {
		t.Fatal(err)
	}
	if sample.TotalEntries != 3 {
		t.Fatalf("total entries = %d, want 3 (blank, comment and out-of-root lines excluded)", sample.TotalEntries)
	}
	if len(sample.Items) != 3 {
		t.Fatalf("sample = %d entries, want 3", len(sample.Items))
	}

	sizes, err := (&Executor{}).measureSmartShardSample(context.Background(), "task-1", dir, sample.Items)
	if err != nil {
		t.Fatal(err)
	}
	if sizes.Entries != 3 || sizes.Readable != 2 || sizes.Bytes != 150 {
		t.Fatalf("sizes = entries %d readable %d bytes %d, want 3/2/150",
			sizes.Entries, sizes.Readable, sizes.Bytes)
	}
	if !sizes.DirsKnown || sizes.Dirs != 0 {
		t.Fatalf("dirs = %d known=%v, want 0/true", sizes.Dirs, sizes.DirsKnown)
	}
}

func TestTallyRemoteSampleIgnoresExtraAndDuplicateLines(t *testing.T) {
	entries := []string{"/a.bin", "b.bin", "dir", "a.bin"}
	observed := []sizedPath{
		{path: "a.bin", size: 10},
		{path: "dir/child.bin", size: 999}, // recursed into a directory entry
		{path: "/b.bin", size: 20},
		{path: "b.bin", size: 20}, // duplicate line
		{path: "unknown.bin", size: 5},
	}
	readable, bytes, values := tallyRemoteSample(entries, observed)
	if readable != 2 || bytes != 30 {
		t.Fatalf("tally = readable %d bytes %d, want 2/30", readable, bytes)
	}
	if len(values) != len(entries) {
		t.Fatalf("values length = %d, want %d", len(values), len(entries))
	}
	if values[0] != 10 || values[1] != 20 || values[2] != 0 || values[3] != 0 {
		t.Fatalf("values = %v, want [10 20 0 0]", values)
	}
	if readable > int64(len(entries)) {
		t.Fatalf("readable %d exceeds sample entries %d", readable, len(entries))
	}
}

func TestMeasureSmartShardSampleCountsDirs(t *testing.T) {
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "a.bin"), 10)
	if err := os.MkdirAll(filepath.Join(dir, "child"), 0o750); err != nil {
		t.Fatal(err)
	}
	sizes, err := (&Executor{}).measureSmartShardSample(context.Background(), "task-1", dir,
		[]string{"a.bin", "child", "missing.bin"})
	if err != nil {
		t.Fatal(err)
	}
	if sizes.Entries != 3 || sizes.Readable != 1 || sizes.Bytes != 10 || sizes.Dirs != 1 {
		t.Fatalf("sizes = %+v, want entries 3 readable 1 bytes 10 dirs 1", sizes)
	}
}

func TestPlanManifestSplitLocal(t *testing.T) {
	dir := t.TempDir()
	var lines []string
	for i := 0; i < 100; i++ {
		name := fmt.Sprintf("f%03d.bin", i)
		writeTestFile(t, filepath.Join(dir, name), 100)
		lines = append(lines, filepath.Join(dir, name))
	}
	manifest := filepath.Join(dir, "manifest.txt")
	if err := os.WriteFile(manifest, []byte(strings.Join(lines, "\n")), 0o640); err != nil {
		t.Fatal(err)
	}

	e := &Executor{cfg: ExecutorConfig{}}
	plan, reason := e.planManifestSplit(context.Background(), &agentv1.SplitManifest{
		TaskId:              "task-plan",
		SourceRoot:          trimmedRoot(dir),
		SourceFs:            dir,
		TargetBytesPerShard: 1000,
		MaxShards:           100,
		SampleSize:          200,
		MinFiles:            2,
		SampleSeed:          11,
		MeasureTimeoutMs:    60000,
	}, manifest, dir)
	if reason != "" {
		t.Fatalf("plan not produced: %s", reason)
	}
	// 100 files x 100 bytes, target 1000 bytes -> 10 entries per shard.
	if plan.entriesPerShard != 10 || plan.shardCount != 10 {
		t.Fatalf("plan = %d/%d, want 10/10", plan.entriesPerShard, plan.shardCount)
	}
	if plan.totalEntries != 100 || plan.stats.Readable != 100 {
		t.Fatalf("plan stats = total %d readable %d, want 100/100", plan.totalEntries, plan.stats.Readable)
	}
}

func TestPlanManifestSplitFallsBackBelowOneShard(t *testing.T) {
	dir := t.TempDir()
	var lines []string
	for i := 0; i < 4; i++ {
		name := fmt.Sprintf("f%d.bin", i)
		writeTestFile(t, filepath.Join(dir, name), 10)
		lines = append(lines, filepath.Join(dir, name))
	}
	manifest := filepath.Join(dir, "manifest.txt")
	if err := os.WriteFile(manifest, []byte(strings.Join(lines, "\n")), 0o640); err != nil {
		t.Fatal(err)
	}
	e := &Executor{cfg: ExecutorConfig{}}
	plan, reason := e.planManifestSplit(context.Background(), &agentv1.SplitManifest{
		TaskId:              "task-small",
		SourceRoot:          trimmedRoot(dir),
		SourceFs:            dir,
		TargetBytesPerShard: 1 << 40,
		MaxShards:           2000,
		SampleSize:          100,
		MinFiles:            2,
		MeasureTimeoutMs:    60000,
	}, manifest, dir)
	if reason != "skipped_single_shard" {
		t.Fatalf("reason = %q, want skipped_single_shard", reason)
	}
	if plan.totalEntries != 4 || plan.stats.Entries != 4 {
		t.Fatalf("skipped plan stats = total %d sample %d, want 4/4 (the log must not report zeros)",
			plan.totalEntries, plan.stats.Entries)
	}
}

// A scan failure must carry the underlying error, not just the enum, so the
// Server log can show why the plan was skipped.
func TestPlanManifestSplitReportsScanError(t *testing.T) {
	e := &Executor{cfg: ExecutorConfig{}}
	plan, reason := e.planManifestSplit(context.Background(), &agentv1.SplitManifest{
		TaskId:              "task-scan-error",
		SourceFs:            t.TempDir(),
		TargetBytesPerShard: 400 << 30,
		MaxShards:           2000,
		SampleSize:          10,
		MinFiles:            2,
	}, filepath.Join(t.TempDir(), "missing.txt"), "")
	if reason != "failed_measure" {
		t.Fatalf("reason = %q, want failed_measure", reason)
	}
	if plan.skipError == "" {
		t.Fatal("skipError is empty; the scanner failure would be lost")
	}
}

// Reading the materialized list scales with the manifest and must not be
// bounded by the backend-stat timeout. A FIFO delays the read past the
// timeout; the plan must still be produced.
func TestPlanManifestSplitReadsListOutsideMeasureTimeout(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "huge.bin")
	f, err := os.Create(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(1 << 30); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(dir, "manifest.fifo")
	if err := syscall.Mkfifo(manifest, 0o600); err != nil {
		t.Skipf("mkfifo unavailable: %v", err)
	}
	go func() {
		w, err := os.OpenFile(manifest, os.O_WRONLY, 0)
		if err != nil {
			return
		}
		// Hold the reader well past the 50ms stat timeout, then deliver lines.
		time.Sleep(200 * time.Millisecond)
		for i := 0; i < 1000; i++ {
			_, _ = w.WriteString("huge.bin\n")
		}
		_ = w.Close()
	}()

	e := &Executor{cfg: ExecutorConfig{}}
	plan, reason := e.planManifestSplit(context.Background(), &agentv1.SplitManifest{
		TaskId:              "task-slow-read",
		SourceRoot:          "",
		SourceFs:            dir,
		TargetBytesPerShard: 400 << 30,
		MaxShards:           2000,
		SampleSize:          10,
		MinFiles:            2,
		SampleSeed:          1,
		MeasureTimeoutMs:    50,
	}, manifest, dir)
	if reason != "" {
		t.Fatalf("plan skipped with %q; reading the list must not use MeasureTimeout", reason)
	}
	// 1000 x 1 GiB: 400 files/shard, 3 shards.
	if plan.entriesPerShard != 400 || plan.shardCount != 3 {
		t.Fatalf("plan = %d/%d, want 400/3", plan.entriesPerShard, plan.shardCount)
	}
	if plan.totalEntries != 1000 {
		t.Fatalf("total entries = %d, want 1000", plan.totalEntries)
	}
}

func TestMeasureSourceSizeStatMode(t *testing.T) {
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "a.bin"), 100)
	writeTestFile(t, filepath.Join(dir, "b.bin"), 250)
	sizes, err := (&Executor{}).measureSourceSize(context.Background(), &agentv1.MeasureSourceSize{
		Fs:             dir,
		ListType:       "file_list",
		TaskId:         "task-stat",
		SelectionPaths: []string{"a.bin", "missing.bin", "b.bin"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if sizes.GetSourceFileCount() != 2 || sizes.GetSourceTotalBytes() != 350 {
		t.Fatalf("stat = files %d bytes %d, want 2/350", sizes.GetSourceFileCount(), sizes.GetSourceTotalBytes())
	}
	if sizes.GetTotalEntries() != 3 || sizes.GetSampledEntries() != 3 || sizes.GetReadableEntries() != 2 {
		t.Fatalf("entry counts = %d/%d/%d, want 3/3/2",
			sizes.GetTotalEntries(), sizes.GetSampledEntries(), sizes.GetReadableEntries())
	}
	if !sizes.GetDirsKnown() || !sizes.GetUsedLocalManifest() {
		t.Fatalf("flags = dirs_known %v local %v, want true/true", sizes.GetDirsKnown(), sizes.GetUsedLocalManifest())
	}
}

func TestSampleManifestOnlyMaterializesOnce(t *testing.T) {
	dir := t.TempDir()
	workerDir := t.TempDir()
	var lines []string
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("f%d.bin", i)
		writeTestFile(t, filepath.Join(dir, name), 10)
		lines = append(lines, filepath.Join(dir, name))
	}
	manifestName := "manifest.txt"
	if err := os.WriteFile(filepath.Join(dir, manifestName), []byte(strings.Join(lines, "\n")), 0o640); err != nil {
		t.Fatal(err)
	}

	e := &Executor{cfg: ExecutorConfig{WorkerDir: workerDir}}
	result, err := e.measureSourceSize(context.Background(), &agentv1.MeasureSourceSize{
		ManifestFs:      dir,
		ManifestPath:    manifestName,
		ManifestVersion: "v1",
		SourceRoot:      trimmedRoot(dir),
		ListType:        "file_list",
		TaskId:          "task-sample",
		SampleOnly:      true,
		SampleSize:      10,
		SampleSeed:      3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.GetTotalEntries() != 5 || len(result.GetSampledPaths()) != 5 {
		t.Fatalf("sample = total %d paths %d, want 5/5", result.GetTotalEntries(), len(result.GetSampledPaths()))
	}
	want := filepath.Join(workerDir, "sync-tasks", "task-sample", "manifests", "v1", "selection.txt")
	if result.GetMaterializedPath() != want {
		t.Fatalf("materialized path = %q, want %q", result.GetMaterializedPath(), want)
	}
	if _, err := os.Stat(want); err != nil {
		t.Fatalf("materialized file missing: %v", err)
	}
}
