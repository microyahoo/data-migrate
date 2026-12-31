package api

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// A StartCopy command carries its paths inline. Every entry costs its length
// plus a tag and a length prefix, so a count-only bound is not a size bound: a
// production Worker hit this with 400,000 paths of about 12 bytes, which is
// ~6,000,000 bytes on the wire against the Server's 4 MiB send limit. The
// Server answered ResourceExhausted, the session dropped, and every reconnect
// redelivered the same oversized command.
func TestBatchPathsStaysUnderByteBudget(t *testing.T) {
	// ~12 bytes per path, the size that produced the incident.
	const n = 400_000
	paths := make([]string, n)
	for i := range paths {
		paths[i] = fmt.Sprintf("a/%06d.mp4", i)
	}

	batches := batchPaths(paths, defaultFilesPerShard, inlineBatchBytes())

	if len(batches) < 2 {
		t.Fatalf("batches = %d, want more than one: a %d-byte batch cannot fit the budget",
			len(batches), len(paths)*12)
	}
	var total int
	for i, batch := range batches {
		total += len(batch)
		if size := inlinePathsSize(batch); size > inlineBatchBytes() {
			t.Fatalf("batch %d encodes to %d bytes, over the %d budget", i, size, inlineBatchBytes())
		}
		if len(batch) == 0 {
			t.Fatalf("batch %d is empty", i)
		}
	}
	if total != n {
		t.Fatalf("batches cover %d paths, want %d", total, n)
	}
}

// The count bound still applies: short names must not collapse into one giant
// batch just because they are small.
func TestBatchPathsRespectsCountBound(t *testing.T) {
	paths := make([]string, 25)
	for i := range paths {
		paths[i] = "a"
	}
	batches := batchPaths(paths, 10, inlineBatchBytes())
	if len(batches) != 3 {
		t.Fatalf("batches = %d, want 3 (10+10+5)", len(batches))
	}
	if len(batches[0]) != 10 || len(batches[2]) != 5 {
		t.Fatalf("batch sizes = %d,%d,%d, want 10,10,5",
			len(batches[0]), len(batches[1]), len(batches[2]))
	}
}

// A single path larger than the whole budget still has to go somewhere: it
// becomes its own batch rather than being dropped or looping forever.
func TestBatchPathsEmitsOversizedSinglePath(t *testing.T) {
	huge := strings.Repeat("x", inlineBatchBytes()+1)
	batches := batchPaths([]string{huge, "small.txt"}, maxInlineFilterPathLines, inlineBatchBytes())
	if len(batches) != 2 {
		t.Fatalf("batches = %d, want 2", len(batches))
	}
	if len(batches[0]) != 1 || batches[0][0] != huge {
		t.Fatalf("first batch = %d entries, want the oversized path alone", len(batches[0]))
	}
}

func TestBatchPathsEmptyInput(t *testing.T) {
	if batches := batchPaths(nil, 10, inlineBatchBytes()); len(batches) != 0 {
		t.Fatalf("batches = %d, want 0", len(batches))
	}
}

// The incident shape end to end: a 400,000-path file_list task must not become
// a single shard whose StartCopy command cannot be sent. Count-only batching
// produced exactly one shard here.
func TestDoScanFileListSplitsByEncodedSize(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-oversized-paths", Owner: "o", Status: model.TaskStatusRunning,
		FilterType: model.FilterFileList,
	}
	paths := make([]string, 400_000)
	for i := range paths {
		paths[i] = fmt.Sprintf("a/%06d.mp4", i)
	}
	task.FilterPaths = paths
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	summary, err := srv.doScanFileList(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}
	if summary.New < 2 {
		t.Fatalf("summary.New = %d, want more than one shard", summary.New)
	}
	shards := st.ListShardsByTask(task.ID)
	var covered int
	for _, sh := range shards {
		covered += len(sh.Paths)
		if size := inlinePathsSize(sh.Paths); size > inlineBatchBytes() {
			t.Fatalf("shard %s carries %d bytes, over the %d budget", sh.ID, size, inlineBatchBytes())
		}
	}
	if covered != len(paths) {
		t.Fatalf("shards cover %d paths, want %d", covered, len(paths))
	}
}

// Directories are inlined into StartCopy too, so a large explicit DirsPerShard
// must still be bounded by encoded size rather than count alone.
func TestDoScanDirListSplitsDirectoriesByEncodedSize(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-oversized-dirs", Owner: "o", Status: model.TaskStatusRunning,
		FilterType: model.FilterDirList, DirsPerShard: 1_000_000,
	}
	dirs := make([]string, 30_000)
	for i := range dirs {
		dirs[i] = fmt.Sprintf("directory-%06d-%s", i, strings.Repeat("d", 80))
	}
	task.FilterPaths = dirs
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	summary, err := srv.doScanDirList(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}
	if summary.New < 2 {
		t.Fatalf("summary.New = %d, want more than one shard", summary.New)
	}
	shards := st.ListShardsByTask(task.ID)
	var covered int
	for _, sh := range shards {
		covered += len(sh.Dirs)
		if size := inlinePathsSize(sh.Dirs); size > inlineBatchBytes() {
			t.Fatalf("shard %s carries %d directory bytes, over the %d budget", sh.ID, size, inlineBatchBytes())
		}
	}
	if covered != len(dirs) {
		t.Fatalf("shards cover %d directories, want %d", covered, len(dirs))
	}
}
