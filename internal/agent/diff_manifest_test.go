package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
)

func TestSubtractSortedFiles(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "source.txt")
	destination := filepath.Join(dir, "destination.txt")
	output := filepath.Join(dir, "diff.txt")
	if err := os.WriteFile(source, []byte("a\nb\nd\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(destination, []byte("b\nc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	differenceLines, err := subtractSortedFiles(context.Background(), source, destination, output)
	if err != nil {
		t.Fatal(err)
	}
	if differenceLines != 2 {
		t.Fatalf("difference lines = %d, want 2", differenceLines)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "a\nd\n" {
		t.Fatalf("difference = %q, want %q", data, "a\\nd\\n")
	}
}

func TestLinkProcessorRawFile(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "source.txt")
	link := filepath.Join(dir, "processor", "source.raw.txt")
	if err := os.Mkdir(filepath.Dir(link), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source, []byte("one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	kind, err := linkProcessorRawFile(source, link)
	if err != nil {
		t.Fatal(err)
	}
	if kind != "hard" && kind != "symbolic" {
		t.Fatalf("link kind = %q, want hard or symbolic", kind)
	}
	linked, err := os.Stat(link)
	if err != nil {
		t.Fatal(err)
	}
	original, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(original, linked) {
		t.Fatalf("processor link does not resolve to source raw inventory")
	}
}

func TestMaterializeInventoryLinksAbsoluteLocalInput(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "shared", "selection.txt")
	output := filepath.Join(dir, "worker", "selection.txt")
	if err := os.MkdirAll(filepath.Dir(source), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(output), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	executor := &Executor{rclone: &fakeRclone{}}
	if err := executor.materializeInventory(context.Background(), "", source, output); err != nil {
		t.Fatal(err)
	}
	sourceInfo, _ := os.Stat(source)
	outputInfo, _ := os.Stat(output)
	if !os.SameFile(sourceInfo, outputInfo) {
		t.Fatal("selection manifest was copied instead of linked")
	}
}

func TestDiffManifestStagesEmitStructuredLogs(t *testing.T) {
	logger, observed := loggingtest.New(t)
	dir := t.TempDir()
	executor := &Executor{lg: logger, ctx: context.Background(), cfg: ExecutorConfig{WorkerDir: dir}}

	inventory, err := executor.buildDiffInventoryContext(context.Background(), &agentv1.BuildDiffInventory{
		JobId: "job", Fs: dir, ListType: "all_files", ListMode: "native_local",
		StagingPath: "raw/source.txt",
	})
	if err != nil {
		t.Fatal(err)
	}
	requireLogEntry(t, observed, "diff manifest inventory start", map[string]any{
		"job_id": "job", "side": "source", "fs": dir, "list_type": "all_files", "list_mode": "native_local",
	})
	requireLogEntry(t, observed, "diff manifest raw inventory complete", map[string]any{
		"job_id": "job", "side": "source", "local": inventory.LocalPath,
	})
	requireLogEntry(t, observed, "diff manifest retaining temporary files", map[string]any{
		"job_id": "job", "work_dir": filepath.Dir(inventory.LocalPath),
	})

	// The processor stage links both inventories, sorts them and emits
	// start/dispatch/completed Info entries.
	if _, err := executor.buildDiffManifestContext(context.Background(), &agentv1.BuildDiffManifest{
		JobId: "job", Phase: agentcontract.DiffManifestPhaseSortAndCompare,
		ManifestPath: inventory.LocalPath, TargetInventoryFs: "", TargetInventoryPath: inventory.LocalPath,
	}); err != nil {
		t.Fatal(err)
	}
	requireLogEntry(t, observed, "diff manifest processor start", map[string]any{
		"job_id": "job", "phase": agentcontract.DiffManifestPhaseSortAndCompare,
	})
	requireLogEntry(t, observed, "diff manifest processor sorting complete", map[string]any{"job_id": "job"})
	requireLogEntry(t, observed, "diff manifest processor comparison complete", map[string]any{"job_id": "job"})
}

func TestCancelManifestOperationCancelsActiveAndDelayedOperations(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor, err := NewExecutor(ctx, openExecutorState(t), &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", WorkerDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	active, done := executor.startDiffManifest("list-command", "diff-1")
	executor.cancelManifestOperation("cancel-command", &agentv1.Command{
		Action: &agentv1.Command_CancelManifestOperation{CancelManifestOperation: &agentv1.CancelManifestOperation{JobId: "diff-1", Reason: "peer failed"}},
	})
	defer done()
	select {
	case <-active.Done():
	default:
		t.Fatal("active diff operation was not canceled")
	}
	delayed, delayedDone := executor.startDiffManifest("late-command", "diff-1")
	defer delayedDone()
	select {
	case <-delayed.Done():
	default:
		t.Fatal("delayed diff operation was not fenced")
	}
	old, oldDone := executor.startDiffManifest("old-list", agentcontract.ManifestOperationID("task", "v1"))
	defer oldDone()
	executor.cancelManifestOperation("cancel-old", &agentv1.Command{Action: &agentv1.Command_CancelManifestOperation{CancelManifestOperation: &agentv1.CancelManifestOperation{JobId: agentcontract.ManifestOperationID("task", "v1")}}})
	if old.Err() == nil {
		t.Fatal("old version not canceled")
	}
	retry, retryDone := executor.startDiffManifest("new-list", agentcontract.ManifestOperationID("task", "v2"))
	defer retryDone()
	if retry.Err() != nil {
		t.Fatal("old cancellation poisoned retry")
	}
}

func TestWriteLocalDirectoryInventoryUsesSourceRelativePaths(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "root")
	if err := os.MkdirAll(filepath.Join(root, "selected", "nested"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "selected", "one.txt"), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "selected", "nested", "two.txt"), []byte("2"), 0o600); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "inventory.txt")
	selection := filepath.Join(dir, "selection.txt")
	if err := os.WriteFile(selection, []byte("selected\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := writeLocalDirectoryInventory(context.Background(), root, selection, output, 2); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Fields(string(data))
	seen := map[string]bool{}
	for _, item := range got {
		seen[item] = true
	}
	if len(got) != 2 || !seen["selected/one.txt"] || !seen["selected/nested/two.txt"] {
		t.Fatalf("inventory = %q", data)
	}
}

func TestWriteLocalFileInventoryRejectsDirectoryInSourceFileList(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "root")
	if err := os.MkdirAll(filepath.Join(root, "directory"), 0o750); err != nil {
		t.Fatal(err)
	}
	selection := filepath.Join(dir, "selection.txt")
	if err := os.WriteFile(selection, []byte("directory\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := (&Executor{}).writeLocalFileInventory(root, selection, filepath.Join(dir, "inventory.txt"), true)
	if err == nil || !strings.Contains(err.Error(), "directory") || !strings.Contains(err.Error(), "regular file") {
		t.Fatalf("error = %v, want directory validation error", err)
	}
}

func TestWriteLocalFileInventoryAllowsMissingTargetFile(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "root")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}
	selection := filepath.Join(dir, "selection.txt")
	if err := os.WriteFile(selection, []byte("missing.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	lines, err := (&Executor{}).writeLocalFileInventory(root, selection, filepath.Join(dir, "inventory.txt"), false)
	if err != nil {
		t.Fatal(err)
	}
	if lines != 0 {
		t.Fatalf("lines = %d, want 0", lines)
	}
}

func TestWriteLocalAllFilesInventory(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "root")
	if err := os.MkdirAll(filepath.Join(root, "nested"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "top.txt"), []byte("top"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "nested", "child.txt"), []byte("child"), 0o600); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "inventory.txt")
	lines, err := writeLocalAllFilesInventory(context.Background(), root, output, 2)
	if err != nil {
		t.Fatal(err)
	}
	if lines != 2 {
		t.Fatalf("lines = %d, want 2", lines)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	items := strings.Fields(string(data))
	seen := map[string]bool{}
	for _, item := range items {
		seen[item] = true
	}
	if !seen["top.txt"] || !seen["nested/child.txt"] {
		t.Fatalf("inventory = %q", data)
	}
}

func TestNormalizeSelectionRejectsParentTraversal(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "input.txt")
	if err := os.WriteFile(input, []byte("ok.txt\n../escape\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := normalizeSelection(input, filepath.Join(dir, "output.txt"), false); err == nil {
		t.Fatal("parent traversal was accepted")
	}
}

func TestRemotePathPreservesAbsolutePathForNamedRemote(t *testing.T) {
	if got, want := remotePath("sftp-data:", "/mnt/sharedfs/selection.txt"), "sftp-data:/mnt/sharedfs/selection.txt"; got != want {
		t.Fatalf("remotePath = %q, want %q", got, want)
	}
}

func TestDiffInventorySideUsesDistinctSourceAndDestinationDirectories(t *testing.T) {
	for stagingPath, want := range map[string]string{
		"raw/source.txt":      "source",
		"raw/destination.txt": "destination",
	} {
		if got := diffInventorySide(&agentv1.BuildDiffInventory{StagingPath: stagingPath}); got != want {
			t.Fatalf("staging path %q side = %q, want %q", stagingPath, got, want)
		}
	}
}

// The inventory must contain regular files only.
//
// "not a directory" also admits sockets, FIFOs and device nodes, and they used to
// be written out. Two things broke because of it:
//
//   - source_lines counted entries the attribute pass then dropped as
//     non-regular, so a 7891-entry listing produced 7889 rows with no
//     explanation;
//   - feeding that same inventory back as a file_list failed the whole task,
//     because file_list rejects a non-regular entry as an input error. The
//     system's own output was not a valid input to it.
func TestWriteLocalAllFilesInventorySkipsNonRegularFiles(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "root")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "keep.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A FIFO stands in for the case that actually showed up in production under
	// /var (lib/gssproxy/default.sock): a non-regular entry that "not a
	// directory" happily admits. A unix socket would be more literal but its
	// path is capped at ~104 bytes, which t.TempDir() on macOS exceeds.
	fifoPath := filepath.Join(root, "service.fifo")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Skipf("mkfifo unavailable on this platform: %v", err)
	}

	output := filepath.Join(dir, "inventory.txt")
	lines, err := writeLocalAllFilesInventory(context.Background(), root, output, 2)
	if err != nil {
		t.Fatal(err)
	}
	if lines != 1 {
		t.Fatalf("lines = %d, want 1 (only the regular file)", lines)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "service.fifo") {
		t.Fatalf("inventory contains a non-regular entry:\n%s", data)
	}
	if !strings.Contains(string(data), "keep.txt") {
		t.Fatalf("inventory lost the regular file:\n%s", data)
	}
}

// A directory listed twice must be walked once. Otherwise every file under it
// appears twice in the inventory, which reaches the copy list and the shards.
func TestDropCoveredSeedsDeduplicates(t *testing.T) {
	got := dropCoveredSeeds([]directorySeed{
		{rel: "a", candidate: "a"},
		{rel: "a", candidate: "./a"},
		{rel: "a/b", candidate: "a/b"},
		{rel: "c", candidate: "c"},
	})
	if len(got) != 2 {
		t.Fatalf("kept %d seeds (%v), want the root-level 'a' and 'c'", len(got), got)
	}
	if got[0].rel != "a" || got[1].rel != "c" {
		t.Fatalf("kept = %v, want a and c", got)
	}
}
