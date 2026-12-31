package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"github.com/microyahoo/dataflux/internal/faultinject"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
)

type fakeRclone struct {
	mu               sync.Mutex
	starts           int
	group            string
	copyConfig       rcloneclient.JobConfig
	finished         bool
	success          bool
	stopped          bool
	stopErr          error
	statusErr        error
	statusCalls      int
	groupErr         error
	sizeOutput       []byte
	listItems        []rcloneclient.ListItem
	listCalls        int
	topDirs          []string
	topFiles         []string
	topLevelDeadline time.Time
	created          []string
	deleted          []string
	readData         []byte
	catCalls         int
	manifestWrites   map[string]string
	copyFiles        []string
	transferred      []string
	deletedStats     []string
	fsInfoErr        error
	fsInfoCalls      int
	fsInfoFS         string
	filesFromPath    string
	filesFromContent string
	asyncMoveErr     error
}

func (f *fakeRclone) FsInfo(_ context.Context, fs string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fsInfoCalls++
	f.fsInfoFS = fs
	return f.fsInfoErr
}

func (f *fakeRclone) CatStream(ctx context.Context, fsPath string) (io.ReadCloser, error) {
	f.mu.Lock()
	f.catCalls++
	f.mu.Unlock()
	return f.CatStreamOffset(ctx, fsPath, 0, 0)
}

func (f *fakeRclone) PutContent(_ context.Context, _ string, remotePath, content string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.manifestWrites == nil {
		f.manifestWrites = make(map[string]string)
	}
	f.manifestWrites[remotePath] = content
	return nil
}

func (f *fakeRclone) CatStreamOffset(_ context.Context, _ string, offset, count int64) (io.ReadCloser, error) {
	if offset < 0 || offset > int64(len(f.readData)) {
		return nil, errors.New("invalid offset")
	}
	end := int64(len(f.readData))
	if count > 0 && offset+count < end {
		end = offset + count
	}
	return io.NopCloser(bytes.NewReader(f.readData[offset:end])), nil
}

func (f *fakeRclone) AsyncCopy(_ context.Context, _, _, _, group string, cfg rcloneclient.JobConfig) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts++
	f.group = group
	f.copyConfig = cfg
	f.captureFilesFrom(cfg)
	return 42, nil
}

func (f *fakeRclone) AsyncMove(_ context.Context, _, _, _, group string, cfg rcloneclient.JobConfig) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts++
	f.group = group
	f.copyConfig = cfg
	f.captureFilesFrom(cfg)
	return 42, f.asyncMoveErr
}

// captureFilesFrom snapshots the spill file's content at the moment rclone
// starts. Real rclone reads the whole files-from list while building the job's
// filter, before the async jobid is returned.
func (f *fakeRclone) captureFilesFrom(cfg rcloneclient.JobConfig) {
	if cfg.FilesFromRaw == "" {
		return
	}
	f.filesFromPath = cfg.FilesFromRaw
	if data, err := os.ReadFile(cfg.FilesFromRaw); err == nil {
		f.filesFromContent = string(data)
	}
}

func TestExecutorForwardsCompleteStartCopyConfiguration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	noUpdateModtime := false
	command := startCommand()
	command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
		SourceFs: "source:", DestinationFs: "destination:", Paths: []string{"a.txt"}, Directories: []string{"dir"},
		BandwidthLimit: "10M", Transfers: 8, Checkers: 16, MinAge: "30d", Update: true,
		IgnoreExisting: true, Checksum: true, IgnoreTimes: true, MultiThreadCutoff: "256M",
		MultiThreadStreams: 4, NoUpdateModtime: &noUpdateModtime, Metadata: true, Links: true,
	}}
	if _, err := executor.HandleCommand(ctx, "command-config", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	rclone.mu.Lock()
	cfg := rclone.copyConfig
	rclone.mu.Unlock()
	if cfg.BWLimit != "10M" || cfg.Transfers != 8 || cfg.Checkers != 16 || cfg.MinAge != "30d" ||
		!cfg.Update || !cfg.IgnoreExisting || !cfg.CheckSum || !cfg.IgnoreTimes ||
		cfg.MultiThreadCutoff != "256M" || cfg.MultiThreadStreams != 4 ||
		cfg.NoUpdateModTime == nil || *cfg.NoUpdateModTime || !cfg.Metadata || !cfg.Links ||
		len(cfg.Files) != 1 || len(cfg.Dirs) != 1 {
		t.Fatalf("forwarded copy config = %+v", cfg)
	}
}

// TestExecutorSpillsKnownFilePathsToFilesFromRaw proves that a large inline
// list of confirmed files never becomes one IncludeRule per path. rclone
// matches every source entry against every include rule, so an 80k-path shard
// over a 500k-entry root is hours of CPU; --files-from-raw is a hash lookup.
func TestExecutorSpillsKnownFilePathsToFilesFromRaw(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		WorkerDir: t.TempDir(), PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, 1500)
	for i := range paths {
		paths[i] = fmt.Sprintf("file_%05d", i)
	}
	command := startCommand()
	command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
		SourceFs: "source:/root", DestinationFs: "destination:/out", Paths: paths, KnownFiles: true,
	}}
	if _, err := executor.HandleCommand(ctx, "command-spill", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "command-spill")

	rclone.mu.Lock()
	cfg, spillPath, spillContent := rclone.copyConfig, rclone.filesFromPath, rclone.filesFromContent
	rclone.mu.Unlock()
	if spillPath == "" || cfg.FilesFromRaw != spillPath {
		t.Fatalf("large known-file list was not spilled: path=%q config=%+v", spillPath, cfg)
	}
	if !cfg.NoTraverse {
		t.Fatal("files-from copy must set NoTraverse")
	}
	if len(cfg.Files) != 0 {
		t.Fatalf("inline paths must be replaced by files-from, got %d", len(cfg.Files))
	}
	lines := strings.Split(strings.TrimSuffix(spillContent, "\n"), "\n")
	if len(lines) != len(paths) || lines[0] != paths[0] || lines[len(lines)-1] != paths[len(paths)-1] {
		t.Fatalf("files-from content = %d lines (%q ... %q), want %d in order", len(lines), lines[0], lines[len(lines)-1], len(paths))
	}
	waitForSpillCleanup(t, spillPath)
}

func waitForSpillCleanup(t *testing.T, spillPath string) {
	t.Helper()
	for deadline := time.Now().Add(time.Second); ; {
		_, err := os.Stat(spillPath)
		if os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("temporary files-from %q still present after completion: %v", spillPath, err)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestExecutorKeepsIncludeRulesForUnconfirmedPaths is the other half of the
// contract: files-from entries never recurse into a directory, so paths that
// are not known to be regular files must keep the IncludeRule representation.
func TestExecutorKeepsIncludeRulesForUnconfirmedPaths(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		WorkerDir: t.TempDir(), PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, 1500)
	for i := range paths {
		paths[i] = fmt.Sprintf("dir_%05d", i)
	}
	command := startCommand()
	command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
		SourceFs: "source:/root", DestinationFs: "destination:/out", Paths: paths,
	}}
	if _, err := executor.HandleCommand(ctx, "command-rules", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "command-rules")

	rclone.mu.Lock()
	cfg := rclone.copyConfig
	rclone.mu.Unlock()
	if cfg.FilesFromRaw != "" || cfg.NoTraverse {
		t.Fatalf("unconfirmed paths must keep IncludeRule: %+v", cfg)
	}
	if len(cfg.Files) != len(paths) {
		t.Fatalf("inline paths = %d, want %d", len(cfg.Files), len(paths))
	}
}

// rclone rejects --files-from-raw combined with any other filter, so a
// min-age task must keep the IncludeRule representation.
func TestExecutorKeepsIncludeRulesWhenMinAgeIsSet(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		WorkerDir: t.TempDir(), PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, 1500)
	for i := range paths {
		paths[i] = fmt.Sprintf("file_%05d", i)
	}
	command := startCommand()
	command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
		SourceFs: "source:/root", DestinationFs: "destination:/out",
		Paths: paths, KnownFiles: true, MinAge: "1d",
	}}
	if _, err := executor.HandleCommand(ctx, "command-min-age", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "command-min-age")

	rclone.mu.Lock()
	cfg := rclone.copyConfig
	rclone.mu.Unlock()
	if cfg.FilesFromRaw != "" || cfg.NoTraverse {
		t.Fatalf("min-age task must keep IncludeRule (rclone rejects files-from with other filters): %+v", cfg)
	}
	if len(cfg.Files) != len(paths) {
		t.Fatalf("inline paths = %d, want %d", len(cfg.Files), len(paths))
	}
}

// With --links the source presents symlinks as <name>.rclonelink virtual
// entries; a files-from list built from the listing's real names selects
// nothing. Keep the link-aware IncludeRule path.
func TestExecutorKeepsIncludeRulesWhenLinksIsSet(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		WorkerDir: t.TempDir(), PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, 1500)
	for i := range paths {
		paths[i] = fmt.Sprintf("file_%05d", i)
	}
	command := startCommand()
	command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
		SourceFs: "source:/root", DestinationFs: "destination:/out",
		Paths: paths, KnownFiles: true, Links: true,
	}}
	if _, err := executor.HandleCommand(ctx, "command-links", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "command-links")

	rclone.mu.Lock()
	cfg := rclone.copyConfig
	rclone.mu.Unlock()
	if cfg.FilesFromRaw != "" || cfg.NoTraverse {
		t.Fatalf("links task must keep IncludeRule: %+v", cfg)
	}
	if !cfg.Links || len(cfg.Files) != len(paths) {
		t.Fatalf("links config = links:%t files:%d, want true/%d", cfg.Links, len(cfg.Files), len(paths))
	}
}

// A crashed Agent leaves its files-from lists behind. NewExecutor must remove
// only this Worker's stale lists (the worker_dir may be shared), never another
// Worker's live file or unrelated content.
func TestNewExecutorRemovesStaleFilesFromLists(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	workerDir := t.TempDir()
	stale := filepath.Join(workerDir, filesFromPrefix("worker-1")+"stale.txt")
	otherWorker := filepath.Join(workerDir, filesFromPrefix("worker-2")+"live.txt")
	unrelated := filepath.Join(workerDir, "keep.txt")
	for _, path := range []string{stale, otherWorker, unrelated} {
		if err := os.WriteFile(path, []byte("x\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := NewExecutor(ctx, openExecutorState(t), &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", WorkerDir: workerDir,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale list for this worker was not removed: %v", err)
	}
	for _, path := range []string{otherWorker, unrelated} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s must be preserved: %v", path, err)
		}
	}
}

// TestExecutorKeepsDirectoriesWithKnownFiles guards the mixed case: a command
// that also carries directories must keep the IncludeRule representation,
// because a files-from entry that names a directory does not recurse.
func TestExecutorKeepsDirectoriesWithKnownFiles(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		WorkerDir: t.TempDir(), PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, 1500)
	for i := range paths {
		paths[i] = fmt.Sprintf("file_%05d", i)
	}
	command := startCommand()
	command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
		SourceFs: "source:/root", DestinationFs: "destination:/out",
		Paths: paths, Directories: []string{"dir"}, KnownFiles: true,
	}}
	if _, err := executor.HandleCommand(ctx, "command-mixed", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "command-mixed")

	rclone.mu.Lock()
	cfg := rclone.copyConfig
	rclone.mu.Unlock()
	if cfg.FilesFromRaw != "" || cfg.NoTraverse {
		t.Fatalf("a command carrying directories must keep IncludeRule: %+v", cfg)
	}
	if len(cfg.Files) != len(paths) || len(cfg.Dirs) != 1 {
		t.Fatalf("mixed command = %d files, %d dirs; want %d/1", len(cfg.Files), len(cfg.Dirs), len(paths))
	}
}

// TestExecutorSpillsKnownFilePathsForMoves covers landing tasks: StartMove
// carries the same inline paths and needs the same files-from representation.
func TestExecutorSpillsKnownFilePathsForMoves(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		WorkerDir: t.TempDir(), PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, 1500)
	for i := range paths {
		paths[i] = fmt.Sprintf("move_%05d", i)
	}
	command := startCommand()
	command.Action = &agentv1.Command_StartMove{StartMove: &agentv1.StartMove{
		SourceFs: "source:/root", DestinationFs: "destination:/out", Paths: paths, KnownFiles: true,
	}}
	if _, err := executor.HandleCommand(ctx, "command-move-spill", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "command-move-spill")

	rclone.mu.Lock()
	cfg, spillPath, spillContent := rclone.copyConfig, rclone.filesFromPath, rclone.filesFromContent
	rclone.mu.Unlock()
	if spillPath == "" || cfg.FilesFromRaw != spillPath || !cfg.NoTraverse || len(cfg.Files) != 0 {
		t.Fatalf("move paths were not spilled: path=%q config=%+v", spillPath, cfg)
	}
	if lines := strings.Count(spillContent, "\n"); lines != len(paths) {
		t.Fatalf("files-from content has %d lines, want %d", lines, len(paths))
	}
	waitForSpillCleanup(t, spillPath)
}

func TestBuildListManifestStreamsLocalDirectoryIntoFileShards(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	workerDir := t.TempDir()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "nested"), 0o750); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"one.txt", "nested/two.txt", "nested/three.txt"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(name), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	rclone := &fakeRclone{finished: true, success: true}
	var events []*agentv1.ManifestShardWritten
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", WorkerDir: workerDir,
		BestEffortSink: func(event *agentv1.Event) {
			if written := event.GetManifestShardWritten(); written != nil {
				events = append(events, written)
			}
			if batch := event.GetManifestShardsWritten(); batch != nil {
				events = append(events, batch.GetShards()...)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := executor.buildListManifest(ctx, &agentv1.BuildListManifest{
		Fs: root, ArtifactFs: "artifact:", ArtifactDir: "tmp/list-manifest", TaskId: "task-list", ManifestVersion: "v1", ListType: "all", EntriesPerShard: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.GetTotalLines() != 3 || result.GetShardCount() != 2 || result.GetCommitMarker() == "" {
		t.Fatalf("result = %+v", result)
	}
	if len(events) != 2 || events[0].GetShard().GetLines() != 2 || events[1].GetShard().GetLines() != 1 {
		t.Fatalf("events = %+v", events)
	}
	firstShard := filepath.Join(workerDir, "sync-tasks", "task-list", "manifests", "v1", "part-000001.txt")
	if got, err := os.ReadFile(firstShard); err != nil || len(got) == 0 {
		t.Fatalf("first shard %q was not stored: bytes=%d err=%v", firstShard, len(got), err)
	}
}

func TestExecutorSplitsRemoteManifestWithoutReturningContents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{readData: []byte("a.txt\n# comment\nb.txt\n c.txt \n")}
	workerDir := t.TempDir()
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", WorkerDir: workerDir})
	if err != nil {
		t.Fatal(err)
	}
	command := &agentv1.Command{SchedulerEpoch: 1, Action: &agentv1.Command_SplitManifest{SplitManifest: &agentv1.SplitManifest{
		Fs: "remote:", ManifestPath: "input/manifest.txt",
		TaskId: "task-1", ManifestVersion: "v1", ListType: "file_list", EntriesPerShard: 2,
	}}}
	if _, err := executor.HandleCommand(ctx, "split-1", command); err != nil {
		t.Fatal(err)
	}
	waitCommandCompleted(t, state, "split-1")
	outputDir := filepath.Join(workerDir, "sync-tasks", "task-1", "manifests", "v1")
	for _, name := range []string{"part-000001.txt", "part-000002.txt", "_COMMITTED.json", "metadata.json"} {
		if _, err := os.Stat(filepath.Join(outputDir, name)); err != nil {
			t.Fatalf("expected worker artifact %s: %v", name, err)
		}
	}
}

func TestJoinRemotePathPreservesAbsoluteSFTPPath(t *testing.T) {
	if got := joinRemotePath("region-sftp:", "/mnt/shared/list.txt"); got != "region-sftp:/mnt/shared/list.txt" {
		t.Fatalf("joinRemotePath() = %q", got)
	}
}

func TestProgressEventsUseBestEffortSinkInsteadOfDurableOutbox(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	progressEvents := make(chan *agentv1.Event, 1)
	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
		BestEffortSink: func(event *agentv1.Event) {
			select {
			case progressEvents <- event:
			default:
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executor.HandleCommand(ctx, "command-progress", startCommand()); err != nil {
		t.Fatal(err)
	}
	select {
	case event := <-progressEvents:
		if event.GetEventType() != "job_progress" || event.GetJobEvent().GetProgress() == nil {
			t.Fatalf("progress event=%+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("best-effort progress event was not emitted")
	}
	events, err := state.ListEventsAfter(ctx, "agent-1", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.EventType == "job_running" || event.EventType == "job_progress" {
			t.Fatalf("progress event entered durable outbox: %+v", event)
		}
	}
}

func (f *fakeRclone) AsyncSize(_ context.Context, _, _, group string, _ rcloneclient.JobConfig) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts++
	f.group = group
	return 42, nil
}

func (f *fakeRclone) CopyFile(_ context.Context, srcFS, srcRemote, dstFS, dstRemote string) error {
	f.mu.Lock()
	f.copyFiles = append(f.copyFiles, fmt.Sprintf("srcFs=%q srcRemote=%q dstFs=%q dstRemote=%q", srcFS, srcRemote, dstFS, dstRemote))
	f.mu.Unlock()
	if !filepath.IsAbs(srcFS) {
		f.mu.Lock()
		data := append([]byte(nil), f.readData...)
		f.mu.Unlock()
		if filepath.IsAbs(dstFS) {
			path := filepath.Join(dstFS, filepath.FromSlash(dstRemote))
			if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
				return err
			}
			return os.WriteFile(path, data, 0o640)
		}
		return nil
	}
	data, err := os.ReadFile(filepath.Join(srcFS, filepath.FromSlash(srcRemote)))
	if err != nil {
		return err
	}
	if filepath.IsAbs(dstFS) {
		path := filepath.Join(dstFS, filepath.FromSlash(dstRemote))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			return err
		}
		return os.WriteFile(path, data, 0o640)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.manifestWrites == nil {
		f.manifestWrites = make(map[string]string)
	}
	f.manifestWrites[dstRemote] = string(data)
	return nil
}

func TestStageManifestUsesRcloneCopyFileInsideWorkerDir(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{readData: []byte("a.txt\n")}
	workerDir := t.TempDir()
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", WorkerDir: workerDir})
	if err != nil {
		t.Fatal(err)
	}
	staged, err := executor.stageManifest(ctx, "/producer/tasks/t1/part-000001.txt", "artifact:tasks/t1/part-000001.txt", "task-1", "attempt-1")
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(workerDir, "sync-tasks", "task-1", "staged-manifests", "parts", "part-000001-attempt-1.txt"); staged != want {
		t.Fatalf("staged path = %q, want %q", staged, want)
	}
	metadataPath := filepath.Join(workerDir, "sync-tasks", "task-1", "staged-manifests", "metadata", "part-000001-attempt-1.json")
	if _, err := os.Stat(metadataPath); err != nil {
		t.Fatalf("staging metadata %s: %v", metadataPath, err)
	}
	if got, err := os.ReadFile(staged); err != nil || string(got) != "a.txt\n" {
		t.Fatalf("staged content = %q, err=%v", got, err)
	}
	rclone.mu.Lock()
	defer rclone.mu.Unlock()
	if rclone.catCalls != 0 || len(rclone.copyFiles) != 1 {
		t.Fatalf("manifest staging used cat=%d copy_calls=%v", rclone.catCalls, rclone.copyFiles)
	}
}

func TestEnsureManifestAvailableStagesCrossRegionPath(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{readData: []byte("a.txt\n")}
	workerDir := t.TempDir()
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", WorkerDir: workerDir})
	if err != nil {
		t.Fatal(err)
	}
	staged, err := executor.ensureManifestAvailable(ctx, "/producer-only/part-000001.txt", "producer-sftp:/shared/part-000001.txt", "task-1", "attempt-1", false)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(staged); err != nil || string(got) != "a.txt\n" {
		t.Fatalf("staged content = %q, err=%v", got, err)
	}
	rclone.mu.Lock()
	defer rclone.mu.Unlock()
	if len(rclone.copyFiles) != 1 || !strings.Contains(rclone.copyFiles[0], `srcFs="producer-sftp:/shared" srcRemote="part-000001.txt"`) {
		t.Fatalf("copy calls = %v", rclone.copyFiles)
	}
	if !strings.Contains(rclone.copyFiles[0], `dstRemote="part-000001-attempt-1.txt.`) || !strings.HasSuffix(rclone.copyFiles[0], artifactSuffix+`"`) {
		t.Fatalf("staged manifest did not preserve source shard name: %v", rclone.copyFiles)
	}
}

func TestSplitAgentRemoteFile(t *testing.T) {
	tests := []struct {
		name       string
		spec       string
		wantFS     string
		wantRemote string
		wantOK     bool
	}{
		{
			name:       "absolute sftp path",
			spec:       "volc-vepfs-a1:/sharedfs-a1/share/task/part-000002.txt",
			wantFS:     "volc-vepfs-a1:/sharedfs-a1/share/task",
			wantRemote: "part-000002.txt",
			wantOK:     true,
		},
		{
			name:       "relative object path",
			spec:       "artifact:bucket/task/part-000003.txt",
			wantFS:     "artifact:bucket/task",
			wantRemote: "part-000003.txt",
			wantOK:     true,
		},
		{
			name:       "absolute remote root",
			spec:       "producer-sftp:/part-000004.txt",
			wantFS:     "producer-sftp:/",
			wantRemote: "part-000004.txt",
			wantOK:     true,
		},
		{
			name:       "relative remote root",
			spec:       "artifact:part-000005.txt",
			wantFS:     "artifact:",
			wantRemote: "part-000005.txt",
			wantOK:     true,
		},
		{name: "missing remote", spec: "/tmp/part-000006.txt"},
		{name: "directory is not a file", spec: "artifact:bucket/task/"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotFS, gotRemote, gotOK := splitAgentRemoteFile(tt.spec)
			if gotFS != tt.wantFS || gotRemote != tt.wantRemote || gotOK != tt.wantOK {
				t.Fatalf("splitAgentRemoteFile(%q) = (%q, %q, %t), want (%q, %q, %t)",
					tt.spec, gotFS, gotRemote, gotOK, tt.wantFS, tt.wantRemote, tt.wantOK)
			}
		})
	}
}

func (f *fakeRclone) List(context.Context, string, string) ([]rcloneclient.ListItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	return append([]rcloneclient.ListItem(nil), f.listItems...), nil
}

func (f *fakeRclone) ListTopLevel(ctx context.Context, _, _ string) (rclonemodel.TopLevelListing, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// Listing is bounded by whatever context the executor hands over, so
	// recording its deadline is how a test asserts that the command deadline
	// reaches the rclone side instead of an unbounded background context.
	f.topLevelDeadline, _ = ctx.Deadline()
	return rclonemodel.TopLevelListing{
		Directories: append([]string(nil), f.topDirs...),
		Files:       append([]string(nil), f.topFiles...),
	}, nil
}

func (f *fakeRclone) Stat(context.Context, string, string) (*rcloneclient.ListItem, error) {
	return nil, nil
}

func (f *fakeRclone) JobStatus(context.Context, int64) (*rcloneclient.JobStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusCalls++
	if f.statusErr != nil {
		return nil, f.statusErr
	}
	return &rcloneclient.JobStatus{ID: 42, Group: f.group, Finished: f.finished, Success: f.success, Error: "canceled", Output: f.sizeOutput}, nil
}

func (f *fakeRclone) JobStop(context.Context, int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = true
	if f.stopErr != nil {
		return f.stopErr
	}
	f.finished = true
	return nil
}

func (f *fakeRclone) Progress(context.Context, string) (*rcloneclient.Progress, error) {
	return &rcloneclient.Progress{BytesDone: 10, BytesTotal: 10, Transfers: 1, TotalTransfers: 1}, nil
}

func (f *fakeRclone) Transferred(context.Context, string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.transferred, nil
}

func (f *fakeRclone) DeleteStats(_ context.Context, group string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletedStats = append(f.deletedStats, group)
	return nil
}

func (f *fakeRclone) UniqueJobByGroup(_ context.Context, group string) (*rcloneclient.JobStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.groupErr != nil {
		return nil, f.groupErr
	}
	return &rcloneclient.JobStatus{ID: 42, Group: group, Finished: f.finished, Success: f.success}, nil
}

func (f *fakeRclone) Ping(context.Context) error { return nil }

func (f *fakeRclone) ConfigCreate(_ context.Context, name, _ string, _ map[string]string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = append(f.created, name)
	return nil
}

func (f *fakeRclone) ConfigDelete(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, name)
	return nil
}

func (f *fakeRclone) ConfigListRemotes(context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	deleted := make(map[string]struct{}, len(f.deleted))
	for _, name := range f.deleted {
		deleted[name] = struct{}{}
	}
	var remotes []string
	for _, name := range f.created {
		if _, gone := deleted[name]; !gone {
			remotes = append(remotes, name)
		}
	}
	return remotes, nil
}

func TestExecutorStartCopyPersistsTerminalEventsAndDeduplicates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true, transferred: []string{"dir/a.txt", "dir/b.txt"}}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
		AttemptLogDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	command := startCommand()
	if duplicate, err := executor.HandleCommand(ctx, "command-1", command); err != nil || duplicate {
		t.Fatalf("HandleCommand duplicate=%t err=%v", duplicate, err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	logs, err := executor.QueryAttemptLogs(ctx, &agentv1.QueryRcloneLogs{AttemptId: "attempt-1", PageLines: 100, PageBytes: 64 << 10})
	if err != nil {
		t.Fatalf("QueryAttemptLogs err=%v", err)
	}
	var succeeded string
	for _, item := range logs.GetItems() {
		if strings.Contains(item.GetMessage(), "job_succeeded") {
			succeeded = item.GetMessage()
		}
	}
	if !strings.Contains(succeeded, "files=[dir/a.txt, dir/b.txt]") {
		t.Fatalf("job_succeeded log missing transferred filenames: %q", succeeded)
	}
	if duplicate, err := executor.HandleCommand(ctx, "command-1", command); err != nil || !duplicate {
		t.Fatalf("duplicate HandleCommand duplicate=%t err=%v", duplicate, err)
	}
	rclone.mu.Lock()
	starts, group := rclone.starts, rclone.group
	rclone.mu.Unlock()
	if starts != 1 || group != "attempt-1" {
		t.Fatalf("rclone starts=%d group=%q", starts, group)
	}
	assertEventTypes(t, state, []string{"job_starting", "job_started", "job_succeeded", "command_result"})
	// Until the Server ACKs the terminal event, the snapshot still reports the
	// finished attempt, so a reconnect can close it if the event never applies.
	snapshot, err := executor.Snapshot(ctx)
	if err != nil || len(snapshot.GetAttempts()) != 1 ||
		snapshot.GetAttempts()[0].GetState() != agentv1.JobState_JOB_STATE_SUCCEEDED {
		t.Fatalf("snapshot before ACK=%+v err=%v, want the succeeded attempt", snapshot, err)
	}
	// Once ACKed, the Server has it; re-sending it would only grow every
	// reconnect snapshot with the Worker's whole history.
	if _, err := state.AckEvents(ctx, "agent-1", 1<<20); err != nil {
		t.Fatal(err)
	}
	snapshot, err = executor.Snapshot(ctx)
	if err != nil || len(snapshot.GetAttempts()) != 0 {
		t.Fatalf("snapshot after ACK=%+v err=%v, want no attempts", snapshot, err)
	}
}

// A rejected move start must log the endpoints itself: unlike a copy, move
// has no other terminal line carrying them when the command never reaches
// rclone's job pipeline.
func TestExecutorLogsEndpointsOnMoveStartFailure(t *testing.T) {
	ctx := context.Background()
	state := openExecutorState(t)
	rclone := &fakeRclone{asyncMoveErr: errors.New("is a file not a directory")}
	logger, observed := loggingtest.New(t)
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		PollInterval: 5 * time.Millisecond, AttemptLogDir: t.TempDir(), Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	command := startCommand()
	command.Action = &agentv1.Command_StartMove{StartMove: &agentv1.StartMove{
		SourceFs: "火山云tos:bucket/path", DestinationFs: "/mnt/pcd",
	}}
	if _, err := executor.HandleCommand(ctx, "command-1", command); err != nil {
		t.Fatal(err)
	}
	waitCommandCompleted(t, state, "command-1")
	entries := observed.FilterMessage("rclone move start failed").All()
	if len(entries) != 1 {
		t.Fatalf("log entries = %d, want 1", len(entries))
	}
	fields := entries[0].ContextMap()
	if fields["source"] != "火山云tos:bucket/path" || fields["destination"] != "/mnt/pcd" {
		t.Fatalf("source/destination fields = %v/%v, want the command's fs strings", fields["source"], fields["destination"])
	}
}

func TestExecutorReleasesStatsGroupAfterTerminal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true, transferred: []string{"dir/a.txt"}}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executor.HandleCommand(ctx, "command-1", startCommand()); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rclone.mu.Lock()
		deleted := append([]string(nil), rclone.deletedStats...)
		rclone.mu.Unlock()
		if len(deleted) > 0 {
			if len(deleted) != 1 || deleted[0] != "attempt-1" {
				t.Fatalf("deleted stats groups = %v, want [attempt-1]", deleted)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("stats group was not released after the attempt reached a terminal state")
}

func TestExecutorStopsWatchingJobThatExpiredFromRclone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	// rclone keeps a finished async job only for --rc-job-expire-duration and
	// drops every job on restart, so "job not found" is permanent: the terminal
	// status can never be read again.
	rclone := &fakeRclone{statusErr: fmt.Errorf("%w: job 42", rcloneclient.ErrJobNotFound)}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
		AttemptLogDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executor.HandleCommand(ctx, "command-1", startCommand()); err != nil {
		t.Fatal(err)
	}
	// The attempt must reach a terminal state. Leaving it at "unknown" would
	// keep it in every reconnect snapshot, and AcceptSnapshot reconciles the
	// old attempt back onto a shard that failOrRetryShard already requeued
	// (pending -> unknown), double-counting retries while the pool is busy.
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptInterrupted)
	// The Start command can never produce a result now; it must not stay
	// executing forever.
	waitCommandCompleted(t, state, "command-1")

	rclone.mu.Lock()
	calls := rclone.statusCalls
	rclone.mu.Unlock()
	time.Sleep(50 * time.Millisecond)
	rclone.mu.Lock()
	after := rclone.statusCalls
	deleted := append([]string(nil), rclone.deletedStats...)
	rclone.mu.Unlock()
	if after != calls {
		t.Fatalf("watch kept polling a vanished job: status calls %d -> %d", calls, after)
	}
	if len(deleted) != 1 || deleted[0] != "attempt-1" {
		t.Fatalf("deleted stats groups = %v, want [attempt-1]", deleted)
	}
}

// A job that starts and then fails (the ErrorIsFile case: the async start is
// accepted and the job fails inside rclone) is reported through the watch
// path, not "rclone copy start failed". The terminal log must carry the source
// and destination so the failing remote is identifiable.
func TestExecutorLogsEndpointsOnObservedJobFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: false}
	logger, observed := loggingtest.New(t)
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		PollInterval: 5 * time.Millisecond, AttemptLogDir: t.TempDir(), Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	command := startCommand()
	command.Action = &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{
		SourceFs: "火山云tos:bucket/path", DestinationFs: "/mnt/pcd",
	}}
	if _, err := executor.HandleCommand(ctx, "command-1", command); err != nil {
		t.Fatal(err)
	}
	waitCommandCompleted(t, state, "command-1")
	// finishObservedJob persists the command completion (what
	// waitCommandCompleted polls) before it emits the terminal line, so the
	// command being finished does not imply the log exists yet.
	require.Eventually(t, func() bool {
		return len(observed.FilterMessage("rclone job failed").All()) > 0
	}, 2*time.Second, 5*time.Millisecond, "terminal failure log was never emitted")
	entries := observed.FilterMessage("rclone job failed").All()
	if len(entries) != 1 {
		t.Fatalf("log entries = %d, want 1", len(entries))
	}
	fields := entries[0].ContextMap()
	if fields["source"] != "火山云tos:bucket/path" || fields["destination"] != "/mnt/pcd" {
		t.Fatalf("source/destination fields = %v/%v", fields["source"], fields["destination"])
	}
}

func TestExecutorStopRequiresObservedCanceledTerminal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executor.HandleCommand(ctx, "command-start", startCommand()); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptRunning)
	stop := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT, SchedulerEpoch: 8, AssignmentSchedulerEpoch: 7,
		AssignmentVersion: 3, AttemptId: "attempt-1",
		Action: &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{Reason: "test"}},
	}
	if _, err := executor.HandleCommand(ctx, "command-stop", stop); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptCanceled)
	rclone.mu.Lock()
	stopped := rclone.stopped
	rclone.mu.Unlock()
	if !stopped {
		t.Fatal("rclone JobStop was not called")
	}
	foundStopping, foundCanceled := false, false
	foundStopResult, foundStartSuccess := false, false
	var events []agentstate.DurableEvent
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !(foundStopResult && foundStartSuccess) {
		events, err = state.ListEventsAfter(ctx, "agent-1", 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, durable := range events {
			foundStopping = foundStopping || durable.EventType == "job_stopping"
			foundCanceled = foundCanceled || durable.EventType == "job_canceled"
			if durable.EventType == "command_result" {
				var event agentv1.Event
				if proto.Unmarshal(durable.Payload, &event) == nil {
					switch event.GetCommandResult().GetCommandId() {
					case "command-stop":
						foundStopResult = foundStopResult || event.GetCommandResult().GetSuccess()
					case "command-start":
						// Even when rclone exits non-zero with a cancellation error,
						// the stop we asked for is not a command failure.
						foundStartSuccess = foundStartSuccess || event.GetCommandResult().GetSuccess()
					}
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !foundStopping || !foundCanceled || !foundStopResult || !foundStartSuccess {
		t.Fatalf("stop events missing: %+v", events)
	}
}

func TestStopFailureReturnsAttemptToRunningWhenJobIsObservable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{stopErr: errors.New("stop rejected")}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executor.HandleCommand(ctx, "command-start", startCommand()); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptRunning)
	stop := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT, SchedulerEpoch: 7, AssignmentVersion: 3, AttemptId: "attempt-1",
		Action: &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{Reason: "test"}},
	}
	if _, err := executor.HandleCommand(ctx, "command-stop-failed", stop); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		events, err := state.ListEventsAfter(ctx, "agent-1", 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events {
			if event.EventType == "cancel_failed" {
				attempt, err := state.GetAttempt(ctx, "attempt-1")
				if err != nil || attempt.State != agentcontract.AgentAttemptRunning {
					t.Fatalf("attempt after cancel_failed = %+v, err=%v", attempt, err)
				}
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("cancel_failed event was not persisted")
}

func TestExecutorRejectsStaleSchedulerEpoch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	newer := startCommand()
	newer.SchedulerEpoch = 9
	if _, err := executor.HandleCommand(ctx, "newer", newer); err != nil {
		t.Fatal(err)
	}
	stale := startCommand()
	stale.AttemptId = "attempt-stale"
	stale.SchedulerEpoch = 8
	if _, err := executor.HandleCommand(ctx, "stale", stale); err == nil {
		t.Fatal("stale scheduler command was accepted")
	}
}

func TestRecoverDiscoversOnlySameRcloneGeneration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	command := startCommand()
	payload, err := proto.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(payload)
	if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "command-recover", PayloadHash: hash[:], Payload: payload,
	}, &agentstate.Attempt{
		AttemptID: "attempt-1", CommandID: "command-recover", WorkerID: "worker-1",
		AssignmentVersion: 3, SchedulerEpoch: 7, RcloneInstanceID: "rclone-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := state.BeginExecution(ctx, agentstate.ExecutionIntent{
		AttemptID: "attempt-1", CommandID: "command-recover", AssignmentVersion: 3,
		SchedulerEpoch: 7, RcloneInstanceID: "rclone-1", RcloneGroup: "attempt-1",
	}); err != nil {
		t.Fatal(err)
	}
	rclone := &fakeRclone{finished: true, success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-2", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := executor.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptSucceeded)
	rclone.mu.Lock()
	starts := rclone.starts
	rclone.mu.Unlock()
	if starts != 0 {
		t.Fatalf("recovery repeated copy side effect %d times", starts)
	}
}

func TestRecoverInterruptsOlderRcloneGeneration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	command := startCommand()
	payload, _ := proto.Marshal(command)
	hash := sha256.Sum256(payload)
	_, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "command-old", PayloadHash: hash[:], Payload: payload,
	}, &agentstate.Attempt{
		AttemptID: "attempt-1", CommandID: "command-old", WorkerID: "worker-1",
		AssignmentVersion: 3, SchedulerEpoch: 7, RcloneInstanceID: "rclone-old",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := state.BeginExecution(ctx, agentstate.ExecutionIntent{
		AttemptID: "attempt-1", CommandID: "command-old", AssignmentVersion: 3,
		SchedulerEpoch: 7, RcloneInstanceID: "rclone-old", RcloneGroup: "attempt-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := state.MarkRunning(ctx, "attempt-1", "rclone-old", 42, time.Time{}); err != nil {
		t.Fatal(err)
	}
	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-new", RcloneInstanceID: "rclone-new",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := executor.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptInterrupted)
}

func TestCrashAfterRcloneAcceptedBeforeJobIDPersistDoesNotRepeatSideEffect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	faults := faultinject.New()
	faults.Arm(faultinject.AgentRcloneAcceptedBeforeJobIDPersist, 1, errors.New("simulated Agent crash"))
	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"), agentstate.WithFaultInjector(faults))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	rclone := &fakeRclone{}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-old", RcloneInstanceID: "rclone-old", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executor.HandleCommand(ctx, "command-crash", startCommand()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for faults.HitCount(faultinject.AgentRcloneAcceptedBeforeJobIDPersist) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	attempt, err := state.GetAttempt(ctx, "attempt-1")
	if err != nil {
		t.Fatal(err)
	}
	if attempt.State != agentcontract.AgentAttemptStarting || attempt.RcloneJobID != nil {
		t.Fatalf("crash window attempt=%+v", attempt)
	}
	rclone.mu.Lock()
	starts := rclone.starts
	rclone.mu.Unlock()
	if starts != 1 {
		t.Fatalf("rclone side effects=%d, want 1", starts)
	}

	// A restarted deployment unit owns a new rclone generation. Recovery must
	// interrupt the orphaned attempt and must never issue a replacement copy.
	restartedRclone := &fakeRclone{}
	restarted, err := NewExecutor(ctx, state, restartedRclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-new", RcloneInstanceID: "rclone-new", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptInterrupted)
	restartedRclone.mu.Lock()
	restartedStarts := restartedRclone.starts
	restartedRclone.mu.Unlock()
	if restartedStarts != 0 {
		t.Fatalf("restart repeated copy side effect %d times", restartedStarts)
	}
}

// The checkpoint-failure recovery path re-discovers the rclone job by group.
// If the job is gone (restarted rcd, or a finished result that outlived
// --rc-job-expire-duration) the attempt must become terminal: leaving it
// unknown keeps it in every reconnect snapshot, and the Server can then
// reconcile it back onto a shard that failOrRetryShard already requeued.
func TestRecoverGroupNotFoundInterruptsAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	command := startCommand()
	payload, _ := proto.Marshal(command)
	hash := sha256.Sum256(payload)
	if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "command-group-lost", PayloadHash: hash[:], Payload: payload,
	}, &agentstate.Attempt{
		AttemptID: "attempt-1", CommandID: "command-group-lost", WorkerID: "worker-1",
		AssignmentVersion: 3, SchedulerEpoch: 7, RcloneInstanceID: "rclone-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := state.BeginExecution(ctx, agentstate.ExecutionIntent{
		AttemptID: "attempt-1", CommandID: "command-group-lost", AssignmentVersion: 3,
		SchedulerEpoch: 7, RcloneInstanceID: "rclone-1", RcloneGroup: "attempt-1",
	}); err != nil {
		t.Fatal(err)
	}
	rclone := &fakeRclone{groupErr: fmt.Errorf("%w: attempt-1", rcloneclient.ErrJobGroupNotFound)}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := executor.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptInterrupted)
	waitCommandCompleted(t, state, "command-group-lost")
}

// A list_top_level command on a huge source root runs far longer than the
// Agent's lifetime context, so it has to inherit the command deadline. Without
// it the rclone call is unbounded (or, worse, bounded by the RC client's own
// 30s timeout, which is what produced "context deadline exceeded
// (Client.Timeout exceeded while awaiting headers)" on multi-million-file
// directories).
func TestExecutorListTopLevelUsesCommandDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{}
	// A stand-in binary that never finishes keeps the command on the streaming
	// path — the only one that exists now — long enough for the deadline to bite.
	binary := writeHangingLSF(t)
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		RcloneBinary: binary,
	})
	if err != nil {
		t.Fatal(err)
	}
	// A short deadline against a binary that never finishes is the observable
	// form of the guarantee: if the command context did not carry the deadline,
	// this test would block until the Agent itself went away.
	deadline := time.Now().Add(300 * time.Millisecond)
	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, SchedulerEpoch: 7,
		Deadline: timestamppb.New(deadline),
		Action: &agentv1.Command_StartListTopLevel{StartListTopLevel: &agentv1.StartListTopLevel{
			Fs: "source:", Remote: "",
		}},
	}
	started := time.Now()
	if _, err := executor.HandleCommand(ctx, "command-top-level", command); err != nil {
		t.Fatal(err)
	}
	waitCommandCompleted(t, state, "command-top-level")
	// The binary sleeps for 30s. Finishing long before that, and before the
	// 2s wait helper gives up, is only possible if the listing inherited the
	// command deadline instead of the process-lifetime context.
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("listing took %v against a 300ms command deadline: the bound did not reach the rclone process", elapsed)
	}
}

func TestExecutorStreamsListResultAndDoesNotRepeatCompletedCommand(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{listItems: []rcloneclient.ListItem{{Path: "a.txt", Name: "a.txt", Size: 12}}}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, SchedulerEpoch: 7,
		Deadline: timestamppb.New(time.Now().Add(50 * time.Millisecond)),
		Action:   &agentv1.Command_StartList{StartList: &agentv1.StartList{Fs: "source:", Remote: ""}},
	}
	if duplicate, err := executor.HandleCommand(ctx, "command-list", command); err != nil || duplicate {
		t.Fatalf("first list duplicate=%t err=%v", duplicate, err)
	}
	waitCommandCompleted(t, state, "command-list")
	chunks, err := state.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 1 {
		t.Fatalf("list chunks=%+v err=%v", chunks, err)
	}
	if chunks[0].ResultType != "list" || !chunks[0].EndOfFile || !bytes.Contains(chunks[0].Data, []byte("a.txt")) {
		t.Fatalf("unexpected list result chunk: %+v", chunks[0])
	}
	time.Sleep(60 * time.Millisecond)
	if duplicate, err := executor.HandleCommand(ctx, "command-list", command); err != nil || !duplicate {
		t.Fatalf("duplicate list duplicate=%t err=%v", duplicate, err)
	}
	time.Sleep(20 * time.Millisecond)
	rclone.mu.Lock()
	listCalls := rclone.listCalls
	rclone.mu.Unlock()
	if listCalls != 1 {
		t.Fatalf("completed list executed %d times", listCalls)
	}
}

func TestListRetriesTerminalWriteWithoutRepeatingQuery(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	faults := faultinject.New()
	point := faultinject.AgentDurableEventBeforeCommit
	faults.Arm(point, 2, agentstate.ErrDurableQueueFull)
	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"), agentstate.WithFaultInjector(faults))
	require.NoError(t, err)
	t.Cleanup(func() { state.Close() })
	rc := &fakeRclone{}
	executor, err := NewExecutor(ctx, state, rc, ExecutorConfig{WorkerID: "w", AgentEpoch: "epoch", RcloneInstanceID: "rcd", IndependentRCD: true})
	require.NoError(t, err)
	command := &agentv1.Command{SchedulerEpoch: 1, Action: &agentv1.Command_StartList{StartList: &agentv1.StartList{Fs: "src:"}}}
	_, err = executor.HandleCommand(ctx, "list", command)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return faults.HitCount(point) >= 2 }, time.Second, time.Millisecond)
	dup, err := executor.HandleCommand(ctx, "list", command)
	require.NoError(t, err)
	require.True(t, dup)
	waitCommandCompleted(t, state, "list")
	events, err := state.ListEventsAfter(ctx, "epoch", 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	var event agentv1.Event
	require.NoError(t, proto.Unmarshal(events[0].Payload, &event))
	chunks, err := state.ListPendingResultChunks(ctx, 10)
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	require.True(t, event.GetCommandResult().GetSuccess())
	require.Equal(t, chunks[0].ResultID, event.GetCommandResult().GetResultId())
	rc.mu.Lock()
	defer rc.mu.Unlock()
	require.Equal(t, 1, rc.listCalls)
}

func TestListPersistsAcrossRestartWhileAnotherResultIsBlocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.db")
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	defer db.Close()
	cfg := ExecutorConfig{WorkerID: "w", AgentEpoch: "epoch", RcloneInstanceID: "rcd"}
	cmd := &agentv1.Command{SchedulerEpoch: 1, Action: &agentv1.Command_StartList{StartList: &agentv1.StartList{Fs: "src:"}}}
	rc := &fakeRclone{}
	func() {
		state, err := agentstate.Open(path)
		require.NoError(t, err)
		defer state.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ex, err := NewExecutor(ctx, state, rc, cfg)
		require.NoError(t, err)
		_, err = db.Exec(`CREATE TRIGGER block_one_result BEFORE UPDATE OF status ON command_receipts
			WHEN NEW.command_id='blocked' AND NEW.status='completed'
			BEGIN SELECT RAISE(FAIL,'injected write failure'); END`)
		require.NoError(t, err)
		_, err = ex.HandleCommand(ctx, "blocked", cmd)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			ex.resultMu.Lock()
			defer ex.resultMu.Unlock()
			_, waiting := ex.pendingResultIDs["blocked"]
			return waiting
		}, 2*time.Second, time.Millisecond)
		_, err = ex.HandleCommand(ctx, "healthy", cmd)
		require.NoError(t, err)
		waitCommandCompleted(t, state, "healthy")
	}()
	state, err := agentstate.Open(path)
	require.NoError(t, err)
	defer state.Close()
	ex, err := NewExecutor(t.Context(), state, rc, cfg)
	require.NoError(t, err)
	duplicate, err := ex.HandleCommand(t.Context(), "healthy", cmd)
	require.NoError(t, err)
	require.True(t, duplicate)
	status, err := state.CommandStatus(t.Context(), "healthy")
	require.NoError(t, err)
	require.Equal(t, "completed", status)
	events, err := state.ListEventsAfter(t.Context(), "epoch", 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	resultID, err := state.ResultIDForCommand(t.Context(), "healthy")
	require.NoError(t, err)
	var event agentv1.Event
	require.NoError(t, proto.Unmarshal(events[0].Payload, &event))
	require.Equal(t, resultID, event.GetCommandResult().GetResultId())
	rc.mu.Lock()
	defer rc.mu.Unlock()
	require.Equal(t, 2, rc.listCalls)
}

func TestExecutorDoesNotRepeatInFlightQueryCommand(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{listItems: []rcloneclient.ListItem{{Path: "a.txt", Name: "a.txt", Size: 12}}}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1"})
	if err != nil {
		t.Fatal(err)
	}
	command := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, SchedulerEpoch: 7,
		Action: &agentv1.Command_StartList{StartList: &agentv1.StartList{Fs: "source:"}}}
	if _, err := executor.HandleCommand(ctx, "command-list-inflight", command); err != nil {
		t.Fatal(err)
	}
	if _, err := executor.HandleCommand(ctx, "command-list-inflight", command); err != nil {
		t.Fatal(err)
	}
	waitCommandCompleted(t, state, "command-list-inflight")
	rclone.mu.Lock()
	calls := rclone.listCalls
	rclone.mu.Unlock()
	if calls != 1 {
		t.Fatalf("in-flight list executed %d times", calls)
	}
}

func TestExecutorExpiredCommandProducesStructuredFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	command := startCommand()
	command.Deadline = timestamppb.New(time.Now().Add(-time.Second))
	if duplicate, err := executor.HandleCommand(ctx, "command-expired", command); err != nil || duplicate {
		t.Fatalf("duplicate=%t err=%v", duplicate, err)
	}
	waitAttemptState(t, state, command.GetAttemptId(), agentcontract.AgentAttemptFailed)
	waitCommandCompleted(t, state, "command-expired")
	rclone.mu.Lock()
	starts := rclone.starts
	rclone.mu.Unlock()
	if starts != 0 {
		t.Fatalf("expired command started %d rclone job(s)", starts)
	}
	events, err := state.ListEventsAfter(ctx, "agent-1", 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, durable := range events {
		var event agentv1.Event
		if err := proto.Unmarshal(durable.Payload, &event); err != nil {
			t.Fatal(err)
		}
		if result := event.GetCommandResult(); result != nil && result.GetCommandId() == "command-expired" {
			found = true
			if result.GetSuccess() || result.GetError().GetCode() != agentv1.ErrorCode_ERROR_CODE_COMMAND_DEADLINE_EXCEEDED {
				t.Fatalf("unexpected expired command result: %+v", result)
			}
		}
	}
	if !found {
		t.Fatal("expired command did not emit a durable command result")
	}
}

func TestExecutorReadsLocalKeyFileChunk(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{readData: []byte("rclone-data")}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1"})
	if err != nil {
		t.Fatal(err)
	}
	keyData := []byte("-----BEGIN OPENSSH PRIVATE KEY-----\nkey\n")
	keyPath := filepath.Join(t.TempDir(), "id_rsa")
	if err := os.WriteFile(keyPath, keyData, 0600); err != nil {
		t.Fatal(err)
	}
	command := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, SchedulerEpoch: 7,
		Action: &agentv1.Command_ReadFile{ReadFile: &agentv1.ReadFile{Fs: "/", Path: strings.TrimLeft(keyPath, "/"), Offset: 0}}}
	if duplicate, err := executor.HandleCommand(ctx, "command-read-local-key", command); err != nil || duplicate {
		t.Fatalf("duplicate=%t err=%v", duplicate, err)
	}
	waitCommandCompleted(t, state, "command-read-local-key")
	chunks, err := state.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 1 {
		t.Fatalf("chunks=%+v err=%v", chunks, err)
	}
	var result struct {
		Data []byte `json:"data"`
		EOF  bool   `json:"eof"`
	}
	if err := json.Unmarshal(chunks[0].Data, &result); err != nil || chunks[0].ResultType != "read_file" || !bytes.Equal(result.Data, keyData) || !result.EOF {
		t.Fatalf("unexpected read_file result: %+v decode=%v", chunks[0], err)
	}
	if rclone.catCalls != 0 {
		t.Fatalf("local key read used rclone cat %d times", rclone.catCalls)
	}
}

func TestExecutorReadsRemoteFileChunk(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{readData: []byte("manifest-line-1\nmanifest-line-2\n")}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1"})
	if err != nil {
		t.Fatal(err)
	}
	command := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, SchedulerEpoch: 7,
		Action: &agentv1.Command_ReadFile{ReadFile: &agentv1.ReadFile{Fs: "remote:bucket", Path: "manifest.txt", Offset: 0}}}
	if duplicate, err := executor.HandleCommand(ctx, "command-read-file", command); err != nil || duplicate {
		t.Fatalf("duplicate=%t err=%v", duplicate, err)
	}
	waitCommandCompleted(t, state, "command-read-file")
	chunks, err := state.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 1 {
		t.Fatalf("chunks=%+v err=%v", chunks, err)
	}
	var result struct {
		Data []byte `json:"data"`
	}
	if err := json.Unmarshal(chunks[0].Data, &result); err != nil || chunks[0].ResultType != "read_file" || !bytes.Contains(result.Data, []byte("manifest-line-1")) {
		t.Fatalf("unexpected read_file result: %+v decode=%v", chunks[0], err)
	}
}

type statRclone struct {
	*fakeRclone
	item *rcloneclient.ListItem
}

func (f *statRclone) Stat(context.Context, string, string) (*rcloneclient.ListItem, error) {
	return f.item, nil
}

// A Stat command is answered through the explicit proto command; no marker in
// the StartListTopLevel envelope is involved.
func TestExecutorAnswersStatCommand(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	item := &rcloneclient.ListItem{Name: "a.txt", IsDir: false}
	rclone := &statRclone{fakeRclone: &fakeRclone{}, item: item}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1"})
	if err != nil {
		t.Fatal(err)
	}
	command := &agentv1.Command{Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, SchedulerEpoch: 7,
		Action: &agentv1.Command_Stat{Stat: &agentv1.Stat{Fs: "remote:bucket", Remote: "a.txt"}}}
	if duplicate, err := executor.HandleCommand(ctx, "command-stat", command); err != nil || duplicate {
		t.Fatalf("duplicate=%t err=%v", duplicate, err)
	}
	waitCommandCompleted(t, state, "command-stat")
	chunks, err := state.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 1 {
		t.Fatalf("chunks=%+v err=%v", chunks, err)
	}
	var result struct {
		Item *rcloneclient.ListItem `json:"item"`
	}
	if err := json.Unmarshal(chunks[0].Data, &result); err != nil || chunks[0].ResultType != "stat" || result.Item == nil || result.Item.Name != "a.txt" {
		t.Fatalf("unexpected stat result: %+v decode=%v", chunks[0], err)
	}
}

// TestExecutorStatPathAnswersWithPOSIXStat covers the command end to end: the
// Agent must answer existence without touching rclone, and must persist the
// three-valued result so the Server never has to parse an error string.
func TestExecutorStatPathAnswersWithPOSIXStat(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	root := t.TempDir()
	existing := filepath.Join(root, "present.txt")
	if err := os.WriteFile(existing, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name  string
		path  string
		state agentv1.StatPathState
	}{
		{name: "present", path: existing, state: agentv1.StatPathState_STAT_PATH_STATE_PRESENT},
		{name: "absent", path: filepath.Join(root, "missing.txt"), state: agentv1.StatPathState_STAT_PATH_STATE_ABSENT},
		{name: "relative is unknown", path: "relative.txt", state: agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := openExecutorState(t)
			// No rclone interaction is expected; fakeRclone panics on nothing, so
			// the assertion below is that the command completes at all.
			rclone := &fakeRclone{}
			executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1"})
			if err != nil {
				t.Fatal(err)
			}
			commandID := "command-stat-path-" + tc.name
			command := &agentv1.Command{
				Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER, SchedulerEpoch: 7,
				Action: &agentv1.Command_StatPath{StatPath: &agentv1.StatPath{Path: tc.path}},
			}
			if duplicate, err := executor.HandleCommand(ctx, commandID, command); err != nil || duplicate {
				t.Fatalf("duplicate=%t err=%v", duplicate, err)
			}
			waitCommandCompleted(t, state, commandID)
			chunks, err := state.ListPendingResultChunks(ctx, 10)
			if err != nil || len(chunks) != 1 {
				t.Fatalf("chunks=%+v err=%v", chunks, err)
			}
			if chunks[0].ResultType != "stat_path" {
				t.Fatalf("result type = %q, want stat_path", chunks[0].ResultType)
			}
			var result agentv1.StatPathResult
			if err := json.Unmarshal(chunks[0].Data, &result); err != nil {
				t.Fatalf("decode stat_path result: %v", err)
			}
			if result.GetState() != tc.state {
				t.Fatalf("state = %v, want %v (raw=%s)", result.GetState(), tc.state, chunks[0].Data)
			}
		})
	}
}

func TestExecutorStartSizePersistsOutputBeforeSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{finished: true, success: true, sizeOutput: []byte(`{"count":3,"bytes":99}`)}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT, SchedulerEpoch: 7,
		AssignmentVersion: 3, AttemptId: "attempt-size",
		Action: &agentv1.Command_StartSize{StartSize: &agentv1.StartSize{Fs: "source:"}},
	}
	if _, err := executor.HandleCommand(ctx, "command-size", command); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-size", agentcontract.AgentAttemptSucceeded)
	waitCommandCompleted(t, state, "command-size")
	chunks, err := state.ListPendingResultChunks(ctx, 10)
	if err != nil || len(chunks) != 1 || chunks[0].ResultType != "size" ||
		!bytes.Equal(chunks[0].Data, rclone.sizeOutput) {
		t.Fatalf("size result chunks=%+v err=%v", chunks, err)
	}
	events, err := state.ListEventsAfter(ctx, "agent-1", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var terminalProgress *agentv1.Progress
	for _, durable := range events {
		if durable.EventType != "job_succeeded" {
			continue
		}
		var event agentv1.Event
		if err := proto.Unmarshal(durable.Payload, &event); err != nil {
			t.Fatal(err)
		}
		terminalProgress = event.GetJobEvent().GetProgress()
	}
	if terminalProgress == nil {
		t.Fatal("size job did not emit terminal progress")
	}
	if terminalProgress.GetCompletedFiles() != 3 || terminalProgress.GetTotalFiles() != 3 ||
		terminalProgress.GetCompletedBytes() != 99 || terminalProgress.GetTotalBytes() != 99 {
		t.Fatalf("terminal size progress = %+v, want count=3 bytes=99 from operations/size output", terminalProgress)
	}
}

func TestSizeResultProgressRejectsInvalidMetrics(t *testing.T) {
	for _, output := range []json.RawMessage{
		nil,
		[]byte(`not-json`),
		[]byte(`{"count":-1,"bytes":10}`),
		[]byte(`{"count":1,"bytes":-10}`),
	} {
		if progress, err := sizeResultProgress(output); err == nil {
			t.Fatalf("sizeResultProgress(%q) = %+v, want error", output, progress)
		}
	}
}

func TestExecutorAppliesVersionedRemoteConfigWithRedactedEvents(t *testing.T) {
	ctx := context.Background()
	state := openExecutorState(t)
	rclone := &fakeRclone{}
	logger, observed := loggingtest.New(t)
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	first := remoteConfigCommand("v1", &agentv1.RemoteConfig{
		Name: "火山云旧挂载点", Type: "s3", Parameters: map[string]string{
			"provider": "AWS", "access_key_id": "key", "secret_access_key": "do-not-leak",
		},
	})
	if _, err := executor.HandleCommand(ctx, "config-v1", first); err != nil {
		t.Fatal(err)
	}
	waitCommandCompleted(t, state, "config-v1")
	second := remoteConfigCommand("v2", &agentv1.RemoteConfig{
		Name: "new", Type: "sftp", Parameters: map[string]string{"host": "internal", "user": "sync", "pass": "also-secret"},
	})
	if _, err := executor.HandleCommand(ctx, "config-v2", second); err != nil {
		t.Fatal(err)
	}
	waitCommandCompleted(t, state, "config-v2")
	configState, err := state.RemoteConfigState(ctx)
	if err != nil || configState.EffectiveVersion != "v2" || configState.DesiredVersion != "" {
		t.Fatalf("config state=%+v err=%v", configState, err)
	}
	rclone.mu.Lock()
	created := append([]string(nil), rclone.created...)
	deleted := append([]string(nil), rclone.deleted...)
	rclone.mu.Unlock()
	if len(created) != 2 || created[0] != "火山云旧挂载点" || created[1] != "new" || len(deleted) != 1 || deleted[0] != "火山云旧挂载点" {
		t.Fatalf("config create=%v delete=%v", created, deleted)
	}
	events, err := state.ListEventsAfter(ctx, "agent-1", 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if bytes.Contains(event.Payload, []byte("do-not-leak")) || bytes.Contains(event.Payload, []byte("also-secret")) {
			t.Fatalf("config credential leaked in durable event %s", event.EventID)
		}
	}
	invalid := remoteConfigCommand("v3", &agentv1.RemoteConfig{
		Name: "bad", Type: "s3", Parameters: map[string]string{"arbitrary_secret": "hidden"},
	})
	if _, err := executor.HandleCommand(ctx, "config-invalid", invalid); err != nil {
		t.Fatal(err)
	}
	waitCommandCompleted(t, state, "config-invalid")
	configState, _ = state.RemoteConfigState(ctx)
	if configState.EffectiveVersion != "v2" {
		t.Fatalf("invalid config changed effective version to %q", configState.EffectiveVersion)
	}
	requireLogEntry(t, observed, "agent command processing", map[string]any{
		"command_id": "config-v1", "action": "update_remote_config", "attempt_id": "",
	})
	requireLogEntry(t, observed, "rclone remote config apply started", map[string]any{
		"command_id": "config-v2", "desired_version": "v2", "remotes": int64(1),
	})
	requireLogEntry(t, observed, "rclone remote config apply completed", map[string]any{
		"command_id": "config-v2", "effective_version": "v2", "remotes": int64(1),
	})
	requireLogEntry(t, observed, "agent command completed", map[string]any{
		"command_id": "config-v2", "action": "update_remote_config", "success": true,
	})
	for _, entry := range observed.All() {
		for _, secret := range []string{"do-not-leak", "also-secret", "hidden"} {
			if strings.Contains(fmt.Sprint(entry.ContextMap()), secret) {
				t.Fatalf("config credential %q leaked in Agent log %q: %v", secret, entry.Message, entry.ContextMap())
			}
		}
	}
}

// requireLogEntry asserts that at least one captured entry has the given
// message and carries every expected field value.
func requireLogEntry(t *testing.T, observed *observer.ObservedLogs, message string, want map[string]any) {
	t.Helper()
	entries := observed.FilterMessage(message).All()
	if len(entries) == 0 {
		t.Fatalf("Agent log is missing %q; captured messages: %v", message, observed.AllUntimed())
	}
	for _, entry := range entries {
		fields := entry.ContextMap()
		matched := true
		for key, value := range want {
			if fields[key] != value {
				matched = false
				break
			}
		}
		if matched {
			return
		}
	}
	t.Fatalf("Agent log %q does not carry fields %v; got %v", message, want, entries[0].ContextMap())
}

func TestValidRemoteNameUsesUnicodeRunes(t *testing.T) {
	for _, test := range []struct {
		name  string
		valid bool
	}{
		{name: "remote", valid: true},
		{name: "火山云旧挂载点", valid: true},
		{name: "阿里云public-data-a1", valid: true},
		{name: "中文 名称.1_2+copy@idc", valid: true},
		{name: strings.Repeat("存", maxRemoteNameRunes), valid: true},
		{name: "", valid: false},
		{name: "-中文", valid: false},
		{name: " 中文", valid: false},
		{name: "中文 ", valid: false},
		{name: "中文:remote", valid: false},
		{name: "中文/remote", valid: false},
		{name: "中文\nremote", valid: false},
		{name: "中文😀", valid: false},
		{name: strings.Repeat("存", maxRemoteNameRunes+1), valid: false},
		{name: string([]byte{0xff}), valid: false},
	} {
		t.Run(fmt.Sprintf("%q", test.name), func(t *testing.T) {
			if got := validRemoteName(test.name); got != test.valid {
				t.Fatalf("validRemoteName(%q)=%t, want %t", test.name, got, test.valid)
			}
		})
	}
}

func remoteConfigCommand(version string, remotes ...*agentv1.RemoteConfig) *agentv1.Command {
	action := &agentv1.UpdateRemoteConfig{RemoteConfigVersion: version, Remotes: remotes}
	payload, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(action)
	hash := sha256.Sum256(payload)
	action.ConfigHash = hash[:]
	return &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_CONFIG, SchedulerEpoch: 7,
		Action: &agentv1.Command_UpdateRemoteConfig{UpdateRemoteConfig: action},
	}
}

func startCommand() *agentv1.Command {
	return &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT, SchedulerEpoch: 7, AssignmentVersion: 3, AttemptId: "attempt-1",
		Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{SourceFs: "source:", DestinationFs: "destination:"}},
	}
}

func openExecutorState(t *testing.T) *agentstate.Store {
	t.Helper()
	state, err := agentstate.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = state.Close() })
	return state
}

// TestComponentsWithoutLoggerAreSilentBeforeSetup pins the pre-Setup fallback:
// a Client or Executor built without Config.Logger uses Nop, so it neither
// panics nor writes through the process-global logger. After logging.Setup,
// the constructors require an injected logger.
func TestComponentsWithoutLoggerAreSilentBeforeSetup(t *testing.T) {
	_, observed := loggingtest.New(t) // installs a global observer that must stay empty
	ctx := context.Background()
	state := openExecutorState(t)

	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	executor.logCtx(ctx).Info("executor default logger must be silent")
	executor.log().Warn("executor default logger must be silent")

	client, err := NewClient(ClientConfig{
		ServerAddress: "passthrough:///bufnet", WorkerID: "worker-1", AgentEpoch: "agent-1",
	}, state, executor)
	if err != nil {
		t.Fatal(err)
	}
	client.logCtx(ctx).Info("client default logger must be silent")
	client.log().Warn("client default logger must be silent")

	if entries := observed.All(); len(entries) != 0 {
		t.Fatalf("components without an injected logger wrote to the global logger: %v", entries)
	}
}

func waitAttemptState(t *testing.T, state *agentstate.Store, attemptID string, expected agentcontract.AgentAttemptState) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		attempt, err := state.GetAttempt(context.Background(), attemptID)
		if err == nil && attempt.State == expected {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	attempt, err := state.GetAttempt(context.Background(), attemptID)
	t.Fatalf("attempt did not reach %s: attempt=%+v err=%v", expected, attempt, err)
}

func waitCommandCompleted(t *testing.T, state *agentstate.Store, commandID string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		finished, err := state.CommandFinished(context.Background(), commandID)
		if err == nil && finished {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	status, err := state.CommandStatus(context.Background(), commandID)
	t.Fatalf("command %s did not complete: status=%q err=%v", commandID, status, err)
}

func assertEventTypes(t *testing.T, state *agentstate.Store, expected []string) {
	t.Helper()
	var events []agentstate.DurableEvent
	var err error
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		events, err = state.ListEventsAfter(context.Background(), "agent-1", 0, 100)
		if err == nil && len(events) >= len(expected) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(events) != len(expected) {
		t.Fatalf("event count=%d want=%d events=%+v", len(events), len(expected), events)
	}
	for i, event := range events {
		if event.EventType != expected[i] {
			t.Fatalf("event[%d]=%s want=%s", i, event.EventType, expected[i])
		}
		var decoded agentv1.Event
		if err := proto.Unmarshal(event.Payload, &decoded); err != nil || decoded.GetEventId() != event.EventID {
			t.Fatalf("decode event[%d]: id=%q err=%v", i, decoded.GetEventId(), err)
		}
	}
}

func TestWorkerErrorMapsKnownFilesystemFailures(t *testing.T) {
	tests := []struct {
		name string
		err  string
		want string
	}{
		{name: "read only", err: "open /sys/file.partial: read-only file system", want: "Destination storage is read-only."},
		{name: "permission", err: "mkdir /root/output: permission denied", want: "工作节点无权访问源端或目标端。"},
		{name: "missing", err: "directory not found", want: "The source or destination path does not exist."},
		{name: "space", err: "write output: no space left on device", want: "Destination storage has insufficient free space."},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			detail := workerError(agentv1.ErrorCode_ERROR_CODE_INTERNAL, "rclone_job", errors.New(test.err))
			if detail.GetUserMessage() != test.want || detail.GetTechnicalMessage() != test.err {
				t.Fatalf("detail = %+v", detail)
			}
		})
	}
}

func TestExecutorDeadlineUsesServerClock(t *testing.T) {
	executor := &Executor{}
	localNow := time.Now()
	executor.SetServerTime(localNow.Add(-10*time.Minute), localNow)
	if executor.serverNow().After(localNow.Add(-5 * time.Minute)) {
		t.Fatal("deadline valid on the Server clock was treated as expired")
	}
	if !executor.serverNow().After(localNow.Add(-11 * time.Minute)) {
		t.Fatal("deadline expired on the Server clock was treated as valid")
	}
}

// The snapshot exists to reconcile unfinished work after a reconnect, and the
// Server re-locks every attempt it is sent, so a long-lived Worker must not
// re-send its whole ACKed history (a production Worker sent 1874 per retry).
// A finished attempt with unACKed events stays in: if its terminal event never
// applies, the snapshot is what closes it on the Server.
func TestSnapshotCarriesOnlyUnfinishedAttempts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	command := startCommand()
	payload, err := proto.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(payload)

	// One finished attempt, one still running.
	for _, tc := range []struct {
		id    string
		state agentcontract.AgentAttemptState
	}{
		{id: "attempt-done", state: agentcontract.AgentAttemptSucceeded},
		{id: "attempt-live", state: agentcontract.AgentAttemptRunning},
	} {
		if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
			CommandID: "command-" + tc.id, PayloadHash: hash[:], Payload: payload,
		}, &agentstate.Attempt{
			AttemptID: tc.id, CommandID: "command-" + tc.id, WorkerID: "worker-1",
			AssignmentVersion: 3, SchedulerEpoch: 7, RcloneInstanceID: "rclone-1",
		}); err != nil {
			t.Fatal(err)
		}
		// Walk the legal path to the target state: received -> starting ->
		// running -> <target>.
		for i, to := range []agentcontract.AgentAttemptState{
			agentcontract.AgentAttemptStarting,
			agentcontract.AgentAttemptRunning,
			tc.state,
		} {
			if _, err := state.TransitionAttemptAndEnqueueEvent(ctx, agentstate.AttemptTransition{
				AttemptID: tc.id, To: to, Stage: "copying", AgentEpoch: "agent-1",
				EventID: fmt.Sprintf("event-%s-%d", tc.id, i), EventType: "job_running",
				CreatedAt: time.Now().UTC(),
			}); err != nil {
				t.Fatal(err)
			}
		}
	}

	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshotIDs := func() []string {
		snapshot, err := executor.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, item := range snapshot.GetAttempts() {
			ids = append(ids, item.GetAttemptId())
		}
		sort.Strings(ids)
		return ids
	}
	// Until the Server ACKs its events, the finished attempt is still reported:
	// the snapshot is the fallback if its terminal event never applies.
	if ids := snapshotIDs(); len(ids) != 2 || ids[0] != "attempt-done" || ids[1] != "attempt-live" {
		t.Fatalf("snapshot attempts before ACK = %v, want both", ids)
	}
	if _, err := state.AckEvents(ctx, "agent-1", 6); err != nil {
		t.Fatal(err)
	}
	if ids := snapshotIDs(); len(ids) != 1 || ids[0] != "attempt-live" {
		t.Fatalf("snapshot attempts after ACK = %v, want only the unfinished one", ids)
	}
}

// PruneFinishedAttempts ages on the attempt-log retention rather than a setting
// of its own: the attempt row gates QueryAttemptLogs, so a log that outlives its
// row is unreadable, and two knobs would only invite them to drift apart.
func TestPruneFinishedAttemptsFollowsAttemptLogRetention(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	command := startCommand()
	payload, err := proto.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(payload)

	const attemptID = "attempt-old"
	if _, err := state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "command-old", PayloadHash: hash[:], Payload: payload,
	}, &agentstate.Attempt{
		AttemptID: attemptID, CommandID: "command-old", WorkerID: "worker-1",
		AssignmentVersion: 3, SchedulerEpoch: 7, RcloneInstanceID: "rclone-1",
	}); err != nil {
		t.Fatal(err)
	}
	// Finished two days ago; walk the legal transition path to a terminal state.
	for i, to := range []agentcontract.AgentAttemptState{
		agentcontract.AgentAttemptStarting, agentcontract.AgentAttemptRunning, agentcontract.AgentAttemptSucceeded,
	} {
		if _, err := state.TransitionAttemptAndEnqueueEvent(ctx, agentstate.AttemptTransition{
			AttemptID: attemptID, To: to, Stage: "copying", AgentEpoch: "agent-1",
			EventID: fmt.Sprintf("event-old-%d", i), EventType: "job_running",
			CreatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := state.SetAttemptUpdatedAtForTest(ctx, attemptID, time.Now().UTC().Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}

	// Its events are still in the outbox, so the Server has not seen the result
	// yet: no retention may drop the attempt until they are ACKed.
	pinned, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
		AttemptLogRetention: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if removed, err := pinned.PruneFinishedAttempts(ctx); err != nil || removed != 0 {
		t.Fatalf("prune with unACKed events = %d, %v; want 0, nil", removed, err)
	}
	if _, err := state.AckEvents(ctx, "agent-1", 3); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name        string
		retention   time.Duration
		wantRemoved int
	}{
		{name: "retention longer than the attempt's age keeps it", retention: 7 * 24 * time.Hour, wantRemoved: 0},
		{name: "retention shorter than the attempt's age drops it", retention: 24 * time.Hour, wantRemoved: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
				WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
				AttemptLogRetention: tc.retention,
			})
			if err != nil {
				t.Fatal(err)
			}
			removed, err := executor.PruneFinishedAttempts(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if removed != tc.wantRemoved {
				t.Fatalf("removed = %d, want %d", removed, tc.wantRemoved)
			}
		})
	}
}

// A stopped job that exits cleanly (rclone returns success after SIGTERM) was
// reported as succeeded, so a cancelled task finalized as completed. The
// attempt must be canceled, while the command result stays successful: the
// command did not fail, it was stopped.
func TestExecutorStoppedJobExitingCleanlyIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &fakeRclone{success: true}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1", PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executor.HandleCommand(ctx, "command-start", startCommand()); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptRunning)

	stop := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT, SchedulerEpoch: 8, AssignmentSchedulerEpoch: 7,
		AssignmentVersion: 3, AttemptId: "attempt-1",
		Action: &agentv1.Command_StopJob{StopJob: &agentv1.StopJob{Reason: "test"}},
	}
	if _, err := executor.HandleCommand(ctx, "command-stop", stop); err != nil {
		t.Fatal(err)
	}
	waitAttemptState(t, state, "attempt-1", agentcontract.AgentAttemptCanceled)

	foundCanceled, foundStartResult, startSuccess := false, false, false
	var events []agentstate.DurableEvent
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !(foundCanceled && foundStartResult) {
		var err error
		events, err = state.ListEventsAfter(ctx, "agent-1", 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, durable := range events {
			foundCanceled = foundCanceled || durable.EventType == "job_canceled"
			if durable.EventType == "command_result" {
				var event agentv1.Event
				if proto.Unmarshal(durable.Payload, &event) == nil &&
					event.GetCommandResult().GetCommandId() == "command-start" {
					foundStartResult = true
					startSuccess = event.GetCommandResult().GetSuccess()
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !foundCanceled || !foundStartResult {
		t.Fatalf("canceled=%t start_result=%t (events=%d)", foundCanceled, foundStartResult, len(events))
	}
	if !startSuccess {
		t.Fatal("canceled start_copy command must report success=true: the stop we asked for is not a command failure")
	}
}

// A lost rclone result while a stop is in flight still carries an error
// detail. The command must stay failed; only a clean stop reports success.
func TestExecutorLostResultWhileStoppingKeepsCommandFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	require.NoError(t, err)

	cmd := startCommand()
	payload, err := proto.Marshal(cmd)
	require.NoError(t, err)
	hash := sha256.Sum256(payload)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "command-start", PayloadHash: hash[:], Payload: payload,
	}, &agentstate.Attempt{
		AttemptID: cmd.AttemptId, CommandID: "command-start", WorkerID: "worker-1",
		AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "rclone-1",
	})
	require.NoError(t, err)
	require.NoError(t, state.BeginExecution(ctx, agentstate.ExecutionIntent{
		AttemptID: cmd.AttemptId, CommandID: "command-start", AssignmentVersion: cmd.AssignmentVersion,
		SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "rclone-1", RcloneGroup: cmd.AttemptId,
	}))
	require.NoError(t, state.MarkRunning(ctx, cmd.AttemptId, "rclone-1", 42, time.Now()))
	_, err = state.TransitionAttemptAndEnqueueEvent(ctx, agentstate.AttemptTransition{
		AttemptID: cmd.AttemptId, To: agentcontract.AgentAttemptStopping, Stage: "stopping",
		AgentEpoch: "agent-1", EventID: "event-stop", EventType: "job_stopping", CreatedAt: time.Now().UTC(),
	})
	require.NoError(t, err)

	require.NoError(t, executor.finishObservedJob("command-start", cmd,
		&rcloneclient.JobStatus{ID: 42}, nil, nil, errors.New("rclone job not found")))

	events, err := state.ListEventsAfter(ctx, "agent-1", 0, 100)
	require.NoError(t, err)
	found := false
	for _, durable := range events {
		if durable.EventType != "command_result" {
			continue
		}
		var event agentv1.Event
		require.NoError(t, proto.Unmarshal(durable.Payload, &event))
		if event.GetCommandResult().GetCommandId() != "command-start" {
			continue
		}
		found = true
		require.False(t, event.GetCommandResult().GetSuccess())
		require.NotNil(t, event.GetCommandResult().GetError())
	}
	require.True(t, found)
}

func TestIsCancellationMatchesWrappedContextCanceled(t *testing.T) {
	for _, message := range []string{
		"canceled",
		"context canceled",
		"rclone: context canceled",
		"multi-thread copy: failed to write chunk: failed to upload chunk 102 with 67108864 bytes: operation error S3: UploadPart, https response error StatusCode: 0, RequestID: , HostID: , canceled, context canceled",
		"operation error S3: UploadPart, https response error StatusCode: 0, canceled, context canceled",
		"failed to upload: canceled",
		"failed to upload, canceled",
		"  CONTEXT CANCELED  ",
	} {
		if !isCancellation(message) {
			t.Errorf("isCancellation(%q) = false, want true", message)
		}
	}
	for _, message := range []string{
		"",
		"permission denied",
		"operation error S3: UploadPart: AccessDenied",
		"context deadline exceeded",
		"rclone job not found",
	} {
		if isCancellation(message) {
			t.Errorf("isCancellation(%q) = true, want false", message)
		}
	}
}

// rclone's multi-thread copy reports a canceled S3 UploadPart as
// "..., canceled, context canceled" (comma-separated, not ": context canceled").
// While stopping, that error must settle the attempt as canceled and keep the
// start command successful; otherwise the Server sees a failed shard and
// finalizes the user-canceled task as failed.
func TestExecutorStoppedJobWithCommaWrappedContextCanceledIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	executor, err := NewExecutor(ctx, state, &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	require.NoError(t, err)

	cmd := startCommand()
	payload, err := proto.Marshal(cmd)
	require.NoError(t, err)
	hash := sha256.Sum256(payload)
	_, err = state.ReceiveCommand(ctx, agentstate.CommandReceipt{
		CommandID: "command-start", PayloadHash: hash[:], Payload: payload,
	}, &agentstate.Attempt{
		AttemptID: cmd.AttemptId, CommandID: "command-start", WorkerID: "worker-1",
		AssignmentVersion: cmd.AssignmentVersion, SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "rclone-1",
	})
	require.NoError(t, err)
	require.NoError(t, state.BeginExecution(ctx, agentstate.ExecutionIntent{
		AttemptID: cmd.AttemptId, CommandID: "command-start", AssignmentVersion: cmd.AssignmentVersion,
		SchedulerEpoch: cmd.SchedulerEpoch, RcloneInstanceID: "rclone-1", RcloneGroup: cmd.AttemptId,
	}))
	require.NoError(t, state.MarkRunning(ctx, cmd.AttemptId, "rclone-1", 42, time.Now()))
	_, err = state.TransitionAttemptAndEnqueueEvent(ctx, agentstate.AttemptTransition{
		AttemptID: cmd.AttemptId, To: agentcontract.AgentAttemptStopping, Stage: "stopping",
		AgentEpoch: "agent-1", EventID: "event-stop", EventType: "job_stopping", CreatedAt: time.Now().UTC(),
	})
	require.NoError(t, err)

	canceledError := "multi-thread copy: failed to write chunk: failed to upload chunk 102 with 67108864 bytes: operation error S3: UploadPart, https response error StatusCode: 0, RequestID: , HostID: , canceled, context canceled"
	require.NoError(t, executor.finishObservedJob("command-start", cmd,
		&rcloneclient.JobStatus{ID: 42, Error: canceledError}, nil, nil, nil))

	attempt, err := state.GetAttempt(ctx, cmd.AttemptId)
	require.NoError(t, err)
	require.Equal(t, agentcontract.AgentAttemptCanceled, attempt.State)

	events, err := state.ListEventsAfter(ctx, "agent-1", 0, 100)
	require.NoError(t, err)
	foundCanceled, foundFailed, foundResult := false, false, false
	for _, durable := range events {
		foundCanceled = foundCanceled || durable.EventType == "job_canceled"
		foundFailed = foundFailed || durable.EventType == "job_failed"
		if durable.EventType != "command_result" {
			continue
		}
		var event agentv1.Event
		require.NoError(t, proto.Unmarshal(durable.Payload, &event))
		if event.GetCommandResult().GetCommandId() != "command-start" {
			continue
		}
		foundResult = true
		require.True(t, event.GetCommandResult().GetSuccess(), "a canceled start command must report success")
		require.Nil(t, event.GetCommandResult().GetError())
	}
	require.True(t, foundCanceled, "expected job_canceled event")
	require.False(t, foundFailed, "must not emit job_failed for a canceled job")
	require.True(t, foundResult, "expected command_result for command-start")
}
