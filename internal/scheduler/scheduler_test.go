package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/encoding/protojson"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/errtext"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/store"
)

type recordingAssignmentStore struct {
	params         store.CreateAssignmentAndCommandParams
	attemptCommand store.CreateAttemptCommandParams
	err            error
}

func TestDirectLocalOwnershipCapability(t *testing.T) {
	w := &model.Worker{AgentCapabilities: []string{agentcontract.IndependentRCDCapability}}
	if workerMatchesTransferPlan(w, transferPlan{mode: TransferModeDirectLocal}, false) || !workerMatchesTransferPlan(w, transferPlan{mode: TransferModeSourceLocal}, false) {
		t.Fatal("unprivileged daemon accepted direct local or rejected source local")
	}
	if !workerMatchesTransferPlan(w, transferPlan{mode: TransferModeDirectLocal}, true) {
		t.Fatal("unprivileged worker excluded from dry-run")
	}
	w.AgentCapabilities = append(w.AgentCapabilities, agentcontract.LocalOwnershipCapability)
	if !workerMatchesTransferPlan(w, transferPlan{mode: TransferModeDirectLocal}, false) {
		t.Fatal("capable daemon excluded")
	}
}

func (s *recordingAssignmentStore) CreateAssignmentAndCommand(_ context.Context, params store.CreateAssignmentAndCommandParams) error {
	s.params = params
	return s.err
}

func (s *recordingAssignmentStore) CreateAttemptCommand(_ context.Context, params store.CreateAttemptCommandParams) error {
	s.attemptCommand = params
	return s.err
}

func TestDispatchPersistsCompleteAgentAssignment(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st, WithMultiThreadCopy("256M", 4), WithCheckersRatio(2))
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 12})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-1", SourceFS: "source:", DestinationFS: "destination:", Transfers: 8,
		BWLimit: "10M", ConflictPolicy: model.ConflictOverwrite, Links: true, DryRun: true,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, // Direction removed,
		Paths: []string{"a.txt"}, Dirs: []string{"dir"}, Status: model.ShardStatusPending,
		Retries: 3, AssignmentVersion: 4,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	params := uow.params
	if params.LeaseKey != "primary" || params.LeaseOwner != "server-1" || params.SchedulerEpoch != 12 ||
		params.WorkerID != worker.ID || params.ShardID != shard.ID || params.AssignmentVersion != 5 || params.AttemptNumber != 5 ||
		params.AttemptID == "" || params.CommandID == "" || params.CommandType != "start_copy" {
		t.Fatalf("assignment = %+v", params)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy == nil || copy.GetSourceFs() != "source:" || copy.GetDestinationFs() != "destination:" ||
		copy.GetBandwidthLimit() != "10M" || copy.GetTransfers() != 8 || copy.GetCheckers() != 16 ||
		!copy.GetIgnoreTimes() || copy.GetMultiThreadCutoff() != "256M" || copy.GetMultiThreadStreams() != 4 ||
		len(copy.GetPaths()) != 1 || len(copy.GetDirectories()) != 1 || !copy.GetDryRun() {
		t.Fatalf("StartCopy = %+v", copy)
	}
	// links is only forwarded on direct_local; this task runs on a remote plan.
	if copy.GetLinks() {
		t.Fatalf("links must not be sent outside direct_local: %+v", copy)
	}
	if shard.Status != model.ShardStatusAssigned || shard.AttemptID != params.AttemptID || shard.SchedulerEpoch != 12 {
		t.Fatalf("shard = %+v", shard)
	}
}

// TestDispatchForwardsShardKnownFiles carries the scan's "these paths are
// confirmed regular files" fact to the Agent. Without it the Agent cannot tell
// an inline file list from a list that may contain directories, and must keep
// the expensive IncludeRule representation for both.
func TestDispatchForwardsShardKnownFiles(t *testing.T) {
	for _, tt := range []struct {
		name       string
		taskType   model.TaskType
		shardKnown bool
		want       bool
	}{
		{name: "confirmed files", shardKnown: true, want: true},
		{name: "unconfirmed paths", shardKnown: false, want: false},
		{name: "landing confirmed files", taskType: model.TaskTypeLanding, shardKnown: true, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			st := store.NewMemory()
			worker := &model.Worker{
				ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
				ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			}
			if err := st.RegisterWorker(worker); err != nil {
				t.Fatal(err)
			}
			uow := &recordingAssignmentStore{}
			sch := New(st)
			sch.ConfigureAgentDispatch(uow)
			sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
			sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
			task := &model.Task{
				ID: "task-1", TaskType: tt.taskType, SourceFS: "source:", DestinationFS: "destination:",
				CreatedAt: time.Now(), UpdatedAt: time.Now(),
			}
			shard := &model.Shard{
				ID: "shard-1", TaskID: task.ID, Paths: []string{"a.txt", "b.txt"},
				KnownFiles: tt.shardKnown, Status: model.ShardStatusPending,
			}
			if err := sch.Dispatch(context.Background(), task, shard); err != nil {
				t.Fatal(err)
			}
			var command agentv1.Command
			if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
				t.Fatal(err)
			}
			got := command.GetStartCopy().GetKnownFiles()
			if move := command.GetStartMove(); move != nil {
				got = move.GetKnownFiles()
			}
			if got != tt.want {
				t.Fatalf("command known_files = %t, want %t", got, tt.want)
			}
		})
	}
}

// TestDispatchThreadsRemoteNamesToRegionRewriter proves the fix wiring: the
// remote name parsed from each Task side reaches FsRegionRewriter intact, and
// swaps correctly with shard direction. Without this, the rewriter cannot key
// region/SFTP off the name and two remotes sharing a mount path collide.
func TestDispatchThreadsRemoteNamesToRegionRewriter(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	sch := New(st)
	sch.ConfigureAgentDispatch(&recordingAssignmentStore{})
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	var gotSrcRemote, gotDstRemote string
	sch.FsRegionRewriter = func(src, dst, srcRemote, dstRemote, _ string, _ TransferMode) (string, string, error) {
		gotSrcRemote, gotDstRemote = srcRemote, dstRemote
		return src, dst, nil
	}
	task := &model.Task{
		ID: "task-1", SourceFS: "sideA:data", DestinationFS: "sideB:data",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID,
		Paths: []string{"a.txt"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	if gotSrcRemote != "sideA" || gotDstRemote != "sideB" {
		t.Fatalf("rewriter got srcRemote=%q dstRemote=%q, want sideA/sideB",
			gotSrcRemote, gotDstRemote)
	}
}

// TestDispatchTaskMultiThreadStreamsOverridesGlobal verifies that a task-level
// MultiThreadStreams value takes precedence over the scheduler's global default.
func TestDispatchTaskMultiThreadStreamsOverridesGlobal(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st, WithMultiThreadCopy("256M", 8)) // global default 8
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-1", SourceFS: "source:", DestinationFS: "destination:",
		MultiThreadStreams: 16, // task override
		CreatedAt:          time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, // Direction removed,
		Paths: []string{"a.txt"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	if got := command.GetStartCopy().GetMultiThreadStreams(); got != 16 {
		t.Fatalf("MultiThreadStreams = %d, want 16 (task override beats global 8)", got)
	}
}

// TestDispatchFoldsSingleDirIntoFs verifies that a shard scoping exactly one
// directory (no explicit files, no manifest) is dispatched by pointing srcFs/
// dstFs directly at that subdirectory with no IncludeRule, instead of keeping
// the parent root and filtering. Filtering forces rclone to walk and exclude
// every sibling directory, which is O(N^2) across N single-dir shards.
func TestDispatchFoldsSingleDirIntoFs(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-1", SourceFS: "/mnt/src/parquet_data", DestinationFS: "/mnt/dst/parquet_data",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, // Direction removed,
		Dirs: []string{"ws_abc"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "/mnt/src/parquet_data/ws_abc" {
		t.Fatalf("SourceFs = %q, want folded subdir", copy.GetSourceFs())
	}
	if copy.GetDestinationFs() != "/mnt/dst/parquet_data/ws_abc" {
		t.Fatalf("DestinationFs = %q, want folded subdir", copy.GetDestinationFs())
	}
	if len(copy.GetDirectories()) != 0 {
		t.Fatalf("Directories = %v, want empty (folded into fs, no IncludeRule)", copy.GetDirectories())
	}
}

// Folding a single directory into a remote path also needs an explicit
// directory marker. A bucket path can share its name with an object; without
// the trailing slash rclone resolves the folded folder to that object and
// fails with "is a file not a directory".
func TestDispatchFoldsSingleDirIntoFsKeepsRemoteDirectoryMarker(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-s3-dir", SourceFS: "s3alias:test/usertmp/", DestinationFS: "/tmp",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID,
		Dirs: []string{"drs"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "s3alias:test/usertmp/drs/" {
		t.Fatalf("SourceFs = %q, want folded remote dir with trailing slash", copy.GetSourceFs())
	}
	if copy.GetDestinationFs() != "/tmp/drs" {
		t.Fatalf("DestinationFs = %q, want folded local dir without marker", copy.GetDestinationFs())
	}
	if len(copy.GetDirectories()) != 0 {
		t.Fatalf("Directories = %v, want empty (folded into fs)", copy.GetDirectories())
	}
}

// The folded destination path needs the same marker when the destination is a
// bucket path sharing a subdirectory's name with an object: rclone would
// otherwise read the unslashed destination as that object and refuse the copy.
func TestDispatchFoldsSingleDirIntoFsKeepsRemoteDestinationDirectoryMarker(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-s3-dst-dir", SourceFS: "/mnt/src/data", DestinationFS: "s3alias:test/usertmp/",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID,
		Dirs: []string{"drs"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "/mnt/src/data/drs" {
		t.Fatalf("SourceFs = %q, want folded local source without marker", copy.GetSourceFs())
	}
	if copy.GetDestinationFs() != "s3alias:test/usertmp/drs/" {
		t.Fatalf("DestinationFs = %q, want folded remote destination with trailing slash", copy.GetDestinationFs())
	}
}

// A single-file task's destination is always a directory. A destination bucket
// prefix entered without its trailing slash must still be marked when the
// scheduler folds the source file into parent + files-from.
func TestDispatchSingleFileMarksRemoteDestinationDirectory(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-s3-single-dst", SourceFS: "s3src:test/usertmp/0717_new.lst", DestinationFS: "s3dst:test/out",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID,
		Paths: []string{"s3src:test/usertmp/0717_new.lst"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "s3src:test/usertmp/" {
		t.Fatalf("SourceFs = %q, want marked source parent", copy.GetSourceFs())
	}
	if copy.GetDestinationFs() != "s3dst:test/out/" {
		t.Fatalf("DestinationFs = %q, want marked destination directory", copy.GetDestinationFs())
	}
}

// A file_list task whose paths are relative to a directory root (for example
// an inline capacity-sharding task) must keep that root an explicit directory
// even when source_fs omitted its trailing slash. Otherwise rclone resolves
// the root to a same-named object and the copy fails before applying filters.
func TestDispatchMarksRemoteDirectorySourceForRelativeFileShard(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-relative-file-list", SourceFS: "s3alias:test/usertmp/collide", DestinationFS: "/tmp/out",
		FilterType: model.FilterFileList, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID,
		Paths: []string{"child.txt", "nested/grandchild.txt"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "s3alias:test/usertmp/collide/" {
		t.Fatalf("SourceFs = %q, want directory-marked source root", copy.GetSourceFs())
	}
	if got := copy.GetPaths(); len(got) != 2 || got[0] != "child.txt" || got[1] != "nested/grandchild.txt" {
		t.Fatalf("Paths = %v, want relative file list unchanged", got)
	}
}

// A single-file source shard (its only path equals srcFs) folds into
// fs=parent + files-from=[leaf] so rclone copies the one file directly
// instead of trying to list a file as a directory.
func TestDispatchFoldsSingleFileSource(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-1", SourceFS: "/mnt/src/dir/file_902.bin", DestinationFS: "/mnt/dst/dir",
		FilterType: model.FilterFileList, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, // Direction removed,
		Paths: []string{"/mnt/src/dir/file_902.bin"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "/mnt/src/dir" {
		t.Fatalf("SourceFs = %q, want parent dir", copy.GetSourceFs())
	}
	if got := copy.GetPaths(); len(got) != 1 || got[0] != "file_902.bin" {
		t.Fatalf("Paths = %v, want [file_902.bin]", got)
	}
	if !copy.GetKnownFiles() {
		t.Fatal("single-file fold must set KnownFiles")
	}
	// The shard row itself must not be mutated by the fold.
	if len(shard.Paths) != 1 || shard.Paths[0] != "/mnt/src/dir/file_902.bin" {
		t.Fatalf("shard.Paths mutated = %v", shard.Paths)
	}
}

// A single file under an S3 prefix that shares its name with an object still
// needs its parent to be an explicit directory. Without the trailing slash
// rclone resolves the parent to the same-named object and fails with
// "is a file not a directory".
func TestDispatchFoldsSingleFileSourceKeepsRemoteParentDirectoryMarker(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-remote-file", SourceFS: "s3alias:test/usertmp/0717_new.lst", DestinationFS: "/tmp",
		FilterType: model.FilterFileList, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID,
		Paths: []string{"s3alias:test/usertmp/0717_new.lst"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "s3alias:test/usertmp/" {
		t.Fatalf("SourceFs = %q, want parent dir with trailing slash", copy.GetSourceFs())
	}
	if got := copy.GetPaths(); len(got) != 1 || got[0] != "0717_new.lst" {
		t.Fatalf("Paths = %v, want [0717_new.lst]", got)
	}
	if !copy.GetKnownFiles() {
		t.Fatal("single-file fold must set KnownFiles")
	}
}

// A dir_list root-file shard carries relative file names (not the full
// source path), so it must NOT be mistaken for a single-file source even
// when it holds exactly one path.
func TestDispatchDoesNotFoldDirListRootFileShard(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }
	task := &model.Task{
		ID: "task-1", SourceFS: "/mnt/src/dataset", DestinationFS: "/mnt/dst/dataset",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, // Direction removed,
		Paths: []string{"root_file.bin"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetSourceFs() != "/mnt/src/dataset" {
		t.Fatalf("SourceFs = %q, want unchanged source dir", copy.GetSourceFs())
	}
	if got := copy.GetPaths(); len(got) != 1 || got[0] != "root_file.bin" {
		t.Fatalf("Paths = %v, want [root_file.bin] unchanged", got)
	}
}

func TestDispatchInsightFoldsSingleDirWithoutDestination(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) {
		if dst != "" {
			t.Fatalf("insight destination should stay empty, got %q", dst)
		}
		return src, dst, nil
	}
	task := &model.Task{
		ID: "insight-1", TaskType: model.TaskTypeInsight, SourceFS: "/mnt/source",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, // Direction removed,
		Dirs: []string{"0720"}, Status: model.ShardStatusPending,
	}
	if err := sch.Dispatch(context.Background(), task, shard); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	size := command.GetStartSize()
	if size == nil {
		t.Fatalf("command action = %T, want StartSize", command.GetAction())
	}
	if size.GetFs() != "/mnt/source/0720" {
		t.Fatalf("StartSize Fs = %q, want folded source directory", size.GetFs())
	}
	if len(size.GetDirectories()) != 0 {
		t.Fatalf("StartSize directories = %v, want empty after folding", size.GetDirectories())
	}
}

func TestStopTaskQueuesFencedAgentCommandAcrossPrimaryEpoch(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{ID: "worker-1", ConnectionState: "connected", SchedulingState: "enabled"}
	shard := &model.Shard{
		ID: "shard-1", TaskID: "task-1", WorkerID: worker.ID, Status: model.ShardStatusRunning,
		AttemptID: "attempt-1", AssignmentVersion: 3, SchedulerEpoch: 7,
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-2", Epoch: 8})
	if stopped, err := sch.StopTask("task-1", "canceled by user"); err != nil || stopped != 1 {
		t.Fatalf("stopped = %d, err = %v, want 1", stopped, err)
	}
	params := uow.attemptCommand
	if params.SchedulerEpoch != 8 || params.AssignmentSchedulerEpoch != 7 || params.AssignmentVersion != 3 ||
		params.AttemptID != "attempt-1" || params.CommandType != "stop_job" {
		t.Fatalf("stop command = %+v", params)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	if command.GetSchedulerEpoch() != 8 || command.GetAssignmentSchedulerEpoch() != 7 || command.GetStopJob() == nil {
		t.Fatalf("decoded stop command = %+v", &command)
	}
	if current, _ := st.GetShard(shard.ID); current.Status != model.ShardStatusRunning {
		t.Fatalf("shard was made terminal before Agent confirmation: %+v", current)
	}
}

func TestStopTaskKeepsActiveAgentWorkCancelingUntilDurableResult(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Status: model.TaskStatusCanceling}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, WorkerID: "worker-1", Status: model.ShardStatusRunning,
		AttemptID: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: 7,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(&model.Worker{ID: shard.WorkerID, ConnectionState: "connected", SchedulingState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 8})

	if stopped, err := sch.StopTask(task.ID, "canceled by user"); err != nil || stopped != 1 {
		t.Fatalf("stopped = %d, err = %v, want 1", stopped, err)
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("task status = %s, want canceling before Agent terminal event", stored.Status)
	}
	storedShard, _ := st.GetShard(shard.ID)
	if storedShard.Status != model.ShardStatusRunning {
		t.Fatalf("shard status = %s, want running before Agent terminal event", storedShard.Status)
	}
}

func TestHandleAgentAttemptUpdateHonorsCommittedRetryDecision(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "t", Status: model.TaskStatusRunning}
	shard := &model.Shard{ID: "s", TaskID: task.ID, AttemptID: "a", Status: model.ShardStatusFailed}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	// The previous primary exhausted its configured budget. The new primary
	// may have a different limit when its terminal notification arrives.
	New(st, WithMaxRetries(5)).HandleAgentAttemptUpdate(store.AcceptDurableEventResult{
		TaskID: task.ID, ShardID: shard.ID, AttemptID: shard.AttemptID, AttemptState: agentcontract.ServerAttemptFailed, RetryDecided: true,
	})
	got, _ := st.GetTask(task.ID)
	if got.Status != model.TaskStatusFailed {
		t.Fatalf("task = %s, want failed", got.Status)
	}
	gotShard, _ := st.GetShard(shard.ID)
	if gotShard.Status != model.ShardStatusFailed || gotShard.Retries != 0 {
		t.Fatalf("retried a settled attempt: %+v", gotShard)
	}
}

// The independent-RCD terminal transaction decides the retry itself and sets
// RetryDecided, so HandleAgentAttemptUpdate never reaches failOrRetryShard.
// Before this, neither the attempt failure nor the task outcome was logged,
// which left a 168-attempt failure with no Server log line at all.
func TestHandleAgentAttemptUpdateLogsCommittedFailureAndTaskOutcome(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "t", Name: "copy-pp-new", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning}
	shard := &model.Shard{
		ID: "s", TaskID: task.ID, AttemptID: "a", Status: model.ShardStatusFailed,
		PathPrefix: "232292143", Retries: 3,
		LastError: "工作节点操作失败。",
		ErrorDetail: map[string]any{
			"user_message":      "工作节点操作失败。",
			"technical_message": "is a file not a directory",
			"code":              "ERROR_CODE_INTERNAL",
		},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	core, observed := observer.New(zapcore.DebugLevel)
	New(st, WithLogger(zap.New(core))).HandleAgentAttemptUpdate(store.AcceptDurableEventResult{
		TaskID: task.ID, ShardID: shard.ID, AttemptID: shard.AttemptID, WorkerID: "worker-a",
		AttemptState: agentcontract.ServerAttemptFailed, RetryDecided: true,
	})

	attempts := observed.FilterMessage("scheduler: Agent attempt failed; shard terminal").All()
	require.Len(t, attempts, 1)
	fields := attempts[0].ContextMap()
	require.Equal(t, "t", fields["task_id"])
	require.Equal(t, "s", fields["shard_id"])
	require.Equal(t, "232292143", fields["path_prefix"])
	require.Equal(t, "worker-a", fields["worker_id"])
	require.Equal(t, "is a file not a directory", fields["technical_message"])
	require.Equal(t, "ERROR_CODE_INTERNAL", fields["error_code"])
	require.Equal(t, int64(3), fields["retries"])

	finalized := observed.FilterMessage("scheduler: task finalized as failed").All()
	require.Len(t, finalized, 1)
	ff := finalized[0].ContextMap()
	require.Equal(t, "failed", ff["status"])
	require.Equal(t, int64(1), ff["shards_total"])
	require.Equal(t, int64(1), ff["shards_failed"])
}

// A failed attempt that still has retry budget is requeued by the store
// transaction (shard status back to pending, RetryDecided set). That routed the
// event away from failOrRetryShard and used to log nothing; the requeued line
// must carry the Agent's cause like the terminal one.
func TestHandleAgentAttemptUpdateLogsRequeuedAttempt(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "t", Name: "copy-pp", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning}
	shard := &model.Shard{
		ID: "s", TaskID: task.ID, AttemptID: "a", Status: model.ShardStatusPending, Retries: 1,
		LastError: "工作节点操作失败。",
		ErrorDetail: map[string]any{
			"user_message":      "工作节点操作失败。",
			"technical_message": "is a file not a directory",
			"code":              "ERROR_CODE_INTERNAL",
		},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	core, observed := observer.New(zapcore.DebugLevel)
	New(st, WithMaxRetries(3), WithLogger(zap.New(core))).HandleAgentAttemptUpdate(store.AcceptDurableEventResult{
		TaskID: task.ID, ShardID: shard.ID, AttemptID: shard.AttemptID, WorkerID: "worker-a",
		AttemptState: agentcontract.ServerAttemptFailed, RetryDecided: true,
	})

	entries := observed.FilterMessage("scheduler: Agent attempt failed; shard requeued").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, "t", fields["task_id"])
	require.Equal(t, "is a file not a directory", fields["technical_message"])
	require.Equal(t, "a", fields["attempt_id"])
}

// A stop that lands before scanning created any shard takes maybeFinalizeTask's
// early no-shards branch, which returns before the normal terminal log. It must
// still leave the terminal line: it is the only record that task will ever get.
func TestMaybeFinalizeTaskLogsZeroShardCancellation(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "t", Name: "canceled before scan", TaskType: model.TaskTypeSync, Status: model.TaskStatusCanceling}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	core, observed := observer.New(zapcore.DebugLevel)
	New(st, WithLogger(zap.New(core))).maybeFinalizeTask(task.ID)

	got, _ := st.GetTask(task.ID)
	require.Equal(t, model.TaskStatusCanceled, got.Status)
	entries := observed.FilterMessage("scheduler: task finalized").All()
	require.Len(t, entries, 1)
	require.Equal(t, "canceled", entries[0].ContextMap()["status"])
}

// Interrupted shards during a user stop are the abort's side effect, not an
// incident; they must not be logged at Error alongside real failures.
func TestHandleAgentAttemptUpdateLogsStoppingTaskAtInfo(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "t", Status: model.TaskStatusCanceling}
	shard := &model.Shard{
		ID: "s", TaskID: task.ID, AttemptID: "a", Status: model.ShardStatusInterrupted,
		ErrorDetail: map[string]any{"technical_message": "context canceled"},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	core, observed := observer.New(zapcore.DebugLevel)
	New(st, WithLogger(zap.New(core))).HandleAgentAttemptUpdate(store.AcceptDurableEventResult{
		TaskID: task.ID, ShardID: shard.ID, AttemptID: shard.AttemptID, WorkerID: "worker-a",
		AttemptState: agentcontract.ServerAttemptInterrupted, RetryDecided: true,
	})
	entries := observed.FilterMessage("scheduler: Agent attempt ended while task is stopping").All()
	require.Len(t, entries, 1)
	require.Equal(t, zapcore.InfoLevel, entries[0].Level)
	require.Empty(t, observed.FilterMessage("scheduler: Agent attempt failed; shard terminal").All())
}

// If the terminal write fails the task is still live; the finalized line must
// not be emitted, or operators would take a "task failed" log for the truth.
func TestMaybeFinalizeTaskDoesNotLogWhenTerminalWriteFails(t *testing.T) {
	mem := store.NewMemory()
	task := &model.Task{ID: "t", Status: model.TaskStatusRunning}
	if err := mem.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := mem.CreateShard(&model.Shard{ID: "s", TaskID: task.ID, Status: model.ShardStatusSucceeded}); err != nil {
		t.Fatal(err)
	}
	core, observed := observer.New(zapcore.DebugLevel)
	sch := New(&finalizeFailingStore{Memory: mem, err: errors.New("write rejected")}, WithLogger(zap.New(core)))
	sch.maybeFinalizeTask(task.ID)

	require.Empty(t, observed.FilterMessage("scheduler: task finalized").All())
	require.Empty(t, observed.FilterMessage("scheduler: task finalized as failed").All())
	failures := observed.FilterMessage("scheduler: persisting the task terminal result failed").All()
	require.Len(t, failures, 1)
	require.Equal(t, "write rejected", failures[0].ContextMap()["error"])
	if got, _ := mem.GetTask(task.ID); got.Status == model.TaskStatusCompleted {
		t.Fatal("store wrote a terminal status despite the injected failure")
	}
}

// failOrRetryShard owns the retry decision on the non-independent-RCD path and
// used to log only shards.last_error, the generic "工作节点操作失败。"
// summary. It must carry the Agent's real cause from ErrorDetail too.
func TestFailOrRetryShardLogsAgentErrorDetail(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "t", Status: model.TaskStatusRunning}
	shard := &model.Shard{
		ID: "s", TaskID: task.ID, AttemptID: "a", WorkerID: "worker-a",
		Status: model.ShardStatusFailed, LastError: "工作节点操作失败。",
		ErrorDetail: map[string]any{
			"user_message":      "工作节点操作失败。",
			"technical_message": "is a file not a directory",
			"code":              "ERROR_CODE_INTERNAL",
		},
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	core, observed := observer.New(zapcore.DebugLevel)
	sch := New(st, WithMaxRetries(3), WithLogger(zap.New(core)))
	sch.failOrRetryShard(task, shard, shard.LastError)

	entries := observed.FilterMessage("scheduler: shard failed; retrying").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, "a", fields["attempt_id"])
	require.Equal(t, "worker-a", fields["worker_id"])
	require.Equal(t, "is a file not a directory", fields["technical_message"])
	require.Equal(t, "ERROR_CODE_INTERNAL", fields["error_code"])
}

// Both failure paths route error text through errtext.Redact. Error text comes
// from the Agent (rclone's technical_message especially) and may embed signed
// URLs or inline credentials; the stored error_detail keeps the original, but
// the log must not.
func TestAttemptFailureFieldsRedactErrorText(t *testing.T) {
	signed := "GET https://bucket/x?X-Amz-Signature=abc failed"
	want := "GET https://bucket/x?X-Amz-Signature=[REDACTED] failed"
	shard := &model.Shard{
		ID: "s", TaskID: "t", LastError: sig("last_error"),
		ErrorDetail: map[string]any{
			"user_message":      sig("user"),
			"technical_message": signed,
			"code":              "ERROR_CODE_INTERNAL",
		},
	}
	fields := attemptFailureFields(&model.Task{ID: "t"}, shard, "w", "a")
	got := make(map[string]any, len(fields))
	for _, f := range fields {
		got[f.Key] = f.String
	}
	require.Equal(t, want, got["technical_message"])
	require.Equal(t, "user ?token=[REDACTED]", got["user_message"])
	require.Equal(t, "last_error ?token=[REDACTED]", got["last_error"])
	require.Equal(t, "ERROR_CODE_INTERNAL", got["error_code"])
}

// sig returns text that errtext.Redact must mask via its signed-URL rule.
func sig(kind string) string { return kind + " ?token=secret" }

func TestCancelingTaskFinalizesOnlyFromActualShardTerminalState(t *testing.T) {
	tests := []struct {
		name         string
		shardStatus  model.ShardStatus
		attemptState agentcontract.ServerAttemptState
		wantTask     model.TaskStatus
	}{
		{name: "durable job canceled", shardStatus: model.ShardStatusCanceled, attemptState: agentcontract.ServerAttemptCanceled, wantTask: model.TaskStatusCanceled},
		{name: "job won completion race", shardStatus: model.ShardStatusSucceeded, attemptState: agentcontract.ServerAttemptSucceeded, wantTask: model.TaskStatusCompleted},
		{name: "job failed while canceling", shardStatus: model.ShardStatusFailed, attemptState: agentcontract.ServerAttemptFailed, wantTask: model.TaskStatusFailed},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			st := store.NewMemory()
			task := &model.Task{ID: "task-1", Status: model.TaskStatusCanceling}
			shard := &model.Shard{ID: "shard-1", TaskID: task.ID, WorkerID: "worker-1", Status: test.shardStatus}
			if test.shardStatus == model.ShardStatusFailed {
				shard.LastError = "cancel failed"
			}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			if err := st.CreateShard(shard); err != nil {
				t.Fatal(err)
			}

			New(st).HandleAgentAttemptUpdate(store.AcceptDurableEventResult{
				TaskID: task.ID, ShardID: shard.ID, WorkerID: shard.WorkerID, AttemptState: test.attemptState,
			})

			stored, _ := st.GetTask(task.ID)
			if stored.Status != test.wantTask {
				t.Fatalf("task status = %s, want %s", stored.Status, test.wantTask)
			}
			if test.wantTask == model.TaskStatusFailed && stored.LastError != "cancel failed" {
				t.Fatalf("task last_error = %q", stored.LastError)
			}
		})
	}
}

// A reverted scan manifest is a stopped run: its retained shards must never be
// retried. A failed/interrupted attempt arriving after the rollback used to go
// through failOrRetryShard, which requeued the shard to pending. Nothing
// dispatches a pending shard of a failed task (ListPendingShards only selects
// running tasks), so TaskHasLiveShards stayed true forever and every rescan was
// rejected.
func TestHandleAgentAttemptUpdateCancelsRevertedScanShard(t *testing.T) {
	tests := []struct {
		name         string
		shardStatus  model.ShardStatus
		attemptState agentcontract.ServerAttemptState
	}{
		{name: "failed", shardStatus: model.ShardStatusFailed, attemptState: agentcontract.ServerAttemptFailed},
		{name: "interrupted", shardStatus: model.ShardStatusInterrupted, attemptState: agentcontract.ServerAttemptInterrupted},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			st := store.NewMemory()
			task := &model.Task{
				ID: "task-revert", Status: model.TaskStatusFailed,
				ManifestState: model.ManifestStateReverted,
			}
			shard := &model.Shard{
				ID: "shard-1", TaskID: task.ID, Status: test.shardStatus,
				LastError: "job failed during rollback",
			}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			if err := st.CreateShard(shard); err != nil {
				t.Fatal(err)
			}

			New(st).HandleAgentAttemptUpdate(store.AcceptDurableEventResult{
				TaskID: task.ID, ShardID: shard.ID, AttemptState: test.attemptState,
			})

			stored, _ := st.GetShard(shard.ID)
			if stored.Status != model.ShardStatusCanceled {
				t.Fatalf("shard status = %s, want canceled (never requeued)", stored.Status)
			}
			if stored.Retries != 0 || stored.LastError != "" {
				t.Fatalf("canceled shard = retries %d last_error %q, want a clean cancel", stored.Retries, stored.LastError)
			}
			live, err := st.TaskHasLiveShards(task.ID)
			if err != nil {
				t.Fatalf("TaskHasLiveShards: %v", err)
			}
			if live {
				t.Fatal("stale shard still counts as live; the next rescan would stay blocked")
			}
		})
	}
}

// Orphaned pending shards of a stopped task are invisible to the normal
// recovery queries (they only select running tasks). The sweep cancels them; a
// running task's work must not be touched. Unknown shards are left alone: the
// Agent-side job may still be running, and its queued stop command must reach
// it after reconnect.
func TestCancelStoppedTaskPendingShards(t *testing.T) {
	st := store.NewMemory()
	reverted := &model.Task{ID: "task-revert", Status: model.TaskStatusFailed, ManifestState: model.ManifestStateReverted}
	running := &model.Task{ID: "task-running", Status: model.TaskStatusRunning}
	for _, task := range []*model.Task{reverted, running} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	for _, shard := range []*model.Shard{
		{ID: "stale-pending", TaskID: reverted.ID, Status: model.ShardStatusPending, LastError: "waiting"},
		{ID: "stale-unknown", TaskID: reverted.ID, Status: model.ShardStatusUnknown, LastError: "worker offline"},
		{ID: "live", TaskID: running.ID, Status: model.ShardStatusPending},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}

	New(st).cancelStoppedTaskPendingShards()

	stale, _ := st.GetShard("stale-pending")
	if stale.Status != model.ShardStatusCanceled || stale.LastError != "" || stale.FinishedAt == nil {
		t.Fatalf("orphaned pending shard = %+v, want canceled", stale)
	}
	unknown, _ := st.GetShard("stale-unknown")
	if unknown.Status != model.ShardStatusUnknown || unknown.LastError != "worker offline" {
		t.Fatalf("unknown shard = %+v, want it left for Agent reconnect reconciliation", unknown)
	}
	if live, _ := st.GetShard("live"); live.Status != model.ShardStatusPending {
		t.Fatalf("running task's pending shard = %s, want pending", live.Status)
	}
}

func TestCancelFailureOrUnknownDoesNotFabricateCanceledTask(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Status: model.TaskStatusCanceling}
	shard := &model.Shard{ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusUnknown}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}

	New(st).HandleAgentAttemptUpdate(store.AcceptDurableEventResult{
		TaskID: task.ID, ShardID: shard.ID, AttemptState: agentcontract.ServerAttemptUnknown,
	})
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("task status = %s, want canceling after unknown cancellation result", stored.Status)
	}
}

// shardReadFailingStore makes the summary page read fail so a test can prove
// StopTask and finalize surface a transient database error instead of acting on
// an empty shard list.
type shardReadFailingStore struct {
	*store.Memory
	err error
}

func (s *shardReadFailingStore) ListShardSummariesByTaskPage(string, int, int, []string, string, string) ([]*model.Shard, int, error) {
	return nil, 0, s.err
}

// A failed shard read must not look like "no active shards": pending shards are
// canceled first, so swallowing the error would report success while the
// in-flight shards keep running. StopTask must return the read error.
func TestStopTaskReportsShardReadFailure(t *testing.T) {
	mem := store.NewMemory()
	task := &model.Task{ID: "task-read-fail", Status: model.TaskStatusCanceling}
	if err := mem.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "pending", TaskID: task.ID, Status: model.ShardStatusPending},
		{ID: "active", TaskID: task.ID, Status: model.ShardStatusRunning, AttemptID: "attempt", WorkerID: "worker"},
	} {
		if err := mem.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	readErr := errors.New("database unavailable")
	sch := New(&shardReadFailingStore{Memory: mem, err: readErr})
	if _, err := sch.StopTask(task.ID, "canceled by user"); !errors.Is(err, readErr) {
		t.Fatalf("StopTask error = %v, want the shard read failure", err)
	}
	// The read failure must not have silently finalized the task.
	if stored, _ := mem.GetTask(task.ID); stored.Status != model.TaskStatusCanceling {
		t.Fatalf("task status = %s, want it left canceling for a later retry", stored.Status)
	}
}

// shardLoadFailingStore makes the full-row reload of one active shard fail so a
// test can prove StopTask does not mistake a read failure for a vanished row.
type shardLoadFailingStore struct {
	*store.Memory
	shardID string
	err     error
}

func (s *shardLoadFailingStore) LoadShard(id string) (*model.Shard, bool, error) {
	if id == s.shardID {
		return nil, false, s.err
	}
	return s.Memory.LoadShard(id)
}

// An active shard without an attempt is canceled by reloading the full row.
// That read must surface its failure: treating it as "row gone" would skip the
// shard and report a clean stop while it keeps running.
func TestStopTaskReportsActiveShardReloadFailure(t *testing.T) {
	mem := store.NewMemory()
	task := &model.Task{ID: "task-reload-fail", Status: model.TaskStatusCanceling}
	if err := mem.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{ID: "assigned", TaskID: task.ID, Status: model.ShardStatusAssigned, WorkerID: "worker"}
	if err := mem.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	readErr := errors.New("database unavailable")
	sch := New(&shardLoadFailingStore{Memory: mem, shardID: shard.ID, err: readErr})
	if _, err := sch.StopTask(task.ID, "canceled by user"); !errors.Is(err, readErr) {
		t.Fatalf("StopTask error = %v, want the shard reload failure", err)
	}
	if stored, _ := mem.GetShard(shard.ID); stored.Status != model.ShardStatusAssigned {
		t.Fatalf("shard status = %s, want it left active for a later retry", stored.Status)
	}
}

func TestStopTaskCancelsNeverDispatchedWorkImmediately(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Status: model.TaskStatusCanceling}
	shard := &model.Shard{ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusPending}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}

	if stopped, err := New(st).StopTask(task.ID, "canceled by user"); err != nil || stopped != 1 {
		t.Fatalf("stopped = %d, err = %v, want 1", stopped, err)
	}
	storedTask, _ := st.GetTask(task.ID)
	storedShard, _ := st.GetShard(shard.ID)
	if storedTask.Status != model.TaskStatusCanceled || storedShard.Status != model.ShardStatusCanceled {
		t.Fatalf("task=%s shard=%s, want canceled/canceled", storedTask.Status, storedShard.Status)
	}
}

func TestCleanupDeletingTaskWaitsForTerminalShard(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-delete", Status: model.TaskStatusDeleting}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{ID: "shard-delete", TaskID: task.ID, Status: model.ShardStatusRunning}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	var deleted *model.Task
	sch := New(st)
	sch.OnTaskDeleted = func(task *model.Task) {
		deleted = task
	}
	sch.CleanupDeletingTasks()
	if _, ok := st.GetTask(task.ID); !ok {
		t.Fatal("deleting task was removed while shard was active")
	}
	shard.Status = model.ShardStatusCanceled
	if err := st.UpdateShard(shard); err != nil {
		t.Fatal(err)
	}
	sch.CleanupDeletingTasks()
	if _, ok := st.GetTask(task.ID); ok {
		t.Fatal("terminal deleting task was not cleaned up")
	}
	if deleted == nil || deleted.ID != task.ID {
		t.Fatalf("deleted callback = %+v, want task %s", deleted, task.ID)
	}
}

func createTestRemote(t *testing.T, st *store.Memory, remote *model.Remote) {
	t.Helper()
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
}

func registerTestWorker(t *testing.T, st *store.Memory, id, region string, activeShards int) {
	t.Helper()
	if err := st.RegisterWorker(&model.Worker{
		ID:              id,
		Region:          region,
		ConnectionState: "connected",
		SchedulingState: "enabled",
		ActiveShards:    activeShards,
	}); err != nil {
		t.Fatal(err)
	}
}

// createEnumRemote builds one side's remote for the exhaustive transferPlans
// matrix below: an s3 remote, a plain filesystem remote, or a filesystem remote
// with SFTP enabled, in the given region.
func createEnumRemote(t *testing.T, st *store.Memory, name, typ, region string, sftp bool) {
	t.Helper()
	params := map[string]string{dmRegionKey: region}
	var mounts []string
	if typ == "local" {
		mounts = []string{"/mnt/" + name}
		if sftp {
			params[model.SFTPEnabledParamKey] = "true"
			params["host"] = "h"
			params["user"] = "root"
			params["root"] = "/mnt/" + name
		} else {
			params["root"] = "/mnt/" + name
		}
	}
	createTestRemote(t, st, &model.Remote{ID: name, Name: name, Type: typ, Params: params, MountPoints: mounts})
}

// TestTransferPlansMatrix exhaustively pins the transfer-plan output for every
// source/destination storage-kind × region × SFTP combination after the SFTP
// remote type was folded into the filesystem (local) type. "want" is the exact
// ordered plan list ("mode@region"); an empty want means no feasible path (the
// task is rejected at creation by TaskHasFeasibleTransferPlan).
func TestTransferPlansMatrix(t *testing.T) {
	cases := []struct {
		name               string
		srcType, srcRegion string
		srcSFTP            bool
		dstType, dstRegion string
		dstSFTP            bool
		want               []string
	}{
		{"A xregion pureLocal->pureLocal (no bridge)", "local", "ra", false, "local", "rb", false, nil},
		{"B xregion pureLocal->fs+sftp", "local", "ra", false, "local", "rb", true, []string{"source_local@ra"}},
		{"C xregion fs+sftp->pureLocal", "local", "ra", true, "local", "rb", false, []string{"destination_local@rb"}},
		{"D xregion fs+sftp->fs+sftp (no dual-SFTP)", "local", "ra", true, "local", "rb", true, []string{"destination_local@rb", "source_local@ra"}},
		{"E sameregion pureLocal->pureLocal", "local", "ra", false, "local", "ra", false, []string{"direct_local@ra"}},
		{"F sameregion fs+sftp->fs+sftp (no dual-SFTP)", "local", "ra", true, "local", "ra", true, []string{"direct_local@ra"}},
		{"G s3->pureLocal (forced local, no SFTP)", "s3", "ra", false, "local", "rb", false, []string{"destination_local@rb"}},
		{"H s3->fs+sftp (forced local, no SFTP)", "s3", "ra", false, "local", "rb", true, []string{"destination_local@rb"}},
		{"I s3->s3", "s3", "ra", false, "s3", "rb", false, []string{"remote@rb"}},
		{"J pureLocal->s3 (forced local, no SFTP)", "local", "ra", false, "s3", "rb", false, []string{"source_local@ra"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			st := store.NewMemory()
			createEnumRemote(t, st, "src", c.srcType, c.srcRegion, c.srcSFTP)
			createEnumRemote(t, st, "dst", c.dstType, c.dstRegion, c.dstSFTP)
			sch := New(st)
			task := &model.Task{SourceFS: "src:in", DestinationFS: "dst:out"}
			plans := sch.transferPlans(task)
			got := make([]string, len(plans))
			for i, p := range plans {
				got[i] = fmt.Sprintf("%s@%s", p.mode, p.region)
			}
			if len(got) != len(c.want) {
				t.Fatalf("plans = %v, want %v", got, c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Fatalf("plans = %v, want %v", got, c.want)
				}
			}
			// Feasibility must agree with plan emptiness.
			if feasible := sch.TaskHasFeasibleTransferPlan(task); feasible != (len(c.want) > 0) {
				t.Fatalf("TaskHasFeasibleTransferPlan = %v, want %v", feasible, len(c.want) > 0)
			}
		})
	}
}

// TestPlanWaitMessage pins the wording shown in the UI while a feasible task
// waits for a Worker: it must name the region(s), not read like a configuration
// error.
func TestPlanWaitMessage(t *testing.T) {
	cases := []struct {
		name  string
		plans []transferPlan
		want  string
	}{
		{"no region", []transferPlan{{mode: TransferModeRemote}}, "waiting for an eligible worker"},
		{"one region", []transferPlan{{mode: TransferModeDirectLocal, region: "ra"}}, "waiting for a worker in ra"},
		{"two regions", []transferPlan{
			{mode: TransferModeDestinationLocal, region: "rb"},
			{mode: TransferModeSourceLocal, region: "ra"},
		}, "waiting for a worker in rb or ra"},
		{"dedup", []transferPlan{{region: "ra"}, {region: "ra"}}, "waiting for a worker in ra"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := planWaitMessage(c.plans); got != c.want {
				t.Fatalf("planWaitMessage = %q, want %q", got, c.want)
			}
		})
	}
}

// TestTransferPlanRegions pins the plan-required region list used by admission
// errors and by bare manifest split-worker selection.
func TestTransferPlanRegions(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st) // sftp-a@region-a, sftp-b@region-b
	createEnumRemote(t, st, "s3a", "s3", "region-a", false)
	createEnumRemote(t, st, "s3b", "s3", "region-b", false)
	sch := New(st)

	cases := []struct {
		name string
		task *model.Task
		want []string
	}{
		{"same-region pair", &model.Task{SourceFS: "sftp-a:in", DestinationFS: "sftp-a:out"}, []string{"region-a"}},
		{"cross-region pair", &model.Task{SourceFS: "sftp-a:in", DestinationFS: "sftp-b:out"}, []string{"region-b", "region-a"}},
		{"s3 pair", &model.Task{SourceFS: "s3a:bucket/in", DestinationFS: "s3b:bucket/out"}, []string{"region-b"}},
		{"bare paths", &model.Task{SourceFS: "/data/in", DestinationFS: "/data/out"}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := sch.TransferPlanRegions(tc.task)
			if len(got) != len(tc.want) {
				t.Fatalf("TransferPlanRegions = %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("TransferPlanRegions = %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// TestTransferPlansLinks checks that a cross-region --links task keeps only the
// source-side plan. The destination-side plan reads the source over SFTP,
// which follows symlinks on its own and fails the shard on a dangling link.
func TestTransferPlansLinks(t *testing.T) {
	st := store.NewMemory()
	createEnumRemote(t, st, "src", "local", "ra", true)
	createEnumRemote(t, st, "dst2", "local", "ra", true)
	sch := New(st)

	// Same region, both SFTP-enabled: only direct_local. A rank-3 remote plan
	// would be an SFTP→SFTP copy of a pair that shares one region, so it is
	// forbidden whether or not links is set.
	task := &model.Task{SourceFS: "src:in", DestinationFS: "dst2:out", Links: true}
	plans := sch.transferPlans(task)
	if len(plans) != 1 || plans[0].mode != TransferModeDirectLocal {
		t.Fatalf("same-region links plans = %+v, want only direct_local", plans)
	}

	task.Links = false
	plans = sch.transferPlans(task)
	if len(plans) != 1 || plans[0].mode != TransferModeDirectLocal {
		t.Fatalf("same-region no-links plans = %+v, want only direct_local (no SFTP→SFTP remote)", plans)
	}

	// IsDirectLocal helper used by the API guard.
	task.Links = true
	if !sch.IsDirectLocal(task) {
		t.Fatal("IsDirectLocal should be true for same-region local pair")
	}
}

func createSftpPair(t *testing.T, st *store.Memory) {
	t.Helper()
	createTestRemote(t, st, &model.Remote{
		ID:   "sftp-a",
		Name: "sftp-a",
		Type: "local",
		Params: map[string]string{
			dmRegionKey:               "region-a",
			"root":                    "/mnt/a",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/mnt/a"},
	})
	createTestRemote(t, st, &model.Remote{
		ID:   "sftp-b",
		Name: "sftp-b",
		Type: "local",
		Params: map[string]string{
			dmRegionKey:               "region-b",
			"root":                    "/mnt/b",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/mnt/b"},
	})
}

func TestTransferPlansForCrossRegionFilesystem(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	sch := New(st)
	task := &model.Task{SourceFS: "sftp-a:input", DestinationFS: "sftp-b:output"}

	// Merged model: cross-region filesystem↔filesystem moves as one local
	// + one SFTP endpoint. Only destination_local and source_local are
	// feasible; the dual-SFTP remote fallback is forbidden.
	plans := sch.transferPlans(task)
	if len(plans) != 2 {
		t.Fatalf("plans = %#v, want destination-local, source-local (no dual-SFTP remote)", plans)
	}
	if plans[0].mode != TransferModeDestinationLocal || plans[0].region != "region-b" {
		t.Errorf("first plan = %#v, want destination_local@region-b", plans[0])
	}
	if plans[1].mode != TransferModeSourceLocal || plans[1].region != "region-a" {
		t.Errorf("second plan = %#v, want source_local@region-a", plans[1])
	}
}

func TestPickDispatchCandidatePrefersDestinationLocal(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 3)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "sftp-a:input", DestinationFS: "sftp-b:output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeDestinationLocal || candidate.worker.ID != "worker-b" {
		t.Fatalf("candidate = mode %s worker %s, want destination_local on worker-b", candidate.plan.mode, candidate.worker.ID)
	}
}

func TestPickDispatchCandidateFallsBackToSourceLocal(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b-full", "region-b", defaultMaxShardsPerWorker)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "sftp-a:input", DestinationFS: "sftp-b:output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeSourceLocal || candidate.worker.ID != "worker-a" {
		t.Fatalf("candidate = mode %s worker %s, want source_local on worker-a", candidate.plan.mode, candidate.worker.ID)
	}
}

// Cross-region filesystem↔filesystem has no dual-SFTP remote fallback: only
// destination_local (region-b) and source_local (region-a) are feasible. A
// worker in neither endpoint region matches no plan, so the shard must wait
// rather than dispatch over a (forbidden) SFTP→SFTP remote transfer.
func TestPickDispatchCandidateCrossRegionWaitsWithoutEndpointWorker(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "sftp-a:input", DestinationFS: "sftp-b:output"}

	if _, err := sch.pickDispatchCandidate(task); err == nil {
		t.Fatal("expected no candidate (shard should wait for a region-a/region-b worker), got a dispatch")
	}
}

func TestPickDispatchCandidateHonorsPinnedWorkerAndFallsBackToSourceLocal(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	sch := New(st)
	task := &model.Task{
		ID:            "task-1",
		SourceFS:      "sftp-a:input",
		DestinationFS: "sftp-b:output",
		PinnedWorkers: []string{"worker-a"},
	}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeSourceLocal || candidate.worker.ID != "worker-a" {
		t.Fatalf("candidate = mode %s worker %s, want pinned source_local on worker-a", candidate.plan.mode, candidate.worker.ID)
	}
}

func TestPickDispatchCandidateTrimsWorkerRegion(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-b", " region-b ", 0)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "sftp-a:input", DestinationFS: "sftp-b:output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeDestinationLocal || candidate.worker.ID != "worker-b" {
		t.Fatalf("candidate = mode %s worker %s, want destination_local on worker-b", candidate.plan.mode, candidate.worker.ID)
	}
}

func createS3Pair(t *testing.T, st *store.Memory) {
	t.Helper()
	createTestRemote(t, st, &model.Remote{
		ID:     "s3-a",
		Name:   "s3-a",
		Type:   "s3",
		Params: map[string]string{dmRegionKey: "region-a"},
	})
	createTestRemote(t, st, &model.Remote{
		ID:     "s3-b",
		Name:   "s3-b",
		Type:   "s3",
		Params: map[string]string{dmRegionKey: "region-b"},
	})
}

func TestPickDispatchCandidateS3PrefersDestinationRegionWorker(t *testing.T) {
	st := store.NewMemory()
	createS3Pair(t, st)
	// worker-a is idle in the source region; worker-b sits in the destination
	// region under load. Both endpoints are network-only (remote plan), so the
	// destination region is the soft preference and must win despite the load.
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 3)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "s3-a:input", DestinationFS: "s3-b:output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeRemote || candidate.worker.ID != "worker-b" {
		t.Fatalf("candidate = mode %s worker %s, want remote on worker-b (destination region)", candidate.plan.mode, candidate.worker.ID)
	}
}

func TestPickDispatchCandidateS3FallsBackToAnyWorkerWhenRegionAbsent(t *testing.T) {
	st := store.NewMemory()
	createS3Pair(t, st)
	// No worker in either bucket region: the region hint is unsatisfiable, so
	// scheduling falls back to any online worker.
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "s3-a:input", DestinationFS: "s3-b:output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeRemote || candidate.worker.ID != "worker-c" {
		t.Fatalf("candidate = mode %s worker %s, want remote fallback on worker-c", candidate.plan.mode, candidate.worker.ID)
	}
}

func TestPickDispatchCandidateS3FallsBackToSourceRegionWorker(t *testing.T) {
	st := store.NewMemory()
	createS3Pair(t, st)
	// Only the source region has a worker; the destination region has none, so
	// the source S3 region is used as the fallback preference.
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "s3-a:input", DestinationFS: "s3-b:output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeRemote || candidate.worker.ID != "worker-a" {
		t.Fatalf("candidate = mode %s worker %s, want remote on worker-a (source region fallback)", candidate.plan.mode, candidate.worker.ID)
	}
}

func TestPickDispatchCandidateInsightRequiresSourceRemoteRegion(t *testing.T) {
	st := store.NewMemory()
	createS3Pair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)
	task := &model.Task{ID: "insight-s3", TaskType: model.TaskTypeInsight, SourceFS: "s3-a:input"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeRemote || candidate.worker.ID != "worker-a" {
		t.Fatalf("candidate = mode %s worker %s, want remote on source-region worker-a", candidate.plan.mode, candidate.worker.ID)
	}
}

func TestPickDispatchCandidateInsightFailsWithoutSourceRemoteRegionWorker(t *testing.T) {
	st := store.NewMemory()
	createS3Pair(t, st)
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)
	task := &model.Task{ID: "insight-s3", TaskType: model.TaskTypeInsight, SourceFS: "s3-a:input"}

	if _, err := sch.pickDispatchCandidate(task); err == nil {
		t.Fatal("expected insight dispatch to reject a worker outside the source remote region")
	}
}

// A filesystem remote with SFTP enabled is network-reachable but has rtype
// "local", so preferredRemoteRegion returns "" for it. The insight remote plan
// must still pin to the source remote's own region; otherwise an empty plan
// region makes workerMatchesTransferPlan accept any worker and shards leak to
// other regions once the source region's workers are saturated.
func TestPickDispatchCandidateInsightSFTPSourceStaysInRegion(t *testing.T) {
	st := store.NewMemory()
	createEnumRemote(t, st, "fs-a", "local", "region-a", true)
	// Only an out-of-region worker is available; the source region worker is
	// absent (simulating saturation). Dispatch must refuse rather than fall
	// back to region-c.
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)
	task := &model.Task{ID: "insight-sftp", TaskType: model.TaskTypeInsight, SourceFS: "fs-a:input"}

	if _, err := sch.pickDispatchCandidate(task); err == nil {
		t.Fatal("expected insight dispatch to reject an out-of-region worker for an SFTP filesystem source")
	}

	// With a same-region worker present, dispatch must land there.
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.worker.ID != "worker-a" {
		t.Fatalf("candidate worker = %s, want source-region worker-a", candidate.worker.ID)
	}
}

// --- dispatch filtering by confirmed local-remote mounts ---

// registerMountSnapshotWorker registers a worker with an explicit local-mount
// snapshot; a nil checkedAt means the worker has never been probed.
func registerMountSnapshotWorker(t *testing.T, st *store.Memory, id, region string, checkedAt *time.Time, mounts ...string) {
	t.Helper()
	if err := st.RegisterWorker(&model.Worker{
		ID:                  id,
		Region:              region,
		ConnectionState:     "connected",
		SchedulingState:     "enabled",
		LocalMountPoints:    mounts,
		LocalMountCheckedAt: checkedAt,
	}); err != nil {
		t.Fatal(err)
	}
}

func createMountedLocalRemote(t *testing.T, st *store.Memory, name, region string, mounts ...string) {
	t.Helper()
	createTestRemote(t, st, &model.Remote{
		ID:          name,
		Name:        name,
		Type:        "local",
		Params:      map[string]string{dmRegionKey: region},
		MountPoints: mounts,
	})
}

func newLocalPairTask(id string) *model.Task {
	return &model.Task{ID: id, SourceFS: "localbox:input", DestinationFS: "dstbox:output"}
}

// A worker whose successful mount probe confirms it lacks a mount point of a
// task's local remote must never receive its shards: every simulated shard
// lands on the mounted worker instead.
func TestDispatchSkipsWorkerMissingConfirmedLocalMount(t *testing.T) {
	st := store.NewMemory()
	createMountedLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	createMountedLocalRemote(t, st, "dstbox", "region-a", "/data/dstbox")
	now := time.Now().UTC()
	registerMountSnapshotWorker(t, st, "worker-unmounted", "region-a", &now, "/data/localbox")
	registerMountSnapshotWorker(t, st, "worker-mounted", "region-a", &now, "/data/localbox", "/data/dstbox")
	sch := New(st)
	task := newLocalPairTask("task-1")

	for i := 0; i < 10; i++ {
		candidate, err := sch.pickDispatchCandidate(task)
		if err != nil {
			t.Fatal(err)
		}
		if candidate.worker.ID != "worker-mounted" {
			t.Fatalf("shard %d landed on %s, which is confirmed not to mount dstbox", i, candidate.worker.ID)
		}
	}
}

// A worker whose mount snapshot is unknown (never probed) is not excluded:
// unconfirmed does not mean absent, and excluding it would shrink capacity
// during the startup window before the first probe.
func TestDispatchKeepsWorkerWithUnknownMountSnapshot(t *testing.T) {
	st := store.NewMemory()
	createMountedLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	createMountedLocalRemote(t, st, "dstbox", "region-a", "/data/dstbox")
	registerMountSnapshotWorker(t, st, "worker-unprobed", "region-a", nil)
	sch := New(st)
	task := newLocalPairTask("task-1")

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.worker.ID != "worker-unprobed" {
		t.Fatalf("worker with unknown mount snapshot was excluded, got %s", candidate.worker.ID)
	}
}

// Every shard of a pinned task must land inside the pinned set, across
// repeated dispatches — the many-shards guarantee, not just a single pick.
func TestDispatchRepeatedShardsStayInsidePinnedSet(t *testing.T) {
	st := store.NewMemory()
	createMountedLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	createMountedLocalRemote(t, st, "dstbox", "region-a", "/data/dstbox")
	now := time.Now().UTC()
	registerMountSnapshotWorker(t, st, "worker-1", "region-a", &now, "/data/localbox", "/data/dstbox")
	registerMountSnapshotWorker(t, st, "worker-2", "region-a", &now, "/data/localbox", "/data/dstbox")
	registerMountSnapshotWorker(t, st, "worker-3", "region-a", &now, "/data/localbox", "/data/dstbox")
	sch := New(st)
	task := newLocalPairTask("task-1")
	task.PinnedWorkers = []string{"worker-1", "worker-2"}

	seen := make(map[string]bool)
	for i := 0; i < 20; i++ {
		candidate, err := sch.pickDispatchCandidate(task)
		if err != nil {
			t.Fatal(err)
		}
		if candidate.worker.ID != "worker-1" && candidate.worker.ID != "worker-2" {
			t.Fatalf("shard %d landed on unpinned worker %s", i, candidate.worker.ID)
		}
		seen[candidate.worker.ID] = true
	}
	if len(seen) != 2 {
		t.Fatalf("expected both pinned workers to receive shards over 20 dispatches, got %v", seen)
	}
}

// TaskHasFeasibleTransferPlan rejects a cross-region transfer with no network
// bridge (two pure-local filesystem remotes, neither exposing SFTP) and accepts
// configurations where at least one side is network-reachable.
func TestTaskHasFeasibleTransferPlan(t *testing.T) {
	st := store.NewMemory()
	// region-a and region-b pure local remotes (no sftp).
	createTestRemote(t, st, &model.Remote{ID: "la", Name: "la", Type: "local", Params: map[string]string{dmRegionKey: "region-a", "root": "/mnt/a"}})
	createTestRemote(t, st, &model.Remote{ID: "lb", Name: "lb", Type: "local", Params: map[string]string{dmRegionKey: "region-b", "root": "/mnt/b"}})
	// region-b filesystem remote with sftp enabled.
	createTestRemote(t, st, &model.Remote{ID: "lb-sftp", Name: "lb-sftp", Type: "local", Params: map[string]string{dmRegionKey: "region-b", "root": "/mnt/b", model.SFTPEnabledParamKey: "true", "host": "h", "user": "u"}, MountPoints: []string{"/mnt/b"}})
	createTestRemote(t, st, &model.Remote{ID: "s3b", Name: "s3b", Type: "s3", Params: map[string]string{dmRegionKey: "region-b"}})
	sch := New(st)

	cases := []struct {
		name string
		task *model.Task
		want bool
	}{
		{"cross-region pure local to pure local (no bridge)", &model.Task{SourceFS: "la:input", DestinationFS: "lb:output"}, false},
		{"cross-region local to sftp-enabled filesystem", &model.Task{SourceFS: "la:input", DestinationFS: "lb-sftp:output"}, true},
		{"local to s3", &model.Task{SourceFS: "la:input", DestinationFS: "s3b:bucket/output"}, true},
		{"same-region not applicable here but local to local still feasible via direct_local", &model.Task{SourceFS: "la:input", DestinationFS: "la:output2"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sch.TaskHasFeasibleTransferPlan(tc.task); got != tc.want {
				t.Fatalf("TaskHasFeasibleTransferPlan = %v, want %v", got, tc.want)
			}
		})
	}
}

// TaskPinnableToTransferPlans rejects a pin whose workers are outside every
// feasible plan's region: such a task would wait forever, and a same-region
// filesystem pair no longer has a remote fallback that any worker can run.
func TestTaskPinnableToTransferPlans(t *testing.T) {
	st := store.NewMemory()
	createSftpPair(t, st) // sftp-a@region-a, sftp-b@region-b
	createEnumRemote(t, st, "s3a", "s3", "region-a", false)
	createEnumRemote(t, st, "s3b", "s3", "region-b", false)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)

	sameRegion := func(pins ...string) *model.Task {
		return &model.Task{SourceFS: "sftp-a:in", DestinationFS: "sftp-a:out", PinnedWorkers: pins}
	}
	cases := []struct {
		name string
		task *model.Task
		want bool
	}{
		{"unpinned", sameRegion(), true},
		{"pinned to the plan region", sameRegion("worker-a"), true},
		{"pinned outside the plan region", sameRegion("worker-b"), false},
		{"pinned outside every region", sameRegion("worker-c"), false},
		{"cross-region pinned to destination region", &model.Task{
			SourceFS: "sftp-a:in", DestinationFS: "sftp-b:out", PinnedWorkers: []string{"worker-b"},
		}, true},
		{"cross-region pinned to source region", &model.Task{
			SourceFS: "sftp-a:in", DestinationFS: "sftp-b:out", PinnedWorkers: []string{"worker-a"},
		}, true},
		{"cross-region pinned outside both regions", &model.Task{
			SourceFS: "sftp-a:in", DestinationFS: "sftp-b:out", PinnedWorkers: []string{"worker-c"},
		}, false},
		{"s3 remote plan matches any region", &model.Task{
			SourceFS: "s3a:bucket/in", DestinationFS: "s3b:bucket/out", PinnedWorkers: []string{"worker-c"},
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sch.TaskPinnableToTransferPlans(tc.task); got != tc.want {
				t.Fatalf("TaskPinnableToTransferPlans = %v, want %v", got, tc.want)
			}
		})
	}
}

// Regression: a filesystem remote with SFTP enabled is reachable over SFTP, so
// a missing local mount must NOT hard-exclude a Worker. Cross-region
// source_local (read local source in region-a, write SFTP-enabled destination
// in region-b) must dispatch on the region-a Worker even though that Worker has
// no mount for the destination. Before the fix the SFTP-enabled destination
// (Type=="local") entered the local-mount prefilter and stranded the task.
func TestDispatchCrossRegionLocalToSFTPEnabledNotBlockedByMount(t *testing.T) {
	st := store.NewMemory()
	// Source: pure local remote in region-a.
	createMountedLocalRemote(t, st, "src-local", "region-a", "/data/src")
	// Destination: filesystem remote with SFTP enabled in region-b.
	createTestRemote(t, st, &model.Remote{
		ID: "dst-fs", Name: "dst-fs", Type: "local",
		Params:      map[string]string{dmRegionKey: "region-b", "root": "/data/dst", model.SFTPEnabledParamKey: "true", "host": "h", "user": "root"},
		MountPoints: []string{"/data/dst"},
	})
	now := time.Now().UTC()
	// Region-a worker has the source mount but NOT the destination mount.
	registerMountSnapshotWorker(t, st, "worker-a", "region-a", &now, "/data/src")
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "src-local:input", DestinationFS: "dst-fs:output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatalf("expected dispatch on region-a worker, got error: %v", err)
	}
	if candidate.worker.ID != "worker-a" || candidate.plan.mode != TransferModeSourceLocal {
		t.Fatalf("candidate = mode %s worker %s, want source_local on worker-a", candidate.plan.mode, candidate.worker.ID)
	}
}

// When every schedulable worker is confirmed to lack the task's local-remote
// mounts, dispatch fails with an explicit mounts error instead of a generic
// capacity message.
func TestDispatchAllWorkersMissingMountsFailsExplicitly(t *testing.T) {
	st := store.NewMemory()
	createMountedLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	createMountedLocalRemote(t, st, "dstbox", "region-a", "/data/dstbox")
	now := time.Now().UTC()
	registerMountSnapshotWorker(t, st, "worker-unmounted", "region-a", &now, "/data/localbox")
	sch := New(st)
	task := newLocalPairTask("task-1")

	_, err := sch.pickDispatchCandidate(task)
	if err == nil || !strings.Contains(err.Error(), "mounts") {
		t.Fatalf("expected explicit mounts error, got %v", err)
	}
}

// ManifestSource records the original selection file, while copy shards read
// shard.ManifestPath. A local provenance value must not require every transfer
// Worker to mount the selection filesystem.
func TestDispatchIgnoresManifestSourceMount(t *testing.T) {
	st := store.NewMemory()
	createMountedLocalRemote(t, st, "dstbox", "region-a", "/data/dstbox")
	createMountedLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	now := time.Now().UTC()
	registerMountSnapshotWorker(t, st, "worker-nosrc", "region-a", &now, "/data/dstbox")
	sch := New(st)
	task := &model.Task{
		ID:             "task-1",
		ManifestMode:   true,
		SourceFS:       "dstbox:input",
		DestinationFS:  "dstbox:output",
		ManifestSource: "localbox:input/list.txt",
	}

	for i := 0; i < 10; i++ {
		candidate, err := sch.pickDispatchCandidate(task)
		if err != nil {
			t.Fatal(err)
		}
		if candidate.worker.ID != "worker-nosrc" {
			t.Fatalf("shard %d landed on %s, want worker-nosrc", i, candidate.worker.ID)
		}
	}
}

// A snapshot taken before the remote's latest update is stale for that
// remote: the remote may have changed its mount points since, so it cannot
// prove the worker unmounted. The worker stays schedulable.
func TestDispatchKeepsWorkerWithStaleMountSnapshot(t *testing.T) {
	st := store.NewMemory()
	// The remote was updated after the worker's snapshot was taken, so the
	// snapshot cannot prove the worker lacks its mount point.
	future := time.Now().UTC().Add(time.Minute)
	createTestRemote(t, st, &model.Remote{
		ID:          "dstbox",
		Name:        "dstbox",
		Type:        "local",
		Params:      map[string]string{dmRegionKey: "region-a"},
		MountPoints: []string{"/data/dstbox"},
		UpdatedAt:   future,
	})
	now := time.Now().UTC()
	registerMountSnapshotWorker(t, st, "worker-stale", "region-a", &now)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "dstbox:input", DestinationFS: "dstbox:output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.worker.ID != "worker-stale" {
		t.Fatalf("worker with a stale mount snapshot was excluded, got %s", candidate.worker.ID)
	}
}

// Mount-point lists may legally contain empty entries; an empty entry must
// not make every probed worker look like it lacks a mount point.
func TestDispatchIgnoresEmptyMountPointEntries(t *testing.T) {
	st := store.NewMemory()
	createMountedLocalRemote(t, st, "localbox", "region-a", "/data/localbox")
	createTestRemote(t, st, &model.Remote{
		ID:          "dstbox",
		Name:        "dstbox",
		Type:        "local",
		Params:      map[string]string{dmRegionKey: "region-a"},
		MountPoints: []string{"", "/data/dstbox"},
	})
	now := time.Now().UTC()
	registerMountSnapshotWorker(t, st, "worker-ok", "region-a", &now, "/data/localbox", "/data/dstbox")
	sch := New(st)
	task := newLocalPairTask("task-1")

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.worker.ID != "worker-ok" {
		t.Fatalf("worker was excluded by an empty mount-point entry, got %s", candidate.worker.ID)
	}
}

func TestLocalToSftpWithoutNetworkEquivalentUsesSourceWorker(t *testing.T) {
	st := store.NewMemory()
	createTestRemote(t, st, &model.Remote{
		ID:     "local-a",
		Name:   "local-a",
		Type:   "local",
		Params: map[string]string{dmRegionKey: "region-a", "root": "/mnt/a"},
	})
	createTestRemote(t, st, &model.Remote{
		ID:   "sftp-b",
		Name: "sftp-b",
		Type: "local",
		Params: map[string]string{
			dmRegionKey:               "region-b",
			"root":                    "/mnt/b",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/mnt/b"},
	})
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "local-a:input", DestinationFS: "sftp-b:output"}

	plans := sch.transferPlans(task)
	if len(plans) != 1 || plans[0].mode != TransferModeSourceLocal {
		t.Fatalf("plans = %#v, want only source_local", plans)
	}
	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.worker.ID != "worker-a" || candidate.plan.mode != TransferModeSourceLocal {
		t.Fatalf("candidate = mode %s worker %s, want source_local on worker-a", candidate.plan.mode, candidate.worker.ID)
	}
}

func TestLocalToSftpDoesNotUsePathMatchingSftpFromAnotherRegion(t *testing.T) {
	st := store.NewMemory()
	createTestRemote(t, st, &model.Remote{
		ID:     "local-a",
		Name:   "local-a",
		Type:   "local",
		Params: map[string]string{dmRegionKey: "region-a", "root": "/tmp/test-a"},
	})
	createTestRemote(t, st, &model.Remote{
		ID:   "sftp-a-wrong-region",
		Name: "sftp-a-wrong-region",
		Type: "local",
		Params: map[string]string{
			dmRegionKey:               "region-b",
			"root":                    "/tmp/test-a",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/tmp/test-a"},
	})
	createTestRemote(t, st, &model.Remote{
		ID:   "sftp-b",
		Name: "sftp-b",
		Type: "local",
		Params: map[string]string{
			dmRegionKey:               "region-b",
			"root":                    "/tmp/test-b",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/tmp/test-b"},
	})
	sch := New(st)
	task := &model.Task{SourceFS: "local-a:input", DestinationFS: "sftp-b:output"}

	plans := sch.transferPlans(task)
	if len(plans) != 1 || plans[0].mode != TransferModeSourceLocal || plans[0].region != "region-a" {
		t.Fatalf("plans = %#v, want source_local@region-a because the source SFTP region is wrong", plans)
	}
}

func TestLocalToSftpWithNetworkEquivalentPrefersDestinationLocal(t *testing.T) {
	st := store.NewMemory()
	// Merged model: local-a is a filesystem remote that also exposes SFTP, so it
	// is network-reachable in addition to being locally mounted in region-a.
	createTestRemote(t, st, &model.Remote{
		ID:   "local-a",
		Name: "local-a",
		Type: "local",
		Params: map[string]string{
			dmRegionKey:               "region-a",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/mnt/a"},
	})
	createSftpPair(t, st)
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-b", 0)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "local-a:input", DestinationFS: "sftp-b:output"}

	// Cross-region merged↔merged: one local + one SFTP endpoint, never dual-SFTP.
	plans := sch.transferPlans(task)
	if len(plans) != 2 || plans[0].mode != TransferModeDestinationLocal || plans[1].mode != TransferModeSourceLocal {
		t.Fatalf("plans = %#v, want destination-local, source-local (no dual-SFTP remote)", plans)
	}
	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.worker.ID != "worker-b" || candidate.plan.mode != TransferModeDestinationLocal {
		t.Fatalf("candidate = mode %s worker %s, want destination_local on worker-b", candidate.plan.mode, candidate.worker.ID)
	}
}

func TestSftpToNetworkRemoteUsesSftpRegion(t *testing.T) {
	st := store.NewMemory()
	createTestRemote(t, st, &model.Remote{
		ID:   "sftp-a",
		Name: "sftp-a",
		Type: "local",
		Params: map[string]string{
			dmRegionKey:               "region-a",
			"root":                    "/mnt/a",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/mnt/a"},
	})
	createTestRemote(t, st, &model.Remote{ID: "s3-b", Name: "s3-b", Type: "s3", Params: map[string]string{}})
	registerTestWorker(t, st, "worker-a", "region-a", 2)
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "sftp-a:input", DestinationFS: "s3-b:bucket/output"}

	candidate, err := sch.pickDispatchCandidate(task)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.plan.mode != TransferModeSourceLocal || candidate.worker.ID != "worker-a" {
		t.Fatalf("candidate = mode %s worker %s, want source_local on worker-a", candidate.plan.mode, candidate.worker.ID)
	}
}

// createLocalWithSameRegionSftpEquivalent registers a single filesystem remote
// (Type=local) that also exposes its data over SFTP. This makes describeFsSide
// mark the local side network-reachable (network=true), which without the
// s3↔local hard constraint would append a rank-3 remote plan.
func createLocalWithSameRegionSftpEquivalent(t *testing.T, st *store.Memory) {
	t.Helper()
	createTestRemote(t, st, &model.Remote{
		ID:   "local-a",
		Name: "local-a",
		Type: "local",
		Params: map[string]string{
			dmRegionKey:               "region-a",
			"root":                    "/mnt/a",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
		},
		MountPoints: []string{"/mnt/a"},
	})
}

// s3 -> local must keep only destination_local even when the local side has a
// same-region SFTP equivalent; degrading to SFTP is forbidden.
func TestTransferPlansS3ToLocalForbidsSftpFallback(t *testing.T) {
	st := store.NewMemory()
	createLocalWithSameRegionSftpEquivalent(t, st)
	createTestRemote(t, st, &model.Remote{ID: "s3-b", Name: "s3-b", Type: "s3", Params: map[string]string{dmRegionKey: "region-b"}})
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "s3-b:bucket/input", DestinationFS: "local-a:output"}

	plans := sch.transferPlans(task)
	if len(plans) != 1 || plans[0].mode != TransferModeDestinationLocal || plans[0].region != "region-a" {
		t.Fatalf("plans = %#v, want only destination_local@region-a (no SFTP fallback)", plans)
	}
}

// local -> s3 must keep only source_local under the same hard constraint.
func TestTransferPlansLocalToS3ForbidsSftpFallback(t *testing.T) {
	st := store.NewMemory()
	createLocalWithSameRegionSftpEquivalent(t, st)
	createTestRemote(t, st, &model.Remote{ID: "s3-b", Name: "s3-b", Type: "s3", Params: map[string]string{dmRegionKey: "region-b"}})
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "local-a:input", DestinationFS: "s3-b:bucket/output"}

	plans := sch.transferPlans(task)
	if len(plans) != 1 || plans[0].mode != TransferModeSourceLocal || plans[0].region != "region-a" {
		t.Fatalf("plans = %#v, want only source_local@region-a (no SFTP fallback)", plans)
	}
}

// Cross-region local -> local (each local remote has a same-region SFTP
// equivalent) must move as one local + one SFTP endpoint. Only destination_local
// and source_local are feasible; the dual-SFTP remote plan is forbidden.
func TestTransferPlansCrossRegionLocalToLocalForbidsDualSftp(t *testing.T) {
	st := store.NewMemory()
	// region-a: merged filesystem remote local-a (local + SFTP access).
	createTestRemote(t, st, &model.Remote{
		ID: "local-a", Name: "local-a", Type: "local",
		Params: map[string]string{
			dmRegionKey: "region-a", "root": "/mnt/a", model.SFTPEnabledParamKey: "true",
			"host": "h", "user": "root",
		},
		MountPoints: []string{"/mnt/a"},
	})
	// region-b: merged filesystem remote local-b (local + SFTP access).
	createTestRemote(t, st, &model.Remote{
		ID: "local-b", Name: "local-b", Type: "local",
		Params: map[string]string{
			dmRegionKey: "region-b", "root": "/mnt/b", model.SFTPEnabledParamKey: "true",
			"host": "h", "user": "root",
		},
		MountPoints: []string{"/mnt/b"},
	})
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "local-a:input", DestinationFS: "local-b:output"}

	plans := sch.transferPlans(task)
	if len(plans) != 2 {
		t.Fatalf("plans = %#v, want destination_local + source_local only (no dual-SFTP remote)", plans)
	}
	for _, p := range plans {
		if p.mode == TransferModeRemote {
			t.Fatalf("plans = %#v, must not include a remote (SFTP→SFTP) plan", plans)
		}
	}
	if plans[0].mode != TransferModeDestinationLocal || plans[0].region != "region-b" {
		t.Errorf("first plan = %#v, want destination_local@region-b", plans[0])
	}
	if plans[1].mode != TransferModeSourceLocal || plans[1].region != "region-a" {
		t.Errorf("second plan = %#v, want source_local@region-a", plans[1])
	}
}

// Merged model: one filesystem remote (Type=local) with sftp_enabled carries
// both local and SFTP access. It must be network-reachable on its own (no
// separate sftp record), so cross-region merged↔merged yields one local + one
// sftp endpoint, never dual SFTP.
func TestTransferPlansMergedFileSystemRemoteCrossRegion(t *testing.T) {
	st := store.NewMemory()
	createTestRemote(t, st, &model.Remote{
		ID: "fs-a", Name: "fs-a", Type: "local",
		Params:      map[string]string{dmRegionKey: "region-a", model.SFTPEnabledParamKey: "true", "host": "10.0.0.1", "user": "root"},
		MountPoints: []string{"/mnt/a"},
	})
	createTestRemote(t, st, &model.Remote{
		ID: "fs-b", Name: "fs-b", Type: "local",
		Params:      map[string]string{dmRegionKey: "region-b", model.SFTPEnabledParamKey: "true", "host": "10.0.0.2", "user": "root"},
		MountPoints: []string{"/mnt/b"},
	})
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "fs-a:input", DestinationFS: "fs-b:output"}

	plans := sch.transferPlans(task)
	if len(plans) != 2 {
		t.Fatalf("plans = %#v, want destination_local + source_local only (no dual-SFTP remote)", plans)
	}
	for _, p := range plans {
		if p.mode == TransferModeRemote {
			t.Fatalf("plans = %#v, must not include a remote (SFTP→SFTP) plan", plans)
		}
	}
}

// Merged model: s3 -> filesystem remote with sftp enabled must keep only the
// local plan (destination_local); its own SFTP capability must not add a remote
// fallback that would degrade an s3↔local transfer to SFTP.
func TestTransferPlansS3ToMergedFileSystemRemoteForbidsSftp(t *testing.T) {
	st := store.NewMemory()
	createTestRemote(t, st, &model.Remote{
		ID: "fs-a", Name: "fs-a", Type: "local",
		Params:      map[string]string{dmRegionKey: "region-a", model.SFTPEnabledParamKey: "true", "host": "10.0.0.1", "user": "root"},
		MountPoints: []string{"/mnt/a"},
	})
	createTestRemote(t, st, &model.Remote{ID: "s3-b", Name: "s3-b", Type: "s3", Params: map[string]string{dmRegionKey: "region-b"}})
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "s3-b:bucket/input", DestinationFS: "fs-a:output"}

	plans := sch.transferPlans(task)
	if len(plans) != 1 || plans[0].mode != TransferModeDestinationLocal || plans[0].region != "region-a" {
		t.Fatalf("plans = %#v, want only destination_local@region-a (no SFTP fallback)", plans)
	}
}

// With the SFTP fallback removed, an s3 -> local shard must wait when no
// same-region local worker is available rather than dispatching via SFTP.
func TestDispatchS3ToLocalWaitsWithoutLocalWorker(t *testing.T) {
	st := store.NewMemory()
	createLocalWithSameRegionSftpEquivalent(t, st)
	createTestRemote(t, st, &model.Remote{ID: "s3-b", Name: "s3-b", Type: "s3", Params: map[string]string{dmRegionKey: "region-b"}})
	// Only an out-of-region worker exists; the local endpoint is in region-a.
	registerTestWorker(t, st, "worker-c", "region-c", 0)
	sch := New(st)
	task := &model.Task{ID: "task-1", SourceFS: "s3-b:bucket/input", DestinationFS: "local-a:output"}

	if _, err := sch.pickDispatchCandidate(task); err == nil {
		t.Fatal("expected no candidate (shard should wait for a region-a local worker), got a dispatch")
	}
}

func TestTransferPlansRecognizeSelectedSftpMountPoint(t *testing.T) {
	st := store.NewMemory()
	createTestRemote(t, st, &model.Remote{
		ID:     "source-s3",
		Name:   "source-s3",
		Type:   "s3",
		Params: map[string]string{},
	})
	createTestRemote(t, st, &model.Remote{
		ID:          "mounted-sftp",
		Name:        "mounted-sftp",
		Type:        "local",
		Params:      map[string]string{dmRegionKey: "region-b", model.SFTPEnabledParamKey: "true", "host": "h", "user": "root"},
		MountPoints: []string{"/training/share"},
	})
	sch := New(st)
	task := &model.Task{SourceFS: "source-s3:bucket/input", DestinationFS: "mounted-sftp:/training/share/output"}

	plans := sch.transferPlans(task)
	if len(plans) < 1 || plans[0].mode != TransferModeDestinationLocal || plans[0].region != "region-b" {
		t.Fatalf("plans = %#v, want destination_local@region-b first", plans)
	}
}

func TestMaybeFinalizeTaskStoresShardFailureReason(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-failed", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "shard-a", TaskID: task.ID, Status: model.ShardStatusFailed, LastError: "permission denied"},
		{ID: "shard-b", TaskID: task.ID, Status: model.ShardStatusFailed, LastError: "directory not found"},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}

	New(st).maybeFinalizeTask(task.ID)

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found after finalization")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("task status = %s, want failed", stored.Status)
	}
	want := "permission denied\n共 2 个分片失败，请查看分片详情"
	if stored.LastError != want {
		t.Fatalf("task last_error = %q, want %q", stored.LastError, want)
	}
}

// TestMaybeFinalizeTaskPrefersFirstInformativeFailure pins that an earlier
// shard with an empty LastError (typically an interrupted attempt whose Agent
// vanished) does not mask a real error reported by a later failed shard.
func TestMaybeFinalizeTaskPrefersFirstInformativeFailure(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-mixed", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusInterrupted},
		{ID: "shard-2", TaskID: task.ID, Status: model.ShardStatusFailed, LastError: "rclone: connection reset"},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}

	New(st).maybeFinalizeTask(task.ID)

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found after finalization")
	}
	want := "rclone: connection reset\n共 2 个分片失败，请查看分片详情"
	if stored.LastError != want {
		t.Fatalf("task last_error = %q, want %q", stored.LastError, want)
	}
}

// TestMaybeFinalizeTaskUsesErrorDetailUserMessage covers a failed shard whose
// plain LastError is empty but whose structured ErrorDetail carries the
// Agent-reported user_message.
func TestMaybeFinalizeTaskUsesErrorDetailUserMessage(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-detail", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusFailed,
		ErrorDetail: map[string]any{"user_message": "worker disk full", "category": "worker"},
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}

	New(st).maybeFinalizeTask(task.ID)

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found after finalization")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("task status = %s, want failed", stored.Status)
	}
	if stored.LastError != "worker disk full" {
		t.Fatalf("task last_error = %q, want %q", stored.LastError, "worker disk full")
	}
}

func TestShardFailureReasonIncludesTechnicalMessage(t *testing.T) {
	const raw = "failed to set directory modtime: lstat /dst/xxx: not a directory"
	for _, test := range []struct {
		name                  string
		lastError, user, tech string
		want                  string
	}{
		{"generic summary is replaced by raw cause", errtext.GenericWorkerMessage, errtext.GenericWorkerMessage, raw, raw},
		{"specific summary keeps raw cause", "Destination storage is read-only.", "Destination storage is read-only.", "read-only file system", "Destination storage is read-only.: read-only file system"},
		{"scheduler-owned reason is not mixed with stale detail", "metadata finalize failed", errtext.GenericWorkerMessage, raw, "metadata finalize failed"},
		{"credentials are redacted", "", errtext.GenericWorkerMessage, "GET https://bucket/x?X-Amz-Signature=abc failed", "GET https://bucket/x?X-Amz-Signature=[REDACTED] failed"},
	} {
		if got := shardFailureReasonFields(test.lastError, test.user, test.tech); got != test.want {
			t.Errorf("%s: got %q, want %q", test.name, got, test.want)
		}
	}
}

// TestMaybeFinalizeAllInterruptedFallback pins the dedicated fallback when no
// shard carries any usable reason and every failure is an interruption: the
// task must still record why it failed instead of showing an empty reason.
func TestMaybeFinalizeAllInterruptedFallback(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-interrupted", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusInterrupted},
		{ID: "shard-2", TaskID: task.ID, Status: model.ShardStatusInterrupted},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}

	New(st).maybeFinalizeTask(task.ID)

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found after finalization")
	}
	want := "分片执行被中断（工作节点离线或重启）\n共 2 个分片失败，请查看分片详情"
	if stored.LastError != want {
		t.Fatalf("task last_error = %q, want %q", stored.LastError, want)
	}
}

// TestMaybeFinalizePreservesManifestColumns guards the finalize write path:
// it must only touch the run-result columns so a concurrent manifest import's
// SetTaskManifestInfo data survives finalization.
func TestMaybeFinalizePreservesManifestColumns(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-manifest", Status: model.TaskStatusRunning, ManifestLines: 500, ManifestShards: 2}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusSucceeded, BytesDone: 10, FilesDone: 2,
	}); err != nil {
		t.Fatal(err)
	}

	New(st).maybeFinalizeTask(task.ID)

	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found after finalization")
	}
	if stored.Status != model.TaskStatusCompleted {
		t.Fatalf("task status = %s, want completed", stored.Status)
	}
	if stored.ManifestLines != 500 || stored.ManifestShards != 2 {
		t.Fatalf("finalize clobbered manifest info: lines=%d shards=%d", stored.ManifestLines, stored.ManifestShards)
	}
}

func TestMaybeFinalizeInsightTaskPersistsCompleteIdempotentSnapshots(t *testing.T) {
	st := store.NewMemory()
	runAt := time.Date(2026, 8, 21, 10, 0, 0, 0, time.UTC)
	task := &model.Task{
		ID:        "insight-completed",
		TaskType:  model.TaskTypeInsight,
		Status:    model.TaskStatusRunning,
		LastRunAt: &runAt,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []*model.Shard{
		{ID: "shard-alpha", TaskID: task.ID, PathPrefix: "alpha", Status: model.ShardStatusSucceeded, BytesDonePrev: 10, BytesDone: 90, FilesDonePrev: 1, FilesDone: 9},
		{ID: "shard-beta", TaskID: task.ID, PathPrefix: "beta", Status: model.ShardStatusSucceeded, BytesDone: 200, FilesDone: 20},
	} {
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
	}

	scheduler := New(st)
	scheduler.maybeFinalizeTask(task.ID)
	scheduler.maybeFinalizeTask(task.ID)

	snapshots, err := st.ListLatestInsightSnapshotsByTask(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 2 {
		t.Fatalf("snapshot count = %d, want 2", len(snapshots))
	}
	if snapshots[0].PathPrefix != "alpha" || snapshots[0].BytesDone != 100 || snapshots[0].FilesDone != 10 {
		t.Errorf("alpha snapshot = %#v", snapshots[0])
	}
	if snapshots[1].PathPrefix != "beta" || snapshots[1].BytesDone != 200 || snapshots[1].FilesDone != 20 {
		t.Errorf("beta snapshot = %#v", snapshots[1])
	}
}

func TestMaybeFinalizeFailedInsightTaskDoesNotPersistSnapshots(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "insight-failed", TaskType: model.TaskTypeInsight, Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "failed-shard", TaskID: task.ID, PathPrefix: "alpha", Status: model.ShardStatusFailed, LastError: "size failed",
	}); err != nil {
		t.Fatal(err)
	}

	New(st).maybeFinalizeTask(task.ID)

	snapshots, err := st.ListLatestInsightSnapshotsByTask(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 0 {
		t.Fatalf("failed run persisted %d snapshot(s)", len(snapshots))
	}
}

func TestFreeSlotsSumsSchedulableSpareCapacity(t *testing.T) {
	st := store.NewMemory()
	// online, 2 active of default 8 → 6 free
	registerTestWorker(t, st, "w1", "region-a", 2)
	// online, 8 active of default 8 → 0 free
	registerTestWorker(t, st, "w2", "region-a", 8)
	// drained: contributes nothing even with spare capacity
	if err := st.RegisterWorker(&model.Worker{
		ID: "w3", ConnectionState: "connected", SchedulingState: "disabled", ActiveShards: 0,
	}); err != nil {
		t.Fatal(err)
	}
	// offline: contributes nothing
	if err := st.RegisterWorker(&model.Worker{
		ID: "w4", Status: model.WorkerStatusOffline, ActiveShards: 0,
	}); err != nil {
		t.Fatal(err)
	}

	sch := New(st) // defaultMaxShardsPerWorker = 8
	if got := sch.freeSlots(); got != 6 {
		t.Fatalf("freeSlots = %d, want 6", got)
	}
}

func TestFreeSlotsUncappedWorker(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "w1", ConnectionState: "connected", SchedulingState: "enabled", MaxShards: -1, ActiveShards: 3,
	}); err != nil {
		t.Fatal(err)
	}
	sch := New(st, WithMaxShardsPerWorker(0)) // no global cap either → uncapped
	if got := sch.freeSlots(); got != freeSlotsUncapped {
		t.Fatalf("freeSlots = %d, want freeSlotsUncapped(%d)", got, freeSlotsUncapped)
	}
}

func TestListPendingShardsCapsAndOrders(t *testing.T) {
	st := store.NewMemory()
	// Two tasks with different priority; higher priority must come first.
	if err := st.CreateTask(&model.Task{ID: "lo", Status: model.TaskStatusRunning, Priority: 1}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{ID: "hi", Status: model.TaskStatusRunning, Priority: 5}); err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	// Create low-priority shards first (older), high-priority after (newer).
	for i := 0; i < 3; i++ {
		if err := st.CreateShard(&model.Shard{
			ID: "lo-" + string(rune('a'+i)), TaskID: "lo", Status: model.ShardStatusPending,
			UpdatedAt: base.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// A manifest can create pending shards incrementally, but they remain
	// invisible until the task commits by transitioning to running.
	if err := st.CreateTask(&model.Task{ID: "importing", Status: model.TaskStatusImporting, Priority: 100}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "importing-a", TaskID: "importing", Status: model.ShardStatusPending, UpdatedAt: base,
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := st.CreateShard(&model.Shard{
			ID: "hi-" + string(rune('a'+i)), TaskID: "hi", Status: model.ShardStatusPending,
			UpdatedAt: base.Add(time.Duration(10+i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// The bounded result takes one shard from each task before beginning the
	// next round. Priority orders tasks within a round.
	got := st.ListPendingShards(2)
	if len(got) != 2 {
		t.Fatalf("ListPendingShards(2) returned %d rows, want 2", len(got))
	}
	if got[0].ID != "hi-a" || got[1].ID != "lo-a" {
		t.Fatalf("pending order = [%s, %s], want [hi-a, lo-a]", got[0].ID, got[1].ID)
	}

	// limit<=0 means no cap, while preserving round-robin task interleaving.
	all := st.ListPendingShards(0)
	if len(all) != 6 {
		t.Fatalf("ListPendingShards(0) returned %d rows, want 6", len(all))
	}
	want := []string{"hi-a", "lo-a", "hi-b", "lo-b", "hi-c", "lo-c"}
	for i := range want {
		if all[i].ID != want[i] {
			t.Fatalf("pending shard %d = %s, want %s", i, all[i].ID, want[i])
		}
	}
}

// TestPriorityOrderingIgnoresTaskType pins the contract behind the landing /
// warmup default: dispatch priority is a task attribute, and the scheduler and
// its store queries never consult task_type when ordering. Sync, landing and
// warmup therefore compete purely on the stored priority value.
func TestPriorityOrderingIgnoresTaskType(t *testing.T) {
	st := store.NewMemory()
	base := time.Now()

	// Deliberately create the lowest-priority task first: a creation-order (or
	// type-based) tie-break would produce the opposite result.
	tasks := []*model.Task{
		{ID: "warmup-lower", TaskType: model.TaskTypeWarmup, Status: model.TaskStatusRunning, Priority: model.PriorityLow - 1, CreatedAt: base},
		{ID: "landing-low", TaskType: model.TaskTypeLanding, Status: model.TaskStatusRunning, Priority: model.PriorityLow, CreatedAt: base.Add(time.Second)},
		{ID: "sync-normal", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, Priority: model.PriorityDefault, CreatedAt: base.Add(2 * time.Second)},
	}
	for _, task := range tasks {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateShard(&model.Shard{
			ID: task.ID + "-shard", TaskID: task.ID, Status: model.ShardStatusPending, UpdatedAt: base,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Shard dispatch: priority orders tasks, regardless of their type.
	got := st.ListPendingShards(0)
	want := []string{"sync-normal-shard", "landing-low-shard", "warmup-lower-shard"}
	if len(got) != len(want) {
		t.Fatalf("ListPendingShards(0) returned %d shards, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i] {
			t.Fatalf("pending shard %d = %s, want %s", i, got[i].ID, want[i])
		}
	}

	// Pending-task dispatch uses the same rule, again without looking at type.
	for _, task := range tasks {
		task.Status = model.TaskStatusPending
		if err := st.UpdateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	ordered := st.ListPendingTasks()
	if len(ordered) != len(want) {
		t.Fatalf("ListPendingTasks returned %d tasks, want %d", len(ordered), len(want))
	}
	for i, task := range ordered {
		if got := task.ID + "-shard"; got != want[i] {
			t.Fatalf("pending task %d = %s (%s), want %s", i, task.ID, task.TaskType, want[i])
		}
	}
}

func TestEligibleWorkersHonorsTaskWorkerShardLimit(t *testing.T) {
	st := store.NewMemory()
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	registerTestWorker(t, st, "worker-b", "region-a", 0)
	task := &model.Task{ID: "task-limited", Status: model.TaskStatusRunning, MaxShardsPerWorker: 1}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "active-a", TaskID: task.ID, WorkerID: "worker-a", Status: model.ShardStatusRunning,
	}); err != nil {
		t.Fatal(err)
	}

	candidates, err := New(st).buildDispatchCandidates(task, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range candidates {
		if c.worker.ID != "worker-b" {
			t.Fatalf("candidate on %s, want only worker-b", c.worker.ID)
		}
	}
}

func TestEligibleWorkersReportsTaskWorkerShardLimit(t *testing.T) {
	st := store.NewMemory()
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	task := &model.Task{ID: "task-limited", Status: model.TaskStatusRunning, MaxShardsPerWorker: 1}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{
		ID: "active-a", TaskID: task.ID, WorkerID: "worker-a", Status: model.ShardStatusAssigned,
	}); err != nil {
		t.Fatal(err)
	}

	_, err := New(st).buildDispatchCandidates(task, "")
	if err == nil || !strings.Contains(err.Error(), "waiting for a slot") || !strings.Contains(err.Error(), "task=1/1") {
		t.Fatalf("buildDispatchCandidates error = %v, want task limit diagnostic", err)
	}
}

// TestFailOrRetryShardDoesNotAccumulateAcrossRetries guards the reported bug:
// a shard that transfers its data but fails the metadata-finalize step is
// auto-retried, re-running the same file set each time. Because live progress
// writes are absolute (rclone re-scans and reports the same totals), folding
// each attempt's counters into prev would multiply the task's processed
// bytes/files by the retry count. The task total must track a single attempt.
func TestFailOrRetryShardDoesNotAccumulateAcrossRetries(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-retry", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusRunning}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}

	const attemptBytes, attemptFiles = int64(574571220917), int64(2832)
	sch := New(st)

	// Simulate defaultMaxRetries cycles: each attempt re-scans the same set
	// (absolute progress write), then fails the finalize step and is re-queued.
	for i := 0; i < sch.maxRetries; i++ {
		cur, _ := st.GetShard(shard.ID)
		cur.Status = model.ShardStatusRunning
		cur.BytesDone = attemptBytes
		cur.FilesDone = attemptFiles
		if err := st.UpdateShard(cur); err != nil {
			t.Fatal(err)
		}
		sch.failOrRetryShard(task, cur, "metadata finalize failed")
		if got, _ := st.GetShard(shard.ID); got.Status != model.ShardStatusPending {
			t.Fatalf("after retry %d shard status=%s, want pending", i+1, got.Status)
		}
		// The requeue recomputes the task counters immediately: the zeroed
		// shard must stop contributing its previous attempt's totals.
		if got, _ := st.GetTask(task.ID); got.ShardFilesDone != 0 {
			t.Fatalf("after retry %d task files=%d, want 0 (reconciled on requeue)", i+1, got.ShardFilesDone)
		}
	}

	// One more absolute-progress write on the final attempt, then reconcile the
	// denormalized task counters from the shards table.
	cur, _ := st.GetShard(shard.ID)
	cur.Status = model.ShardStatusRunning
	cur.BytesDone = attemptBytes
	cur.FilesDone = attemptFiles
	if err := st.UpdateShard(cur); err != nil {
		t.Fatal(err)
	}
	if err := st.ReconcileTaskShardCounters(task.ID); err != nil {
		t.Fatal(err)
	}

	got, _ := st.GetTask(task.ID)
	if got.ShardBytesDone != attemptBytes {
		t.Fatalf("task bytes=%d, want %d (must not accumulate across retries)", got.ShardBytesDone, attemptBytes)
	}
	if got.ShardFilesDone != attemptFiles {
		t.Fatalf("task files=%d, want %d (must not accumulate across retries)", got.ShardFilesDone, attemptFiles)
	}
}

// TestWithMaxRetriesZeroDisablesRetry verifies that WithMaxRetries(0) makes a
// shard fail permanently on its first failure (no re-queue), while the default
// scheduler still retries up to defaultMaxRetries.
func TestWithMaxRetriesZeroDisablesRetry(t *testing.T) {
	t.Run("zero disables", func(t *testing.T) {
		st := store.NewMemory()
		task := &model.Task{ID: "task-noretry", Status: model.TaskStatusRunning}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		shard := &model.Shard{ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusRunning}
		if err := st.CreateShard(shard); err != nil {
			t.Fatal(err)
		}
		sch := New(st, WithMaxRetries(0))
		sch.failOrRetryShard(task, shard, "worker operation failed")
		got, _ := st.GetShard(shard.ID)
		if got.Status != model.ShardStatusFailed {
			t.Fatalf("shard status=%s, want failed (retries disabled)", got.Status)
		}
		if got.Retries != 0 {
			t.Fatalf("shard retries=%d, want 0", got.Retries)
		}
	})

	t.Run("negative clamps to zero", func(t *testing.T) {
		sch := New(store.NewMemory(), WithMaxRetries(-5))
		if sch.maxRetries != 0 {
			t.Fatalf("maxRetries=%d, want 0 (negative clamped)", sch.maxRetries)
		}
	})

	t.Run("default retries", func(t *testing.T) {
		sch := New(store.NewMemory())
		if sch.maxRetries != defaultMaxRetries {
			t.Fatalf("maxRetries=%d, want %d (default)", sch.maxRetries, defaultMaxRetries)
		}
	})
}

func TestDispatchWaitLogIsTaskScopedAndRateLimited(t *testing.T) {
	newPendingShard := func(t *testing.T, opts ...Option) (*Scheduler, *model.Task, *model.Shard) {
		st := store.NewMemory()
		registerTestWorker(t, st, "worker-a", "region-a", 0)
		task := &model.Task{ID: "task-limited", Name: "large sync", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, MaxShardsPerWorker: 1}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateShard(&model.Shard{ID: "active-a", TaskID: task.ID, WorkerID: "worker-a", Status: model.ShardStatusRunning}); err != nil {
			t.Fatal(err)
		}
		return New(st, opts...), task, &model.Shard{ID: "pending-a", TaskID: task.ID}
	}

	t.Run("first emission carries the dispatch fields", func(t *testing.T) {
		core, observed := observer.New(zapcore.DebugLevel)
		sch, task, shard := newPendingShard(t, WithLogger(zap.New(core)))
		sch.logDispatchWait(task, shard, fmt.Errorf("no worker available"))
		sch.logDispatchWait(task, shard, fmt.Errorf("no worker available"))
		entries := observed.FilterMessage("scheduler: dispatch waiting").All()
		require.Len(t, entries, 1)
		fields := entries[0].ContextMap()
		require.Equal(t, "task-limited", fields["task_id"])
		require.Equal(t, "large sync", fields["task_name"])
		require.Equal(t, int64(1), fields["task_worker_limit"])
		require.Equal(t, int64(1), fields["task_limit_reached"])
	})

	t.Run("suppressed waits are reported once the interval elapses", func(t *testing.T) {
		core, observed := observer.New(zapcore.DebugLevel)
		sch, task, shard := newPendingShard(t, WithLogger(zap.New(core)))
		dispatchErr := fmt.Errorf("no worker available")
		sch.logDispatchWait(task, shard, dispatchErr)
		sch.logDispatchWait(task, shard, dispatchErr)
		sch.dispatchWaitLogMu.Lock()
		state := sch.dispatchWaitLogs[task.ID]
		state.lastLogged = time.Now().Add(-dispatchWaitLogInterval)
		sch.dispatchWaitLogs[task.ID] = state
		sch.dispatchWaitLogMu.Unlock()
		sch.logDispatchWait(task, shard, dispatchErr)
		entries := observed.FilterMessage("scheduler: dispatch waiting").All()
		require.Len(t, entries, 2)
		require.Equal(t, int64(1), entries[1].ContextMap()["suppressed"])
	})
}

// TestSchedulerWithoutLoggerIsSilentBeforeSetup pins the pre-Setup fallback:
// a Scheduler built without WithLogger logs to a no-op and must not panic.
// After logging.Setup, New requires an injected logger.
func TestSchedulerWithoutLoggerIsSilentBeforeSetup(t *testing.T) {
	st := store.NewMemory()
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	task := &model.Task{ID: "task-limited", Name: "large sync", TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, MaxShardsPerWorker: 1}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "active-a", TaskID: task.ID, WorkerID: "worker-a", Status: model.ShardStatusRunning}); err != nil {
		t.Fatal(err)
	}
	sch := New(st)
	shard := &model.Shard{ID: "pending-a", TaskID: task.ID}
	sch.logDispatchWait(task, shard, fmt.Errorf("no worker available"))
	sch.logDispatchWait(task, shard, fmt.Errorf("no worker available"))
}

func TestDispatchStagesManifestAcrossWorkerRegions(t *testing.T) {
	st := store.NewMemory()
	producer := &model.Worker{ID: "producer", Region: "region-a"}
	transfer := &model.Worker{ID: "transfer", Region: "region-b"}
	if err := st.RegisterWorker(producer); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(transfer); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.ManifestStagingResolver = func(path, region string) (string, error) {
		if path != "/mnt/shared/part-000001.txt" || region != "region-a" {
			t.Fatalf("resolver path=%q region=%q", path, region)
		}
		return "region-a-sftp:/mnt/shared/part-000001.txt", nil
	}
	task := &model.Task{ID: "task-1", FilterType: model.FilterFileList, ManifestProducerWorkerID: producer.ID}
	shard := &model.Shard{ID: "shard-1", TaskID: task.ID, ManifestPath: "/mnt/shared/part-000001.txt"}
	if err := sch.dispatchViaAgent(context.Background(), uow, "primary", "server-1", 1, task, shard, transfer, TransferModeRemote, "source:", "destination:", rclonemodel.JobConfig{}); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	copy := command.GetStartCopy()
	if copy.GetTaskId() != task.ID || copy.GetManifestPath() != shard.ManifestPath || copy.GetManifestStagingPath() != "region-a-sftp:/mnt/shared/part-000001.txt" {
		t.Fatalf("StartCopy manifest handoff = %+v", copy)
	}
}

func TestDispatchAssumesSharedManifestWithinWorkerRegion(t *testing.T) {
	st := store.NewMemory()
	producer := &model.Worker{ID: "producer", Region: "region-a"}
	transfer := &model.Worker{ID: "transfer", Region: "region-a"}
	if err := st.RegisterWorker(producer); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(transfer); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	task := &model.Task{ID: "task-1", FilterType: model.FilterFileList, ManifestProducerWorkerID: producer.ID}
	shard := &model.Shard{ID: "shard-1", TaskID: task.ID, ManifestPath: "/mnt/shared/part-000001.txt"}
	if err := sch.dispatchViaAgent(context.Background(), uow, "primary", "server-1", 1, task, shard, transfer, TransferModeRemote, "source:", "destination:", rclonemodel.JobConfig{}); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	if got := command.GetStartCopy().GetManifestStagingPath(); got != "" {
		t.Fatalf("same-region staging path = %q, want empty", got)
	}
	if !command.GetStartCopy().GetManifestLocalAllowed() {
		t.Fatal("same region must permit local access")
	}
	sch.ManifestStagingResolver = func(path, region string) (string, error) { return "region-sftp:" + path, nil }
	if err := sch.dispatchViaAgent(context.Background(), uow, "primary", "server-1", 1, task, shard, transfer, TransferModeRemote, "source:", "destination:", rclonemodel.JobConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	if command.GetStartCopy().GetManifestStagingPath() == "" || !command.GetStartCopy().GetManifestLocalAllowed() {
		t.Fatal("same-region network fallback was lost")
	}
}
func TestDispatchSFTPManifestPathSameRegion(t *testing.T) {
	st := store.NewMemory()
	producer := &model.Worker{ID: "producer", Region: "region-a"}
	transfer := &model.Worker{ID: "transfer", Region: "region-a"}
	if err := st.RegisterWorker(producer); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(transfer); err != nil {
		t.Fatal(err)
	}
	uow := &recordingAssignmentStore{}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.ManifestStagingResolver = func(path, region string) (string, error) {
		return "region-sftp:" + path, nil
	}
	task := &model.Task{ID: "task-1", FilterType: model.FilterFileList, ManifestProducerWorkerID: producer.ID}
	// Simulate a shard whose ManifestPath already contains a colon (SFTP path)
	shard := &model.Shard{ID: "shard-1", TaskID: task.ID, ManifestPath: "region-a-sftp:/mnt/shared/part-000001.txt"}
	if err := sch.dispatchViaAgent(context.Background(), uow, "primary", "server-1", 1, task, shard, transfer, TransferModeRemote, "source:", "destination:", rclonemodel.JobConfig{}); err != nil {
		t.Fatal(err)
	}
	var command agentv1.Command
	if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
		t.Fatal(err)
	}
	// When producer and transfer are in the same region, even with an SFTP path,
	// manifestLocalAllowed should be true because the SFTP path can be localized
	if !command.GetStartCopy().GetManifestLocalAllowed() {
		t.Fatal("same-region SFTP manifest should allow local access")
	}
	if command.GetStartCopy().GetManifestStagingPath() != "region-a-sftp:/mnt/shared/part-000001.txt" {
		t.Fatalf("staging path = %q, want %q", command.GetStartCopy().GetManifestStagingPath(), "region-a-sftp:/mnt/shared/part-000001.txt")
	}
}

// TestNotifyIsNonBlockingAndCoalesces verifies the wake channel never blocks the
// caller and collapses a burst of wakes into at most one pending drain.
func TestNotifyIsNonBlockingAndCoalesces(t *testing.T) {
	sch := New(store.NewMemory())
	// Many wakes with no dispatcher draining must not block or panic.
	for i := 0; i < 1000; i++ {
		sch.Notify()
	}
	// Buffer is 1, so exactly one signal is queued; a reader drains one then blocks.
	select {
	case <-sch.wake:
	default:
		t.Fatal("expected one coalesced wake to be queued")
	}
	select {
	case <-sch.wake:
		t.Fatal("expected the burst to coalesce to a single queued wake")
	default:
	}
}

// TestWakeDispatchesWithoutWaitingSafetyTick verifies that a pending shard is
// dispatched promptly when Notify fires, rather than waiting for the 30s
// safety-net tick. It drives the real runPendingDispatcher loop.
func TestWakeDispatchesWithoutWaitingSafetyTick(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-1", SourceFS: "source:", DestinationFS: "destination:",
		Status: model.TaskStatusRunning, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, // Direction removed,
		Dirs: []string{"dir"}, Status: model.ShardStatusPending,
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	uow := &signalingAssignmentStore{assigned: make(chan string, 1)}
	sch := New(st)
	sch.ConfigureAgentDispatch(uow)
	sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
	sch.FsRegionRewriter = func(src, dst, _, _, _ string, _ TransferMode) (string, string, error) { return src, dst, nil }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go sch.runPendingDispatcher(ctx)
	sch.Notify()

	// The safety-net tick is 30s; this deadline is far shorter, so success proves
	// the wake drove the dispatch rather than the tick.
	select {
	case shardID := <-uow.assigned:
		if shardID != shard.ID {
			t.Fatalf("assigned shard=%s, want %s", shardID, shard.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shard was not dispatched within the wake window (would have needed the 30s tick)")
	}
}

// signalingAssignmentStore reports assignments across goroutines; the
// assignment row itself is persisted by the real UoW, not the Memory Store.
type signalingAssignmentStore struct {
	assigned chan string
}

func (s *signalingAssignmentStore) CreateAssignmentAndCommand(_ context.Context, params store.CreateAssignmentAndCommandParams) error {
	select {
	case s.assigned <- params.ShardID:
	default:
	}
	return nil
}

func (s *signalingAssignmentStore) CreateAttemptCommand(context.Context, store.CreateAttemptCommandParams) error {
	return nil
}

// finalizeOrderStore records the task's denormalized shard counters at the
// instant the terminal status is written, so a test can assert what a reader
// that observes "completed" would see.
type finalizeFailingStore struct {
	*store.Memory
	err error
}

func (f *finalizeFailingStore) FinalizeTaskResult(string, model.TaskStatus, string, int64, int64, float64, time.Time) error {
	return f.err
}

type finalizeOrderStore struct {
	*store.Memory
	atFinalize *model.Task
}

func (f *finalizeOrderStore) FinalizeTaskResult(id string, status model.TaskStatus, lastError string, bytesDone, filesDone int64, avgSpeed float64, updatedAt time.Time) error {
	if t, ok := f.Memory.GetTask(id); ok {
		snapshot := *t
		f.atFinalize = &snapshot
	}
	return f.Memory.FinalizeTaskResult(id, status, lastError, bytesDone, filesDone, avgSpeed, updatedAt)
}

// TestMaybeFinalizeTaskReconcilesCountersBeforeTerminalStatus pins the finalize
// order: shard counters are reconciled before the terminal status is persisted.
// Otherwise a reader polling for "completed" could see stale
// shard_files_done/shard_bytes_done/shards_done between the two writes.
func TestMaybeFinalizeTaskReconcilesCountersBeforeTerminalStatus(t *testing.T) {
	st := &finalizeOrderStore{Memory: store.NewMemory()}
	task := &model.Task{ID: "task-order", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	for _, sh := range []*model.Shard{
		{ID: "shard-a", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 3, BytesDone: 30},
		{ID: "shard-b", TaskID: task.ID, Status: model.ShardStatusSucceeded, FilesDone: 2, BytesDone: 25},
	} {
		if err := st.CreateShard(sh); err != nil {
			t.Fatal(err)
		}
	}
	// Leave the denormalized counters stale, as they are when the last shard's
	// terminal event lands before any reconcile has run.
	if got, _ := st.GetTask(task.ID); got.ShardFilesDone != 0 || got.ShardsDone != 0 {
		t.Fatalf("precondition: counters should start stale, got files=%d done=%d", got.ShardFilesDone, got.ShardsDone)
	}

	var broadcast *model.Task
	sch := New(st)
	sch.OnTaskUpdate = func(t *model.Task) {
		snapshot := *t
		broadcast = &snapshot
	}
	sch.maybeFinalizeTask(task.ID)

	if st.atFinalize == nil {
		t.Fatal("FinalizeTaskResult was not called")
	}
	at := st.atFinalize
	if at.ShardsTotal != 2 || at.ShardsDone != 2 || at.ShardFilesDone != 5 || at.ShardBytesDone != 55 {
		t.Fatalf("counters when terminal status was written: total=%d done=%d files=%d bytes=%d, want 2/2/5/55 (reconcile must run first)",
			at.ShardsTotal, at.ShardsDone, at.ShardFilesDone, at.ShardBytesDone)
	}

	got, _ := st.GetTask(task.ID)
	if got.Status != model.TaskStatusCompleted {
		t.Fatalf("status=%s, want completed", got.Status)
	}
	if got.FilesDone != 5 || got.BytesDone != 55 || got.ShardFilesDone != 5 || got.ShardBytesDone != 55 {
		t.Fatalf("final task files=%d bytes=%d shard_files=%d shard_bytes=%d, want 5/55/5/55",
			got.FilesDone, got.BytesDone, got.ShardFilesDone, got.ShardBytesDone)
	}
	if broadcast == nil || broadcast.ShardFilesDone != 5 || broadcast.ShardsDone != 2 || broadcast.ProgressPct != 100 {
		t.Fatalf("broadcast task = %+v, want reconciled counters and progress_pct=100", broadcast)
	}
}

// A worker disconnect makes its shards unknown while the Agent-side job may
// still be running. For a stop/delete task, recovery must first give the Agent
// time to reconnect and receive the queued stop command; finalizing earlier
// would delete that command with the task.
func TestRecoverUnknownShardsWaitsForStopGrace(t *testing.T) {
	previous := stoppedUnknownShardGrace
	stoppedUnknownShardGrace = time.Minute
	t.Cleanup(func() { stoppedUnknownShardGrace = previous })

	statuses := []model.TaskStatus{model.TaskStatusCanceling, model.TaskStatusDeleting}
	st := store.NewMemory()
	for _, status := range statuses {
		taskID := "task-" + string(status)
		if err := st.CreateTask(&model.Task{ID: taskID, Status: status}); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateShard(&model.Shard{
			ID: "shard-" + string(status), TaskID: taskID,
			Status: model.ShardStatusUnknown, UpdatedAt: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	sch := New(st)
	sch.recoverUnknownShards()
	for _, status := range statuses {
		shard, ok := st.GetShard("shard-" + string(status))
		if !ok || shard.Status != model.ShardStatusUnknown {
			t.Fatalf("%s shard=%+v ok=%t, want still unknown inside the grace period", status, shard, ok)
		}
	}

	for _, status := range statuses {
		shard, _ := st.GetShard("shard-" + string(status))
		shard.UpdatedAt = time.Now().Add(-2 * time.Minute)
		if err := st.UpdateShard(shard); err != nil {
			t.Fatal(err)
		}
	}
	sch.recoverUnknownShards()
	for _, status := range statuses {
		shard, ok := st.GetShard("shard-" + string(status))
		if !ok || shard.Status != model.ShardStatusCanceled {
			t.Fatalf("%s shard=%+v ok=%t, want canceled after the grace period", status, shard, ok)
		}
	}
}

// The map grows once per task that ever waited for capacity. Without pruning it
// only grows; an entry is only stale once its task stopped waiting long enough
// that the rate-limited writer would have refreshed it.
func TestPruneDispatchWaitLogsDropsOnlyStaleEntries(t *testing.T) {
	st := store.NewMemory()
	registerTestWorker(t, st, "worker-a", "region-a", 0)
	task := &model.Task{
		ID: "task-prune", Name: "large sync", TaskType: model.TaskTypeSync,
		Status: model.TaskStatusRunning, MaxShardsPerWorker: 1,
	}
	require.NoError(t, st.CreateTask(task))
	shard := &model.Shard{ID: "pending-a", TaskID: task.ID}

	core, _ := observer.New(zapcore.DebugLevel)
	sch := New(st, WithLogger(zap.New(core)))
	sch.logDispatchWait(task, shard, fmt.Errorf("no worker available"))

	sch.dispatchWaitLogMu.Lock()
	_, recorded := sch.dispatchWaitLogs[task.ID]
	sch.dispatchWaitLogMu.Unlock()
	require.True(t, recorded, "waiting task must be recorded")

	// A task that is still waiting keeps refreshing lastLogged, so it must not
	// be pruned no matter how often the sweep runs.
	sch.pruneDispatchWaitLogs(time.Now())
	sch.dispatchWaitLogMu.Lock()
	_, recorded = sch.dispatchWaitLogs[task.ID]
	sch.dispatchWaitLogMu.Unlock()
	require.True(t, recorded, "fresh entry must survive pruning")

	sch.dispatchWaitLogMu.Lock()
	state := sch.dispatchWaitLogs[task.ID]
	state.lastLogged = time.Now().Add(-dispatchWaitLogRetention - time.Second)
	sch.dispatchWaitLogs[task.ID] = state
	sch.dispatchWaitLogMu.Unlock()

	sch.pruneDispatchWaitLogs(time.Now())
	sch.dispatchWaitLogMu.Lock()
	_, recorded = sch.dispatchWaitLogs[task.ID]
	sch.dispatchWaitLogMu.Unlock()
	require.False(t, recorded, "entry past the retention window must be pruned")
}

// A pruned task that starts waiting again logs immediately instead of staying
// suppressed; that is the intended semantics, not a regression.
func TestPrunedWaitStateLogsAgainImmediately(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	sch := New(store.NewMemory(), WithLogger(zap.New(core)))
	task := &model.Task{ID: "task-prune-2", Name: "sync", TaskType: model.TaskTypeSync}
	shard := &model.Shard{ID: "pending-b", TaskID: task.ID}

	sch.logDispatchWait(task, shard, fmt.Errorf("no worker available"))
	sch.dispatchWaitLogs[task.ID] = dispatchWaitLogState{lastLogged: time.Now().Add(-dispatchWaitLogRetention - time.Second)}
	sch.pruneDispatchWaitLogs(time.Now())
	sch.logDispatchWait(task, shard, fmt.Errorf("no worker available"))

	require.Len(t, observed.FilterMessage("scheduler: dispatch waiting").All(), 2)
}
