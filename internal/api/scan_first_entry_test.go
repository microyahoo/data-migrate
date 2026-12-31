package api

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// recordingTopLevelCommands answers StartListTopLevel with a fixed wire result
// and records every top-level command it receives.
type recordingTopLevelCommands struct {
	mu       sync.Mutex
	result   map[string]any
	topLevel []*agentv1.StartListTopLevel
}

func (c *recordingTopLevelCommands) Execute(_ context.Context, _, _, commandType string, command *agentv1.Command) (store.AgentCommandOutcome, error) {
	payload := []byte("null")
	if action := command.GetStartListTopLevel(); action != nil {
		c.mu.Lock()
		c.topLevel = append(c.topLevel, action)
		c.mu.Unlock()
		data, err := json.Marshal(c.result)
		if err != nil {
			return store.AgentCommandOutcome{}, err
		}
		payload = data
	}
	return store.AgentCommandOutcome{Status: agentcontract.CommandCompleted, Complete: true, ResultType: commandType, ResultData: payload}, nil
}

func (c *recordingTopLevelCommands) sent() []*agentv1.StartListTopLevel {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*agentv1.StartListTopLevel(nil), c.topLevel...)
}

func newFirstEntryScanServer(t *testing.T, commands AgentCommandExecutor) (*Server, *store.Memory, *model.Task) {
	t.Helper()
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline, Region: "volcengine",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-first-entry", Owner: "alice", Status: model.TaskStatusRunning,
		TaskType: model.TaskTypeSync, FilterType: model.FilterDirList,
		SourceFS: "srcs3:bucket/videos", DestinationFS: "srcs3:bucket/out",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = commands
	return srv, st, task
}

// rclone prints nothing for a directory until it has read all of it, so a
// scan bounds the wait for the first line: a silent root is too large to shard
// by top-level entries. The bound defaults to 60s and follows the configured
// value.
func TestDoScanDirListBoundsFirstEntryWait(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured time.Duration
		wantMillis uint32
	}{
		{name: "default", wantMillis: 60_000},
		{name: "configured", configured: 5 * time.Second, wantMillis: 5_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commands := &recordingTopLevelCommands{result: map[string]any{"directories": []string{"alpha"}, "files": []string{}}}
			srv, _, task := newFirstEntryScanServer(t, commands)
			srv.ScanFirstEntryTimeout = tc.configured

			if _, err := srv.doScanDirList(context.Background(), task); err != nil {
				t.Fatal(err)
			}
			sent := commands.sent()
			if len(sent) != 1 {
				t.Fatalf("top-level commands = %d, want 1", len(sent))
			}
			if got := sent[0].GetFirstEntryTimeoutMs(); got != tc.wantMillis {
				t.Fatalf("first_entry_timeout_ms = %d, want %d", got, tc.wantMillis)
			}
		})
	}
}

// Landing and insight have no manifest path: a timeout would only collapse
// them to one whole-root shard, so their scans keep waiting for the listing.
func TestDoScanDirListLeavesNonSyncListingUnbounded(t *testing.T) {
	commands := &recordingTopLevelCommands{result: map[string]any{"directories": []string{"alpha"}, "files": []string{}}}
	srv, _, task := newFirstEntryScanServer(t, commands)
	task.TaskType = model.TaskTypeInsight

	if _, err := srv.doScanDirList(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	sent := commands.sent()
	if len(sent) != 1 || sent[0].GetFirstEntryTimeoutMs() != 0 {
		t.Fatalf("insight top-level commands = %+v, want one without a first-entry bound", sent)
	}
}

// The browse endpoints render whatever the directory holds; they must keep
// waiting for the whole listing and never send the scan's bound.
func TestBrowseListTopLevelSendsNoFirstEntryBound(t *testing.T) {
	commands := &recordingTopLevelCommands{result: map[string]any{"directories": []string{}, "files": []string{"a.mp4"}}}
	worker := &agentWorker{executor: commands, workerID: "worker-scan"}

	if _, err := worker.ListTopLevel(context.Background(), "srcs3:bucket/videos", ""); err != nil {
		t.Fatal(err)
	}
	sent := commands.sent()
	if len(sent) != 1 || sent[0].GetFirstEntryTimeoutMs() != 0 {
		t.Fatalf("browse top-level commands = %+v, want one without a first-entry bound", sent)
	}
}

// A timed-out listing comes back truncated with no sample; the scan must take
// the manifest path for a sync task, exactly as for a cap-truncated root.
func TestScanListingDecodesFirstEntryTimeout(t *testing.T) {
	commands := &recordingTopLevelCommands{result: map[string]any{
		"directories": []string{}, "files": []string{}, "truncated": true, "first_entry_timed_out": true,
	}}
	worker := &agentWorker{executor: commands, workerID: "worker-scan"}

	listing, err := worker.ListTopLevelForScan(context.Background(), "srcs3:bucket/videos", "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !listing.Truncated || !listing.FirstEntryTimedOut {
		t.Fatalf("listing = %+v, want truncated by the first-entry timeout", listing)
	}
}
