package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type fakeAgentCommandExecutor struct {
	mu          sync.Mutex
	workerID    string
	scope       string
	commandType string
	command     *agentv1.Command
	// commands keeps every dispatched command in order. command alone is the
	// most recent one, which is not enough when a pipeline dispatches phases
	// concurrently (diff manifest lists both sides, then compares).
	commands []*agentv1.Command
	result   any
	err      error
	calls    int
}

func (f *fakeAgentCommandExecutor) Execute(_ context.Context, workerID, scope, commandType string, command *agentv1.Command) (store.AgentCommandOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.workerID, f.scope, f.commandType, f.command = workerID, scope, commandType, command
	f.commands = append(f.commands, command)
	if f.err != nil {
		return store.AgentCommandOutcome{}, f.err
	}
	data, _ := json.Marshal(f.result)
	return store.AgentCommandOutcome{
		Status: agentcontract.CommandCompleted, Complete: true, ResultType: commandType, ResultData: data,
	}, nil
}

func TestAgentWorkerSplitsManifestThroughDurableCommandResult(t *testing.T) {
	executor := &fakeAgentCommandExecutor{result: &agentv1.ManifestSplitResult{
		ManifestVersion: "v1", TotalLines: 2,
		Shards: []*agentv1.ManifestShard{{Path: "/shared/work/sync-tasks/task/manifests/v1/part-000001.txt", Lines: 2}},
	}}
	client := &agentWorker{executor: executor, workerID: "worker-1", remoteConfigVersion: "config-v1"}
	result, err := client.SplitManifest(context.Background(), &agentv1.SplitManifest{
		Fs: "remote:", ManifestPath: "input/list.txt", LocalManifestPath: "/local/list.txt",
		TaskId: "task", ManifestVersion: "v1", ListType: "file_list", EntriesPerShard: 2, RemoteConfigVersion: "config-v1",
	})
	if err != nil || result == nil || result.GetTotalLines() != 2 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	action := executor.command.GetSplitManifest()
	if action.GetLocalManifestPath() != "/local/list.txt" {
		t.Fatal("split lost local hint")
	}
	if executor.commandType != "split_manifest" || action == nil || action.GetFs() != "remote:" ||
		action.GetManifestPath() != "input/list.txt" || action.GetManifestDir() != "" ||
		action.GetTaskId() != "task" || action.GetRemoteConfigVersion() != "config-v1" {
		t.Fatalf("command=%+v", executor.command)
	}
}

func TestRemoteInventoryIsCanonicalAndTemporarilyDrainsWorker(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	for _, remote := range []*model.Remote{
		{ID: "b", Name: "b", Type: "local", MountPoints: []string{"/mnt/b"}, Params: map[string]string{"root": "/mnt/b", model.SFTPEnabledParamKey: "true", "host": "host-b", "user": "user-b"}},
		{ID: "a", Name: "a", Type: "s3", Params: map[string]string{"provider": "AWS"}},
	} {
		if err := st.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
	}
	executor := &fakeAgentCommandExecutor{}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = executor
	if err := server.applyRemoteSnapshotToAgent(context.Background(), worker); err != nil {
		t.Fatal(err)
	}
	action := executor.command.GetUpdateRemoteConfig()
	if action == nil || len(action.GetRemotes()) != 2 || action.GetRemotes()[0].GetName() != "a" || action.GetRemotes()[1].GetName() != "b" {
		t.Fatalf("remote inventory=%+v", action)
	}
	canonical := proto.Clone(action).(*agentv1.UpdateRemoteConfig)
	canonical.ConfigHash = nil
	payload, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(canonical)
	hash := sha256.Sum256(payload)
	if string(hash[:]) != string(action.GetConfigHash()) {
		t.Fatal("remote inventory hash is not canonical")
	}
	updated, _ := st.GetWorker(worker.ID)
	if updated.SchedulingDisabled || updated.SchedulingState != "enabled" || updated.PendingConfigVersion != "" ||
		updated.EffectiveConfigVersion != action.GetRemoteConfigVersion() {
		t.Fatalf("worker after config=%+v", updated)
	}
}

func TestRemoteInventorySkipsAlreadyEffectiveVersion(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{ID: "a", Name: "a", Type: "s3", Params: map[string]string{"provider": "AWS"}}); err != nil {
		t.Fatal(err)
	}
	executor := &fakeAgentCommandExecutor{}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = executor
	if err := server.applyRemoteSnapshotToAgent(context.Background(), worker); err != nil {
		t.Fatal(err)
	}
	if executor.calls != 1 {
		t.Fatalf("first apply calls=%d, want 1", executor.calls)
	}
	first, _ := st.GetWorker(worker.ID)
	if err := server.applyRemoteSnapshotToAgent(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if executor.calls != 1 {
		t.Fatalf("already effective config triggered another command: calls=%d", executor.calls)
	}
}

func TestRemoteInventoryFailureRestoresSchedulingState(t *testing.T) {
	st := store.NewMemory()
	worker := &model.Worker{
		ID: "worker-1", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy",
	}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{ID: "a", Name: "a", Type: "s3", Params: map[string]string{"provider": "AWS"}}); err != nil {
		t.Fatal(err)
	}
	executor := &fakeAgentCommandExecutor{err: context.DeadlineExceeded}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	server.AgentCommands = executor
	if err := server.applyRemoteSnapshotToAgent(context.Background(), worker); err == nil {
		t.Fatal("expected config apply error")
	}
	updated, _ := st.GetWorker(worker.ID)
	if updated.SchedulingDisabled || updated.SchedulingState != "enabled" || updated.SchedulingReason != "" || updated.PendingConfigVersion != "" {
		t.Fatalf("worker remained drained after failed config apply: %+v", updated)
	}
}

func TestBatchProgressIncludesAgentShardWithoutServerJobID(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Owner: "owner-1"}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, AttemptID: "attempt-1", Status: model.ShardStatusRunning,
		BytesDone: 128, FilesDone: 3, AvgSpeed: 64,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	request := httptest.NewRequest(http.MethodPost, "/api/shards/progress", strings.NewReader(`{"ids":["shard-1"]}`))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "owner-1"}))
	recorder := httptest.NewRecorder()
	server.handleBatchShardProgress(recorder, request)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"shard-1"`) ||
		!strings.Contains(recorder.Body.String(), `"bytes_done":128`) {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestStaticWorkerRegistrationAndHeartbeatRoutesAreRemoved(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	for _, target := range []string{"/api/workers", "/api/workers/worker-1/heartbeat"} {
		request := httptest.NewRequest(http.MethodPost, target, nil)
		recorder := httptest.NewRecorder()
		server.Routes().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusMethodNotAllowed && recorder.Code != http.StatusNotFound {
			t.Fatalf("POST %s status=%d, want removed route", target, recorder.Code)
		}
	}
}

func TestDeleteWorkerOnlyAllowsOfflineRegistrations(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	for _, worker := range []*model.Worker{
		{ID: "online-worker", ConnectionState: "connected"},
		{ID: "offline-worker", Status: model.WorkerStatusOffline},
	} {
		if err := st.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
	}

	deleteWorker := func(id string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodDelete, "/api/workers/"+id, nil)
		request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true}))
		recorder := httptest.NewRecorder()
		server.Routes().ServeHTTP(recorder, request)
		return recorder
	}

	onlineResponse := deleteWorker("online-worker")
	if onlineResponse.Code != http.StatusConflict {
		t.Fatalf("delete online worker status=%d body=%s", onlineResponse.Code, onlineResponse.Body.String())
	}
	if _, ok := st.GetWorker("online-worker"); !ok {
		t.Fatal("online worker was deleted")
	}

	offlineResponse := deleteWorker("offline-worker")
	if offlineResponse.Code != http.StatusNoContent {
		t.Fatalf("delete offline worker status=%d body=%s", offlineResponse.Code, offlineResponse.Body.String())
	}
	if _, ok := st.GetWorker("offline-worker"); ok {
		t.Fatal("offline worker still exists after deletion")
	}
}

func TestAgentWorkerStatsThroughExplicitCommand(t *testing.T) {
	item := &rclonemodel.ListItem{Path: "a.txt", Name: "a.txt", Size: 12}
	executor := &fakeAgentCommandExecutor{result: struct {
		Item *rclonemodel.ListItem `json:"item"`
	}{Item: item}}
	client := &agentWorker{executor: executor, workerID: "worker-1", remoteConfigVersion: "config-v1"}

	got, err := client.Stat(context.Background(), "remote:", "a.txt")
	if err != nil || got == nil || got.Name != "a.txt" {
		t.Fatalf("item=%+v err=%v", got, err)
	}
	action := executor.command.GetStat()
	if executor.workerID != "worker-1" || executor.commandType != "stat" || action == nil ||
		action.GetFs() != "remote:" || action.GetRemote() != "a.txt" || action.GetRemoteConfigVersion() != "config-v1" {
		t.Fatalf("command = %+v", executor.command)
	}
}

func TestAgentWorkerReadsFileThroughExplicitCommand(t *testing.T) {
	executor := &fakeAgentCommandExecutor{result: struct {
		Data       []byte `json:"data"`
		NextOffset int64  `json:"next_offset"`
		EOF        bool   `json:"eof"`
	}{Data: []byte("chunk"), NextOffset: 15, EOF: true}}
	client := &agentWorker{executor: executor, workerID: "worker-1", remoteConfigVersion: "config-v1"}

	data, next, eof, err := client.ReadFile(context.Background(), "remote:", "manifest.txt", 10)
	if err != nil || string(data) != "chunk" || next != 15 || !eof {
		t.Fatalf("data=%q next=%d eof=%t err=%v", data, next, eof, err)
	}
	action := executor.command.GetReadFile()
	if executor.workerID != "worker-1" || executor.commandType != "read_file" || action == nil ||
		action.GetFs() != "remote:" || action.GetPath() != "manifest.txt" || action.GetOffset() != 10 ||
		action.GetRemoteConfigVersion() != "config-v1" {
		t.Fatalf("command = %+v", executor.command)
	}
}
