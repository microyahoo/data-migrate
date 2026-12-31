package api

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func newManifestRootDispatchServer(t *testing.T) (*Server, *fakeAgentCommandExecutor) {
	t.Helper()
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		LastSeen:          time.Now().UTC(),
		AgentCapabilities: []string{agentcontract.ManifestDirCapability},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetRegionManifestDir("region-a", "/mnt/manifests"); err != nil {
		t.Fatal(err)
	}
	exec := &fakeAgentCommandExecutor{result: &agentv1.ListManifestResult{ManifestVersion: "manifest_1"}}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.AgentCommands = exec
	return srv, exec
}

func TestExecuteDiffCommandInjectsRegionManifestRoot(t *testing.T) {
	srv, exec := newManifestRootDispatchServer(t)
	command := &agentv1.Command{
		Scope: agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_BuildListManifest{BuildListManifest: &agentv1.BuildListManifest{
			Fs: "/mnt/src", TaskId: "task-1", ManifestVersion: "manifest_1", ListType: "file_list",
		}},
	}
	var result agentv1.ListManifestResult
	if err := srv.executeDiffCommand(context.Background(), "worker-1", "build_list_manifest", command, &result); err != nil {
		t.Fatal(err)
	}
	if got := exec.command.GetBuildListManifest().GetManifestDir(); got != "/mnt/manifests" {
		t.Fatalf("list manifest manifest_dir = %q", got)
	}

	inventory := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_BuildDiffInventory{BuildDiffInventory: &agentv1.BuildDiffInventory{JobId: "job-1"}},
	}
	var inventoryResult agentv1.DiffInventoryResult
	if err := srv.executeDiffCommand(context.Background(), "worker-1", "build_diff_inventory", inventory, &inventoryResult); err != nil {
		t.Fatal(err)
	}
	if got := exec.command.GetBuildDiffInventory().GetManifestDir(); got != "/mnt/manifests" {
		t.Fatalf("diff inventory manifest_dir = %q", got)
	}
}

type failingRegionDirStore struct {
	store.Store
}

func (failingRegionDirStore) GetRegionManifestDir(string) (string, error) {
	return "", errors.New("db is down")
}

func TestExecuteDiffCommandFailsClosedOnRegionConfigError(t *testing.T) {
	srv, _ := newManifestRootDispatchServer(t)
	backing := srv.Store
	srv.Store = failingRegionDirStore{Store: backing}
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_BuildListManifest{BuildListManifest: &agentv1.BuildListManifest{TaskId: "task-1"}},
	}
	err := srv.executeDiffCommand(context.Background(), "worker-1", "build_list_manifest", command, nil)
	if err == nil || !strings.Contains(err.Error(), "load region manifest_dir") {
		t.Fatalf("err = %v, want the region config error", err)
	}
}

func TestExecuteDiffCommandRejectsAgentWithoutManifestDirCapability(t *testing.T) {
	srv, _ := newManifestRootDispatchServer(t)
	worker, ok := srv.Store.GetWorker("worker-1")
	if !ok {
		t.Fatal("worker missing")
	}
	worker.AgentCapabilities = nil
	if err := srv.Store.UpdateWorker(worker); err != nil {
		t.Fatal(err)
	}
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_BuildListManifest{BuildListManifest: &agentv1.BuildListManifest{TaskId: "task-1"}},
	}
	err := srv.executeDiffCommand(context.Background(), "worker-1", "build_list_manifest", command, nil)
	if err == nil || !strings.Contains(err.Error(), "does not support the region manifest_dir") {
		t.Fatalf("err = %v, want the capability error", err)
	}
}
