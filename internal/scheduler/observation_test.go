package scheduler

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestObserveSchedulingSnapshotReasons(t *testing.T) {
	scheduler := New(store.NewMemory())
	now := time.Now()
	remote := &model.Remote{Name: "disk", Type: "local", Params: map[string]string{"dm_region": "region"}, MountPoints: []string{"/data"}, UpdatedAt: now.Add(-time.Minute)}
	remotes := map[string]*model.Remote{"disk": remote}
	task := &model.Task{ID: "task", SourceFS: "disk:/source", DestinationFS: "disk:/dest"}
	worker := &model.Worker{ID: "worker", Region: "region", ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy", MaxShards: 2, LocalMountCheckedAt: &now, LocalMountPoints: []string{"/data"}}
	workers := map[string]*model.Worker{"worker": worker}
	check := func(want string) {
		t.Helper()
		_, reason, err := scheduler.ObserveSchedulingSnapshot(task, workers, remotes, nil)
		if err != nil || reason != want {
			t.Fatalf("got %s %v; want %s", reason, err, want)
		}
	}
	check("unknown")
	worker.ActiveShards = 2
	check("no_capacity")
	worker.ActiveShards = 0
	worker.LocalMountPoints = nil
	check("mount_unavailable")
	worker.LocalMountPoints = []string{"/data"}
	task.PinnedWorkers = []string{"other"}
	check("pinned_worker")
	task.PinnedWorkers = nil
	worker.ConnectionState = "disconnected"
	check("no_region_worker")
}
