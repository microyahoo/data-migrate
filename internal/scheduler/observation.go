package scheduler

import (
	"fmt"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func (s *Scheduler) ObserveScheduling(task *model.Task) (string, string, error) {
	plans := s.transferPlans(task)
	region := ""
	if len(plans) > 0 {
		region = plans[0].region
	}
	snapshot := s.dispatchCapacitySnapshot(task, &model.Shard{TaskID: task.ID})
	if snapshot.diagnosticError != "" {
		return region, "", fmt.Errorf("observe scheduling: %s", snapshot.diagnosticError)
	}
	switch {
	case len(plans) == 0:
		return region, "remote_unavailable", nil
	case snapshot.totalWorkers == snapshot.unavailableWorkers:
		return region, "no_region_worker", nil
	case snapshot.unpinnedWorkers > 0 && snapshot.matchingWorkers == 0:
		return region, "pinned_worker", nil
	case snapshot.wrongPoolWorkers > 0 && snapshot.matchingWorkers == 0:
		return region, "pool_unavailable", nil
	case len(snapshot.mountExclusions) > 0 && snapshot.matchingWorkers == 0:
		return region, "mount_unavailable", nil
	case snapshot.matchingWorkers == 0:
		return region, "no_region_worker", nil
	case snapshot.availableWorkers == 0:
		return region, "no_capacity", nil
	default:
		return region, "unknown", nil
	}
}

func (s *Scheduler) ObservationWorkerLimit(worker *model.Worker) int {
	return s.workerShardLimit(worker)
}

type observationStore struct {
	store.Store
	workers     []*model.Worker
	remotes     map[string]*model.Remote
	loads       map[string]int
	memberships map[string]string
}

func (snapshot observationStore) ListWorkers() []*model.Worker { return snapshot.workers }
func (snapshot observationStore) GetRemoteByName(name string) (*model.Remote, bool) {
	remote, ok := snapshot.remotes[name]
	return remote, ok
}
func (snapshot observationStore) ListActiveShardCountsByWorker(string) (map[string]int, error) {
	return snapshot.loads, nil
}
func (snapshot observationStore) ListPoolMemberships() (map[string]string, error) {
	return snapshot.memberships, nil
}

func (s *Scheduler) ObserveSchedulingSnapshot(task *model.Task, workers map[string]*model.Worker, remotes map[string]*model.Remote, loads map[string]int) (string, string, error) {
	snapshot := observationStore{remotes: remotes, loads: loads, memberships: s.poolMemberships()}
	for _, worker := range workers {
		copyWorker := *worker
		copyWorker.Status = model.WorkerStatusOffline
		if worker.ConnectionState == "connected" && worker.HealthState == "healthy" && worker.SchedulingState == "enabled" && !worker.SchedulingDisabled {
			copyWorker.Status = model.WorkerStatusOnline
		}
		snapshot.workers = append(snapshot.workers, &copyWorker)
	}
	observer := &Scheduler{lg: s.lg, store: snapshot, maxShardsPerWorker: s.maxShardsPerWorker}
	return observer.ObserveScheduling(task)
}
