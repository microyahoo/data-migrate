package api

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type remotePushExecutorFunc func(context.Context, string) error

type staleWorkerStatusStore struct{ store.Store }

func (s staleWorkerStatusStore) ListWorkers() []*model.Worker {
	workers := s.Store.ListWorkers()
	for _, worker := range workers {
		if worker.ID == "d-stale-online" {
			worker.Status = model.WorkerStatusOnline
		}
	}
	return workers
}

func (f remotePushExecutorFunc) Execute(ctx context.Context, workerID, _, _ string, _ *agentv1.Command) (store.AgentCommandOutcome, error) {
	return store.AgentCommandOutcome{}, f(ctx, workerID)
}

func remotePushServer(t *testing.T, ids ...string) *Server {
	t.Helper()
	st := store.NewMemory()
	for _, id := range ids {
		if err := st.RegisterWorker(&model.Worker{ID: id, Region: "test", ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.CreateRemote(&model.Remote{ID: "s3", Name: "s3", Type: "s3"}); err != nil {
		t.Fatal(err)
	}
	return NewServer(st, scheduler.New(st), nil, nil, nil)
}

func TestRemotePushSlowWorkerDoesNotBlockHealthyWorker(t *testing.T) {
	s := remotePushServer(t, "a-slow", "b-healthy", "c-offline", "d-stale-online")
	offline, _ := s.Store.GetWorker("c-offline")
	offline.ConnectionState = "disconnected"
	if err := s.Store.UpdateWorker(offline); err != nil {
		t.Fatal(err)
	}
	// Simulate legacy derived status lagging behind connection state.
	stale, _ := s.Store.GetWorker("d-stale-online")
	stale.ConnectionState = "disconnected"
	if err := s.Store.UpdateWorker(stale); err != nil {
		t.Fatal(err)
	}
	s.Store = staleWorkerStatusStore{s.Store}
	healthyStarted := make(chan struct{})
	var mu sync.Mutex
	contexts := make(map[string]context.Context)
	s.AgentCommands = remotePushExecutorFunc(func(ctx context.Context, workerID string) error {
		mu.Lock()
		contexts[workerID] = ctx
		mu.Unlock()
		if workerID == "a-slow" {
			select {
			case <-healthyStarted:
			case <-time.After(time.Second):
				t.Error("healthy Worker was blocked by slow Worker")
			}
			return context.DeadlineExceeded
		}
		if workerID != "b-healthy" {
			t.Errorf("disconnected Worker received config: %s", workerID)
			return errors.New("offline")
		}
		close(healthyStarted)
		return ctx.Err()
	})
	remote, _ := s.Store.GetRemoteByName("s3")
	results := s.pushRemoteToWorkers(remote)
	if len(results) != 4 || !strings.Contains(results[0], "a-slow: 失败") || results[1] != "b-healthy: 成功" || results[2] != "c-offline: 离线，跳过" || results[3] != "d-stale-online: 离线，跳过" {
		t.Fatalf("push results: %v", results)
	}
	if contexts["a-slow"] == contexts["b-healthy"] {
		t.Fatal("Workers shared the same timeout context")
	}
	worker, _ := s.Store.GetWorker("a-slow")
	if worker.SchedulingDisabled || worker.PendingConfigVersion != "" {
		t.Fatalf("failed push left Worker drained: %+v", worker)
	}
}

func TestRemoteConfigWaitForSameWorkerRespectsDeadline(t *testing.T) {
	s := remotePushServer(t, "worker")
	started := make(chan struct{})
	s.AgentCommands = remotePushExecutorFunc(func(ctx context.Context, _ string) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	worker, _ := s.Store.GetWorker("worker")
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() { firstDone <- s.applyRemoteSnapshotToAgent(firstCtx, worker) }()
	defer func() {
		cancelFirst()
		<-firstDone
	}()
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	secondDone := make(chan error, 1)
	go func() { secondDone <- s.applyRemoteSnapshotToAgent(ctx, worker) }()
	select {
	case err := <-secondDone:
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "wait for worker") {
			t.Fatalf("waiting apply error: %v", err)
		}
	case <-time.After(time.Second):
		cancelFirst()
		<-secondDone
		t.Fatal("waiting config apply ignored its deadline")
	}
}

func TestRemotePushBoundsConcurrency(t *testing.T) {
	ids := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	s := remotePushServer(t, ids...)
	started := make(chan struct{}, len(ids))
	release := make(chan struct{})
	var mu sync.Mutex
	active, peak := 0, 0
	s.AgentCommands = remotePushExecutorFunc(func(ctx context.Context, _ string) error {
		mu.Lock()
		active++
		if active > peak {
			peak = active
		}
		mu.Unlock()
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		mu.Lock()
		active--
		mu.Unlock()
		return ctx.Err()
	})
	done := make(chan []string, 1)
	go func() { done <- s.pushRemoteInventory("s3") }()
	for i := 0; i < remoteConfigPushConcurrency; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			close(release)
			<-done
			t.Fatal("expected parallel Worker pushes")
		}
	}
	close(release)
	results := <-done
	if peak > remoteConfigPushConcurrency {
		t.Fatalf("concurrent pushes=%d exceeds limit", peak)
	}
	for _, result := range results {
		if !strings.HasSuffix(result, ": 成功") {
			t.Fatalf("unexpected push result: %s", result)
		}
	}
}
