package agentserver

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type blockingProgressStore struct {
	*store.Memory
	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	writes  []int64
}

func newBlockingProgressStore(t *testing.T) *blockingProgressStore {
	t.Helper()
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(&model.Worker{ID: "worker-1", ConnectionState: "connected", HealthState: "healthy", SchedulingState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	return &blockingProgressStore{Memory: metadata, started: make(chan struct{}, 1), release: make(chan struct{})}
}

func (s *blockingProgressStore) UpdateAttemptProgress(_ string, bytesDone, _, _, _ int64, _ float64, _ time.Time) error {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-s.release
	s.mu.Lock()
	s.writes = append(s.writes, bytesDone)
	s.mu.Unlock()
	return nil
}

func (s *blockingProgressStore) recorded() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.writes...)
}

func progressEnvelope(attemptID string, completedBytes uint64) *agentv1.Envelope {
	return &agentv1.Envelope{
		WorkerId: "worker-1", AgentEpoch: "epoch-1", DeliveryClass: agentv1.DeliveryClass_DELIVERY_CLASS_BEST_EFFORT,
		Payload: &agentv1.Envelope_Event{Event: &agentv1.Event{
			EventType: "job_progress", AttemptId: attemptID,
			Body: &agentv1.Event_JobEvent{JobEvent: &agentv1.JobEvent{Progress: &agentv1.Progress{CompletedBytes: completedBytes}}},
		}},
	}
}

func handleWithin(t *testing.T, control *Server, current *session, envelope *agentv1.Envelope) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- control.handleIncoming(context.Background(), current, envelope) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handleIncoming blocked on a progress store write")
	}
}

func TestJobProgressDoesNotBlockReceiveLoopAndKeepsLatestSample(t *testing.T) {
	metadata := newBlockingProgressStore(t)
	control, err := New(&fakeUOW{}, metadata)
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: "worker-1", agentEpoch: "epoch-1", connectionID: "connection-1", close: make(chan struct{}), progress: newProgressWriter()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go control.runProgressWriter(ctx, current)

	handleWithin(t, control, current, progressEnvelope("attempt-1", 1))
	select {
	case <-metadata.started:
	case <-time.After(2 * time.Second):
		t.Fatal("progress writer never started the first write")
	}
	for _, completed := range []uint64{2, 3, 4} {
		handleWithin(t, control, current, progressEnvelope("attempt-1", completed))
	}
	close(metadata.release)

	want := []int64{1, 4}
	deadline := time.Now().Add(2 * time.Second)
	for !reflect.DeepEqual(metadata.recorded(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("progress writes = %v, want %v", metadata.recorded(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestJobProgressWithoutWriterIsWrittenInline(t *testing.T) {
	metadata := newBlockingProgressStore(t)
	close(metadata.release)
	control, err := New(&fakeUOW{}, metadata)
	if err != nil {
		t.Fatal(err)
	}
	current := &session{workerID: "worker-1", agentEpoch: "epoch-1", connectionID: "connection-1", close: make(chan struct{})}
	handleWithin(t, control, current, progressEnvelope("attempt-1", 7))
	if got := metadata.recorded(); !reflect.DeepEqual(got, []int64{7}) {
		t.Fatalf("inline progress writes = %v, want [7]", got)
	}
}
