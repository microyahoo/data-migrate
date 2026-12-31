package api

import (
	"context"
	"sync"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type fakeTaskNotifier struct {
	mu   sync.Mutex
	sent []model.TaskStatus
}

func (f *fakeTaskNotifier) NotifyTask(_ context.Context, task *model.Task, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, task.Status)
	return nil
}

func (f *fakeTaskNotifier) statuses() []model.TaskStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]model.TaskStatus(nil), f.sent...)
}

func setTaskStatus(t *testing.T, st store.Store, id string, status model.TaskStatus, epoch int64) *model.Task {
	t.Helper()
	task, ok := st.GetTask(id)
	if !ok {
		t.Fatalf("task %s missing", id)
	}
	task.Status = status
	task.ProgressEpoch = epoch
	if err := st.UpdateTask(task); err != nil {
		t.Fatalf("update task: %v", err)
	}
	return task
}

func TestNotifyTaskTransitionSendsOncePerPhase(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "t1", Name: "n", Status: model.TaskStatusPending, FeishuNotify: true, OwnerEmail: "a@example.com"}); err != nil {
		t.Fatal(err)
	}
	notifier := &fakeTaskNotifier{}
	srv := &Server{Store: st, TaskNotifier: notifier}

	running := setTaskStatus(t, st, "t1", model.TaskStatusRunning, 1)
	srv.NotifyTaskTransition(running)
	srv.NotifyTaskTransition(running)
	srv.notifyWG.Wait()

	done := setTaskStatus(t, st, "t1", model.TaskStatusCompleted, 1)
	srv.NotifyTaskTransition(done)
	srv.NotifyTaskTransition(done)
	// A stale running snapshot after completion must not notify again.
	srv.NotifyTaskTransition(running)
	srv.notifyWG.Wait()

	next := setTaskStatus(t, st, "t1", model.TaskStatusRunning, 2)
	srv.NotifyTaskTransition(next)
	srv.notifyWG.Wait()

	got := notifier.statuses()
	want := []model.TaskStatus{model.TaskStatusRunning, model.TaskStatusCompleted, model.TaskStatusRunning}
	if len(got) != len(want) {
		t.Fatalf("sent %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("sent %v, want %v", got, want)
		}
	}
}

func TestDispatchPendingTaskNotifiesRunningOnce(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "dispatch", Name: "n", SourceFS: "source:bucket", Status: model.TaskStatusPending,
		FilterType: model.FilterFileList, FilterPaths: []string{"a", "b"}, FilesPerShard: 1,
		FeishuNotify: true, OwnerEmail: "a@example.com"}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	notifier := &fakeTaskNotifier{}
	srv := enableTestRCOperations(NewServer(st, scheduler.New(st), nil, nil, nil))
	srv.TaskNotifier = notifier

	done := make(chan struct{})
	srv.doScanAsyncAndUnlock(context.Background(), task, func() { close(done) })
	<-done
	// A second pickup of the now-running task must be rejected by the claim.
	again := make(chan struct{})
	stale := *task
	stale.Status = model.TaskStatusPending
	srv.doScanAsyncAndUnlock(context.Background(), &stale, func() { close(again) })
	<-again
	srv.notifyWG.Wait()

	if got := notifier.statuses(); len(got) != 1 || got[0] != model.TaskStatusRunning {
		t.Fatalf("sent %v, want exactly one running notification", got)
	}
	if persisted, _ := st.GetTask(task.ID); persisted.ProgressEpoch != 1 {
		t.Fatalf("progress epoch %d, want 1 (task scanned twice?)", persisted.ProgressEpoch)
	}
}

func TestNotifyTaskTransitionSkipsDisabledOrUnaddressed(t *testing.T) {
	st := store.NewMemory()
	for _, task := range []*model.Task{
		{ID: "off", Status: model.TaskStatusPending, OwnerEmail: "a@example.com"},
		{ID: "noemail", Status: model.TaskStatusPending, FeishuNotify: true},
	} {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	notifier := &fakeTaskNotifier{}
	srv := &Server{Store: st, TaskNotifier: notifier}
	srv.NotifyTaskTransition(setTaskStatus(t, st, "off", model.TaskStatusRunning, 1))
	srv.NotifyTaskTransition(setTaskStatus(t, st, "noemail", model.TaskStatusRunning, 1))
	srv.NotifyTaskTransition(setTaskStatus(t, st, "off", model.TaskStatusCanceling, 1))
	srv.notifyWG.Wait()
	if got := notifier.statuses(); len(got) != 0 {
		t.Fatalf("unexpected notifications %v", got)
	}

	(&Server{Store: st}).NotifyTaskTransition(&model.Task{ID: "off", FeishuNotify: true, OwnerEmail: "x", Status: model.TaskStatusRunning})
}
