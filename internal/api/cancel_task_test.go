package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestStopTaskDoesNotReportCanceledWhenAgentCommandCannotBePersisted(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Owner: "alice", Status: model.TaskStatusRunning}
	shard := &model.Shard{
		ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusRunning,
		WorkerID: "worker-1", AttemptID: "attempt-1", AssignmentVersion: 1, SchedulerEpoch: 1,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(shard); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	recorder := httptest.NewRecorder()
	request := ownedTaskRequest(http.MethodPost, task.ID, "alice")

	server.Routes().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceling {
		t.Fatalf("task status=%s, want canceling after command persistence failure", stored.Status)
	}
	storedShard, _ := st.GetShard(shard.ID)
	if storedShard.Status != model.ShardStatusRunning {
		t.Fatalf("shard status=%s, want running without Agent confirmation", storedShard.Status)
	}
}

func TestStopTaskImmediatelyCancelsWorkThatNeverReachedAgent(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-1", Owner: "alice", Status: model.TaskStatusRunning}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateShard(&model.Shard{ID: "shard-1", TaskID: task.ID, Status: model.ShardStatusPending}); err != nil {
		t.Fatal(err)
	}
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	recorder := httptest.NewRecorder()

	server.Routes().ServeHTTP(recorder, ownedTaskRequest(http.MethodPost, task.ID, "alice"))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	stored, _ := st.GetTask(task.ID)
	if stored.Status != model.TaskStatusCanceled {
		t.Fatalf("task status=%s, want canceled when no Agent job exists", stored.Status)
	}
}

func ownedTaskRequest(method, taskID, username string) *http.Request {
	request := httptest.NewRequest(method, "/api/tasks/"+taskID+"/stop", nil)
	request.SetPathValue("id", taskID)
	return request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: username}))
}
