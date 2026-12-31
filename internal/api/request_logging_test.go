package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/stretchr/testify/require"
)

type contextRecordingStore struct {
	store.Store
	lastContext context.Context
}

func (storage *contextRecordingStore) GetTaskContext(ctx context.Context, id string) (*model.Task, bool) {
	storage.lastContext = ctx
	return storage.Store.GetTask(id)
}

func (storage *contextRecordingStore) GetTaskSummaryContext(ctx context.Context, id string) (*model.Task, bool) {
	storage.lastContext = ctx
	return storage.Store.GetTaskSummary(id)
}

func (storage *contextRecordingStore) GetShardContext(ctx context.Context, id string) (*model.Shard, bool) {
	storage.lastContext = ctx
	return storage.Store.GetShard(id)
}

func (storage *contextRecordingStore) GetWorkerContext(ctx context.Context, id string) (*model.Worker, bool) {
	storage.lastContext = ctx
	return storage.Store.GetWorker(id)
}

func (storage *contextRecordingStore) GetRemoteContext(ctx context.Context, id string) (*model.Remote, bool) {
	storage.lastContext = ctx
	return storage.Store.GetRemote(id)
}

func TestRequestStorePreservesContext(t *testing.T) {
	storage := &contextRecordingStore{Store: store.NewMemory()}
	server := &Server{Store: storage}
	ctx, cancel := context.WithCancel(logging.WithLogContext(context.Background(), logging.LogContext{RequestID: "request-1"}))
	cancel()
	for _, testCase := range []struct {
		name  string
		read  func()
		task  string
		shard string
	}{
		{name: "task", read: func() { server.getTask(ctx, "task-1") }, task: "task-1"},
		{name: "summary", read: func() { server.getTaskSummary(ctx, "task-1") }, task: "task-1"},
		{name: "shard", read: func() { server.getShard(ctx, "shard-1") }, shard: "shard-1"},
		{name: "worker", read: func() { server.getWorker(ctx, "worker-1") }},
		{name: "remote", read: func() { server.getRemote(ctx, "remote-1") }},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			testCase.read()
			require.ErrorIs(t, storage.lastContext.Err(), context.Canceled)
			require.Equal(t, logging.LogContext{RequestID: "request-1", TaskID: testCase.task, ShardID: testCase.shard}, logging.LogContextFrom(storage.lastContext))
		})
	}
}

func TestTaskDetailCarriesRequestIDToStore(t *testing.T) {
	storage := &contextRecordingStore{Store: store.NewMemory()}
	require.NoError(t, storage.CreateTask(&model.Task{ID: "task-1", Owner: "alice", Status: model.TaskStatusRunning}))
	server := &Server{Store: storage}
	mux := server.Routes()
	request := httptest.NewRequest(http.MethodGet, "/api/tasks/task-1", nil)
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	response := httptest.NewRecorder()
	observability.NewHTTPMetrics().Wrap(mux, mux).ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	fields := logging.LogContextFrom(storage.lastContext)
	require.NotEmpty(t, fields.RequestID)
	require.Equal(t, response.Header().Get("X-Request-ID"), fields.RequestID)
	require.Equal(t, "task-1", fields.TaskID)
	require.NotContains(t, response.Body.String(), "$schema")
}

func TestHumaErrorCauseAndResponseCompatibility(t *testing.T) {
	cause := context.DeadlineExceeded
	failure := huma.NewError(http.StatusInternalServerError, "unchanged", cause)
	require.ErrorIs(t, failure, cause)
	configuration := humaConfig()
	require.Len(t, configuration.Transformers, 1)
	ctx := humago.NewContext(&huma.Operation{OperationID: "test-failure"}, httptest.NewRequest(http.MethodGet, "/api/test", nil), httptest.NewRecorder())
	transformed, err := configuration.Transformers[0](ctx, "500", failure)
	require.NoError(t, err)
	require.Same(t, failure, transformed)
	original := configuration.Transformers[0]
	var recorded error
	configuration.Transformers[0] = func(ctx huma.Context, status string, body any) (any, error) {
		if status == "500" {
			recorded, _ = body.(error)
		}
		return original(ctx, status, body)
	}
	mux := http.NewServeMux()
	api := humago.New(mux, configuration)
	huma.Register(api, huma.Operation{OperationID: "test-failure", Method: http.MethodGet, Path: "/api/test"}, func(context.Context, *struct{}) (*struct{ Body struct{} }, error) {
		return nil, &apiError{status: http.StatusInternalServerError, Message: "unchanged", cause: errors.New("private-detail")}
	})
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/test", nil))
	require.Equal(t, http.StatusInternalServerError, response.Code)
	require.JSONEq(t, `{"error":"unchanged"}`, response.Body.String())
	require.NotContains(t, response.Body.String(), "private")
	require.NotNil(t, recorded)
	require.NotNil(t, errors.Unwrap(recorded))
}
