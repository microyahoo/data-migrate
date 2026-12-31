package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/stretchr/testify/require"
)

type insightLookupStore struct {
	store.Store
	taskError     error
	manifestError error
	parentError   error
	contexts      []context.Context
	identifiers   []string
	legacyRead    bool
}

func (storage *insightLookupStore) GetTask(id string) (*model.Task, bool) {
	storage.legacyRead = true
	return storage.Store.GetTask(id)
}

func (storage *insightLookupStore) GetDiffManifestTask(id string) (*model.DiffManifestTask, bool) {
	storage.legacyRead = true
	return storage.Store.GetDiffManifestTask(id)
}

func (storage *insightLookupStore) LookupTask(ctx context.Context, id string) (*model.Task, error) {
	storage.contexts = append(storage.contexts, ctx)
	storage.identifiers = append(storage.identifiers, id)
	if id == "parent" && storage.parentError != nil {
		return nil, storage.parentError
	}
	if storage.taskError != nil {
		return nil, storage.taskError
	}
	task, _ := storage.Store.GetTask(id)
	return task, nil
}

func (storage *insightLookupStore) LookupDiffManifestTask(ctx context.Context, id string) (*model.DiffManifestTask, error) {
	storage.contexts = append(storage.contexts, ctx)
	storage.identifiers = append(storage.identifiers, id)
	if storage.manifestError != nil {
		return nil, storage.manifestError
	}
	task, _ := storage.Store.GetDiffManifestTask(id)
	return task, nil
}

func TestInsightReadPreservesErrorsAndRequestContext(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		taskError     error
		manifestError error
		parentError   error
		manifest      *model.DiffManifestTask
		parent        *model.Task
		capacity      bool
		admin         bool
		status        int
		lookups       int
	}{
		{name: "database_error", taskError: &pgconn.PgError{Code: "08006", Message: "private-credentials"}, status: 500, lookups: 1},
		{name: "timeout", taskError: context.DeadlineExceeded, status: 500, lookups: 1},
		{name: "canceled", taskError: context.Canceled, status: 500, lookups: 1},
		{name: "manifest_error", manifestError: errors.New("private-manifest-error"), status: 500, lookups: 2},
		{name: "parent_error", manifest: &model.DiffManifestTask{ParentTaskID: "parent"}, parentError: context.DeadlineExceeded, status: 500, lookups: 3},
		{name: "missing", status: 404, lookups: 2},
		{name: "forbidden", manifest: &model.DiffManifestTask{Owner: "bob"}, status: 404, lookups: 2},
		{name: "missing_parent", manifest: &model.DiffManifestTask{ParentTaskID: "parent"}, status: 404, lookups: 3},
		{name: "public_manifest", manifest: &model.DiffManifestTask{Owner: "bob", IsPublic: true}, status: 200, lookups: 2},
		{name: "owned_parent", manifest: &model.DiffManifestTask{ParentTaskID: "parent"}, parent: &model.Task{ID: "parent", Owner: "alice"}, status: 200, lookups: 3},
		{name: "capacity", capacity: true, admin: true, status: 200, lookups: 1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			memory := store.NewMemory()
			if testCase.manifest != nil {
				testCase.manifest.ID = "insight-1"
				require.NoError(t, memory.CreateDiffManifestTask(testCase.manifest))
			}
			if testCase.parent != nil {
				require.NoError(t, memory.CreateTask(testCase.parent))
			}
			if testCase.capacity {
				require.NoError(t, memory.CreateTask(&model.Task{ID: "insight-1", Owner: "alice", TaskType: model.TaskTypeInsight}))
			}
			storage := &insightLookupStore{Store: memory, taskError: testCase.taskError, manifestError: testCase.manifestError, parentError: testCase.parentError}
			server := &Server{Store: storage}
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/insight/tasks/{id}", server.handleGetInsightTask)
			request := httptest.NewRequest(http.MethodGet, "/api/insight/tasks/insight-1?token=private-token", nil)
			request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice", IsAdmin: testCase.admin}))
			if testCase.name == "canceled" || testCase.name == "timeout" {
				var ctx context.Context
				var cancel context.CancelFunc
				if testCase.name == "canceled" {
					ctx, cancel = context.WithCancel(request.Context())
					cancel()
				} else {
					ctx, cancel = context.WithDeadline(request.Context(), time.Now().Add(-time.Second))
				}
				t.Cleanup(cancel)
				request = request.WithContext(ctx)
			}
			response := httptest.NewRecorder()
			observability.NewHTTPMetrics().Wrap(mux, mux).ServeHTTP(response, request)
			require.Equal(t, testCase.status, response.Code, response.Body.String())
			require.False(t, storage.legacyRead)
			require.Len(t, storage.contexts, testCase.lookups)
			for index, ctx := range storage.contexts {
				fields := logging.LogContextFrom(ctx)
				require.NotEmpty(t, fields.RequestID)
				require.Equal(t, response.Header().Get("X-Request-ID"), fields.RequestID)
				require.Equal(t, storage.identifiers[index], fields.TaskID)
				user, authenticated := auth.FromContext(ctx)
				require.True(t, authenticated)
				require.Equal(t, "alice", user.Username)
				if testCase.name == "canceled" || testCase.name == "timeout" {
					require.ErrorIs(t, ctx.Err(), testCase.taskError)
				}
			}
			if testCase.status == 500 {
				require.JSONEq(t, `{"error":"query insight task failed"}`, response.Body.String())
			}
			require.NotContains(t, response.Body.String(), "private")
		})
	}
}

type encodingFailureWriter struct {
	*httptest.ResponseRecorder
	failure error
}

func (writer *encodingFailureWriter) RecordEncodingError(err error) { writer.failure = err }

func TestWriteJSONRecordsEncodingFailure(t *testing.T) {
	writer := &encodingFailureWriter{ResponseRecorder: httptest.NewRecorder()}
	writeJSON(writer, http.StatusOK, make(chan string))
	var unsupported *json.UnsupportedTypeError
	require.ErrorAs(t, writer.failure, &unsupported)
	require.Equal(t, http.StatusOK, writer.Code)
	require.Empty(t, writer.Body.String())
}
