package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/stretchr/testify/require"
)

type visibilityLookupStore struct {
	insightLookupStore
	updates int
}

func (storage *visibilityLookupStore) SetTaskPublic(id string, public bool) error {
	storage.updates++
	return storage.Store.SetTaskPublic(id, public)
}

func (storage *visibilityLookupStore) SetDiffManifestTaskPublic(id string, public bool) error {
	storage.updates++
	return storage.Store.SetDiffManifestTaskPublic(id, public)
}

func TestVisibilityPreservesLookupFailuresAndContext(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		taskError     error
		manifestError error
		manifest      bool
		missing       bool
		status        int
		lookups       int
	}{
		{name: "task_failure", taskError: errors.New("private-task-error"), status: 500, lookups: 1},
		{name: "task_timeout", taskError: context.DeadlineExceeded, status: 500, lookups: 1},
		{name: "manifest_failure", manifestError: errors.New("private-manifest-error"), status: 500, lookups: 2},
		{name: "manifest_timeout", manifestError: context.DeadlineExceeded, status: 500, lookups: 2},
		{name: "manifest_canceled", manifestError: context.Canceled, status: 500, lookups: 2},
		{name: "missing", missing: true, status: 404, lookups: 2},
		{name: "task", status: 200, lookups: 1},
		{name: "manifest", manifest: true, status: 200, lookups: 2},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			memory := store.NewMemory()
			if testCase.manifest {
				require.NoError(t, memory.CreateDiffManifestTask(&model.DiffManifestTask{ID: "visibility-1", Owner: "alice"}))
			} else if !testCase.missing && testCase.taskError == nil && testCase.manifestError == nil {
				require.NoError(t, memory.CreateTask(&model.Task{ID: "visibility-1", Owner: "alice"}))
			}
			storage := &visibilityLookupStore{insightLookupStore: insightLookupStore{Store: memory, taskError: testCase.taskError, manifestError: testCase.manifestError}}
			hub := NewEventHub(nil, "")
			events := hub.Subscribe()
			defer hub.Unsubscribe(events)
			server := &Server{Store: storage, Hub: hub}
			mux := server.Routes()
			request := httptest.NewRequest(http.MethodPut, "/api/tasks/visibility-1/visibility", strings.NewReader(`{"is_public":false}`))
			request.Header.Set("Content-Type", "application/json")
			request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
			response := httptest.NewRecorder()
			observability.NewHTTPMetrics().Wrap(mux, mux).ServeHTTP(response, request)
			require.Equal(t, testCase.status, response.Code, response.Body.String())
			require.False(t, storage.legacyRead)
			require.Len(t, storage.contexts, testCase.lookups)
			for _, ctx := range storage.contexts {
				require.Equal(t, logging.LogContext{RequestID: response.Header().Get("X-Request-ID"), TaskID: "visibility-1"}, logging.LogContextFrom(ctx))
			}
			expectedUpdates := 0
			if testCase.status == 200 {
				expectedUpdates = 1
			}
			require.Equal(t, expectedUpdates, storage.updates)
			require.NotContains(t, response.Body.String(), "private-")
			select {
			case event := <-events:
				t.Fatalf("unexpected visibility change: %s", event)
			default:
			}
		})
	}
}
