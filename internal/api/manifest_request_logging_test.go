package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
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

type manifestEndpointStore struct {
	insightLookupStore
	updates int
	deletes int
}

func (storage *manifestEndpointStore) UpdateDiffManifestTask(task *model.DiffManifestTask) error {
	storage.updates++
	return storage.Store.UpdateDiffManifestTask(task)
}

func (storage *manifestEndpointStore) DeleteDiffManifestTask(id string) error {
	storage.deletes++
	return storage.Store.DeleteDiffManifestTask(id)
}

func manifestRequestTestMux(server *Server) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/admin/diff-manifests/{id}", server.handleGetDiffManifest)
	mux.HandleFunc("POST /api/insight/manifests/{id}/cancel", server.handleCancelInsightManifest)
	mux.HandleFunc("DELETE /api/insight/manifests/{id}", server.handleDeleteInsightManifest)
	return mux
}

func TestManifestEndpointsPreserveLookupErrorsAndContext(t *testing.T) {
	for _, endpoint := range []struct {
		name    string
		method  string
		pattern string
		success int
	}{
		{name: "admin_get", method: http.MethodGet, pattern: "/api/admin/diff-manifests/{id}", success: http.StatusOK},
		{name: "cancel", method: http.MethodPost, pattern: "/api/insight/manifests/{id}/cancel", success: http.StatusOK},
		{name: "delete", method: http.MethodDelete, pattern: "/api/insight/manifests/{id}", success: http.StatusNoContent},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			for _, testCase := range []struct {
				name      string
				failure   error
				missing   bool
				parent    string
				nonAdmin  bool
				wantError int
			}{
				{name: "success"},
				{name: "database_error", failure: &pgconn.PgError{Code: "08006", Message: "private-password"}, wantError: http.StatusInternalServerError},
				{name: "deadline", failure: context.DeadlineExceeded, wantError: http.StatusInternalServerError},
				{name: "canceled", failure: context.Canceled, wantError: http.StatusInternalServerError},
				{name: "missing", missing: true, wantError: http.StatusNotFound},
				{name: "internal", parent: "parent-1"},
				// Not the owner and not an admin. The handler now has to LOOK UP the
				// task before it can tell, so a context is recorded; what must stay
				// zero is the mutation.
				{name: "non_owner", nonAdmin: true},
			} {
				t.Run(testCase.name, func(t *testing.T) {
					memory := store.NewMemory()
					if !testCase.missing {
						require.NoError(t, memory.CreateDiffManifestTask(&model.DiffManifestTask{ID: "manifest-1", Owner: "alice", ParentTaskID: testCase.parent, Status: model.DiffManifestCompleted}))
					}
					storage := &manifestEndpointStore{insightLookupStore: insightLookupStore{Store: memory, manifestError: testCase.failure}}
					server := &Server{Store: storage}
					mux := manifestRequestTestMux(server)
					request := httptest.NewRequest(endpoint.method, strings.ReplaceAll(endpoint.pattern, "{id}", "manifest-1")+"?token=private-token", nil)
					caller := "alice"
					if testCase.nonAdmin {
						caller = "bob"
					}
					request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: caller, IsAdmin: !testCase.nonAdmin}))
					if testCase.name == "canceled" || testCase.name == "deadline" {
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
					status := endpoint.success
					if testCase.wantError != 0 {
						status = testCase.wantError
					}
					if testCase.parent != "" && endpoint.name != "admin_get" {
						status = http.StatusNotFound
					}
					if testCase.nonAdmin {
						status = http.StatusNotFound
						if endpoint.name == "admin_get" {
							status = http.StatusForbidden
						}
					}
					require.Equal(t, status, response.Code, response.Body.String())
					require.False(t, storage.legacyRead)
					require.True(t, server.insightManifestMu.TryLock(), "handler left the lifecycle mutex locked")
					server.insightManifestMu.Unlock()
					if testCase.nonAdmin {
						// The ownership check needs the task, so every handler but the
						// admin-only one performs a lookup; none of them may write.
						wantContexts := 1
						if endpoint.name == "admin_get" || endpoint.name == "insight_get" {
							// Both admin-only diagnostic reads reject before they touch
							// the task; the owner-scoped view lives on
							// /api/insight/tasks/{id} instead.
							wantContexts = 0
						}
						require.Len(t, storage.contexts, wantContexts,
							"a non-owner must look the task up to learn it is someone else's")
					} else {
						require.Len(t, storage.contexts, 1)
						fields := logging.LogContextFrom(storage.contexts[0])
						require.NotEmpty(t, fields.RequestID)
						require.Equal(t, response.Header().Get("X-Request-ID"), fields.RequestID)
						require.Equal(t, "manifest-1", fields.TaskID)
						if testCase.name == "canceled" || testCase.name == "deadline" {
							require.ErrorIs(t, storage.contexts[0].Err(), testCase.failure)
						}
					}
					if status == http.StatusInternalServerError {
						require.JSONEq(t, `{"error":"query manifest task failed"}`, response.Body.String())
					}
					require.Zero(t, storage.updates)
					wantDeletes := 0
					if endpoint.name == "delete" && status == http.StatusNoContent {
						wantDeletes = 1
					}
					require.Equal(t, wantDeletes, storage.deletes)
					require.NotContains(t, response.Body.String(), "private")
				})
			}
		})
	}
}

func TestPostgresManifestEndpointsDistinguishFailuresFromMissing(t *testing.T) {
	storage := openIntegrationPG(t)
	server := &Server{Store: storage}
	mux := manifestRequestTestMux(server)
	handler := observability.NewHTTPMetrics().Wrap(mux, mux)
	for _, state := range []string{"missing", "deadline", "closed"} {
		if state == "closed" {
			storage.Close()
		}
		for _, endpoint := range []struct {
			method string
			path   string
		}{
			{method: http.MethodGet, path: "/api/admin/diff-manifests/lookup-missing"},
			{method: http.MethodPost, path: "/api/insight/manifests/lookup-missing/cancel"},
			{method: http.MethodDelete, path: "/api/insight/manifests/lookup-missing"},
		} {
			t.Run(state+"/"+endpoint.method+endpoint.path, func(t *testing.T) {
				request := httptest.NewRequest(endpoint.method, endpoint.path, nil)
				ctx := auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true})
				if state == "deadline" {
					limited, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
					defer cancel()
					ctx = limited
				}
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request.WithContext(ctx))
				status := http.StatusNotFound
				if state != "missing" {
					status = http.StatusInternalServerError
					require.JSONEq(t, `{"error":"query manifest task failed"}`, response.Body.String())
				}
				require.Equal(t, status, response.Code, response.Body.String())
				require.NotEmpty(t, response.Header().Get("X-Request-ID"))
				require.True(t, server.insightManifestMu.TryLock())
				server.insightManifestMu.Unlock()
			})
		}
	}
}
