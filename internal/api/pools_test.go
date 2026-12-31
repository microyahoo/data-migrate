package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func poolRequestAs(user *auth.User, method, target, body string) *http.Request {
	req := httptest.NewRequest(method, target, bytes.NewReader([]byte(body)))
	return req.WithContext(auth.WithUser(req.Context(), user))
}

var poolAdmin = &auth.User{Username: "admin", IsAdmin: true}

func servePool(t *testing.T, srv *Server, user *auth.User, method, target, body string, want int) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, poolRequestAs(user, method, target, body))
	if rec.Code != want {
		t.Fatalf("%s %s status = %d, want %d, body = %s", method, target, rec.Code, want, rec.Body.String())
	}
	return rec
}

func createTestPool(t *testing.T, srv *Server, code string) poolItem {
	t.Helper()
	rec := servePool(t, srv, poolAdmin, http.MethodPost, "/api/pools", `{"code":"`+code+`","name":"`+code+`"}`, http.StatusCreated)
	var item poolItem
	if err := json.NewDecoder(rec.Body).Decode(&item); err != nil {
		t.Fatal(err)
	}
	return item
}

func TestPoolEndpointsAreAdminOnly(t *testing.T) {
	srv := &Server{Store: store.NewMemory()}
	user := &auth.User{Username: "alice"}
	servePool(t, srv, user, http.MethodGet, "/api/pools", "", http.StatusForbidden)
	servePool(t, srv, user, http.MethodPost, "/api/pools", `{"code":"a","name":"a"}`, http.StatusForbidden)
}

func TestPoolCreateRejectsDefaultAndDuplicates(t *testing.T) {
	srv := &Server{Store: store.NewMemory()}
	servePool(t, srv, poolAdmin, http.MethodPost, "/api/pools", `{"code":"default","name":"x"}`, http.StatusConflict)
	createTestPool(t, srv, "biz_a")
	servePool(t, srv, poolAdmin, http.MethodPost, "/api/pools", `{"code":"BIZ_A","name":"x"}`, http.StatusConflict)
	servePool(t, srv, poolAdmin, http.MethodPost, "/api/pools", `{"code":"bad code","name":"x"}`, http.StatusBadRequest)
}

func TestPoolMembersAreNormalizedAndExclusive(t *testing.T) {
	srv := &Server{Store: store.NewMemory()}
	a := createTestPool(t, srv, "biz_a")
	b := createTestPool(t, srv, "biz_b")

	rec := servePool(t, srv, poolAdmin, http.MethodPut, "/api/pools/"+a.ID+"/members", `{"usernames":[" Alice ","bob","alice",""]}`, http.StatusOK)
	var got poolItem
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Members, []string{"alice", "bob"}) {
		t.Fatalf("members = %#v", got.Members)
	}

	servePool(t, srv, poolAdmin, http.MethodPut, "/api/pools/"+b.ID+"/members", `{"usernames":["alice"]}`, http.StatusConflict)
	servePool(t, srv, poolAdmin, http.MethodDelete, "/api/pools/"+a.ID, "", http.StatusConflict)

	servePool(t, srv, poolAdmin, http.MethodPut, "/api/pools/"+a.ID+"/members", `{"usernames":[]}`, http.StatusOK)
	servePool(t, srv, poolAdmin, http.MethodPut, "/api/pools/"+b.ID+"/members", `{"usernames":["alice"]}`, http.StatusOK)
	memberships, err := srv.Store.ListPoolMemberships()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(memberships, map[string]string{"alice": "biz_b"}) {
		t.Fatalf("memberships = %#v", memberships)
	}
	servePool(t, srv, poolAdmin, http.MethodDelete, "/api/pools/"+a.ID, "", http.StatusNoContent)
}

func TestPoolWorkersReplaceSetAndSurviveReregistration(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}
	for _, id := range []string{"w1", "w2", "w3"} {
		if err := st.RegisterWorker(&model.Worker{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	a := createTestPool(t, srv, "biz_a")

	servePool(t, srv, poolAdmin, http.MethodPut, "/api/pools/"+a.ID+"/workers", `{"worker_ids":["w1","w2"]}`, http.StatusOK)
	servePool(t, srv, poolAdmin, http.MethodPut, "/api/pools/"+a.ID+"/workers", `{"worker_ids":["w2","w3"]}`, http.StatusOK)
	servePool(t, srv, poolAdmin, http.MethodPut, "/api/pools/"+a.ID+"/workers", `{"worker_ids":["missing"]}`, http.StatusBadRequest)

	want := map[string]string{"w1": model.DefaultPool, "w2": "biz_a", "w3": "biz_a"}
	for id, pool := range want {
		w, _ := st.GetWorker(id)
		if model.WorkerPoolOf(w) != pool {
			t.Fatalf("worker %s pool = %q, want %q", id, w.Pool, pool)
		}
	}

	// Agent reconnect and heartbeat must not reset the operator's choice.
	if err := st.RegisterWorker(&model.Worker{ID: "w2"}); err != nil {
		t.Fatal(err)
	}
	w2, _ := st.GetWorker("w2")
	if err := st.UpdateWorker(w2); err != nil {
		t.Fatal(err)
	}
	w2, _ = st.GetWorker("w2")
	if w2.Pool != "biz_a" {
		t.Fatalf("w2 pool after re-register = %q", w2.Pool)
	}

	servePool(t, srv, poolAdmin, http.MethodDelete, "/api/pools/"+a.ID, "", http.StatusConflict)
}

func TestWorkerSchedulingPatchSetsPool(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}
	if err := st.RegisterWorker(&model.Worker{ID: "w1"}); err != nil {
		t.Fatal(err)
	}
	createTestPool(t, srv, "biz_a")

	servePool(t, srv, poolAdmin, http.MethodPost, "/api/workers/w1/scheduling", `{"pool":"nope"}`, http.StatusBadRequest)
	servePool(t, srv, poolAdmin, http.MethodPost, "/api/workers/w1/scheduling", `{"pool":"biz_a"}`, http.StatusOK)
	if w, _ := st.GetWorker("w1"); w.Pool != "biz_a" {
		t.Fatalf("pool = %q", w.Pool)
	}
	servePool(t, srv, poolAdmin, http.MethodPost, "/api/workers/w1/scheduling", `{"pool":""}`, http.StatusOK)
	if w, _ := st.GetWorker("w1"); w.Pool != model.DefaultPool {
		t.Fatalf("pool = %q", w.Pool)
	}
}

func TestWorkerPoolHiddenFromNonAdmins(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}
	if err := st.RegisterWorker(&model.Worker{ID: "w1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreatePool(&model.Pool{ID: "p1", Code: "biz_a", Name: "A"}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetWorkerPool("w1", "biz_a"); err != nil {
		t.Fatal(err)
	}
	user := &auth.User{Username: "alice"}
	for _, target := range []string{"/api/workers", "/api/workers/w1"} {
		rec := servePool(t, srv, user, http.MethodGet, target, "", http.StatusOK)
		if bytes.Contains(rec.Body.Bytes(), []byte(`"pool"`)) {
			t.Fatalf("%s leaks pool to non-admin: %s", target, rec.Body.String())
		}
		rec = servePool(t, srv, poolAdmin, http.MethodGet, target, "", http.StatusOK)
		if !bytes.Contains(rec.Body.Bytes(), []byte(`"pool":"biz_a"`)) {
			t.Fatalf("%s hides pool from admin: %s", target, rec.Body.String())
		}
	}
}

func TestCreateTaskRecordsLowercasedOwnerUsername(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	body := []byte(`{"name":"t","source_fs":"source:","destination_fs":"destination:"}`)
	request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(body))
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Provider: "iam", Subject: "sub-1", Username: "Alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if bytes.Contains(recorder.Body.Bytes(), []byte("owner_username")) {
		t.Fatalf("owner_username leaked: %s", recorder.Body.String())
	}
	stored := st.ListTasks()
	if len(stored) != 1 || stored[0].Owner != "iam:sub-1" || stored[0].OwnerUsername != "alice" {
		t.Fatalf("stored = %+v", stored)
	}
}
