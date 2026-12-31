package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// newUserDirectoryServer builds a server whose task table contains the given
// creators, so /api/users can be exercised against the real aggregation.
func newUserDirectoryServer(t *testing.T, tasks ...*model.Task) *Server {
	t.Helper()
	st := store.NewMemory()
	for _, task := range tasks {
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}
	return NewServer(st, scheduler.New(st), nil, nil, nil)
}

func TestHandleListUsersFromTaskCreators(t *testing.T) {
	srv := newUserDirectoryServer(t,
		// IAM owner: the key is an opaque subject, the display name is what the
		// task list's 创建者 filter shows and therefore what the picker offers.
		&model.Task{ID: "t1", Owner: "iam:user-1", OwnerDisplayName: "alice"},
		&model.Task{ID: "t2", Owner: "iam:user-1", OwnerDisplayName: "alice"},
		&model.Task{ID: "t3", Owner: "iam:user-2", OwnerDisplayName: "Bob"},
		// Legacy row: owner is already the username.
		&model.Task{ID: "t4", Owner: "carol", OwnerDisplayName: "Carol Display"},
		// Anonymous / unattributed rows never become candidates.
		&model.Task{ID: "t5", Owner: ""},
	)

	get := func(user *auth.User, query string) userDirectoryResponse {
		t.Helper()
		target := "/api/users"
		if query != "" {
			target += "?" + query
		}
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var out userDirectoryResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	admin := &auth.User{Username: "root", IsAdmin: true}
	all := get(admin, "")
	var usernames []string
	for _, item := range all.Items {
		usernames = append(usernames, item.Username)
	}
	want := []string{"alice", "bob", "carol"}
	if len(usernames) != len(want) {
		t.Fatalf("directory = %#v, want usernames %#v", all.Items, want)
	}
	for i, name := range want {
		if usernames[i] != name {
			t.Fatalf("directory = %#v, want usernames %#v", usernames, want)
		}
	}

	// The q filter matches username and display name case-insensitively.
	if got := get(admin, "q=bo"); len(got.Items) != 1 || got.Items[0].Username != "bob" {
		t.Fatalf("q=bo directory = %#v", got.Items)
	}
	if got := get(admin, "q=carol%20disp"); len(got.Items) != 1 || got.Items[0].Username != "carol" {
		t.Fatalf("q=display-name directory = %#v", got.Items)
	}
}

func TestHandleListUsersKeepsIamOnlyRowsOutWhenUnnamed(t *testing.T) {
	srv := newUserDirectoryServer(t,
		// An IAM row whose display name was never recorded only exposes the
		// opaque subject; offering "iam:user-9" as a username would be wrong.
		&model.Task{ID: "t1", Owner: "iam:user-9"},
	)
	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "root", IsAdmin: true}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var out userDirectoryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Items) != 0 {
		t.Fatalf("items = %#v, want opaque IAM subjects excluded", out.Items)
	}
}

func TestHandleListUsersRejectsNonAdmin(t *testing.T) {
	srv := newUserDirectoryServer(t, &model.Task{ID: "t1", Owner: "iam:user-1", OwnerDisplayName: "alice"})
	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "mallory"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin status=%d, want 403", rec.Code)
	}
}

func TestHandleListUsersEmptyDirectory(t *testing.T) {
	srv := newUserDirectoryServer(t)
	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "root", IsAdmin: true}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var out userDirectoryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Items == nil || len(out.Items) != 0 {
		t.Fatalf("items = %#v, want empty non-nil list", out.Items)
	}
}

// The picker is fed by the task table, not by live sessions: a creator who is
// logged out right now must still be offered, and an unrelated logged-in user
// who never created a task must not appear.
func TestHandleListUsersIgnoresSessionStore(t *testing.T) {
	srv := newUserDirectoryServer(t, &model.Task{ID: "t1", Owner: "iam:user-1", OwnerDisplayName: "alice"})
	srv.ResolveOwnerNames = func(context.Context) map[string]string {
		return map[string]string{"iam:user-2": "only-logged-in", "dave": "Dave"}
	}
	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "root", IsAdmin: true}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var out userDirectoryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Items) != 1 || out.Items[0].Username != "alice" {
		t.Fatalf("items = %#v, want only the task creator", out.Items)
	}
}
