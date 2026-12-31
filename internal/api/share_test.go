package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// mintShareToken drives the share operation as the owner and returns the token.
func mintShareToken(t *testing.T, server *Server, owner *auth.User, taskID string) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/share", nil)
	req.SetPathValue("id", taskID)
	req = req.WithContext(auth.WithUser(req.Context(), owner))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("share status = %d, want %d", rec.Code, http.StatusOK)
	}
	var resp shareTaskResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode share response: %v", err)
	}
	if resp.ShareToken == "" {
		t.Fatal("share token is empty")
	}
	return resp.ShareToken
}

func getTaskReq(server *Server, user *auth.User, taskID, share string) *httptest.ResponseRecorder {
	target := "/api/tasks/" + taskID
	if share != "" {
		target += "?share=" + share
	}
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.SetPathValue("id", taskID)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)
	return rec
}

func TestShareTokenGrantsReadAccessToNonOwner(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "t1", Owner: "iam:owner"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}

	// Without a token the visitor is denied.
	if rec := getTaskReq(server, visitor, "t1", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("no-token visitor status = %d, want 404", rec.Code)
	}

	token := mintShareToken(t, server, owner, "t1")

	// With the correct token the visitor can read.
	rec := getTaskReq(server, visitor, "t1", token)
	if rec.Code != http.StatusOK {
		t.Fatalf("token visitor status = %d, want 200", rec.Code)
	}
	// The share token must be redacted from a visitor's response.
	if body := rec.Body.String(); strings.Contains(body, token) {
		t.Fatal("share token leaked to visitor response")
	}
}

func TestShareTokenWrongOrEmptyDenied(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "t1", Owner: "iam:owner"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}

	mintShareToken(t, server, owner, "t1")

	if rec := getTaskReq(server, visitor, "t1", "wrong-token"); rec.Code != http.StatusNotFound {
		t.Fatalf("wrong-token status = %d, want 404", rec.Code)
	}
	if rec := getTaskReq(server, visitor, "t1", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("empty-token status = %d, want 404", rec.Code)
	}
}

func TestShareTokenRotationRevokesOldLink(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "t1", Owner: "iam:owner"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}

	token1 := mintShareToken(t, server, owner, "t1")
	token2 := mintShareToken(t, server, owner, "t1")
	if token1 == token2 {
		t.Fatal("rotation produced identical token")
	}
	if rec := getTaskReq(server, visitor, "t1", token1); rec.Code != http.StatusNotFound {
		t.Fatalf("old token status = %d, want 404", rec.Code)
	}
	if rec := getTaskReq(server, visitor, "t1", token2); rec.Code != http.StatusOK {
		t.Fatalf("new token status = %d, want 200", rec.Code)
	}
}

func TestShareTokenDoesNotGrantWriteAccess(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "t1", Owner: "iam:owner", Status: model.TaskStatusRunning}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}

	token := mintShareToken(t, server, owner, "t1")

	// Write handlers use loadOwnedTask, which ignores the share token.
	for _, tc := range []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{"delete", http.MethodDelete, "/api/tasks/t1", ""},
		{"stop", http.MethodPost, "/api/tasks/t1/stop", ""},
		{"scan", http.MethodPost, "/api/tasks/t1/scan", ""},
		{"update", http.MethodPatch, "/api/tasks/t1", "{}"},
	} {
		var body io.Reader
		if tc.body != "" {
			body = strings.NewReader(tc.body)
		}
		req := httptest.NewRequest(tc.method, tc.path+"?share="+token, body)
		req.SetPathValue("id", "t1")
		req = req.WithContext(auth.WithUser(req.Context(), visitor))
		rec := httptest.NewRecorder()
		server.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s with share token status = %d, want 404", tc.name, rec.Code)
		}
	}
}

func TestShareTaskOnlyOwnerCanMint(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "t1", Owner: "iam:owner"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}

	req := httptest.NewRequest(http.MethodPost, "/api/tasks/t1/share", nil)
	req.SetPathValue("id", "t1")
	req = req.WithContext(auth.WithUser(req.Context(), visitor))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("non-owner mint status = %d, want 404", rec.Code)
	}
}

func TestNonAdminOwnerCannotMintShareForNonSyncTask(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "insight-1", Owner: "iam:owner", TaskType: model.TaskTypeInsight}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/insight-1/share", nil)
	req.SetPathValue("id", "insight-1")
	req = req.WithContext(auth.WithUser(req.Context(), owner))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("non-admin owner share status = %d, want %d; body=%s", rec.Code, http.StatusNotFound, rec.Body.String())
	}
}

func TestOwnerGetTaskIncludesShareToken(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "t1", Owner: "iam:owner"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}

	token := mintShareToken(t, server, owner, "t1")
	rec := getTaskReq(server, owner, "t1", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("owner get status = %d, want 200", rec.Code)
	}
	if body := rec.Body.String(); !strings.Contains(body, token) {
		t.Fatal("owner response missing share_token")
	}
}

// The execution history endpoint must honour the same share rule as the detail
// endpoint. The frontend already sends ?share=; the handler used to drop it and
// authorise with an empty token, so a link that opened the detail view failed
// as soon as the reader expanded the run history.
func TestShareTokenGrantsReadAccessToRunHistory(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "t1", Owner: "iam:owner", Schedule: "0 2 * * *"}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	owner := &auth.User{Provider: "iam", Subject: "owner", Username: "owner"}
	visitor := &auth.User{Provider: "iam", Subject: "visitor", Username: "visitor"}

	historyReq := func(share string) *httptest.ResponseRecorder {
		target := "/api/tasks/t1/runs"
		if share != "" {
			target += "?share=" + share
		}
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.SetPathValue("id", "t1")
		req = req.WithContext(auth.WithUser(req.Context(), visitor))
		rec := httptest.NewRecorder()
		server.Routes().ServeHTTP(rec, req)
		return rec
	}

	if rec := historyReq(""); rec.Code != http.StatusNotFound {
		t.Fatalf("no-token history status = %d, want 404", rec.Code)
	}

	token := mintShareToken(t, server, owner, "t1")
	if rec := historyReq(token); rec.Code != http.StatusOK {
		t.Fatalf("token history status = %d (%s), want 200", rec.Code, strings.TrimSpace(rec.Body.String()))
	}
}
