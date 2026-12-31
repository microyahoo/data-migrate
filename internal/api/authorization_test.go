package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestIAMUserCanAccessOwnTaskByStableSubject(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateTask(&model.Task{ID: "owned", Owner: "iam:user-1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{ID: "other", Owner: "iam:user-2"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st}
	user := &auth.User{Provider: "iam", Subject: "user-1", Username: "alice"}

	owned := httptest.NewRequest(http.MethodGet, "/api/tasks/owned", nil)
	owned.SetPathValue("id", "owned")
	owned = owned.WithContext(auth.WithUser(owned.Context(), user))
	ownedRecorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(ownedRecorder, owned)
	if ownedRecorder.Code != http.StatusOK {
		t.Fatalf("own task status = %d, want %d", ownedRecorder.Code, http.StatusOK)
	}

	other := httptest.NewRequest(http.MethodGet, "/api/tasks/other", nil)
	other.SetPathValue("id", "other")
	other = other.WithContext(auth.WithUser(other.Context(), user))
	otherRecorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(otherRecorder, other)
	if otherRecorder.Code != http.StatusNotFound {
		t.Fatalf("other user's task status = %d, want %d", otherRecorder.Code, http.StatusNotFound)
	}
}

// Listing workers is read-only and open to any authenticated user so the task
// creation form can populate its worker/region/remote selectors. Access to the
// management pages is gated separately by UI capabilities (worker.manage), and
// mutating worker routes still carry AdminBridge in the permission table.
func TestWorkerListOpenToAuthenticatedUser(t *testing.T) {
	server := &Server{Store: store.NewMemory()}

	regular := httptest.NewRequest(http.MethodGet, "/api/workers", nil)
	regular = regular.WithContext(auth.WithUser(regular.Context(), &auth.User{Provider: "iam", Username: "alice"}))
	regularRecorder := httptest.NewRecorder()
	server.handleListWorkers(regularRecorder, regular)
	if regularRecorder.Code != http.StatusOK {
		t.Fatalf("regular user status = %d, want %d", regularRecorder.Code, http.StatusOK)
	}

	admin := httptest.NewRequest(http.MethodGet, "/api/workers", nil)
	admin = admin.WithContext(auth.WithUser(admin.Context(), &auth.User{Provider: "iam", Username: "admin", IsAdmin: true}))
	adminRecorder := httptest.NewRecorder()
	server.handleListWorkers(adminRecorder, admin)
	if adminRecorder.Code != http.StatusOK {
		t.Fatalf("admin status = %d, want %d", adminRecorder.Code, http.StatusOK)
	}
}
