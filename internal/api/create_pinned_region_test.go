package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// A pin that cannot execute any feasible plan must be rejected at creation.
// Without the check the task would sit in "waiting for a worker in <region>"
// forever: a same-region filesystem pair now has only direct_local, so a Worker
// in another region can no longer serve it over SFTP.
func TestCreateRejectsPinnedWorkersOutsidePlanRegion(t *testing.T) {
	st := store.NewMemory()
	createSplitRemote(t, st) // localbox + localbox-sftp, both region-a
	registerSplitWorker(t, st, "worker-a", "region-a")
	registerSplitWorker(t, st, "worker-b", "region-b")
	server := NewServer(st, scheduler.New(st), nil, nil, nil)

	create := func(pins []string) *httptest.ResponseRecorder {
		t.Helper()
		body, err := json.Marshal(map[string]any{
			"name":           "pinned-region",
			"source_fs":      "localbox-sftp:input",
			"destination_fs": "localbox-sftp:output",
			"filter_type":    "file_list",
			"filter_paths":   []string{"a.txt"},
			"pinned_workers": pins,
		})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(body))
		request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
		recorder := httptest.NewRecorder()
		server.Routes().ServeHTTP(recorder, request)
		return recorder
	}

	rejected := create([]string{"worker-b"})
	if rejected.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400", rejected.Code, rejected.Body.String())
	}
	if !strings.Contains(rejected.Body.String(), "传输方案要求的区域") {
		t.Fatalf("body=%s, want the pinned-region rejection", rejected.Body.String())
	}
	if !strings.Contains(rejected.Body.String(), "region-a") {
		t.Fatalf("body=%s, want the required region named", rejected.Body.String())
	}
	if tasks := st.ListTasks(); len(tasks) != 0 {
		t.Fatalf("rejected task was persisted: %+v", tasks)
	}

	accepted := create([]string{"worker-a"})
	if accepted.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s, want 201", accepted.Code, accepted.Body.String())
	}
}
