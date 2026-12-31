package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestTaskCreationNameLength(t *testing.T) {
	st := store.NewMemory()
	server := &Server{Store: st}
	handler := server.Routes()
	post := func(route, name string) *httptest.ResponseRecorder {
		t.Helper()
		body := map[string]string{"name": name, "source_fs": "src:data"}
		if route != "/api/tasks/insight" {
			body["destination_fs"] = "dst:data"
		}
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, route, bytes.NewReader(data))
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w
	}
	limit := strings.Repeat("名", model.MaxTaskNameLength-1) + "🚀"
	for _, route := range []string{"/api/tasks/sync", "/api/tasks/landing", "/api/tasks/warmup", "/api/tasks/insight", "/api/insight/manifests", "/api/admin/diff-manifests"} {
		resp := post(route, limit+"a")
		if resp.Code != http.StatusBadRequest || !strings.Contains(resp.Body.String(), "任务名称最多") {
			t.Errorf("%s: status=%d body=%s", route, resp.Code, resp.Body.String())
		}
	}
	if len(st.ListTasks()) != 0 || len(st.ListDiffManifestTasks()) != 0 {
		t.Fatal("persisted a task with an oversized name")
	}
	if resp := post("/api/tasks/sync", limit); resp.Code != http.StatusCreated {
		t.Fatalf("at limit: status=%d body=%s", resp.Code, resp.Body.String())
	}
}
