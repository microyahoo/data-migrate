package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestHandleInsightHistoryPagesLatestRunByDefault(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "insight-1", Owner: "iam:user-1", TaskType: model.TaskTypeInsight}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	old := time.Date(2026, 8, 20, 9, 0, 0, 0, time.UTC)
	latest := old.Add(24 * time.Hour)
	for i := 1; i <= 3; i++ {
		if err := st.CreateInsightSnapshot(&model.InsightSnapshot{
			ID: "old-" + string(rune('a'+i)), TaskID: task.ID, PathPrefix: "old-" + string(rune('a'+i)), RunAt: old,
			BytesDone: int64(i * 10), FilesDone: int64(i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 3; i++ {
		if err := st.CreateInsightSnapshot(&model.InsightSnapshot{
			ID: "new-" + string(rune('a'+i)), TaskID: task.ID, PathPrefix: "new-" + string(rune('a'+i)), RunAt: latest,
			BytesDone: int64(i * 100), FilesDone: int64(i * 2),
		}); err != nil {
			t.Fatal(err)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/api/tasks/insight-1/insight/history?size=2", nil)
	req.SetPathValue("id", task.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Provider: "iam", Subject: "user-1", IsAdmin: true}))
	rec := httptest.NewRecorder()
	srv := &Server{Store: st}
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Runs []struct {
			RunAt         time.Time `json:"run_at"`
			SnapshotCount int       `json:"snapshot_count"`
			BytesDone     int64     `json:"bytes_done"`
			FilesDone     int64     `json:"files_done"`
		} `json:"runs"`
		RunAt string                  `json:"run_at"`
		Items []model.InsightSnapshot `json:"items"`
		Total int                     `json:"total"`
		Page  int                     `json:"page"`
		Size  int                     `json:"size"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Runs) != 2 || !body.Runs[0].RunAt.Equal(latest) {
		t.Fatalf("runs = %#v", body.Runs)
	}
	if body.Runs[0].BytesDone != 600 || body.Runs[0].FilesDone != 12 {
		t.Fatalf("latest totals = bytes=%d files=%d, want bytes=600 files=12", body.Runs[0].BytesDone, body.Runs[0].FilesDone)
	}
	if body.Total != 3 || len(body.Items) != 2 {
		t.Fatalf("page: total=%d items=%d", body.Total, len(body.Items))
	}
}
