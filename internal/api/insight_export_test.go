package api

import (
	"bytes"
	"encoding/csv"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestHandleExportInsightCSVUsesLatestRunAndAggregatesDirectories(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID:       "insight-report",
		Owner:    "iam:user-1",
		TaskType: model.TaskTypeInsight,
		SourceFS: "archive:datasets",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	oldRun := time.Date(2026, 8, 20, 9, 0, 0, 0, time.UTC)
	latestRun := oldRun.Add(24 * time.Hour)
	for _, snapshot := range []*model.InsightSnapshot{
		{ID: "old", TaskID: task.ID, ShardID: "old", PathPrefix: "obsolete", BytesDone: 99, FilesDone: 9, RunAt: oldRun},
		{ID: "root", TaskID: task.ID, ShardID: "root", PathPrefix: "", BytesDone: 10, FilesDone: 1, RunAt: latestRun},
		{ID: "alpha-a", TaskID: task.ID, ShardID: "alpha-a", PathPrefix: "alpha", BytesDone: 1536, FilesDone: 3, RunAt: latestRun},
		{ID: "alpha-b", TaskID: task.ID, ShardID: "alpha-b", PathPrefix: "alpha", BytesDone: 512, FilesDone: 1, RunAt: latestRun},
		{ID: "beta", TaskID: task.ID, ShardID: "beta", PathPrefix: "beta,2026", BytesDone: 1024, FilesDone: 2, RunAt: latestRun},
	} {
		if err := st.CreateInsightSnapshot(snapshot); err != nil {
			t.Fatal(err)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/api/tasks/insight-report/insight/export.csv?tz_offset_minutes=-480", nil)
	req.SetPathValue("id", task.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Provider: "iam", Subject: "user-1", IsAdmin: true}))
	recorder := httptest.NewRecorder()

	(&Server{Store: st}).handleExportInsightCSV(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Content-Type"); got != "text/csv; charset=utf-8" {
		t.Fatalf("content type = %q", got)
	}
	if got, want := recorder.Header().Get("Content-Disposition"), `attachment; filename="insight-report-20260821-170000.csv"`; got != want {
		t.Fatalf("content disposition = %q, want %q", got, want)
	}

	body := recorder.Body.Bytes()
	if !bytes.HasPrefix(body, []byte{0xEF, 0xBB, 0xBF}) {
		t.Fatal("CSV is missing UTF-8 BOM")
	}
	records, err := csv.NewReader(bytes.NewReader(body[3:])).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"目录路径", "总容量", "总文件数"},
		{"archive:datasets/alpha", "2.00 KiB", "4"},
		{"archive:datasets/beta,2026", "1.00 KiB", "2"},
		{"archive:datasets", "10 B", "1"},
	}
	if len(records) != len(want) {
		t.Fatalf("records = %#v, want %#v", records, want)
	}
	for i := range want {
		if strings.Join(records[i], "|") != strings.Join(want[i], "|") {
			t.Errorf("record %d = %#v, want %#v", i, records[i], want[i])
		}
	}
}

func TestHandleExportInsightCSVSortsBySizeFilesAndDirectoryNameLength(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID:       "sorted-insight-report",
		Owner:    "alice",
		TaskType: model.TaskTypeInsight,
		SourceFS: "source:root",
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	runAt := time.Date(2026, 9, 10, 9, 0, 0, 0, time.UTC)
	for _, snapshot := range []*model.InsightSnapshot{
		{ID: "largest", TaskID: task.ID, ShardID: "largest", PathPrefix: "largest", BytesDone: 300, FilesDone: 1, RunAt: runAt},
		{ID: "more-files", TaskID: task.ID, ShardID: "more-files", PathPrefix: "more-files", BytesDone: 200, FilesDone: 10, RunAt: runAt},
		{ID: "fewer-files", TaskID: task.ID, ShardID: "fewer-files", PathPrefix: "fewer-files", BytesDone: 200, FilesDone: 5, RunAt: runAt},
		{ID: "a", TaskID: task.ID, ShardID: "a", PathPrefix: "a", BytesDone: 100, FilesDone: 2, RunAt: runAt},
		{ID: "cc", TaskID: task.ID, ShardID: "cc", PathPrefix: "cc", BytesDone: 100, FilesDone: 2, RunAt: runAt},
		{ID: "bbb", TaskID: task.ID, ShardID: "bbb", PathPrefix: "bbb", BytesDone: 100, FilesDone: 2, RunAt: runAt},
	} {
		if err := st.CreateInsightSnapshot(snapshot); err != nil {
			t.Fatal(err)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/api/tasks/sorted-insight-report/insight/export.csv", nil)
	req.SetPathValue("id", task.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	recorder := httptest.NewRecorder()

	(&Server{Store: st}).handleExportInsightCSV(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	records, err := csv.NewReader(bytes.NewReader(recorder.Body.Bytes()[3:])).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	wantPaths := []string{
		"source:root/largest",
		"source:root/more-files",
		"source:root/fewer-files",
		"source:root/a",
		"source:root/cc",
		"source:root/bbb",
	}
	if len(records) != len(wantPaths)+1 {
		t.Fatalf("records = %#v", records)
	}
	for i, wantPath := range wantPaths {
		if got := records[i+1][0]; got != wantPath {
			t.Errorf("row %d path = %q, want %q", i+1, got, wantPath)
		}
	}
}

func TestHandleExportInsightCSVRejectsMissingSnapshot(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "empty-insight", Owner: "alice", TaskType: model.TaskTypeInsight, SourceFS: "source:"}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/tasks/empty-insight/insight/export.csv", nil)
	req.SetPathValue("id", task.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	recorder := httptest.NewRecorder()

	(&Server{Store: st}).handleExportInsightCSV(recorder, req)

	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusConflict)
	}
}

func TestDeleteInsightSnapshotsByTaskKeepsOtherTasks(t *testing.T) {
	st := store.NewMemory()
	runAt := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	for _, snapshot := range []*model.InsightSnapshot{
		{ID: "delete-me", TaskID: "deleted-task", RunAt: runAt},
		{ID: "keep-me", TaskID: "other-task", RunAt: runAt},
	} {
		if err := st.CreateInsightSnapshot(snapshot); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.DeleteInsightSnapshotsByTask("deleted-task"); err != nil {
		t.Fatal(err)
	}
	deleted, err := st.ListLatestInsightSnapshotsByTask("deleted-task")
	if err != nil {
		t.Fatal(err)
	}
	kept, err := st.ListLatestInsightSnapshotsByTask("other-task")
	if err != nil {
		t.Fatal(err)
	}
	if len(deleted) != 0 || len(kept) != 1 || kept[0].ID != "keep-me" {
		t.Fatalf("deleted=%#v kept=%#v", deleted, kept)
	}
}

func TestFormatIECBytes(t *testing.T) {
	tests := map[int64]string{
		0:       "0 B",
		1024:    "1.00 KiB",
		1 << 30: "1.00 GiB",
		1 << 40: "1.00 TiB",
		1 << 50: "1.00 PiB",
	}
	for value, want := range tests {
		if got := formatIECBytes(value); got != want {
			t.Errorf("formatIECBytes(%d) = %q, want %q", value, got, want)
		}
	}
}

func TestInsightReportFilenameFallsBackToUTCForInvalidOffset(t *testing.T) {
	runAt := time.Date(2026, 8, 21, 23, 30, 0, 0, time.UTC)
	if got, want := insightReportFilename(runAt, "invalid"), "insight-report-20260821-233000.csv"; got != want {
		t.Fatalf("filename = %q, want %q", got, want)
	}
}
