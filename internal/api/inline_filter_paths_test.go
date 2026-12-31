package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestNormalizeInlineFilterPaths(t *testing.T) {
	paths, err := normalizeInlineFilterPaths([]string{" a ", "", "b", "a", " b"}, rclonemodel.FilterRootFromFS("source:"), "source:")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a", "b"}; len(paths) != len(want) || paths[0] != want[0] || paths[1] != want[1] {
		t.Fatalf("paths = %#v, want %#v", paths, want)
	}
}

func TestNormalizeInlineFilterPathsRelativizesAbsolute(t *testing.T) {
	// Absolute paths under the source root are stripped to relative; a mix of
	// relative and absolute lines pointing at the same file dedupes to one.
	paths, err := normalizeInlineFilterPaths(
		[]string{"/mnt/a/dataset/sub/file.txt", "sub/file.txt", "other.txt"},
		rclonemodel.FilterRootFromFS("sftp-a:/mnt/a/dataset"),
		"sftp-a:/mnt/a/dataset",
	)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"sub/file.txt", "other.txt"}; len(paths) != len(want) || paths[0] != want[0] || paths[1] != want[1] {
		t.Fatalf("paths = %#v, want %#v", paths, want)
	}
}

func TestNormalizeInlineFilterPathsRejectsOutsideSource(t *testing.T) {
	_, err := normalizeInlineFilterPaths(
		[]string{"/mnt/b/other/file.txt"},
		rclonemodel.FilterRootFromFS("sftp-a:/mnt/a/dataset"),
		"sftp-a:/mnt/a/dataset",
	)
	if err == nil {
		t.Fatal("expected error for path outside source directory")
	}
}

// A named local remote carries its real filesystem prefix in Params["root"],
// not in the SourceFS spec. The server must resolve "mylocal:dataset" to
// "/mnt/a/dataset" before relativizing, otherwise shell-pasted absolute paths
// fall outside the (wrongly computed "dataset") root and get rejected.
func TestSourceFilterRootResolvesNamedLocalRemote(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	if err := st.CreateRemote(&model.Remote{
		ID: "mylocal", Name: "mylocal", Type: "local",
		Params: map[string]string{"root": "/mnt/a"},
	}); err != nil {
		t.Fatal(err)
	}

	root := srv.sourceFilterRoot("mylocal:dataset")
	if root != "mnt/a/dataset" {
		t.Fatalf("resolved filter root = %q, want %q", root, "mnt/a/dataset")
	}

	paths, err := normalizeInlineFilterPaths(
		[]string{"/mnt/a/dataset/sub/file.txt", "sub/file.txt", "/mnt/a/dataset/other.txt"},
		root, "mylocal:dataset",
	)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"sub/file.txt", "other.txt"}; len(paths) != len(want) || paths[0] != want[0] || paths[1] != want[1] {
		t.Fatalf("paths = %#v, want %#v", paths, want)
	}
}

func TestCreateTaskNormalizesInlineFilterPaths(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	body := bytes.NewBufferString(`{"name":"inline","source_fs":"source:","destination_fs":"dest:","filter_type":"file_list","filter_paths":[" a ","","a","b"]}`)
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", body)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	tasks := st.ListTasks()
	if len(tasks) != 1 || len(tasks[0].FilterPaths) != 2 || tasks[0].FilterPaths[0] != "a" || tasks[0].FilterPaths[1] != "b" {
		t.Fatalf("stored task paths = %#v", tasks)
	}
}

func TestCreateTaskRejectsEmptyInlineFileList(t *testing.T) {
	for _, scenario := range []struct {
		name, fields string
	}{
		{"missing paths", ""},
		{"blank paths", `,"filter_paths":["", "  "]`},
		{"path equal to source root", `,"filter_paths":["/dataset/"]`},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			st := store.NewMemory()
			srv := NewServer(st, scheduler.New(st), nil, nil, nil)
			body := `{"name":"inline","source_fs":"source:dataset/","destination_fs":"dest:backup/","filter_type":"file_list"` + scenario.fields + "}"
			req := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
			rec := httptest.NewRecorder()
			srv.Routes().ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "filter_type=file_list requires") || len(st.ListTasks()) != 0 {
				t.Fatalf("status=%d tasks=%d body=%s", rec.Code, len(st.ListTasks()), rec.Body.String())
			}
		})
	}
}

func TestCreateTaskAllScopeInlinePaths(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		rejected     bool
	}{
		{"explicit all with path", `,"filter_type":"all","filter_paths":["subset"]`, true},
		{"default all with path", `,"filter_paths":["subset"]`, true},
		{"explicit all with no effective paths", `,"filter_type":"all","filter_paths":["  "]`, false},
		{"default all without paths", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			srv := NewServer(st, scheduler.New(st), nil, nil, nil)
			body := `{"name":"scope","source_fs":"source:dataset/","destination_fs":"dest:backup/"` + tc.fields + "}"
			req := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
			rec := httptest.NewRecorder()
			srv.Routes().ServeHTTP(rec, req)
			tasks := st.ListTasks()
			if tc.rejected {
				if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "filter_type=all cannot include filter_paths") || len(tasks) != 0 {
					t.Fatalf("status=%d tasks=%d body=%s", rec.Code, len(tasks), rec.Body.String())
				}
				return
			}
			if rec.Code != http.StatusCreated || len(tasks) != 1 || tasks[0].FilterType != model.FilterAll || len(tasks[0].FilterPaths) != 0 {
				t.Fatalf("status=%d tasks=%v body=%s", rec.Code, tasks, rec.Body.String())
			}
		})
	}
}

func TestCreateTaskRejectsOversizedInlineFilterPaths(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	paths := make([]string, maxInlineFilterPathLines+1)
	for i := range paths {
		paths[i] = fmt.Sprintf("path-%d", i)
	}
	payload, err := json.Marshal(map[string]any{
		"name":      "too-many",
		"source_fs": "source:", "destination_fs": "dest:",
		"filter_type": "file_list", "filter_paths": paths,
	})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(payload))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || len(st.ListTasks()) != 0 {
		t.Fatalf("status=%d tasks=%d body=%s", rec.Code, len(st.ListTasks()), rec.Body.String())
	}
}

func TestCreateTaskRejectsManifestWithInlineFilterPaths(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewBufferString(`{
		"name":"invalid-manifest", "source_fs":"source:", "destination_fs":"dest:",
, "filter_type":"file_list", "manifest_mode":true,
		"filter_paths":["already-inline"]
	}`))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || len(st.ListTasks()) != 0 {
		t.Fatalf("status=%d tasks=%d body=%s", rec.Code, len(st.ListTasks()), rec.Body.String())
	}
}

func TestTaskListAndEventsStripInlineFilterPaths(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-inline", Owner: "alice", Name: "inline", FilterType: model.FilterFileList, FilterPaths: []string{"a", "b"}}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	listReq := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	listReq = listReq.WithContext(auth.WithUser(listReq.Context(), &auth.User{Username: "alice"}))
	listRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", listRec.Code, listRec.Body.String())
	}
	var listed struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if _, leaked := listed.Items[0]["filter_paths"]; leaked {
		t.Fatalf("list response leaked filter_paths: %s", listRec.Body.String())
	}
	if listed.Items[0]["filter_paths_count"] != float64(2) {
		t.Fatalf("list filter_paths_count = %v", listed.Items[0]["filter_paths_count"])
	}

	ch := srv.Hub.Subscribe()
	defer srv.Hub.Unsubscribe(ch)
	srv.publishTaskUpdated(task)
	var event struct {
		Payload map[string]any `json:"payload"`
	}
	if err := json.Unmarshal(<-ch, &event); err != nil {
		t.Fatal(err)
	}
	if _, leaked := event.Payload["filter_paths"]; leaked {
		t.Fatalf("event leaked filter_paths: %#v", event.Payload)
	}
	if event.Payload["filter_paths_count"] != float64(2) {
		t.Fatalf("event filter_paths_count = %v", event.Payload["filter_paths_count"])
	}
}

func TestTaskDetailAndFilterPathsEndpointRetainAccess(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{ID: "task-inline", Owner: "alice", Name: "inline", FilterType: model.FilterFileList, FilterPaths: []string{"a", "b"}}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	ctxUser := auth.WithUser(httptest.NewRequest(http.MethodGet, "/", nil).Context(), &auth.User{Username: "alice"})

	getReq := httptest.NewRequest(http.MethodGet, "/api/tasks/task-inline", nil).WithContext(ctxUser)
	getReq.SetPathValue("id", task.ID)
	getRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("detail status=%d body=%s", getRec.Code, getRec.Body.String())
	}
	var detail map[string]any
	if err := json.Unmarshal(getRec.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	paths, ok := detail["filter_paths"].([]any)
	if !ok || len(paths) != 2 || paths[0] != "a" || paths[1] != "b" {
		t.Fatalf("detail response filter_paths = %#v", detail["filter_paths"])
	}
	if detail["filter_paths_count"] != float64(2) {
		t.Fatalf("detail filter_paths_count = %v", detail["filter_paths_count"])
	}

	pathsReq := httptest.NewRequest(http.MethodGet, "/api/tasks/task-inline/filter-paths?page=2&size=1", nil).WithContext(ctxUser)
	pathsReq.SetPathValue("id", task.ID)
	pathsRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(pathsRec, pathsReq)
	if pathsRec.Code != http.StatusOK {
		t.Fatalf("paths status=%d body=%s", pathsRec.Code, pathsRec.Body.String())
	}
	var response filterPathsResponse
	if err := json.Unmarshal(pathsRec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Total != 2 || len(response.Items) != 1 || response.Items[0] != "b" {
		t.Fatalf("paths response = %#v", response)
	}

	allReq := httptest.NewRequest(http.MethodGet, "/api/tasks/task-inline/filter-paths?all=1", nil).WithContext(ctxUser)
	allReq.SetPathValue("id", task.ID)
	allRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(allRec, allReq)
	if allRec.Code != http.StatusOK {
		t.Fatalf("all paths status=%d body=%s", allRec.Code, allRec.Body.String())
	}
	var allResponse filterPathsResponse
	if err := json.Unmarshal(allRec.Body.Bytes(), &allResponse); err != nil {
		t.Fatal(err)
	}
	if allResponse.Total != 2 || len(allResponse.Items) != 2 || allResponse.Items[0] != "a" || allResponse.Items[1] != "b" {
		t.Fatalf("all paths response = %#v", allResponse)
	}
}

func TestNormalizeInlineFilterPathsRejectsUnusableCharacters(t *testing.T) {
	for _, test := range []struct {
		name    string
		path    string
		wantErr string
	}{
		{"NUL byte", "ok\x00bad", "NUL"},
		{"invalid UTF-8", string([]byte{0xff, 0xfe}), "UTF-8"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := normalizeInlineFilterPaths(
				[]string{test.path},
				rclonemodel.FilterRootFromFS("sftp-a:/mnt/a/dataset"),
				"sftp-a:/mnt/a/dataset",
			)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("err = %v, want %q", err, test.wantErr)
			}
		})
	}
}
