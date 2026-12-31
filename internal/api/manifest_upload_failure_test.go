package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// A bodies read failure must not leave the task silently importing: the
// handler records the real error on the task and returns it to the client.
func TestUploadPathsFileFailsTaskWhenBodyCannotBeRead(t *testing.T) {
	st := store.NewMemory()
	addUploadSplitWorker(t, st, "")
	task := &model.Task{
		ID: "task-bad-form", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.UploadTempDir = t.TempDir()

	// A file part truncated before the closing boundary: the parser creates
	// the upload temp file, then the copy hits EOF while reading the part.
	body := "--boundary\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"paths.txt\"\r\n" +
		"Content-Type: text/plain\r\n\r\n" +
		"line1\nline2\n"
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+task.ID+"/paths-file", strings.NewReader(body))
	req.SetPathValue("id", task.ID)
	req.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("status=%s last_error=%q, want failed", stored.Status, stored.LastError)
	}
	if stored.ManifestState != model.ManifestStateFailed {
		t.Fatalf("manifest_state=%s, want failed", stored.ManifestState)
	}
	if !strings.Contains(stored.LastError, "read upload") && !strings.Contains(stored.LastError, "unexpected EOF") {
		t.Fatalf("last_error=%q, want the underlying form-read error", stored.LastError)
	}
}

// Every early rejection of an upload attempt means no import can start for
// that attempt. A manifest task is created already in importing, so returning
// the error without recording it leaves the task silently waiting forever.
func TestUploadPathsFileFailsTaskWhenAttemptCannotStart(t *testing.T) {
	const (
		fieldOnly = "--boundary\r\n" +
			"Content-Disposition: form-data; name=\"list_type\"\r\n\r\n" +
			"%s\r\n--boundary--\r\n"
		withFile = "--boundary\r\n" +
			"Content-Disposition: form-data; name=\"list_type\"\r\n\r\n" +
			"file_list\r\n" +
			"--boundary\r\n" +
			"Content-Disposition: form-data; name=\"file\"; filename=\"paths.txt\"\r\n" +
			"Content-Type: text/plain\r\n\r\n" +
			"line1\nline2\n\r\n--boundary--\r\n"
	)
	cases := []struct {
		name          string
		task          *model.Task
		body          string
		declaredBytes int64
		wantStatus    int
		wantError     string
	}{
		{
			name:          "declared body too large",
			task:          &model.Task{Status: model.TaskStatusImporting, ManifestMode: true, FilterType: model.FilterFileList},
			body:          "",
			declaredBytes: maxManifestUploadBytes + 1,
			wantStatus:    http.StatusRequestEntityTooLarge,
			wantError:     "too large",
		},
		{
			name: "capacity sharding requires file_list",
			task: &model.Task{
				Status: model.TaskStatusImporting, ManifestMode: true,
				CapacitySharding: true, FilterType: model.FilterFileList,
			},
			body:       strings.Replace(fieldOnly, "%s", "dir_list", 1),
			wantStatus: http.StatusBadRequest,
			wantError:  "capacity_sharding requires a file_list manifest",
		},
		{
			name:       "neither file nor source_fs",
			task:       &model.Task{Status: model.TaskStatusImporting, ManifestMode: true, FilterType: model.FilterFileList},
			body:       strings.Replace(fieldOnly, "%s", "file_list", 1),
			wantStatus: http.StatusBadRequest,
			wantError:  "provide either",
		},
		{
			name: "list_first_copy rejects a local upload",
			task: &model.Task{
				Status: model.TaskStatusImporting, ManifestMode: true,
				ListFirstCopy: true, FilterType: model.FilterFileList,
			},
			body:       withFile,
			wantStatus: http.StatusBadRequest,
			wantError:  "local uploads cannot be consumed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			tc.task.ID = "task-" + strings.ReplaceAll(tc.name, " ", "-")
			tc.task.Owner = "alice"
			tc.task.TaskType = model.TaskTypeSync
			if err := st.CreateTask(tc.task); err != nil {
				t.Fatal(err)
			}
			srv := NewServer(st, scheduler.New(st), nil, nil, nil)
			srv.UploadTempDir = t.TempDir()

			req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+tc.task.ID+"/paths-file", strings.NewReader(tc.body))
			req.SetPathValue("id", tc.task.ID)
			req.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
			if tc.declaredBytes > 0 {
				req.ContentLength = tc.declaredBytes
			}
			req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
			rec := httptest.NewRecorder()
			srv.Routes().ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status=%d body=%s, want %d", rec.Code, rec.Body.String(), tc.wantStatus)
			}
			stored, ok := st.GetTask(tc.task.ID)
			if !ok {
				t.Fatal("task not found")
			}
			if stored.Status != model.TaskStatusFailed {
				t.Fatalf("status=%s last_error=%q, want failed", stored.Status, stored.LastError)
			}
			if stored.ManifestState != model.ManifestStateFailed {
				t.Fatalf("manifest_state=%s, want failed", stored.ManifestState)
			}
			if !strings.Contains(stored.LastError, tc.wantError) {
				t.Fatalf("last_error=%q, want %q", stored.LastError, tc.wantError)
			}
		})
	}
}

// A re-upload whose body dies before admission must not fail the import the
// first upload is still producing. The producer is registered in
// manifestImports for its whole lifetime, which is what tells the two apart.
func TestUploadPathsFileKeepsRunningImportWhenRetryBodyFails(t *testing.T) {
	st := store.NewMemory()
	addUploadSplitWorker(t, st, "")
	task := &model.Task{
		ID: "task-retry-in-flight", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.UploadTempDir = t.TempDir()
	// Upload A: its import goroutine owns the task right now.
	srv.manifestImports.Store(task.ID, &manifestImportEntry{cancel: func() {}, done: make(chan struct{})})

	// A truncated multipart body: the parser copies a file part, then hits EOF.
	body := "--boundary\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"paths.txt\"\r\n" +
		"Content-Type: text/plain\r\n\r\n" +
		"line1\nline2\n"
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+task.ID+"/paths-file", strings.NewReader(body))
	req.SetPathValue("id", task.ID)
	req.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusImporting {
		t.Fatalf("status=%s last_error=%q, want importing (running import must survive)", stored.Status, stored.LastError)
	}
	if stored.LastError != "" {
		t.Fatalf("last_error=%q, want empty", stored.LastError)
	}
	if _, ok := srv.manifestImports.Load(task.ID); !ok {
		t.Fatal("import registration was dropped")
	}
}

// The remote-split producer is promoted to running by its first streamed
// shard but is still listing until it commits. A rejected retry must not be
// mistaken for the lost-producer orphan that FailOrphanedManifest handles.
func TestUploadPathsFileKeepsPromotedRemoteImportWhenRetryBodyFails(t *testing.T) {
	st := store.NewMemory()
	addUploadSplitWorker(t, st, "")
	task := &model.Task{
		ID: "task-retry-promoted", Owner: "alice", Status: model.TaskStatusRunning,
		ManifestMode: true, ManifestState: model.ManifestStateListing, ManifestShards: 0,
		ProgressEpoch: 7, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.UploadTempDir = t.TempDir()
	srv.manifestImports.Store(task.ID, &manifestImportEntry{cancel: func() {}, done: make(chan struct{})})

	body := "--boundary\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"paths.txt\"\r\n" +
		"Content-Type: text/plain\r\n\r\n" +
		"line1\nline2\n"
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+task.ID+"/paths-file", strings.NewReader(body))
	req.SetPathValue("id", task.ID)
	req.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusRunning || stored.ManifestState != model.ManifestStateListing {
		t.Fatalf("status=%s manifest_state=%s last_error=%q, want running/listing (remote import must survive)",
			stored.Status, stored.ManifestState, stored.LastError)
	}
}

// failUpdateStore makes the post-admission task write fail, the shape of a
// database error after the upload itself was accepted.
type failUpdateStore struct {
	store.Store
	err error
}

func (f failUpdateStore) UpdateTask(*model.Task) error { return f.err }

func TestUploadPathsFileFailsTaskWhenImportStateCannotBePersisted(t *testing.T) {
	mem := store.NewMemory()
	addUploadSplitWorker(t, mem, "")
	task := &model.Task{
		ID: "task-update-fails", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
	}
	if err := mem.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(failUpdateStore{Store: mem, err: errors.New("db is down")}, scheduler.New(mem), nil, nil, nil)
	srv.UploadTempDir = t.TempDir()

	body := "--boundary\r\n" +
		"Content-Disposition: form-data; name=\"list_type\"\r\n\r\n" +
		"file_list\r\n" +
		"--boundary\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"paths.txt\"\r\n" +
		"Content-Type: text/plain\r\n\r\n" +
		"line1\nline2\n\r\n--boundary--\r\n"
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+task.ID+"/paths-file", strings.NewReader(body))
	req.SetPathValue("id", task.ID)
	req.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%s, want 500", rec.Code, rec.Body.String())
	}
	stored, ok := mem.GetTask(task.ID)
	if !ok {
		t.Fatal("task not found")
	}
	if stored.Status != model.TaskStatusFailed {
		t.Fatalf("status=%s last_error=%q, want failed", stored.Status, stored.LastError)
	}
	if !strings.Contains(stored.LastError, "db is down") {
		t.Fatalf("last_error=%q, want the store error", stored.LastError)
	}
}

// An upload that is going to be refused must be refused before the running
// import is cancelled; otherwise the 400 would also kill a legitimate
// producer and fail the task.
func TestUploadPathsFileRejectsBeforeCancellingRunningImport(t *testing.T) {
	const withFile = "--boundary\r\n" +
		"Content-Disposition: form-data; name=\"list_type\"\r\n\r\n" +
		"file_list\r\n" +
		"--boundary\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"paths.txt\"\r\n" +
		"Content-Type: text/plain\r\n\r\n" +
		"line1\nline2\n\r\n--boundary--\r\n"
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-running-list-first", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
		ListFirstCopy: true,
	}
	require.NoError(t, st.CreateTask(task))
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.UploadTempDir = t.TempDir()
	cancelled := false
	srv.manifestImports.Store(task.ID, &manifestImportEntry{cancel: func() { cancelled = true }, done: make(chan struct{})})

	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+task.ID+"/paths-file", strings.NewReader(withFile))
	req.SetPathValue("id", task.ID)
	req.Header.Set("Content-Type", "multipart/form-data; boundary=boundary")
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "local uploads cannot be consumed")
	require.False(t, cancelled, "the running import must not be cancelled")
	_, registered := srv.manifestImports.Load(task.ID)
	require.True(t, registered, "the running import must stay registered")
	stored, ok := st.GetTask(task.ID)
	require.True(t, ok)
	require.Equal(t, model.TaskStatusImporting, stored.Status, "last_error=%q", stored.LastError)
}
