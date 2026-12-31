package api

import (
	"bytes"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func uploadBodyForTest(t *testing.T, listType string, size int) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	if err := writer.WriteField("list_type", listType); err != nil {
		t.Fatal(err)
	}
	part, err := writer.CreateFormFile("file", "paths.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, strings.Repeat("x", size)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func serveUploadBody(t *testing.T, srv *Server, taskID string, body []byte) (int, int64) {
	t.Helper()
	reader := &countingReader{r: bytes.NewReader(body)}
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", reader)
	req.SetPathValue("id", taskID)
	req.ContentLength = int64(len(body))
	req.Header.Set("Content-Type", "multipart/form-data; boundary="+multipartBoundary(t, body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	return rec.Code, reader.n
}

func multipartBoundary(t *testing.T, body []byte) string {
	t.Helper()
	line, _, ok := bytes.Cut(body[2:], []byte("\r\n"))
	if !ok {
		t.Fatal("multipart body has no boundary line")
	}
	return strings.TrimPrefix(string(line), "--")
}

func TestUploadWithoutCapableAgentRejectsBeforeBodyRead(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-precheck", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.UploadTempDir = t.TempDir()

	body := uploadBodyForTest(t, "file_list", 4<<20)
	status, read := serveUploadBody(t, srv, task.ID, body)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", status)
	}
	if read > 64<<10 {
		t.Fatalf("read %d bytes of the upload before rejecting; the gate must run before the file body", read)
	}
}

func TestUploadListFirstRejectsBeforeBodyRead(t *testing.T) {
	st := store.NewMemory()
	task := &model.Task{
		ID: "task-listfirst-precheck", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
		ListFirstCopy: true,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.UploadTempDir = t.TempDir()

	body := uploadBodyForTest(t, "file_list", 4<<20)
	status, read := serveUploadBody(t, srv, task.ID, body)
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", status)
	}
	if read > 64<<10 {
		t.Fatalf("read %d bytes before rejecting a list-first upload", read)
	}
}

type failingRegionConfigStore struct {
	store.Store
}

func (failingRegionConfigStore) ListRegionManifestDirs() (map[string]string, error) {
	return nil, errors.New("db is down")
}

// A region config read failure must fail the upload instead of being treated
// as "manifest_dir unset" (which would silently select a worker without the
// root support and send parts to worker_dir).
func TestUploadFailsClosedWhenRegionConfigErrors(t *testing.T) {
	backing := store.NewMemory()
	task := &model.Task{
		ID: "task-region-config-error", Owner: "alice", Status: model.TaskStatusImporting,
		ManifestMode: true, TaskType: model.TaskTypeSync, FilterType: model.FilterFileList,
	}
	if err := backing.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	addUploadSplitWorker(t, backing, "region-a")
	srv := NewServer(failingRegionConfigStore{Store: backing}, scheduler.New(backing), nil, nil, nil)
	srv.UploadTempDir = t.TempDir()

	body := uploadBodyForTest(t, "file_list", 1024)
	status, read := serveUploadBody(t, srv, task.ID, body)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", status)
	}
	if read > 64<<10 {
		t.Fatalf("read %d bytes before failing", read)
	}
}

// Remote manifest split selection must skip older Agents in a region that
// configures a manifest_dir instead of picking one and failing afterwards.
func TestPickSchedulableWorkerFilteredSkipsIneligibleAgent(t *testing.T) {
	st := store.NewMemory()
	for _, worker := range []*model.Worker{
		{ID: "old-agent", Region: "region-a", Status: model.WorkerStatusOnline, ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy"},
		{ID: "new-agent", Region: "region-a", Status: model.WorkerStatusOnline, ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy", AgentCapabilities: []string{agentcontract.ManifestDirCapability}},
	} {
		if err := st.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	accept := func(worker *model.Worker) bool {
		return workerHasCapability(worker, agentcontract.ManifestDirCapability)
	}
	picked, err := srv.pickSchedulableWorkerFiltered("region-a", true, nil, nil, accept)
	if err != nil {
		t.Fatal(err)
	}
	if picked.ID != "new-agent" {
		t.Fatalf("picked %s, want new-agent", picked.ID)
	}
}
