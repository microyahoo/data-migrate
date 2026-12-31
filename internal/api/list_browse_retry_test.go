package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// browseRetryWorker records every top-level listing call and lets a test answer
// differently for the unslashed and trailing-slash spellings, which is exactly
// how a bucket backend distinguishes an object from a same-named prefix.
type browseRetryWorker struct {
	unavailableWorkerOperations
	mu    sync.Mutex
	calls []listRequest
	reply func(fs, remote string) (rclonemodel.TopLevelListing, error)
}

func (w *browseRetryWorker) ListTopLevel(_ context.Context, fs, remote string) (rclonemodel.TopLevelListing, error) {
	w.mu.Lock()
	w.calls = append(w.calls, listRequest{FS: fs, Remote: remote})
	w.mu.Unlock()
	return w.reply(fs, remote)
}

func (w *browseRetryWorker) recorded() []listRequest {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]listRequest(nil), w.calls...)
}

func newBrowseRetryServer(t *testing.T, remote *model.Remote, reply func(fs, remote string) (rclonemodel.TopLevelListing, error)) (*Server, *browseRetryWorker) {
	t.Helper()
	st := store.NewMemory()
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-browse", ConnectionState: "connected",
		SchedulingState: "enabled", HealthState: "healthy", Region: "volcengine",
	}); err != nil {
		t.Fatal(err)
	}
	worker := &browseRetryWorker{reply: reply}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.workerOperationsFactory = func(*model.Worker) workerOperations { return worker }
	return srv, worker
}

func serveBrowse(t *testing.T, srv *Server, endpoint, fs, remote, region string) *httptest.ResponseRecorder {
	t.Helper()
	query := url.Values{"fs": {fs}, "remote": {remote}, "region": {region}}
	req := httptest.NewRequest(http.MethodGet, endpoint+"?"+query.Encode(), nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "tester"}))
	recorder := httptest.NewRecorder()
	switch endpoint {
	case "/api/fs/list-files":
		srv.handleFsListFiles(recorder, req)
	case "/api/fs/list-dirs":
		srv.handleFsListDirs(recorder, req)
	default:
		t.Fatalf("unsupported endpoint %q", endpoint)
	}
	return recorder
}

func TestBrowseS3CollisionRetriesWithTrailingSlash(t *testing.T) {
	s3 := &model.Remote{
		ID: "remote-store", Name: "store", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, worker := newBrowseRetryServer(t, s3, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		switch remote {
		case "test/usertmp/first":
			return rclonemodel.TopLevelListing{}, errors.New(`source "store:": is a file not a directory`)
		case "test/usertmp/first/":
			return rclonemodel.TopLevelListing{Files: []string{"xxx.txt"}}, nil
		}
		t.Fatalf("unexpected list call fs=%q remote=%q", fs, remote)
		return rclonemodel.TopLevelListing{}, nil
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-files", "store:", "test/usertmp/first", "volcengine")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s, want 200", recorder.Code, recorder.Body.String())
	}
	var body struct {
		Dirs  []string `json:"dirs"`
		Files []string `json:"files"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Dirs) != 0 || len(body.Files) != 1 || body.Files[0] != "xxx.txt" {
		t.Fatalf("listing = %#v, want one file xxx.txt", body)
	}
	calls := worker.recorded()
	if len(calls) != 2 {
		t.Fatalf("list calls = %#v, want 2 (original + trailing slash retry)", calls)
	}
	if calls[0].Remote != "test/usertmp/first" || calls[1].Remote != "test/usertmp/first/" {
		t.Fatalf("list calls = %#v, want unslashed then trailing-slash remote", calls)
	}
}

func TestBrowseS3CollisionRetriesForListDirs(t *testing.T) {
	s3 := &model.Remote{
		ID: "remote-store", Name: "store", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, worker := newBrowseRetryServer(t, s3, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		switch remote {
		case "test/usertmp/first":
			return rclonemodel.TopLevelListing{}, errors.New(`source "store:": is a file not a directory`)
		case "test/usertmp/first/":
			return rclonemodel.TopLevelListing{Directories: []string{"nested"}}, nil
		}
		t.Fatalf("unexpected list call fs=%q remote=%q", fs, remote)
		return rclonemodel.TopLevelListing{}, nil
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-dirs", "store:", "test/usertmp/first", "volcengine")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s, want 200", recorder.Code, recorder.Body.String())
	}
	var body struct {
		Dirs []string `json:"dirs"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Dirs) != 1 || body.Dirs[0] != "nested" {
		t.Fatalf("dirs = %#v, want [nested]", body.Dirs)
	}
	if calls := worker.recorded(); len(calls) != 2 || calls[1].Remote != "test/usertmp/first/" {
		t.Fatalf("list calls = %#v, want a trailing-slash retry", calls)
	}
}

func TestBrowseS3TrueFileKeepsNotADirectoryError(t *testing.T) {
	s3 := &model.Remote{
		ID: "remote-store", Name: "store", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, worker := newBrowseRetryServer(t, s3, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		switch remote {
		case "test/usertmp/0717_new.lst":
			return rclonemodel.TopLevelListing{}, errors.New(`source "store:": is a file not a directory`)
		case "test/usertmp/0717_new.lst/":
			// An object with no children: lsf returns nothing, which must not
			// turn the file path into an empty directory in the browser.
			return rclonemodel.TopLevelListing{}, nil
		}
		t.Fatalf("unexpected list call fs=%q remote=%q", fs, remote)
		return rclonemodel.TopLevelListing{}, nil
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-files", "store:", "test/usertmp/0717_new.lst", "volcengine")
	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, body = %s, want 502", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), "is a file not a directory") {
		t.Fatalf("body = %s, want the original not-a-directory error", recorder.Body.String())
	}
	if calls := worker.recorded(); len(calls) != 2 || calls[1].Remote != "test/usertmp/0717_new.lst/" {
		t.Fatalf("list calls = %#v, want one trailing-slash retry", calls)
	}
}

func TestBrowseLocalNotADirectoryDoesNotRetry(t *testing.T) {
	local := &model.Remote{
		ID: "remote-local", Name: "localbbox", Type: "local",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, worker := newBrowseRetryServer(t, local, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		return rclonemodel.TopLevelListing{}, errors.New(`source "localbbox:": is a file not a directory`)
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-files", "localbbox:", "/mnt/datasets/file.txt", "volcengine")
	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, body = %s, want 502", recorder.Code, recorder.Body.String())
	}
	calls := worker.recorded()
	if len(calls) != 1 {
		t.Fatalf("list calls = %#v, want 1 (no trailing-slash retry for a filesystem remote)", calls)
	}
}

func TestBrowseS3OtherListErrorsAreNotRetried(t *testing.T) {
	s3 := &model.Remote{
		ID: "remote-store", Name: "store", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, worker := newBrowseRetryServer(t, s3, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		return rclonemodel.TopLevelListing{}, errors.New("list failed: connection reset")
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-files", "store:", "bucket/prefix", "volcengine")
	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, body = %s, want 502", recorder.Code, recorder.Body.String())
	}
	if calls := worker.recorded(); len(calls) != 1 {
		t.Fatalf("list calls = %#v, want 1 (only not-a-directory is retried)", calls)
	}
}

// A failing slash retry must not replace the original "is a file not a
// directory" answer with an unrelated error from the retry.
func TestBrowseS3RetryUnrelatedErrorKeepsOriginalError(t *testing.T) {
	s3 := &model.Remote{
		ID: "remote-store", Name: "store", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, worker := newBrowseRetryServer(t, s3, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		switch remote {
		case "bucket/dir":
			return rclonemodel.TopLevelListing{}, errors.New(`source "store:": is a file not a directory`)
		case "bucket/dir/":
			return rclonemodel.TopLevelListing{}, errors.New("list failed: connection reset")
		}
		t.Fatalf("unexpected list call fs=%q remote=%q", fs, remote)
		return rclonemodel.TopLevelListing{}, nil
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-files", "store:", "bucket/dir", "volcengine")
	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, body = %s, want 502", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), "is a file not a directory") {
		t.Fatalf("body = %s, want the original not-a-directory error", recorder.Body.String())
	}
	if calls := worker.recorded(); len(calls) != 2 || calls[1].Remote != "bucket/dir/" {
		t.Fatalf("list calls = %#v, want one trailing-slash retry", calls)
	}
}

func TestBrowseS3TruncatedRetryIsKept(t *testing.T) {
	s3 := &model.Remote{
		ID: "remote-store", Name: "store", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, _ := newBrowseRetryServer(t, s3, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		if remote == "bucket/dir" {
			return rclonemodel.TopLevelListing{}, errors.New(`source "store:": is a file not a directory`)
		}
		return rclonemodel.TopLevelListing{Truncated: true, Files: []string{"first.txt"}}, nil
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-files", "store:", "bucket/dir", "volcengine")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s, want 200", recorder.Code, recorder.Body.String())
	}
	var body struct {
		Files     []string `json:"files"`
		Truncated bool     `json:"truncated"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.Truncated || len(body.Files) != 1 || body.Files[0] != "first.txt" {
		t.Fatalf("listing = %#v, want the truncated retry sample", body)
	}
}

// Some bucket backends answer an unslashed collision path with a normal
// listing containing only the same-named object (operations/fsinfo succeeds
// even though lsf prints the object). The browser must retry with the slash
// and show the directory's children instead of one object row.
func TestBrowseS3AmbiguousSingleEntryRetriesWithTrailingSlash(t *testing.T) {
	s3 := &model.Remote{
		ID: "remote-store", Name: "store", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, worker := newBrowseRetryServer(t, s3, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		switch remote {
		case "test/usertmp":
			return rclonemodel.TopLevelListing{Files: []string{"usertmp"}}, nil
		case "test/usertmp/":
			return rclonemodel.TopLevelListing{
				Directories: []string{"first"},
				Files:       []string{"0717_new.lst"},
			}, nil
		}
		t.Fatalf("unexpected list call fs=%q remote=%q", fs, remote)
		return rclonemodel.TopLevelListing{}, nil
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-files", "store:", "test/usertmp", "volcengine")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s, want 200", recorder.Code, recorder.Body.String())
	}
	var body struct {
		Dirs  []string `json:"dirs"`
		Files []string `json:"files"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Dirs) != 1 || body.Dirs[0] != "first" || len(body.Files) != 1 || body.Files[0] != "0717_new.lst" {
		t.Fatalf("listing = %#v, want the directory children from the retry", body)
	}
	if calls := worker.recorded(); len(calls) != 2 || calls[1].Remote != "test/usertmp/" {
		t.Fatalf("list calls = %#v, want a trailing-slash retry", calls)
	}
}

// A genuine bucket object whose name equals the listed leaf keeps its original
// single-entry listing when the trailing-slash retry finds no children.
func TestBrowseS3AmbiguousTrueFileKeepsOriginalListing(t *testing.T) {
	s3 := &model.Remote{
		ID: "remote-store", Name: "store", Type: "s3",
		Params: map[string]string{dmRegionParamKey: "volcengine"},
	}
	srv, worker := newBrowseRetryServer(t, s3, func(fs, remote string) (rclonemodel.TopLevelListing, error) {
		switch remote {
		case "test/usertmp/0717_new.lst":
			return rclonemodel.TopLevelListing{Files: []string{"0717_new.lst"}}, nil
		case "test/usertmp/0717_new.lst/":
			return rclonemodel.TopLevelListing{}, nil
		}
		t.Fatalf("unexpected list call fs=%q remote=%q", fs, remote)
		return rclonemodel.TopLevelListing{}, nil
	})

	recorder := serveBrowse(t, srv, "/api/fs/list-files", "store:", "test/usertmp/0717_new.lst", "volcengine")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s, want 200", recorder.Code, recorder.Body.String())
	}
	var body struct {
		Files []string `json:"files"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Files) != 1 || body.Files[0] != "0717_new.lst" {
		t.Fatalf("files = %#v, want the original single-entry listing", body.Files)
	}
	if calls := worker.recorded(); len(calls) != 2 || calls[1].Remote != "test/usertmp/0717_new.lst/" {
		t.Fatalf("list calls = %#v, want one trailing-slash retry", calls)
	}
}
