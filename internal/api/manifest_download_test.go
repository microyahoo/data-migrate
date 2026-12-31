package api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/manifeststore"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type fakeManifestStore struct {
	mu           sync.Mutex
	data         map[string][]byte
	options      map[string]manifeststore.UploadOptions
	deleted      []string
	failUploads  int
	uploadCalls  int
	blockUploads bool
	// uploadGate, when set, makes Upload block until the channel is closed.
	// Unlike blockUploads it does not watch the upload context: the goroutine
	// runs its terminal write afterwards instead of the ctx-abort path, which
	// is what lets a fence test observe a late write.
	uploadGate chan struct{}
}

func newFakeManifestStore() *fakeManifestStore {
	return &fakeManifestStore{
		data:    make(map[string][]byte),
		options: make(map[string]manifeststore.UploadOptions),
	}
}

func (f *fakeManifestStore) Upload(ctx context.Context, key string, r io.ReaderAt, size int64, opts manifeststore.UploadOptions) error {
	f.mu.Lock()
	f.uploadCalls++
	if gate := f.uploadGate; gate != nil {
		f.mu.Unlock()
		<-gate
		f.mu.Lock()
	} else if f.blockUploads {
		f.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	defer f.mu.Unlock()
	if f.failUploads > 0 {
		f.failUploads--
		return errors.New("s3 unavailable")
	}
	buf := make([]byte, size)
	if size > 0 {
		if _, err := r.ReadAt(buf, 0); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
	}
	f.data[key] = buf
	f.options[key] = opts
	return nil
}

func (f *fakeManifestStore) Delete(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, key)
	delete(f.data, key)
	return nil
}

func newManifestDownloadTestServer(t *testing.T) (*Server, *store.Memory, *fakeManifestStore) {
	t.Helper()
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	fake := newFakeManifestStore()
	srv.ManifestStore = fake
	srv.ManifestKeyPrefix = "dataflux/manifests"
	srv.ManifestPublicBaseURL = "https://cdn.example.com/manifests"
	srv.ManifestACL = "public-read"
	srv.manifestUploadBackoff = []time.Duration{0, 0}
	return srv, st, fake
}

func waitDownloadStatus(t *testing.T, st *store.Memory, taskID string, want model.ManifestDownloadStatus) *model.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		task, ok := st.GetTask(taskID)
		if ok && task.ManifestDownloadStatus == want {
			return task
		}
		if time.Now().After(deadline) {
			if !ok {
				t.Fatalf("task %s disappeared", taskID)
			}
			t.Fatalf("task %s download status = %q, want %q", taskID, task.ManifestDownloadStatus, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitTempRemoved(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("temp file %s still exists", path)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestStartManifestUploadTransitionsToReady(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	if err := st.CreateTask(&model.Task{
		ID: "task-up", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt", ManifestSource: "",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: "/tmp/paths.txt",
	}); err != nil {
		t.Fatal(err)
	}
	task, _ := st.GetTask("task-up")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), "/tmp/paths.txt", nil)

	got := waitDownloadStatus(t, st, "task-up", model.ManifestDownloadReady)
	if got.ManifestObjectKey == "" {
		t.Fatal("object key is empty after ready")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.data) != 1 {
		t.Fatalf("objects = %d, want 1", len(fake.data))
	}
	if fake.options[got.ManifestObjectKey].ACL != "public-read" {
		t.Fatalf("ACL = %q", fake.options[got.ManifestObjectKey].ACL)
	}
}

func TestStopManifestUploadsSkipsNewerAttempt(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	now := time.Now()
	startedAt := now.Add(-time.Minute)
	if err := st.CreateTask(&model.Task{
		ID: "task-stale", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus:    model.ManifestDownloadUploading,
		ManifestObjectKey:         "dataflux/manifests/new-paths.txt",
		ManifestUploadTempPath:    "/tmp/new-paths.txt",
		ManifestDownloadUpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	close(closed)
	srv.manifestUploads.Store("task-stale", manifestUploadEntry{
		cancel:    func() {},
		done:      closed,
		objectKey: "dataflux/manifests/old-paths.txt",
		tempPath:  "/tmp/old-paths.txt",
		startedAt: startedAt,
	})

	if n := srv.StopManifestUploads(context.Background(), "lease lost"); n != 1 {
		t.Fatalf("stopped = %d, want 1", n)
	}
	got, ok := st.GetTask("task-stale")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadUploading {
		t.Fatalf("status = %q, want uploading", got.ManifestDownloadStatus)
	}
	if got.ManifestObjectKey != "dataflux/manifests/new-paths.txt" {
		t.Fatalf("object key = %q", got.ManifestObjectKey)
	}
	if !got.ManifestDownloadUpdatedAt.Equal(now) {
		t.Fatalf("updated_at = %v, want %v", got.ManifestDownloadUpdatedAt, now)
	}
}

func TestStopManifestUploadsFailsOlderAttempt(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	now := time.Now()
	startedAt := now.Add(-time.Minute)
	if err := st.CreateTask(&model.Task{
		ID: "task-old", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus:    model.ManifestDownloadUploading,
		ManifestObjectKey:         "dataflux/manifests/old-paths.txt",
		ManifestUploadTempPath:    "/tmp/old-paths.txt",
		ManifestDownloadUpdatedAt: startedAt.Add(-time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	close(closed)
	srv.manifestUploads.Store("task-old", manifestUploadEntry{
		cancel:      func() {},
		done:        closed,
		objectKey:   "dataflux/manifests/old-paths.txt",
		previousKey: "dataflux/manifests/old-paths.txt",
		tempPath:    "/tmp/old-paths.txt",
		startedAt:   startedAt,
	})

	if n := srv.StopManifestUploads(context.Background(), "lease lost"); n != 1 {
		t.Fatalf("stopped = %d, want 1", n)
	}
	got, ok := st.GetTask("task-old")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadFailed {
		t.Fatalf("status = %q, want failed", got.ManifestDownloadStatus)
	}
	if got.ManifestDownloadError != "lease lost" {
		t.Fatalf("error = %q", got.ManifestDownloadError)
	}
	if got.ManifestObjectKey != "dataflux/manifests/old-paths.txt" {
		t.Fatalf("object key = %q", got.ManifestObjectKey)
	}
}

// A re-upload interrupted before it wrote anything must leave the task pointing
// at the archive it already has. Writing the attempt's own key would point the
// task at an object that was never created and orphan the old one. The temp
// copy is dropped: a failed archive is retried by uploading the manifest again.
func TestStopManifestUploadsKeepsPreviousObjectKey(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	startedAt := time.Now().Add(-time.Minute)
	const oldKey = "dataflux/manifests/old-paths.txt"
	tempPath := filepath.Join(t.TempDir(), "new-paths.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-reupload-stop", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus:    model.ManifestDownloadUploading,
		ManifestObjectKey:         oldKey,
		ManifestUploadTempPath:    tempPath,
		ManifestDownloadUpdatedAt: startedAt,
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.blockUploads = true
	fake.mu.Unlock()
	task, _ := st.GetTask("task-reupload-stop")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)
	waitFor(t, func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.uploadCalls > 0
	})

	if n := srv.StopManifestUploads(context.Background(), "lease lost"); n != 1 {
		t.Fatalf("stopped = %d, want 1", n)
	}
	got, ok := st.GetTask("task-reupload-stop")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadFailed {
		t.Fatalf("status = %q, want failed", got.ManifestDownloadStatus)
	}
	if got.ManifestObjectKey != oldKey {
		t.Fatalf("object key = %q, want the previous key %q", got.ManifestObjectKey, oldKey)
	}
	if got.ManifestUploadTempPath != "" {
		t.Fatalf("temp path = %q, want cleared", got.ManifestUploadTempPath)
	}
	waitTempRemoved(t, tempPath)
}

func TestStartManifestUploadFailureRemovesTempAndClearsPath(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	const oldKey = "dataflux/manifests/old-paths.txt"
	tempPath := filepath.Join(t.TempDir(), "exhaust.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-exhaust", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestObjectKey:      oldKey,
		ManifestUploadTempPath: tempPath,
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.failUploads = 3
	fake.mu.Unlock()
	task, _ := st.GetTask("task-exhaust")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)

	got := waitDownloadStatus(t, st, "task-exhaust", model.ManifestDownloadFailed)
	if got.ManifestObjectKey != oldKey {
		t.Fatalf("object key = %q, want %q", got.ManifestObjectKey, oldKey)
	}
	if got.ManifestUploadTempPath != "" {
		t.Fatalf("temp path = %q, want cleared", got.ManifestUploadTempPath)
	}
	if got.ManifestDownloadError != "清单文件上传失败，请重新上传清单" {
		t.Fatalf("error = %q", got.ManifestDownloadError)
	}
	waitTempRemoved(t, tempPath)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.uploadCalls != 3 {
		t.Fatalf("upload calls = %d, want 3", fake.uploadCalls)
	}
	if len(fake.data) != 0 {
		t.Fatalf("objects = %d, want 0", len(fake.data))
	}
}

// manifestWriteFaultStore fails the manifest download column writes so the
// upload goroutine's error paths stay reachable without a real database
// outage. Embedding keeps every other method on the in-memory store.
type manifestWriteFaultStore struct {
	*store.Memory
	mu         sync.Mutex
	failSet    bool
	failFenced bool
	// deleteShardsEntered/gate let a test park the import after it has planned
	// but before it writes shards, so the temp copy's lifetime is observable.
	deleteShardsEntered chan struct{}
	deleteShardsGate    chan struct{}
}

func (s *manifestWriteFaultStore) setFaults(set, fenced bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failSet, s.failFenced = set, fenced
}

func (s *manifestWriteFaultStore) DeleteShardsByTask(id string) error {
	s.mu.Lock()
	entered, gate := s.deleteShardsEntered, s.deleteShardsGate
	s.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if gate != nil {
		<-gate
	}
	return s.Memory.DeleteShardsByTask(id)
}

func (s *manifestWriteFaultStore) SetTaskManifestDownload(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedAt *time.Time) error {
	s.mu.Lock()
	fail := s.failSet
	s.mu.Unlock()
	if fail {
		return errors.New("database unavailable")
	}
	return s.Memory.SetTaskManifestDownload(id, status, objectKey, tempPath, errText, updatedAt)
}

func (s *manifestWriteFaultStore) SetTaskManifestDownloadIfCurrent(id string, status model.ManifestDownloadStatus, objectKey, tempPath, errText string, updatedBefore, updatedAt time.Time) (bool, error) {
	s.mu.Lock()
	fail := s.failFenced
	s.mu.Unlock()
	if fail {
		return false, errors.New("database unavailable")
	}
	return s.Memory.SetTaskManifestDownloadIfCurrent(id, status, objectKey, tempPath, errText, updatedBefore, updatedAt)
}

func newManifestWriteFaultServer(t *testing.T) (*Server, *manifestWriteFaultStore, *fakeManifestStore) {
	t.Helper()
	st := &manifestWriteFaultStore{Memory: store.NewMemory()}
	srv := NewServer(st, scheduler.New(st.Memory), nil, nil, nil)
	fake := newFakeManifestStore()
	srv.ManifestStore = fake
	srv.ManifestKeyPrefix = "dataflux/manifests"
	srv.ManifestPublicBaseURL = "https://cdn.example.com/manifests"
	srv.ManifestACL = "public-read"
	srv.manifestUploadBackoff = []time.Duration{0, 0}
	return srv, st, fake
}

// A failed terminal write leaves the task "uploading" with no in-process owner,
// so nothing else will ever clear the local copy. Dropping it here is the only
// cleanup that happens until the next primary takeover.
func TestStartManifestUploadDropsTempWhenFailureWriteFails(t *testing.T) {
	srv, st, fake := newManifestWriteFaultServer(t)
	tempPath := filepath.Join(t.TempDir(), "fenced-fail.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-write-fail", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: tempPath,
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.failUploads = 3
	fake.mu.Unlock()
	st.setFaults(false, true)

	task, _ := st.GetTask("task-write-fail")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)

	waitFor(t, func() bool {
		_, ok := srv.manifestUploads.Load("task-write-fail")
		return !ok
	})
	waitTempRemoved(t, tempPath)
	got, ok := st.GetTask("task-write-fail")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadUploading {
		t.Fatalf("status = %q, want uploading (the write never landed)", got.ManifestDownloadStatus)
	}
}

// Same for the ready write: the object this attempt uploaded is referenced by
// nothing once the write fails, and the local copy has no other reader.
func TestStartManifestUploadDropsObjectWhenReadyWriteFails(t *testing.T) {
	srv, st, fake := newManifestWriteFaultServer(t)
	tempPath := filepath.Join(t.TempDir(), "fenced-ready.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-ready-fail", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: tempPath,
	}); err != nil {
		t.Fatal(err)
	}
	st.setFaults(false, true)

	task, _ := st.GetTask("task-ready-fail")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)

	waitFor(t, func() bool {
		_, ok := srv.manifestUploads.Load("task-ready-fail")
		return !ok
	})
	waitTempRemoved(t, tempPath)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.data) != 0 {
		t.Fatalf("objects = %d, want 0 (the unwritten key must not survive)", len(fake.data))
	}
	if fake.uploadCalls != 1 {
		t.Fatalf("upload calls = %d, want 1", fake.uploadCalls)
	}
}

// A deadline is owned by this goroutine, but its fenced write can fail (a
// transient database error). Nothing else will ever clear the copy then, so the
// goroutine must drop it instead of leaving an orphan on this Pod.
func TestStartManifestUploadRemovesTempWhenDeadlineWriteFails(t *testing.T) {
	srv, st, fake := newManifestWriteFaultServer(t)
	srv.manifestUploadBudget = 50 * time.Millisecond
	tempPath := filepath.Join(t.TempDir(), "deadline-write-fail.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-deadline-fail", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: tempPath,
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.blockUploads = true
	fake.mu.Unlock()
	st.setFaults(false, true)

	task, _ := st.GetTask("task-deadline-fail")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)

	waitFor(t, func() bool {
		_, ok := srv.manifestUploads.Load("task-deadline-fail")
		return !ok
	})
	waitTempRemoved(t, tempPath)
}

// StopManifestUploads waits for the goroutine before writing the failure. If
// that write fails, no attempt is left to own the copy, so it must still go.
func TestStopManifestUploadsRemovesTempWhenFailureWriteFails(t *testing.T) {
	srv, st, _ := newManifestWriteFaultServer(t)
	tempPath := filepath.Join(t.TempDir(), "stop-write-fail.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-stop-fail", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: tempPath,
	}); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	close(closed)
	srv.manifestUploads.Store("task-stop-fail", manifestUploadEntry{
		cancel:    func() {},
		done:      closed,
		objectKey: "dataflux/manifests/stop",
		tempPath:  tempPath,
		startedAt: time.Now().Add(-time.Minute),
	})
	st.setFaults(false, true)

	if n := srv.StopManifestUploads(context.Background(), "shutdown"); n != 1 {
		t.Fatalf("stopped = %d, want 1", n)
	}
	waitTempRemoved(t, tempPath)
}

// The backoff schedule only separates attempts. Sleeping after the last one
// delays the terminal write for no benefit and leaves "uploading" visible.
func TestStartManifestUploadDoesNotSleepAfterLastAttempt(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	srv.manifestUploadBackoff = []time.Duration{0, 0, time.Hour}
	if err := st.CreateTask(&model.Task{
		ID: "task-tail", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: "/tmp/tail.txt",
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.failUploads = 3
	fake.mu.Unlock()
	task, _ := st.GetTask("task-tail")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), "/tmp/tail.txt", nil)

	got := waitDownloadStatus(t, st, "task-tail", model.ManifestDownloadFailed)
	if got.ManifestDownloadError == "" {
		t.Fatal("failed state carries no error")
	}
}

// A deadline is the one abort this goroutine owns: nobody else writes the
// task's state, so leaving it in "uploading" strands the UI on a spinner with
// no retry path until the next primary takeover.
func TestStartManifestUploadRecordsFailureOnDeadline(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	srv.manifestUploadBudget = 50 * time.Millisecond
	const oldKey = "dataflux/manifests/old-paths.txt"
	tempPath := filepath.Join(t.TempDir(), "deadline.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-deadline", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestObjectKey:      oldKey,
		ManifestUploadTempPath: tempPath,
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.blockUploads = true
	fake.mu.Unlock()
	task, _ := st.GetTask("task-deadline")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)

	got := waitDownloadStatus(t, st, "task-deadline", model.ManifestDownloadFailed)
	if got.ManifestDownloadError == "" {
		t.Fatal("deadline failure carries no user-facing error")
	}
	if got.ManifestObjectKey != oldKey {
		t.Fatalf("object key = %q, want the old key %q", got.ManifestObjectKey, oldKey)
	}
	if got.ManifestUploadTempPath != "" {
		t.Fatalf("temp path = %q, want cleared", got.ManifestUploadTempPath)
	}
	waitTempRemoved(t, tempPath)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.data) != 0 {
		t.Fatalf("objects = %d, want 0", len(fake.data))
	}
}

// startManifestUpload must report whether it really installed an attempt. A
// caller that ignores the result marks the copy as archive-owned, and the
// import's deferred cleanup then leaves the temp behind instead of removing
// it. These are the two ways it can decline without starting anything.
func TestStartManifestUploadReportsWhetherItTookOwnership(t *testing.T) {
	t.Run("object key generation fails", func(t *testing.T) {
		srv, st, _ := newManifestDownloadTestServer(t)
		// An empty prefix makes NewObjectKey fail before any attempt exists.
		srv.ManifestKeyPrefix = ""
		tempPath := filepath.Join(t.TempDir(), "nokey.txt")
		if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateTask(&model.Task{
			ID: "task-nokey", Name: "upload", Status: model.TaskStatusImporting,
			ManifestMode: true, ManifestFileName: "paths.txt",
			ManifestDownloadStatus: model.ManifestDownloadUploading,
			ManifestUploadTempPath: tempPath,
		}); err != nil {
			t.Fatal(err)
		}
		task, _ := st.GetTask("task-nokey")
		payload := []byte("a.txt\n")
		if started := srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil); started {
			t.Fatal("reported started, want false: no attempt was installed")
		}
		if _, err := os.Stat(tempPath); err != nil {
			t.Fatalf("temp removed by a failed start, want it left for the import: %v", err)
		}
	})

	t.Run("a previous attempt is still registered", func(t *testing.T) {
		srv, st, _ := newManifestDownloadTestServer(t)
		oldTemp := filepath.Join(t.TempDir(), "stuck.txt")
		tempPath := filepath.Join(t.TempDir(), "fresh.txt")
		for _, p := range []string{oldTemp, tempPath} {
			if err := os.WriteFile(p, []byte("a.txt\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.CreateTask(&model.Task{
			ID: "task-stuck", Name: "upload", Status: model.TaskStatusImporting,
			ManifestMode: true, ManifestFileName: "paths.txt",
			ManifestDownloadStatus: model.ManifestDownloadUploading,
			ManifestUploadTempPath: tempPath,
		}); err != nil {
			t.Fatal(err)
		}
		// cancelAndWaitManifestUpload timed out, so the entry is still here.
		srv.manifestUploads.Store("task-stuck", manifestUploadEntry{
			cancel:    func() {},
			done:      make(chan struct{}),
			objectKey: "dataflux/manifests/stuck",
			tempPath:  oldTemp,
		})
		task, _ := st.GetTask("task-stuck")
		payload := []byte("a.txt\n")
		if started := srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil); started {
			t.Fatal("reported started, want false: the registry entry was not installed")
		}
		if _, err := os.Stat(tempPath); err != nil {
			t.Fatalf("temp removed although no attempt owns it, want it left for the import: %v", err)
		}
		// The stuck attempt's own copy is still dropped: nothing will read it.
		waitTempRemoved(t, oldTemp)
	})
}

func TestCancelAndWaitManifestUploadReportsStaleTemp(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	// The cancelled attempt leaves its file for the caller to remove, so a real
	// path proves who owns the cleanup.
	tempPath := filepath.Join(t.TempDir(), "cancel.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-cancel", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: tempPath,
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.blockUploads = true
	fake.mu.Unlock()
	task, _ := st.GetTask("task-cancel")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)

	deadline := time.Now().Add(5 * time.Second)
	for {
		fake.mu.Lock()
		calls := fake.uploadCalls
		fake.mu.Unlock()
		if calls > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("upload was never invoked")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// The cancelled attempt reports the copy it was reading so the caller can
	// drop it; the goroutine itself never removes it on cancellation.
	stalePath, cancelled := srv.cancelAndWaitManifestUpload("task-cancel")
	if !cancelled || stalePath != tempPath {
		t.Fatalf("cancelled = %v, temp = %q, want true and %q", cancelled, stalePath, tempPath)
	}
	if _, err := os.Stat(tempPath); err != nil {
		t.Fatalf("temp %s removed by the goroutine, want the caller to own it: %v", tempPath, err)
	}
	srv.discardManifestUploadTemp("task-cancel", stalePath)
	waitTempRemoved(t, tempPath)
	got, ok := st.GetTask("task-cancel")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus == model.ManifestDownloadReady {
		t.Fatal("cancelled upload must not become ready")
	}
	if got.ManifestUploadTempPath != "" {
		t.Fatalf("temp path = %q, want cleared with the file", got.ManifestUploadTempPath)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.data) != 0 {
		t.Fatalf("objects = %d, want 0", len(fake.data))
	}
	if len(fake.deleted) != 1 {
		t.Fatalf("deleted = %v, want one object", fake.deleted)
	}
	if _, ok := srv.manifestUploads.Load("task-cancel"); ok {
		t.Fatal("registry entry still present after cancel")
	}
}

func TestStopManifestUploadsRemovesTempAndClearsPath(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	tempPath := filepath.Join(t.TempDir(), "stop.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(&model.Task{
		ID: "task-stop", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: tempPath,
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.blockUploads = true
	fake.mu.Unlock()
	task, _ := st.GetTask("task-stop")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)

	deadline := time.Now().Add(5 * time.Second)
	for {
		fake.mu.Lock()
		calls := fake.uploadCalls
		fake.mu.Unlock()
		if calls > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("upload was never invoked")
		}
		time.Sleep(5 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const reason = "清单文件上传因服务关闭而中断，请重新上传清单"
	if n := srv.StopManifestUploads(ctx, reason); n != 1 {
		t.Fatalf("stopped = %d, want 1", n)
	}
	got, ok := st.GetTask("task-stop")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadFailed {
		t.Fatalf("status = %q, want failed", got.ManifestDownloadStatus)
	}
	if got.ManifestUploadTempPath != "" {
		t.Fatalf("temp path = %q, want cleared", got.ManifestUploadTempPath)
	}
	if got.ManifestDownloadError != reason {
		t.Fatalf("error = %q, want %q", got.ManifestDownloadError, reason)
	}
	waitTempRemoved(t, tempPath)
}

func TestRecoverInterruptedManifestDownloadsClearsTempPath(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	if err := st.CreateTask(&model.Task{
		ID: "task-recover", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: "/tmp/recover.txt",
	}); err != nil {
		t.Fatal(err)
	}
	if n := srv.RecoverInterruptedManifestDownloads(); n != 1 {
		t.Fatalf("recovered = %d, want 1", n)
	}
	got, _ := st.GetTask("task-recover")
	if got.ManifestDownloadStatus != model.ManifestDownloadFailed {
		t.Fatalf("status = %q, want failed", got.ManifestDownloadStatus)
	}
	if got.ManifestUploadTempPath != "" {
		t.Fatalf("temp path = %q, want cleared", got.ManifestUploadTempPath)
	}
	if got.ManifestDownloadError != "清单文件上传被中断，请重新上传清单" {
		t.Fatalf("error = %q", got.ManifestDownloadError)
	}
}

func TestStartManifestUploadDoesNotDuplicateInFlightEntry(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	if err := st.CreateTask(&model.Task{
		ID: "task-dup", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: "/tmp/dup.txt",
	}); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	close(closed)
	srv.manifestUploads.Store("task-dup", manifestUploadEntry{
		cancel:    func() {},
		done:      closed,
		objectKey: "dataflux/manifests/dummy.txt",
	})

	tempPath := filepath.Join(t.TempDir(), "dup.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	task, _ := st.GetTask("task-dup")
	payload := []byte("a.txt\n")
	var closedReader atomic.Bool
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, func() { closedReader.Store(true) })

	got, ok := st.GetTask("task-dup")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadFailed {
		t.Fatalf("status = %q, want failed", got.ManifestDownloadStatus)
	}
	if got.ManifestUploadTempPath != "" {
		t.Fatalf("temp path = %q, want cleared (this attempt never owned it)", got.ManifestUploadTempPath)
	}
	if !closedReader.Load() {
		t.Fatal("closeReader was not called")
	}
	if _, ok := srv.manifestUploads.Load("task-dup"); !ok {
		t.Fatal("existing registry entry must be preserved")
	}
	// This attempt installed nothing, so it does not own the copy: the import
	// that will consume it reads the copy it already holds and removes it when
	// it exits.
	if _, err := os.Stat(tempPath); err != nil {
		t.Fatalf("temp removed by a start that installed nothing: %v", err)
	}
	srv.cleanupManifestTemp(context.Background(), "task-dup", tempPath, false, "import finished")
	waitTempRemoved(t, tempPath)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.uploadCalls != 0 {
		t.Fatalf("upload calls = %d, want 0", fake.uploadCalls)
	}
}

// uploadGate parks one startManifestUpload call inside Upload. Unlike
// blockUploads it leaves the context alone, so releasing it lets the upload
// succeed and the goroutine run its terminal write.
type uploadGate struct {
	srv  *Server
	gate chan struct{}
	once sync.Once
}

// startGatedManifestUpload starts an upload for taskID and returns once it is
// blocked inside Upload.
func startGatedManifestUpload(t *testing.T, srv *Server, st *store.Memory, fake *fakeManifestStore, taskID, tempPath string) *uploadGate {
	t.Helper()
	g := &uploadGate{srv: srv, gate: make(chan struct{})}
	fake.mu.Lock()
	fake.uploadGate = g.gate
	fake.mu.Unlock()
	task, ok := st.GetTask(taskID)
	if !ok {
		t.Fatalf("task %s missing", taskID)
	}
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), tempPath, nil)

	waitFor(t, func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.uploadCalls > 0
	})
	return g
}

// entry returns the registered upload entry, i.e. the attempt under test.
func (g *uploadGate) entry(t *testing.T, taskID string) manifestUploadEntry {
	t.Helper()
	value, ok := g.srv.manifestUploads.Load(taskID)
	if !ok {
		t.Fatalf("manifest upload for %s is not registered", taskID)
	}
	entry, ok := value.(manifestUploadEntry)
	if !ok {
		t.Fatalf("manifest upload entry for %s has type %T", taskID, value)
	}
	return entry
}

// release unblocks Upload and waits for the goroutine to finish, so every
// write it makes has landed when release returns.
func (g *uploadGate) release(t *testing.T, taskID string) {
	t.Helper()
	g.once.Do(func() { close(g.gate) })
	waitFor(t, func() bool {
		_, ok := g.srv.manifestUploads.Load(taskID)
		return !ok
	})
}

// fakeDeleted reports whether the fake object store was asked to delete key.
func fakeDeleted(f *fakeManifestStore, key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fakeDeletedLocked(f, key)
}

func fakeDeletedLocked(f *fakeManifestStore, key string) bool {
	for _, deleted := range f.deleted {
		if deleted == key {
			return true
		}
	}
	return false
}

func TestManifestUploadReadyFencedByClear(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	if err := st.CreateTask(&model.Task{
		ID: "task-fence-clear", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: "/tmp/fence-clear.txt",
	}); err != nil {
		t.Fatal(err)
	}
	upload := startGatedManifestUpload(t, srv, st, fake, "task-fence-clear", "/tmp/fence-clear.txt")
	entry := upload.entry(t, "task-fence-clear")

	// The task switches to a remote manifest while the upload is in flight.
	srv.clearManifestDownload("task-fence-clear", "")

	upload.release(t, "task-fence-clear")

	fake.mu.Lock()
	remaining := len(fake.data)
	fake.mu.Unlock()
	if !fakeDeleted(fake, entry.objectKey) {
		t.Fatalf("stale upload's object %s was not deleted", entry.objectKey)
	}
	if remaining != 0 {
		t.Fatalf("objects left = %d, want 0", remaining)
	}

	got, ok := st.GetTask("task-fence-clear")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadNone {
		t.Fatalf("status = %q, want none", got.ManifestDownloadStatus)
	}
	if got.ManifestObjectKey != "" {
		t.Fatalf("object key = %q, want empty", got.ManifestObjectKey)
	}
}

func TestManifestUploadReadyFencedByNewerAttempt(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	if err := st.CreateTask(&model.Task{
		ID: "task-fence-newer", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: "/tmp/fence-newer.txt",
	}); err != nil {
		t.Fatal(err)
	}
	upload := startGatedManifestUpload(t, srv, st, fake, "task-fence-newer", "/tmp/fence-newer.txt")
	entry := upload.entry(t, "task-fence-newer")

	// A newer attempt takes over while the old one is blocked.
	const newerKey = "dataflux/manifests/newer-paths.txt"
	newerAt := entry.startedAt.Add(time.Second)
	if err := st.SetTaskManifestDownload("task-fence-newer", model.ManifestDownloadUploading,
		newerKey, "/tmp/newer-paths.txt", "", &newerAt); err != nil {
		t.Fatal(err)
	}

	upload.release(t, "task-fence-newer")

	if !fakeDeleted(fake, entry.objectKey) {
		t.Fatalf("stale upload's object %s was not deleted", entry.objectKey)
	}
	fake.mu.Lock()
	_, newKeyStored := fake.data[newerKey]
	_, oldKeyStored := fake.data[entry.objectKey]
	fake.mu.Unlock()
	if newKeyStored || oldKeyStored {
		t.Fatalf("fenced upload must not leave an object (new=%v old=%v)", newKeyStored, oldKeyStored)
	}

	got, ok := st.GetTask("task-fence-newer")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadUploading {
		t.Fatalf("status = %q, want uploading", got.ManifestDownloadStatus)
	}
	if got.ManifestObjectKey != newerKey {
		t.Fatalf("object key = %q, want %q", got.ManifestObjectKey, newerKey)
	}
	if !got.ManifestDownloadUpdatedAt.Equal(newerAt) {
		t.Fatalf("updated_at = %v, want %v", got.ManifestDownloadUpdatedAt, newerAt)
	}
}

func TestManifestUploadFailedFencedByNewerAttempt(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	if err := st.CreateTask(&model.Task{
		ID: "task-fence-failed", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestUploadTempPath: "/tmp/fence-failed.txt",
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.uploadGate = make(chan struct{})
	fake.failUploads = 3 // exhaust every retry once the gate opens
	fake.mu.Unlock()
	task, _ := st.GetTask("task-fence-failed")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), "/tmp/fence-failed.txt", nil)
	waitFor(t, func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.uploadCalls > 0
	})

	// A newer attempt takes over before the old one records its failure.
	const newerKey = "dataflux/manifests/newer-failed-paths.txt"
	newerAt := time.Now()
	if err := st.SetTaskManifestDownload("task-fence-failed", model.ManifestDownloadUploading,
		newerKey, "/tmp/newer-failed-paths.txt", "", &newerAt); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	gate := fake.uploadGate
	fake.mu.Unlock()
	close(gate)
	waitFor(t, func() bool {
		_, ok := srv.manifestUploads.Load("task-fence-failed")
		return !ok
	})

	got, ok := st.GetTask("task-fence-failed")
	if !ok {
		t.Fatal("task disappeared")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadUploading {
		t.Fatalf("status = %q, want uploading (stale failure must not apply)", got.ManifestDownloadStatus)
	}
	if got.ManifestObjectKey != newerKey {
		t.Fatalf("object key = %q, want %q", got.ManifestObjectKey, newerKey)
	}
	if got.ManifestUploadTempPath != "/tmp/newer-failed-paths.txt" {
		t.Fatalf("temp path = %q, want the newer attempt's", got.ManifestUploadTempPath)
	}
	fake.mu.Lock()
	deleted := append([]string(nil), fake.deleted...)
	fake.mu.Unlock()
	if len(deleted) != 0 {
		t.Fatalf("stale failure deleted objects %v, want none", deleted)
	}
}

func TestManifestUploadReadyDeletesReplacedObject(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	const oldKey = "dataflux/manifests/old-paths.txt"
	if err := st.CreateTask(&model.Task{
		ID: "task-reupload", Name: "upload", Status: model.TaskStatusImporting,
		ManifestMode: true, ManifestFileName: "paths.txt",
		ManifestDownloadStatus: model.ManifestDownloadUploading,
		ManifestObjectKey:      oldKey,
		ManifestUploadTempPath: "/tmp/reupload.txt",
	}); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.data[oldKey] = []byte("old\n")
	fake.mu.Unlock()

	task, _ := st.GetTask("task-reupload")
	payload := []byte("a.txt\n")
	srv.startManifestUpload(task, bytesReaderAt(payload), int64(len(payload)), "/tmp/reupload.txt", nil)

	got := waitDownloadStatus(t, st, "task-reupload", model.ManifestDownloadReady)
	if got.ManifestObjectKey == "" || got.ManifestObjectKey == oldKey {
		t.Fatalf("object key = %q, want a new key", got.ManifestObjectKey)
	}

	waitFor(t, func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		_, hasNew := fake.data[got.ManifestObjectKey]
		return fakeDeletedLocked(fake, oldKey) && len(fake.data) == 1 && hasNew
	})
}

func bytesReaderAt(b []byte) io.ReaderAt {
	return &byteReaderAt{data: b}
}

type byteReaderAt struct{ data []byte }

func (b *byteReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(b.data)) {
		return 0, io.EOF
	}
	n := copy(p, b.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func TestLocalManifestUploadArchivesAndKeepsImportWorking(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	installUploadSplitAgent(t, server, st, "region-a")
	server.UploadTempDir = t.TempDir()
	createSplitRemote(t, st)
	fake := newFakeManifestStore()
	server.ManifestStore = fake
	server.ManifestKeyPrefix = "dataflux/manifests"
	server.ManifestPublicBaseURL = "https://cdn.example.com/manifests"
	server.ManifestACL = "public-read"
	server.manifestUploadBackoff = []time.Duration{0, 0}
	taskID := createManifestTaskForSplit(t, server)

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("list_type", "file_list")
	part, err := writer.CreateFormFile("file", "paths.txt")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(part, "/data/localbox/input/one.txt\n/data/localbox/input/two.txt\n")
	writer.Close()

	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	got := waitDownloadStatus(t, st, taskID, model.ManifestDownloadReady)
	if got.ManifestFileName != "paths.txt" {
		t.Fatalf("manifest_file_name = %q", got.ManifestFileName)
	}
	if got.ManifestObjectKey == "" {
		t.Fatal("object key is empty")
	}
	fake.mu.Lock()
	body := fake.data[got.ManifestObjectKey]
	fake.mu.Unlock()
	if string(body) != "/data/localbox/input/one.txt\n/data/localbox/input/two.txt\n" {
		t.Fatalf("archived body = %q", body)
	}

	// The archive upload must run beside the import, not replace it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		current, ok := st.GetTask(taskID)
		if ok && current.ManifestLines == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("import did not consume the manifest; task = %+v", current)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// An upload whose archive attempt never starts must keep its on-disk copy
// until the import is done: the import goroutine is still reading it, and the
// copy is removed when that goroutine exits rather than in the handler.
func TestLocalManifestUploadKeepsTempForImportWhenArchiveStateWriteFails(t *testing.T) {
	st := &manifestWriteFaultStore{
		Memory:              store.NewMemory(),
		deleteShardsEntered: make(chan struct{}, 1),
		deleteShardsGate:    make(chan struct{}),
	}
	server := NewServer(st, scheduler.New(st.Memory), nil, nil, nil)
	installUploadSplitAgent(t, server, st, "region-a")
	server.UploadTempDir = t.TempDir()
	createSplitRemote(t, st.Memory)
	fake := newFakeManifestStore()
	server.ManifestStore = fake
	server.ManifestKeyPrefix = "dataflux/manifests"
	server.ManifestPublicBaseURL = "https://cdn.example.com/manifests"
	server.ManifestACL = "public-read"
	server.manifestUploadBackoff = []time.Duration{0, 0}
	taskID := createManifestTaskForSplit(t, server)

	// The handler cannot persist "uploading", so no archive attempt starts.
	st.setFaults(true, false)

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("list_type", "file_list")
	part, err := writer.CreateFormFile("file", "paths.txt")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(part, "/data/localbox/input/one.txt\n/data/localbox/input/two.txt\n")
	writer.Close()

	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	// Park the import after planning: the copy must still be on disk for the
	// importer, even though the archive never started.
	select {
	case <-st.deleteShardsEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("import never reached shard creation")
	}
	matches, err := filepath.Glob(filepath.Join(server.UploadTempDir, "dataflux-manifest-"+taskID+"-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 1 {
		t.Fatalf("temp copies = %v, want the uploaded manifest kept until the import exits", matches)
	}
	tempPath := matches[0]
	close(st.deleteShardsGate)

	waitFor(t, func() bool {
		_, active := server.manifestImports.Load(taskID)
		return !active
	})
	waitTempRemoved(t, tempPath)
}

// TestLocalManifestUploadOutlivesImport guards the archive upload against
// borrowing the importer's *os.File: the import closes that descriptor as
// soon as it has consumed the manifest, while a slow upload is still reading.
// The upload must therefore open its own descriptor.
func TestLocalManifestUploadOutlivesImport(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	installUploadSplitAgent(t, server, st, "region-a")
	server.UploadTempDir = t.TempDir()
	createSplitRemote(t, st)
	fake := newFakeManifestStore()
	gate := make(chan struct{})
	fake.mu.Lock()
	fake.uploadGate = gate
	fake.mu.Unlock()
	server.ManifestStore = fake
	server.ManifestKeyPrefix = "dataflux/manifests"
	server.ManifestPublicBaseURL = "https://cdn.example.com/manifests"
	server.ManifestACL = "public-read"
	server.manifestUploadBackoff = []time.Duration{0, 0}
	taskID := createManifestTaskForSplit(t, server)

	const manifest = "/data/localbox/input/one.txt\n/data/localbox/input/two.txt\n"
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	_ = writer.WriteField("list_type", "file_list")
	part, err := writer.CreateFormFile("file", "paths.txt")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(part, manifest)
	writer.Close()

	request := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/paths-file", &buf)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "alice"}))
	recorder := httptest.NewRecorder()
	server.Routes().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	// The archive upload is parked inside Upload, before it reads.
	waitFor(t, func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.uploadCalls > 0
	})

	// Drain the import: wait until it has fully exited. ManifestLines == 2 is
	// written before the importer's deferred reader.Close() runs, so polling it
	// would race the close. The import goroutine registers its defers in this
	// order: cleanupManifestTemp, manifestImports.Delete, cancel, close(done),
	// reader.Close. Wait for both the reader close and the map entry removal;
	// once both are visible on the happens-before chain starting at reader.Close,
	// the upload temp descriptor is guaranteed closed before the gate opens.
	waitFor(t, func() bool {
		if _, active := server.manifestImports.Load(taskID); active {
			return false
		}
		current, ok := st.GetTask(taskID)
		return ok && current.ManifestLines == 2
	})

	close(gate)
	got := waitDownloadStatus(t, st, taskID, model.ManifestDownloadReady)
	if got.ManifestDownloadError != "" {
		t.Fatalf("download error = %q", got.ManifestDownloadError)
	}
	fake.mu.Lock()
	body := fake.data[got.ManifestObjectKey]
	fake.mu.Unlock()
	if string(body) != manifest {
		t.Fatalf("archived body = %q, want %q", body, manifest)
	}
}

func TestStopManifestUploadsRemovesStuckEntryOnCtxDone(t *testing.T) {
	srv, _, _ := newManifestDownloadTestServer(t)
	const taskID = "task-stuck"
	// A goroutine that never finishes: done is never closed.
	srv.manifestUploads.Store(taskID, manifestUploadEntry{
		cancel:    func() {},
		done:      make(chan struct{}),
		objectKey: "dataflux/manifests/stuck-paths.txt",
		tempPath:  "/tmp/stuck.txt",
		startedAt: time.Now(),
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if n := srv.StopManifestUploads(ctx, "lease lost"); n != 1 {
		t.Fatalf("stopped = %d, want 1", n)
	}
	if _, ok := srv.manifestUploads.Load(taskID); ok {
		t.Fatal("stuck upload entry was not removed; a later attempt could never start")
	}
	next := manifestUploadEntry{cancel: func() {}, done: make(chan struct{}), objectKey: "dataflux/manifests/next.txt"}
	if _, loaded := srv.manifestUploads.LoadOrStore(taskID, next); loaded {
		t.Fatal("LoadOrStore for the same task still sees the stuck entry")
	}
}

func createTaskWithManifestDownload(t *testing.T, st *store.Memory, id string, status model.ManifestDownloadStatus, key string) {
	t.Helper()
	if err := st.CreateTask(&model.Task{
		ID: id, Name: id, Owner: "alice", TaskType: model.TaskTypeSync,
		Status: model.TaskStatusRunning, ManifestMode: true,
		ManifestFileName: "paths.txt", ManifestSource: "",
		ManifestDownloadStatus: status, ManifestObjectKey: key,
	}); err != nil {
		t.Fatal(err)
	}
}

func doTaskRequest(server *Server, method, target string, user *auth.User) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)
	return rec
}

func TestManifestFileRedirectsWhenReady(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	createTaskWithManifestDownload(t, st, "task-ready", model.ManifestDownloadReady, "dataflux/manifests/task-ready/token/manifest.txt")

	rec := doTaskRequest(srv, http.MethodGet, "/api/tasks/task-ready/manifest-file", &auth.User{Username: "alice"})
	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	want := "https://cdn.example.com/manifests/dataflux/manifests/task-ready/token/manifest.txt"
	if got := rec.Header().Get("Location"); got != want {
		t.Fatalf("Location = %q, want %q", got, want)
	}
}

func TestManifestFileRejectsNotReadyAndRemoteManifests(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	createTaskWithManifestDownload(t, st, "task-uploading", model.ManifestDownloadUploading, "")

	rec := doTaskRequest(srv, http.MethodGet, "/api/tasks/task-uploading/manifest-file", &auth.User{Username: "alice"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("uploading status = %d, want 409", rec.Code)
	}

	if err := st.CreateTask(&model.Task{
		ID: "task-remote", Name: "remote", Owner: "alice", Status: model.TaskStatusRunning,
		ManifestMode: true, ManifestSource: "s3box:list.txt", ManifestFileName: "",
	}); err != nil {
		t.Fatal(err)
	}
	rec = doTaskRequest(srv, http.MethodGet, "/api/tasks/task-remote/manifest-file", &auth.User{Username: "alice"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("remote status = %d, want 404", rec.Code)
	}
}

func TestManifestFileAllowsShareLinkButNotOtherUsers(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	createTaskWithManifestDownload(t, st, "task-share", model.ManifestDownloadReady, "k")
	if err := st.UpdateTaskShareToken("task-share", "share-token", time.Now()); err != nil {
		t.Fatal(err)
	}

	rec := doTaskRequest(srv, http.MethodGet, "/api/tasks/task-share/manifest-file?share=share-token", &auth.User{Username: "bob"})
	if rec.Code != http.StatusFound {
		t.Fatalf("share status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec = doTaskRequest(srv, http.MethodGet, "/api/tasks/task-share/manifest-file", &auth.User{Username: "bob"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("other user status = %d, want 404", rec.Code)
	}
}

func TestDeleteTaskRemovesManifestArchive(t *testing.T) {
	srv, st, fake := newManifestDownloadTestServer(t)
	tempPath := filepath.Join(t.TempDir(), "paths.txt")
	if err := os.WriteFile(tempPath, []byte("a.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	createTaskWithManifestDownload(t, st, "task-delete", model.ManifestDownloadReady, "old-key")
	if err := st.SetTaskManifestDownload("task-delete", model.ManifestDownloadReady, "old-key", tempPath, "", nil); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.data["old-key"] = []byte("a.txt\n")
	fake.mu.Unlock()

	rec := doTaskRequest(srv, http.MethodDelete, "/api/tasks/task-delete", &auth.User{Username: "alice"})
	if rec.Code != http.StatusNoContent && rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if _, ok := st.GetTask("task-delete"); ok {
		t.Fatal("task still exists; deletion did not complete")
	}
	fake.mu.Lock()
	deleted := append([]string(nil), fake.deleted...)
	fake.mu.Unlock()
	found := false
	for _, key := range deleted {
		if key == "old-key" {
			found = true
		}
	}
	if !found {
		t.Fatalf("manifest object was not deleted; deleted=%v", deleted)
	}
	if _, err := os.Stat(tempPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temp file still exists: %v", err)
	}
}

func TestRecoverInterruptedManifestDownloads(t *testing.T) {
	srv, st, _ := newManifestDownloadTestServer(t)
	createTaskWithManifestDownload(t, st, "task-interrupted", model.ManifestDownloadUploading, "k")
	if recovered := srv.RecoverInterruptedManifestDownloads(); recovered != 1 {
		t.Fatalf("recovered = %d, want 1", recovered)
	}
	got, _ := st.GetTask("task-interrupted")
	if got.ManifestDownloadStatus != model.ManifestDownloadFailed || got.ManifestDownloadError == "" {
		t.Fatalf("task = %+v", got)
	}
}
