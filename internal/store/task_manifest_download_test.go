package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

func TestMemorySetTaskManifestDownloadIsColumnScoped(t *testing.T) {
	st := NewMemory()
	if err := st.CreateTask(&model.Task{
		ID: "task-dl", Name: "download", Status: model.TaskStatusRunning,
		ManifestFileName: "paths.txt", ManifestLines: 12,
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	const key = "dataflux/manifests/task-dl/token/manifest.txt"
	const tempPath = "/tmp/paths.txt"
	const errText = "none"
	if err := st.SetTaskManifestDownload("task-dl", model.ManifestDownloadReady,
		key, tempPath, errText, &now); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetTask("task-dl")
	if !ok {
		t.Fatal("task missing")
	}
	assertDownloadState := func(got *model.Task) {
		t.Helper()
		if got.ManifestDownloadStatus != model.ManifestDownloadReady {
			t.Fatalf("status = %q", got.ManifestDownloadStatus)
		}
		if got.ManifestObjectKey != key {
			t.Fatalf("object key = %q, want %q", got.ManifestObjectKey, key)
		}
		if got.ManifestUploadTempPath != tempPath {
			t.Fatalf("temp path = %q, want %q", got.ManifestUploadTempPath, tempPath)
		}
		if got.ManifestDownloadError != errText {
			t.Fatalf("error = %q, want %q", got.ManifestDownloadError, errText)
		}
		if !got.ManifestDownloadUpdatedAt.Equal(now) {
			t.Fatalf("updated_at = %v, want %v", got.ManifestDownloadUpdatedAt, now)
		}
	}
	assertDownloadState(got)
	if got.ManifestLines != 12 {
		t.Fatalf("targeted write clobbered manifest_lines = %d", got.ManifestLines)
	}

	// A stale full-row write must not revert the download columns.
	stale := *got
	stale.ManifestDownloadStatus = model.ManifestDownloadNone
	stale.ManifestObjectKey = ""
	if err := st.UpdateTask(&stale); err != nil {
		t.Fatal(err)
	}
	got, _ = st.GetTask("task-dl")
	assertDownloadState(got)
}

func TestMemoryFailUploadingManifestDownloads(t *testing.T) {
	st := NewMemory()
	for _, id := range []string{"uploading-1", "uploading-2", "ready-1"} {
		status := model.ManifestDownloadUploading
		if id == "ready-1" {
			status = model.ManifestDownloadReady
		}
		if err := st.CreateTask(&model.Task{
			ID: id, Name: id, ManifestDownloadStatus: status,
			ManifestUploadTempPath: "/tmp/" + id + ".txt",
		}); err != nil {
			t.Fatal(err)
		}
	}
	changed, err := st.FailUploadingManifestDownloads("interrupted", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if changed != 2 {
		t.Fatalf("changed = %d, want 2", changed)
	}
	for _, id := range []string{"uploading-1", "uploading-2"} {
		got, _ := st.GetTask(id)
		if got.ManifestUploadTempPath != "" {
			t.Fatalf("%s temp path = %q, want cleared", id, got.ManifestUploadTempPath)
		}
	}
	ready, _ := st.GetTask("ready-1")
	if ready.ManifestDownloadStatus != model.ManifestDownloadReady {
		t.Fatalf("ready task changed to %q", ready.ManifestDownloadStatus)
	}
}

func TestMemorySetTaskManifestDownloadIfCurrent(t *testing.T) {
	startedAt := time.Now().UTC().Add(-time.Minute)
	cases := []struct {
		name         string
		status       model.ManifestDownloadStatus
		updatedAt    time.Time
		wantApplied  bool
		wantKeyAfter string
	}{
		{name: "same attempt applies", status: model.ManifestDownloadUploading, updatedAt: startedAt, wantApplied: true, wantKeyAfter: "new-key"},
		{name: "never written applies", status: model.ManifestDownloadUploading, wantApplied: true, wantKeyAfter: "new-key"},
		{name: "cleared task is fenced", status: model.ManifestDownloadNone, wantApplied: false, wantKeyAfter: ""},
		{name: "newer attempt is fenced", status: model.ManifestDownloadUploading, updatedAt: startedAt.Add(time.Second), wantApplied: false, wantKeyAfter: "newer-key"},
		{name: "ready task is fenced", status: model.ManifestDownloadReady, updatedAt: startedAt, wantApplied: false, wantKeyAfter: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := NewMemory()
			task := &model.Task{
				ID: "task-fence", Name: "fence",
				ManifestDownloadStatus:    tc.status,
				ManifestDownloadUpdatedAt: tc.updatedAt,
			}
			if tc.wantKeyAfter == "newer-key" {
				task.ManifestObjectKey = "newer-key"
			}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			applied, err := st.SetTaskManifestDownloadIfCurrent("task-fence",
				model.ManifestDownloadReady, "new-key", "", "", startedAt, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if applied != tc.wantApplied {
				t.Fatalf("applied = %v, want %v", applied, tc.wantApplied)
			}
			got, ok := st.GetTask("task-fence")
			if !ok {
				t.Fatal("task missing")
			}
			if got.ManifestObjectKey != tc.wantKeyAfter {
				t.Fatalf("object key = %q, want %q", got.ManifestObjectKey, tc.wantKeyAfter)
			}
			wantStatus := tc.status
			if tc.wantApplied {
				wantStatus = model.ManifestDownloadReady
			}
			if got.ManifestDownloadStatus != wantStatus {
				t.Fatalf("status = %q, want %q", got.ManifestDownloadStatus, wantStatus)
			}
		})
	}

	st := NewMemory()
	if _, err := st.SetTaskManifestDownloadIfCurrent("missing", model.ManifestDownloadReady,
		"", "", "", time.Now(), time.Now()); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("missing task err = %v, want ErrTaskNotFound", err)
	}
}

func TestPGTaskManifestDownloadRoundTrip(t *testing.T) {
	dsn := os.Getenv("DATAFLUX_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DATAFLUX_TEST_PG_DSN is not set")
	}
	ctx := context.Background()
	if err := dbmigrations.Up(ctx, dsn); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	pg, err := NewPG(ctx, dsn)
	if err != nil {
		t.Fatalf("open PostgreSQL store: %v", err)
	}
	t.Cleanup(pg.Close)

	id := fmt.Sprintf("task-dl-pg-%d", time.Now().UnixNano())
	if err := pg.CreateTask(&model.Task{ID: id, Name: id, Status: model.TaskStatusRunning, ManifestLines: 7}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(id) })

	now := time.Now().UTC().Truncate(time.Microsecond) // PostgreSQL rounds to microseconds
	if err := pg.SetTaskManifestDownload(id, model.ManifestDownloadReady,
		"dataflux/manifests/key/manifest.txt", "", "", &now); err != nil {
		t.Fatal(err)
	}
	got, ok := pg.GetTask(id)
	if !ok {
		t.Fatal("task missing after update")
	}
	if got.ManifestDownloadStatus != model.ManifestDownloadReady ||
		got.ManifestObjectKey != "dataflux/manifests/key/manifest.txt" ||
		got.ManifestLines != 7 {
		t.Fatalf("task = %+v", got)
	}
	if !got.ManifestDownloadUpdatedAt.Equal(now) {
		t.Fatalf("updated_at = %v, want %v", got.ManifestDownloadUpdatedAt, now)
	}
	if err := pg.SetTaskManifestDownload("missing-task", model.ManifestDownloadReady,
		"", "", "", &now); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("missing task err = %v, want ErrTaskNotFound", err)
	}

	// Conditional writes apply only while the task is still the uploading
	// attempt that started at or before the fence.
	if err := pg.SetTaskManifestDownload(id, model.ManifestDownloadUploading, "old-key", "", "", &now); err != nil {
		t.Fatal(err)
	}
	later := now.Add(time.Minute)
	applied, err := pg.SetTaskManifestDownloadIfCurrent(id, model.ManifestDownloadReady, "stale-key", "", "", now.Add(-time.Second), later)
	if err != nil {
		t.Fatal(err)
	}
	if applied {
		t.Fatal("stale attempt was applied")
	}
	applied, err = pg.SetTaskManifestDownloadIfCurrent(id, model.ManifestDownloadReady, "fresh-key", "", "", now, later)
	if err != nil {
		t.Fatal(err)
	}
	if !applied {
		t.Fatal("current attempt was not applied")
	}
	got, _ = pg.GetTask(id)
	if got.ManifestDownloadStatus != model.ManifestDownloadReady || got.ManifestObjectKey != "fresh-key" {
		t.Fatalf("task after conditional write = %+v", got)
	}
	// A cleared task (status none) rejects late writes from the same attempt.
	if err := pg.SetTaskManifestDownload(id, model.ManifestDownloadNone, "", "", "", nil); err != nil {
		t.Fatal(err)
	}
	applied, err = pg.SetTaskManifestDownloadIfCurrent(id, model.ManifestDownloadReady, "late-key", "", "", time.Time{}, later)
	if err != nil {
		t.Fatal(err)
	}
	if applied {
		t.Fatal("write after clear was applied")
	}
	applied, err = pg.SetTaskManifestDownloadIfCurrent("missing-task", model.ManifestDownloadReady,
		"", "", "", time.Time{}, later)
	if err != nil || applied {
		t.Fatalf("missing task applied=%v err=%v, want false/nil", applied, err)
	}
}
