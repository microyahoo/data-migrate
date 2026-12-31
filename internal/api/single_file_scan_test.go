package api

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// singleFileSignalWorker fails its top-level listing with rclone's
// "is a file not a directory" signal, which is what the Agent reports when its
// fsinfo probe identifies the root as a file.
type singleFileSignalWorker struct {
	scanWorker
	err error
}

func (w *singleFileSignalWorker) ListTopLevel(context.Context, string, string) (rclonemodel.TopLevelListing, error) {
	return rclonemodel.TopLevelListing{}, w.err
}

// A source the caller did not classify (importer-style task) is still found by
// the scan when the Agent reports the single-file signal: the task is rewritten
// to file_list and planned as one exact path, not as a directory listing.
func TestDoScanDirListSingleFileSignalRewritesToFileList(t *testing.T) {
	const src = "srcs3:bucket/videos/a.pkl"
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-scan", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	task := &model.Task{
		ID: "task-single-signal", Owner: "o", Status: model.TaskStatusRunning,
		FilterType: model.FilterAll, SourceFS: src,
	}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)
	srv.workerOperationsFactory = func(*model.Worker) workerOperations {
		return &singleFileSignalWorker{err: errors.New(`source "` + src + `": is a file not a directory`)}
	}

	summary, err := srv.doScanDirList(context.Background(), task)
	if err != nil {
		t.Fatalf("doScanDirList: %v", err)
	}
	if summary.New != 1 {
		t.Fatalf("summary.New = %d, want 1", summary.New)
	}
	stored, ok := st.GetTask(task.ID)
	if !ok {
		t.Fatal("task disappeared")
	}
	if stored.FilterType != model.FilterFileList {
		t.Fatalf("filter_type = %q, want file_list", stored.FilterType)
	}
	shards := st.ListShardsByTask(task.ID)
	if len(shards) != 1 {
		t.Fatalf("stored %d shards, want 1", len(shards))
	}
	if shards[0].PathPrefix != "files[0-0]" {
		t.Fatalf("path_prefix = %q, want files[0-0]", shards[0].PathPrefix)
	}
	if len(shards[0].Paths) != 1 || shards[0].Paths[0] != src {
		t.Fatalf("paths = %#v, want [%q]", shards[0].Paths, src)
	}
}

// singleEntryListingWorker returns a listing that looks exactly like a file
// root (one entry named after the source itself) and reports the probe result
// for the confirmation stat.
type singleEntryListingWorker struct {
	scanWorker
	statItem   *rclonemodel.ListItem
	statErr    error
	statCalls  int
	statFS     string
	statRemote string
}

func (w *singleEntryListingWorker) Stat(_ context.Context, fs, remote string) (*rclonemodel.ListItem, error) {
	w.statCalls++
	w.statFS, w.statRemote = fs, remote
	return w.statItem, w.statErr
}

// An Agent can miss the single-file signal and return the file's own name
// as a one-entry listing. The scan owns the shard plan, so it must confirm that
// shape with operations/stat: a file source becomes file_list, a real directory
// keeps its directory plan, and an inconclusive probe fails the scan instead of
// planning a dir_list root-file shard that can never copy.
func TestDoScanDirListConfirmsAmbiguousSingleEntry(t *testing.T) {
	tests := []struct {
		name           string
		source         string
		files          []string
		statItem       *rclonemodel.ListItem
		statErr        error
		wantErr        string
		wantCalls      int
		wantStatFS     string
		wantStatRemote string
		wantFilter     model.FilterType
		wantPrefix     string
		wantPaths      []string
	}{
		{
			name: "regular file", source: "srcs3:bucket/videos/a.pkl", files: []string{"a.pkl"},
			statItem:  &rclonemodel.ListItem{IsDir: false},
			wantCalls: 1, wantStatFS: "srcs3:bucket/videos/", wantStatRemote: "a.pkl",
			wantFilter: model.FilterFileList,
			wantPrefix: "files[0-0]", wantPaths: []string{"srcs3:bucket/videos/a.pkl"},
		},
		{
			name: "directory with matching root file", source: "srcs3:bucket/videos", files: []string{"videos"},
			statItem:  &rclonemodel.ListItem{IsDir: true},
			wantCalls: 1, wantStatFS: "srcs3:bucket", wantStatRemote: "videos",
			wantFilter: model.FilterAll,
			wantPaths:  []string{"videos"},
		},
		{
			name: "path not visible", source: "srcs3:bucket/videos/a.pkl", files: []string{"a.pkl"},
			statItem:  nil,
			wantCalls: 1, wantStatFS: "srcs3:bucket/videos/", wantStatRemote: "a.pkl",
			wantErr: "directory not found",
		},
		{
			name: "stat failed", source: "srcs3:bucket/videos/a.pkl", files: []string{"a.pkl"},
			statErr:   errors.New("connection refused"),
			wantCalls: 1, wantStatFS: "srcs3:bucket/videos/", wantStatRemote: "a.pkl",
			wantErr: "confirm source",
		},
		{
			name: "entry name cannot be the root", source: "srcs3:bucket/videos", files: []string{"clip.mp4"},
			wantCalls: 0, wantFilter: model.FilterAll,
			wantPaths: []string{"clip.mp4"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			if err := st.RegisterWorker(&model.Worker{
				ID: "worker-scan", Status: model.WorkerStatusOnline,
				ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			}); err != nil {
				t.Fatal(err)
			}
			if err := st.CreateRemote(&model.Remote{
				ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
			}); err != nil {
				t.Fatal(err)
			}
			task := &model.Task{
				ID: "task-ambiguous", Owner: "o", Status: model.TaskStatusRunning,
				FilterType: model.FilterAll, SourceFS: tc.source,
			}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			worker := &singleEntryListingWorker{
				scanWorker: scanWorker{files: tc.files},
				statItem:   tc.statItem,
				statErr:    tc.statErr,
			}
			srv := NewServer(st, scheduler.New(st), nil, nil, nil)
			srv.workerOperationsFactory = func(*model.Worker) workerOperations { return worker }

			summary, err := srv.doScanDirList(context.Background(), task)
			if worker.statCalls != tc.wantCalls {
				t.Fatalf("stat calls = %d, want %d", worker.statCalls, tc.wantCalls)
			}
			if tc.wantCalls > 0 && (worker.statFS != tc.wantStatFS || worker.statRemote != tc.wantStatRemote) {
				t.Fatalf("stat args = (%q, %q), want (%q, %q)", worker.statFS, worker.statRemote, tc.wantStatFS, tc.wantStatRemote)
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				if shards := st.ListShardsByTask(task.ID); len(shards) != 0 {
					t.Fatalf("failed scan planned %d shard(s), want 0", len(shards))
				}
				return
			}
			if err != nil {
				t.Fatalf("doScanDirList: %v", err)
			}
			if summary.New != 1 {
				t.Fatalf("summary.New = %d, want 1", summary.New)
			}
			stored, ok := st.GetTask(task.ID)
			if !ok {
				t.Fatal("task disappeared")
			}
			if stored.FilterType != tc.wantFilter {
				t.Fatalf("filter_type = %q, want %q", stored.FilterType, tc.wantFilter)
			}
			shards := st.ListShardsByTask(task.ID)
			if len(shards) != 1 {
				t.Fatalf("stored %d shards, want 1", len(shards))
			}
			if shards[0].PathPrefix != tc.wantPrefix {
				t.Fatalf("path_prefix = %q, want %q", shards[0].PathPrefix, tc.wantPrefix)
			}
			if !slices.Equal(shards[0].Paths, tc.wantPaths) {
				t.Fatalf("paths = %#v, want %#v", shards[0].Paths, tc.wantPaths)
			}
		})
	}
}

// A destination that names the source file (the create form strips it
// client-side) must be folded to its parent directory at scan time too, so
// API/dmctl callers get the same file target. A sync destination is a
// directory root: keeping the file name makes rclone create a nested
// "<name>/<name>" directory or fail with "is a file not a directory".
func TestDoScanSingleFileStripsDestinationFileName(t *testing.T) {
	const src = "srcs3:bucket/videos/a.pkl"
	for _, tc := range []struct {
		name        string
		destination string
		want        string
	}{
		{name: "destination names the source file", destination: "srcs3:bucket/out/a.pkl", want: "srcs3:bucket/out/"},
		{name: "destination is already a directory", destination: "srcs3:bucket/out", want: "srcs3:bucket/out"},
		{name: "different destination file name is kept", destination: "srcs3:bucket/out/b.pkl", want: "srcs3:bucket/out/b.pkl"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			if err := st.RegisterWorker(&model.Worker{
				ID: "worker-scan", Status: model.WorkerStatusOnline,
				ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			}); err != nil {
				t.Fatal(err)
			}
			if err := st.CreateRemote(&model.Remote{
				ID: "remote-src", Name: "srcs3", Type: "s3", Params: map[string]string{},
			}); err != nil {
				t.Fatal(err)
			}
			task := &model.Task{
				ID: "task-destination", Owner: "o", Status: model.TaskStatusRunning,
				FilterType: model.FilterAll, SourceFS: src, DestinationFS: tc.destination,
			}
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			worker := &singleEntryListingWorker{
				scanWorker: scanWorker{files: []string{"a.pkl"}},
				statItem:   &rclonemodel.ListItem{IsDir: false},
			}
			srv := NewServer(st, scheduler.New(st), nil, nil, nil)
			srv.workerOperationsFactory = func(*model.Worker) workerOperations { return worker }

			if _, err := srv.doScanDirList(context.Background(), task); err != nil {
				t.Fatalf("doScanDirList: %v", err)
			}
			stored, ok := st.GetTask(task.ID)
			if !ok {
				t.Fatal("task disappeared")
			}
			if stored.DestinationFS != tc.want {
				t.Fatalf("destination_fs = %q, want %q", stored.DestinationFS, tc.want)
			}
			shards := st.ListShardsByTask(task.ID)
			if len(shards) != 1 || !slices.Equal(shards[0].Paths, []string{src}) {
				t.Fatalf("shards = %#v, want one shard with paths [%q]", shards, src)
			}
		})
	}
}
