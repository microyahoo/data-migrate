package api

import (
	"context"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestResolveDiffSelectionUsesNetworkTransport(t *testing.T) {
	srv := newResolveTestServer(t)
	createResolveTestRemote(t, srv.Store.(*store.Memory), &model.Remote{
		ID: "aliyun", Name: "aliyun", Type: "local",
		Params: map[string]string{"root": "/", "dm_region": "aliyun"},
	})
	createResolveTestRemote(t, srv.Store.(*store.Memory), &model.Remote{
		ID: "aliyun-sftp", Name: "aliyun-sftp", Type: "local",
		Params: map[string]string{
			"root":                    "/mnt/csi-data-aly/shared/public",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
			"dm_region":               "aliyun",
		},
		MountPoints: []string{"/mnt/csi-data-aly/shared/public"},
	})
	const selection = "aliyun:/mnt/csi-data-aly/shared/public/0910-anrong/test/test-3d-dir.txt"
	tests := []struct {
		name string
		spec string
		fs   string
		path string
		err  string
	}{
		{name: "local manifest uses matching SFTP", spec: selection, fs: "aliyun-sftp:", path: "/mnt/csi-data-aly/shared/public/0910-anrong/test/test-3d-dir.txt"},
		{name: "local manifest chooses longest mapping", spec: "local-a:selection.txt", fs: "sftp-a:", path: "/mnt/a/selection.txt"},
		// Merged model: the remote's user-facing path space is its worker-local
		// root (/mnt/a); the SFTP form uses the same mount point path (self-mapping).
		{name: "local absolute path maps to SFTP", spec: "sftp-a:/mnt/a/selection.txt", fs: "sftp-a:", path: "/mnt/a/selection.txt"},
		{name: "absolute manifest outside data root", spec: "sftp-a:/other/selection.txt", err: "no same-region SFTP path mapping"},
		{name: "legacy full local path without leading slash", spec: "sftp-a:mnt/a/selection.txt", fs: "sftp-a:", path: "/mnt/a/selection.txt"},
		{name: "SFTP root-relative path", spec: "sftp-a:selection.txt", fs: "sftp-a:", path: "/mnt/a/selection.txt"},
		{name: "partial prefix is still relative", spec: "sftp-a:srv/another/selection.txt", fs: "sftp-a:", path: "/mnt/a/srv/another/selection.txt"},
		{name: "S3 remains network accessible", spec: "s3-c:bucket/selection.txt", fs: "s3-c:", path: "bucket/selection.txt"},
		{name: "bare path requires region metadata", spec: "/mnt/a/selection.txt", err: "requires a named remote"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, path, err := srv.resolveDiffSelection(context.Background(), tt.spec)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("error = %v, want %q", err, tt.err)
				}
				return
			}
			if err != nil || fs != tt.fs || path != tt.path {
				t.Fatalf("got (%q, %q, %v), want (%q, %q, nil)", fs, path, err, tt.fs, tt.path)
			}
		})
	}
}

func TestListFirstLocalSelectionUsesLocalRegionWorker(t *testing.T) {
	st := store.NewMemory()
	srv := &Server{Store: st}
	createResolveTestRemote(t, st, &model.Remote{
		ID: "source", Name: "source-sftp", Type: "local",
		Params: map[string]string{
			"root":                    "/data",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
			"dm_region":               "source-region",
		},
		MountPoints: []string{"/data"},
	})
	createResolveTestRemote(t, st, &model.Remote{
		ID: "selection", Name: "selection-local", Type: "local",
		Params:      map[string]string{"root": "/mnt/cfs", "dm_region": "selection-region"},
		MountPoints: []string{"/mnt/cfs"},
	})
	for _, worker := range []*model.Worker{
		{ID: "source-worker", Status: model.WorkerStatusOnline, Region: "source-region", ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy"},
		{ID: "selection-worker", Status: model.WorkerStatusOnline, Region: "selection-region", ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy", LocalMountPoints: []string{"/mnt/cfs"}},
	} {
		if err := st.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
	}

	worker, selectionFS, selectionPath, transport, err := srv.listFirstManifestInput(context.Background(), "source-sftp:training", "selection-local:/mnt/cfs/input.txt")
	if err != nil {
		t.Fatal(err)
	}
	// The producer is pinned to the selection's region (selection-worker) so it
	// can read the selection TXT locally. The source lives in a different region,
	// so listing it must go over the source's own SFTP backend — a bare local
	// path would list a nonexistent directory on the selection-region worker.
	if worker.Worker.ID != "selection-worker" || worker.FS != "source-sftp:/data/training" {
		t.Fatalf("worker selection = %+v", worker)
	}
	if selectionFS != "" || selectionPath != "/mnt/cfs/input.txt" || transport != "selection-local:/mnt/cfs/input.txt" {
		t.Fatalf("selection = (%q, %q, %q)", selectionFS, selectionPath, transport)
	}
}

func TestSelectionInputForWorkerLocalizesSameRegionSFTP(t *testing.T) {
	srv := newResolveTestServer(t)
	path := srv.selectionLocalPath(context.Background(), "sftp-a:", "/mnt/a/selection.txt", &model.Worker{ID: "a", Region: "region-a"})
	if path != "/mnt/a/selection.txt" {
		t.Fatalf("same-region hint = %q", path)
	}
	path = srv.selectionLocalPath(context.Background(), "sftp-a:", "/mnt/a/selection.txt", &model.Worker{ID: "b", Region: "region-b"})
	if path != "" {
		t.Fatalf("cross-region hint = %q", path)
	}
	if path := srv.selectionLocalPath(context.Background(), "sftp-a:", "/other/selection.txt", &model.Worker{Region: "region-a"}); path != "" {
		t.Fatalf("unmapped absolute path localized as %q", path)
	}
}
