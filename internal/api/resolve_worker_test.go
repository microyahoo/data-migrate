package api

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func createResolveTestRemote(t *testing.T, st *store.Memory, remote *model.Remote) {
	t.Helper()
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
}

func newResolveTestServer(t *testing.T) *Server {
	t.Helper()
	st := store.NewMemory()
	for _, remote := range []*model.Remote{
		{
			ID:          "sftp-a",
			Name:        "sftp-a",
			Type:        "local",
			MountPoints: []string{"/mnt/a"},
			Params: map[string]string{
				"host":                    "10.0.0.1",
				"user":                    "root",
				"root":                    "/mnt/a",
				model.SFTPEnabledParamKey: "true",
				"dm_region":               "region-a",
			},
		},
		{
			ID:          "sftp-b",
			Name:        "sftp-b",
			Type:        "local",
			MountPoints: []string{"/mnt/b"},
			Params: map[string]string{
				"host":                    "10.0.0.2",
				"user":                    "root",
				"root":                    "/mnt/b",
				model.SFTPEnabledParamKey: "true",
				"dm_region":               "region-b",
			},
		},
		{
			ID:     "local-a",
			Name:   "local-a",
			Type:   "local",
			Params: map[string]string{"root": "/mnt/a", "dm_region": "region-a"},
		},
		{
			ID:     "local-b",
			Name:   "local-b",
			Type:   "local",
			Params: map[string]string{"root": "/mnt/b", "dm_region": "region-b"},
		},
		{
			ID:     "s3-c",
			Name:   "s3-c",
			Type:   "s3",
			Params: map[string]string{},
		},
	} {
		createResolveTestRemote(t, st, remote)
	}
	return &Server{Store: st}
}

func TestResolveFsExpandsRegisteredRemote(t *testing.T) {
	srv := newResolveTestServer(t)
	tests := []struct {
		name string
		fs   string
		want string
	}{
		// A merged filesystem remote (Type=local with SFTP enabled) resolves to
		// its worker-local path, exactly like a plain local remote. Its SFTP
		// network form is only produced later, on demand, by rewriteFsToNetwork.
		{name: "sftp path", fs: "sftp-a:dataset/2024", want: "/mnt/a/dataset/2024"},
		{name: "sftp root", fs: "sftp-a:", want: "/mnt/a"},
		{name: "local path", fs: "local-a:dataset/2024", want: "/mnt/a/dataset/2024"},
		{name: "network remote", fs: "s3-c:bucket/path", want: "s3-c:bucket/path"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := srv.ResolveFs(tc.fs); got != tc.want {
				t.Errorf("ResolveFs(%q) = %q, want %q", tc.fs, got, tc.want)
			}
		})
	}
}

func TestResolveManifestStagingPathUsesProducerRegionSFTP(t *testing.T) {
	srv := newResolveTestServer(t)
	got, err := srv.ResolveManifestStagingPath("/mnt/a/dataflux-work/sync-tasks/task-1/part-000001.txt", "region-a")
	if err != nil {
		t.Fatal(err)
	}
	if want := "sftp-a:/mnt/a/dataflux-work/sync-tasks/task-1/part-000001.txt"; got != want {
		t.Fatalf("staging path = %q, want %q", got, want)
	}
}

func TestResolveManifestStagingPathRequiresCoveringSFTP(t *testing.T) {
	srv := newResolveTestServer(t)
	if _, err := srv.ResolveManifestStagingPath("/unmapped/dataflux-work/part-000001.txt", "region-a"); err == nil {
		t.Fatal("expected unmapped manifest path to fail")
	}
}

func TestRewriteCopyFsForRegionDestinationLocal(t *testing.T) {
	srv := newResolveTestServer(t)
	src := srv.ResolveFs("sftp-a:dataset")
	dst := srv.ResolveFs("sftp-b:output")

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "sftp-a", "sftp-b", "region-b", scheduler.TransferModeDestinationLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "sftp-a:/mnt/a/dataset" {
		t.Errorf("source = %q, want network SFTP source", gotSrc)
	}
	if gotDst != "/mnt/b/output" {
		t.Errorf("destination = %q, want local destination", gotDst)
	}
}

func TestRewriteCopyFsForRegionSameRegionSftpPairOnlyLocalizesDestination(t *testing.T) {
	srv := newResolveTestServer(t)
	createResolveTestRemote(t, srv.Store.(*store.Memory), &model.Remote{
		ID:          "sftp-a-in-region-b",
		Name:        "sftp-a-in-region-b",
		Type:        "local",
		MountPoints: []string{"/mnt/a-same-region"},
		Params: map[string]string{
			"root":                    "/mnt/a-same-region",
			model.SFTPEnabledParamKey: "true",
			"host":                    "h",
			"user":                    "root",
			"dm_region":               "region-b",
		},
	})
	src := srv.ResolveFs("sftp-a-in-region-b:dataset")
	dst := srv.ResolveFs("sftp-b:output")

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "sftp-a-in-region-b", "sftp-b", "region-b", scheduler.TransferModeDestinationLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "sftp-a-in-region-b:/mnt/a-same-region/dataset" {
		t.Errorf("source = %q, want SFTP source even though it shares the worker region", gotSrc)
	}
	if gotDst != "/mnt/b/output" {
		t.Errorf("destination = %q, want local destination", gotDst)
	}
}

func TestRewriteCopyFsForRegionUsesSelectedSftpMountPoint(t *testing.T) {
	srv := newResolveTestServer(t)
	createResolveTestRemote(t, srv.Store.(*store.Memory), &model.Remote{
		ID:          "mounted-sftp",
		Name:        "mounted-sftp",
		Type:        "local",
		Params:      map[string]string{"dm_region": "region-b", model.SFTPEnabledParamKey: "true", "host": "h", "user": "root"},
		MountPoints: []string{"/training/share", "/training/private"},
	})
	src := srv.ResolveFs("sftp-a:dataset")
	// A merged filesystem remote resolves to its worker-local mount path; the
	// selected mount point is preserved as that absolute local path.
	dst := srv.ResolveFs("mounted-sftp:/training/share/output")
	if dst != "/training/share/output" {
		t.Fatalf("ResolveFs() = %q, want selected mount point as local path", dst)
	}

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "sftp-a", "mounted-sftp", "region-b", scheduler.TransferModeDestinationLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "sftp-a:/mnt/a/dataset" {
		t.Errorf("source = %q, want SFTP source", gotSrc)
	}
	if gotDst != "/training/share/output" {
		t.Errorf("destination = %q, want selected mount point as local destination", gotDst)
	}
}

func TestRewriteCopyFsForRegionSourceLocal(t *testing.T) {
	srv := newResolveTestServer(t)
	src := srv.ResolveFs("sftp-a:dataset")
	dst := srv.ResolveFs("sftp-b:output")

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "sftp-a", "sftp-b", "region-a", scheduler.TransferModeSourceLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "/mnt/a/dataset" {
		t.Errorf("source = %q, want local source", gotSrc)
	}
	if gotDst != "sftp-b:/mnt/b/output" {
		t.Errorf("destination = %q, want network SFTP destination", gotDst)
	}
}

func TestRewriteCopyFsForRegionReverseDirectionLocalizesActualDestination(t *testing.T) {
	srv := newResolveTestServer(t)
	src := srv.ResolveFs("sftp-b:output")
	dst := srv.ResolveFs("sftp-a:dataset")

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "sftp-b", "sftp-a", "region-a", scheduler.TransferModeDestinationLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "sftp-b:/mnt/b/output" {
		t.Errorf("source = %q, want side B to remain the SFTP source", gotSrc)
	}
	if gotDst != "/mnt/a/dataset" {
		t.Errorf("destination = %q, want side A localized for b_to_a", gotDst)
	}
}

func TestRewriteCopyFsForRegionSftpToNetworkUsesLocalSource(t *testing.T) {
	srv := newResolveTestServer(t)
	src := srv.ResolveFs("sftp-a:dataset")
	dst := srv.ResolveFs("s3-c:bucket/output")

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "sftp-a", "s3-c", "region-a", scheduler.TransferModeSourceLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "/mnt/a/dataset" {
		t.Errorf("source = %q, want local SFTP source", gotSrc)
	}
	if gotDst != "s3-c:bucket/output" {
		t.Errorf("destination = %q, want network destination unchanged", gotDst)
	}
}

func TestRewriteCopyFsForRegionRemote(t *testing.T) {
	srv := newResolveTestServer(t)
	src := srv.ResolveFs("local-a:dataset")
	dst := srv.ResolveFs("local-b:output")

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "local-a", "local-b", "region-c", scheduler.TransferModeRemote,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "sftp-a:/mnt/a/dataset" {
		t.Errorf("source = %q, want network SFTP source", gotSrc)
	}
	if gotDst != "sftp-b:/mnt/b/output" {
		t.Errorf("destination = %q, want network SFTP destination", gotDst)
	}
}

func TestRewriteCopyFsForRegionLocalToSftpStaysSourceLocal(t *testing.T) {
	srv := newResolveTestServer(t)
	src := srv.ResolveFs("local-a:dataset")
	dst := srv.ResolveFs("sftp-b:output")

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "local-a", "sftp-b", "region-a", scheduler.TransferModeSourceLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "/mnt/a/dataset" {
		t.Errorf("source = %q, want local source", gotSrc)
	}
	if gotDst != "sftp-b:/mnt/b/output" {
		t.Errorf("destination = %q, want SFTP destination (never local-to-local)", gotDst)
	}
}

func TestRewriteCopyFsForRegionLocalToSftpCanBecomeSftpToLocal(t *testing.T) {
	srv := newResolveTestServer(t)
	src := srv.ResolveFs("local-a:dataset")
	dst := srv.ResolveFs("sftp-b:output")

	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "local-a", "sftp-b", "region-b", scheduler.TransferModeDestinationLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "sftp-a:/mnt/a/dataset" {
		t.Errorf("source = %q, want local A exposed through SFTP", gotSrc)
	}
	if gotDst != "/mnt/b/output" {
		t.Errorf("destination = %q, want SFTP B localized on worker B", gotDst)
	}
}

func TestRewriteCopyFsForRegionRejectsInvalidLocalPlan(t *testing.T) {
	srv := newResolveTestServer(t)
	src := srv.ResolveFs("sftp-a:dataset")
	dst := srv.ResolveFs("sftp-b:output")

	if _, _, err := srv.RewriteCopyFsForRegion(
		src, dst, "sftp-a", "sftp-b", "region-a", scheduler.TransferModeDestinationLocal,
	); err == nil {
		t.Fatal("expected destination-local plan to reject a worker outside destination region")
	}
}

// TestRewriteCopyFsForRegionSharedMountPathDistinctRegions covers the collision
// at the heart of this fix: two filesystem remotes mount the SAME path in two
// different regions, so ResolveFs collapses both to an identical bare path. A
// path reverse-lookup cannot tell them apart; only the remote name can. The
// rewrite must key region/SFTP off the name, exposing the source over its own
// region's SFTP backend and localizing the destination on the worker.
func TestRewriteCopyFsForRegionSharedMountPathDistinctRegions(t *testing.T) {
	srv := newResolveTestServer(t)
	st := srv.Store.(*store.Memory)
	createResolveTestRemote(t, st, &model.Remote{
		ID:          "shared-a",
		Name:        "shared-a",
		Type:        "local",
		MountPoints: []string{"/tmp/test-dir"},
		Params: map[string]string{
			"root": "/tmp/test-dir", "host": "h", "user": "root",
			model.SFTPEnabledParamKey: "true", "dm_region": "region-a",
		},
	})
	createResolveTestRemote(t, st, &model.Remote{
		ID:          "shared-b",
		Name:        "shared-b",
		Type:        "local",
		MountPoints: []string{"/tmp/test-dir"},
		Params: map[string]string{
			"root": "/tmp/test-dir", "host": "h", "user": "root",
			model.SFTPEnabledParamKey: "true", "dm_region": "region-b",
		},
	})

	src := srv.ResolveFs("shared-a:data")
	dst := srv.ResolveFs("shared-b:data")
	if src != "/tmp/test-dir/data" || dst != "/tmp/test-dir/data" {
		t.Fatalf("precondition: both sides must collapse to the same bare path, got src=%q dst=%q", src, dst)
	}

	// Worker in region-b: destination (shared-b) is local, source (shared-a) must
	// cross the network over its own region-a SFTP backend — distinguished purely
	// by name, since the resolved path is identical to the destination's.
	gotSrc, gotDst, err := srv.RewriteCopyFsForRegion(
		src, dst, "shared-a", "shared-b", "region-b", scheduler.TransferModeDestinationLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "shared-a:/tmp/test-dir/data" {
		t.Errorf("source = %q, want region-a SFTP backend keyed by name", gotSrc)
	}
	if gotDst != "/tmp/test-dir/data" {
		t.Errorf("destination = %q, want worker-local path", gotDst)
	}

	// Same inputs, worker in region-a: now the roles invert — shared-a is local
	// and shared-b must be the network side, even though the path never changed.
	gotSrc, gotDst, err = srv.RewriteCopyFsForRegion(
		src, dst, "shared-a", "shared-b", "region-a", scheduler.TransferModeSourceLocal,
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotSrc != "/tmp/test-dir/data" {
		t.Errorf("source = %q, want worker-local path", gotSrc)
	}
	if gotDst != "shared-b:/tmp/test-dir/data" {
		t.Errorf("destination = %q, want region-b SFTP backend keyed by name", gotDst)
	}
}
