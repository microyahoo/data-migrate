package api

import (
	"context"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// newScopeTestServer builds a Server with a local remote that has mount points
// and an S3 remote without them, which is the shape the guard has to tell apart.
func newScopeTestServer(t *testing.T) *Server {
	t.Helper()
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)

	mounted := &model.Remote{
		ID: "remote-mounted", Name: "test", Type: "local",
		MountPoints: []string{"/mnt/sharedfs02"},
		Params:      map[string]string{},
	}
	if err := st.CreateRemote(mounted); err != nil {
		t.Fatal(err)
	}
	bare := &model.Remote{
		ID: "remote-s3", Name: "bkt", Type: "s3",
		Params: map[string]string{"root": "cfs-volume-a"},
	}
	// A local remote with neither mount points nor a root still resolves every
	// root spelling onto the real filesystem root, so it must be blocked too.
	plainLocal := &model.Remote{
		ID: "remote-plain-local", Name: "plainlocal", Type: "local",
		Params: map[string]string{},
	}
	if err := st.CreateRemote(plainLocal); err != nil {
		t.Fatal(err)
	}
	// A filesystem remote whose params.root is an ordinary directory rather than a
	// bucket: the message must not call it a bucket.
	dirRoot := &model.Remote{
		ID: "remote-dir-root", Name: "dirroot", Type: "local",
		Params: map[string]string{"root": "/mnt/data"},
	}
	if err := st.CreateRemote(dirRoot); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(bare); err != nil {
		t.Fatal(err)
	}
	return server
}

// TestValidateSyncSourceScope covers the root-detection rules: every spelling of
// "the remote's own root" is rejected, and any real subdirectory is allowed.
func TestValidateSyncSourceScope(t *testing.T) {
	server := newScopeTestServer(t)

	rejected := []string{
		"test:",                 // empty path
		"test:/",                // root
		"test:/.",               // root after normalisation
		"test://",               // duplicate slash
		"test:/mnt/sharedfs02",  // exactly the mount point
		"test:/mnt/sharedfs02/", // trailing slash on the mount point
		"bkt:",                  // s3 remote, no path
		"bkt:/",                 // s3 remote, root
		"bkt:cfs-volume-a",      // s3 remote, the bucket itself (= params.root)
		"bkt:cfs-volume-a/",     // same, trailing slash
		"bkt:cfs-volume-a/.",    // same, with a "." segment
		"bkt:cfs-volume-a/./",   // and with a repeated slash
		"plainlocal:",           // local remote, no mounts/root -> expands to "/"
		"plainlocal:/",
		"plainlocal://",
	}
	for _, fs := range rejected {
		if err := server.validateSyncSourceScope("sync", model.FilterAll, fs); err == nil {
			t.Errorf("%q should be rejected as the remote root", fs)
		}
	}

	allowed := []string{
		"test:/mnt/sharedfs02/data",     // below the mount point
		"test:/mnt/sharedfs02/data/sub", // deeper
		"bkt:cfs-volume-a/dataset",      // s3 bucket sub-prefix
	}
	for _, fs := range allowed {
		if err := server.validateSyncSourceScope("sync", model.FilterAll, fs); err != nil {
			t.Errorf("%q should be allowed: %v", fs, err)
		}
	}
}

// TestValidateSyncSourceScopeSkipsOtherFiltersAndTypes keeps the guard narrow:
// a list-based filter already carries an explicit selection, and insight —
// which only measures the source instead of copying it — is out of scope.
func TestValidateSyncSourceScopeSkipsOtherFiltersAndTypes(t *testing.T) {
	server := newScopeTestServer(t)

	for _, ft := range []model.FilterType{model.FilterFileList, model.FilterDirList} {
		if err := server.validateSyncSourceScope("sync", ft, "test:"); err != nil {
			t.Errorf("filter %s must not be blocked: %v", ft, err)
		}
	}
	if err := server.validateSyncSourceScope("insight", model.FilterAll, "test:"); err != nil {
		t.Errorf("insight must not be blocked: %v", err)
	}
	// The guard applies to every task type that moves data: a landing from the
	// local root or a warmup of a whole bucket is the same mistake as a sync.
	for _, tt := range []string{"sync", "landing", "warmup"} {
		if err := server.validateSyncSourceScope(tt, model.FilterAll, "test:"); err == nil {
			t.Errorf("task type %s with filter all must be blocked at the remote root", tt)
		}
	}
}

// TestValidateSyncSourceScopeUnknownRemoteIsPassedThrough documents that an fs
// without a dataflux remote prefix is left to the existing validators.
func TestValidateSyncSourceScopeUnknownRemoteIsPassedThrough(t *testing.T) {
	server := newScopeTestServer(t)
	if err := server.validateSyncSourceScope("sync", model.FilterAll, "nosuchremote:"); err != nil {
		t.Fatalf("unknown remote should pass through: %v", err)
	}
	// A bare local path is only blocked at "/".
	if err := server.validateSyncSourceScope("sync", model.FilterAll, "/"); err == nil {
		t.Fatal("bare / should be rejected")
	}
	if err := server.validateSyncSourceScope("sync", model.FilterAll, "/data"); err != nil {
		t.Fatalf("bare /data should be allowed: %v", err)
	}
}

// TestValidateSyncSourceScopeRemoteWithoutRoot covers an object-storage remote
// with neither mount points nor a configured root. It is NOT scope-free: an empty
// path resolves to the whole service (every bucket it can see), which is larger
// than any single bucket. An earlier version treated this shape as "no cluster
// root to protect" and let it through, so a bare bucket name on such a remote
// copied an entire bucket; that regression is what this test pins down.
func TestValidateSyncSourceScopeRemoteWithoutRoot(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	if err := st.CreateRemote(&model.Remote{
		ID: "r-noroot", Name: "plain", Type: "s3", Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	// Every spelling of "no subdirectory" must agree. Regression guard: "plain:"
	// used to be allowed while "plain:/" was rejected, because the former short-
	// circuited before normalisation and the latter reached cleanRemotePath.
	for _, fs := range []string{"plain:", "plain:/", "plain://", "plain:.", "plain:/."} {
		if err := server.validateSyncSourceScope("sync", model.FilterAll, fs); err == nil {
			t.Errorf("%q must be rejected: it selects every bucket the remote can see", fs)
		}
	}
	// A bare bucket name is the same class of mistake: the whole bucket.
	for _, fs := range []string{"plain:bucket", "plain:bucket/", "plain:bucket/.", "plain:bucket//"} {
		if err := server.validateSyncSourceScope("sync", model.FilterAll, fs); err == nil {
			t.Errorf("%q must be rejected: it is a whole bucket", fs)
		}
	}
	// A prefix inside a bucket is a real dataset and must stay allowed.
	if err := server.validateSyncSourceScope("sync", model.FilterAll, "plain:bucket/dataset"); err != nil {
		t.Errorf("a prefix below the bucket must be allowed: %v", err)
	}
}

// TestValidateSyncSourceScopeS3BucketMessages covers what the message names for an
// object-storage remote: the bucket, not "the remote root", and never "存储桶" for
// a filesystem remote whose params.root is an ordinary directory.
func TestValidateSyncSourceScopeS3BucketMessages(t *testing.T) {
	server := newScopeTestServer(t)
	for _, fs := range []string{"bkt:", "bkt:cfs-volume-a"} {
		err := server.validateSyncSourceScope("sync", model.FilterAll, fs)
		if err == nil {
			t.Fatalf("%q should be rejected", fs)
		}
		// params.root here is a bare bucket name, so it is named as a bucket.
		if fs == "bkt:cfs-volume-a" && !strings.Contains(err.Error(), `存储桶 "cfs-volume-a"`) {
			t.Errorf("%q: message must name the bucket, got %v", fs, err)
		}
		if !strings.Contains(err.Error(), "远端 \"bkt\"") {
			t.Errorf("%q: message must name the remote, got %v", fs, err)
		}
	}
	// A filesystem remote's params.root is a directory, never a bucket.
	dirRoot := server.validateSyncSourceScope("sync", model.FilterAll, "dirroot:/mnt/data")
	if dirRoot == nil {
		t.Fatal("a local remote whose path equals params.root must be rejected")
	}
	if strings.Contains(dirRoot.Error(), "存储桶") {
		t.Errorf("a local remote's root must not be called a bucket: %v", dirRoot)
	}
	if !strings.Contains(dirRoot.Error(), `配置的根目录 "/mnt/data"`) {
		t.Errorf("message must name the configured root, got %v", dirRoot)
	}
}

// TestValidateSyncSourceScopeUsesActualPath covers the alias case: the user
// types the display prefix, which maps onto a mount point. Judging on the
// display spelling would see a "subdirectory" and wrongly allow it.
func TestValidateSyncSourceScopeUsesActualPath(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)

	remote := &model.Remote{
		ID: "remote-aliased", Name: "ali", Type: "local",
		MountPoints: []string{"/mnt/public-data-a1"},
		Params: map[string]string{
			model.PathDisplayParamKey: "/mnt/public-data/",
			model.PathActualParamKey:  "/mnt/public-data-a1/",
		},
	}
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}

	// The caller (buildAndCreateTask) already ran aliasFSIn, so the guard sees the
	// actual form; confirm the display form of the root lands on the mount point.
	actual := server.aliasFSIn("ali:/mnt/public-data/")
	if !isMountPointOf(t, st, "ali", actual) {
		t.Fatalf("alias resolution of the display root = %q, want the mount point", actual)
	}
	if err := server.validateSyncSourceScope("sync", model.FilterAll, actual); err == nil {
		t.Fatalf("%q should be rejected as the mount point root", actual)
	}

	// A real subdirectory under the display prefix must still be allowed.
	sub := server.aliasFSIn("ali:/mnt/public-data/dataset")
	if err := server.validateSyncSourceScope("sync", model.FilterAll, sub); err != nil {
		t.Fatalf("%q should be allowed: %v", sub, err)
	}
}

func isMountPointOf(t *testing.T, st store.Store, name, fs string) bool {
	t.Helper()
	remote, ok := st.GetRemoteByName(name)
	if !ok {
		t.Fatalf("remote %s missing", name)
	}
	root, ok := remote.IsRemoteRootPath(stripRemotePrefix(fs))
	return ok && root
}

func stripRemotePrefix(fs string) string {
	_, path, _ := strings.Cut(fs, ":")
	return path
}

// TestBuildAndCreateTaskBlocksRemoteRoot is the end-to-end check: the guard has
// to fire inside the real create path, after alias resolution, and must not
// leave a task row behind.
func TestBuildAndCreateTaskBlocksRemoteRoot(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)

	mounted := &model.Remote{
		ID: "remote-mounted", Name: "test", Type: "local",
		MountPoints: []string{"/mnt/sharedfs02"},
		Params:      map[string]string{},
	}
	if err := st.CreateRemote(mounted); err != nil {
		t.Fatal(err)
	}
	admin := &auth.User{Username: "admin", IsAdmin: true}

	// Root of the remote with filter all -> rejected.
	if _, aerr := server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
		Name: "root-sync", TaskType: "sync",
		SourceFS: "test:/mnt/sharedfs02", DestinationFS: "test:/mnt/sharedfs02/dst",
	}); aerr == nil {
		t.Fatal("creating from the remote root with all must be rejected")
	}

	// No task row may be left behind by the rejected request.
	if tasks := st.ListTasks(); len(tasks) != 0 {
		t.Fatalf("rejected create left %d task(s) behind", len(tasks))
	}

	// A real subdirectory is accepted.
	if _, aerr := server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
		Name: "sub-sync", TaskType: "sync",
		SourceFS: "test:/mnt/sharedfs02/dataset", DestinationFS: "test:/mnt/sharedfs02/dst",
	}); aerr != nil {
		t.Fatalf("a subdirectory must be accepted: %v", aerr)
	}
}

// TestBuildAndCreateTaskAllowsListFilters makes sure the guard stays out of the
// way when the user supplied an explicit selection.
func TestBuildAndCreateTaskAllowsListFilters(t *testing.T) {
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	if err := st.CreateRemote(&model.Remote{
		ID: "r1", Name: "test", Type: "local",
		MountPoints: []string{"/mnt/sharedfs02"}, Params: map[string]string{},
	}); err != nil {
		t.Fatal(err)
	}
	admin := &auth.User{Username: "admin", IsAdmin: true}
	if _, aerr := server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
		Name: "list-sync", TaskType: "sync",
		SourceFS: "test:/mnt/sharedfs02", DestinationFS: "test:/mnt/sharedfs02/dst",
		FilterType: "file_list", FilterPaths: []string{"dataset/a.bin"},
	}); aerr != nil {
		t.Fatalf("file_list from the root must be allowed: %v", aerr)
	}
}
