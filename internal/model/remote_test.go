package model

import "testing"

func TestRemoteResolveTaskPathPreservesMountPoint(t *testing.T) {
	remote := &Remote{
		Type:        "local",
		Params:      map[string]string{"root": "/legacy/root"},
		MountPoints: []string{"/training/share", "/training/private"},
	}

	if got := remote.ResolveTaskPath("/training/share/dataset"); got != "/training/share/dataset" {
		t.Fatalf("ResolveTaskPath() = %q, want mount path preserved", got)
	}
	if got := remote.ResolveTaskPath("relative/path"); got != "/legacy/root/relative/path" {
		t.Fatalf("ResolveTaskPath() = %q, want root-prefixed relative path", got)
	}
}

func TestLocalRemoteResolveTaskPathDefaultsToFilesystemRoot(t *testing.T) {
	remote := &Remote{Type: "local", Params: map[string]string{}}
	if got := remote.ResolveTaskPath("dataset"); got != "/dataset" {
		t.Fatalf("ResolveTaskPath() = %q, want /dataset", got)
	}
	if got := remote.ResolveTaskPath(""); got != "/" {
		t.Fatalf("ResolveTaskPath() = %q, want /", got)
	}
}

func TestRemoteResolveTaskPathPreservesAbsolutePathOutsideRoot(t *testing.T) {
	// Mount-point-less local/SFTP remotes let the UI browse to any absolute
	// filesystem path (RemotePathPicker's absolutePaths mode); such a path is
	// already the real path and must not be joined under root a second time.
	remote := &Remote{
		Type:   "local",
		Params: map[string]string{"root": "/mnt/vepfs", SFTPEnabledParamKey: "true"},
	}
	if got := remote.ResolveTaskPath("/tmp/1.txt"); got != "/tmp/1.txt" {
		t.Fatalf("ResolveTaskPath() = %q, want /tmp/1.txt preserved outside root", got)
	}
	if got := remote.ResolveTaskPath("/mnt/vepfs/dataset"); got != "/mnt/vepfs/dataset" {
		t.Fatalf("ResolveTaskPath() = %q, want path within root preserved", got)
	}
	if got := remote.ResolveTaskPath("relative/path"); got != "/mnt/vepfs/relative/path" {
		t.Fatalf("ResolveTaskPath() = %q, want relative path still root-prefixed", got)
	}
}

func TestRemoteResolveTaskPathPreservesPathWhitespace(t *testing.T) {
	remote := &Remote{Type: "local", Params: map[string]string{"root": "/data"}}
	if got := remote.ResolveTaskPath(" report "); got != "/data/ report " {
		t.Fatalf("ResolveTaskPath() = %q, want path whitespace preserved", got)
	}
}

func TestTaskPathWithinMountPoints(t *testing.T) {
	mounted := &Remote{Type: "local", MountPoints: []string{"/mnt/public-data", "/mnt/private"}}
	cases := []struct {
		name string
		r    *Remote
		path string
		want bool
	}{
		{"path inside first mount", mounted, "/mnt/public-data/dataset", true},
		{"path equals mount", mounted, "/mnt/public-data", true},
		{"path inside second mount", mounted, "/mnt/private/x", true},
		{"stale old mount prefix rejected", mounted, "/mnt/sharedfs01/public-data/dataset", false},
		{"sibling of mount rejected", mounted, "/mnt/public-data-2/x", false},
		{"empty path rejected when mounts set", mounted, "", false},
		// 无挂载点的 remote 不施加约束（UI 任意绝对路径浏览场景）。
		{"no mount points allows any path", &Remote{Type: "local"}, "/anywhere/at/all", true},
		{"nil remote allows", nil, "/x", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.r.TaskPathWithinMountPoints(c.path); got != c.want {
				t.Fatalf("TaskPathWithinMountPoints(%q) = %v, want %v", c.path, got, c.want)
			}
		})
	}
}

func TestFileSystemSFTPEnabled(t *testing.T) {
	on := &Remote{Type: "local", Params: map[string]string{SFTPEnabledParamKey: "true"}, MountPoints: []string{"/mnt/a"}}
	if !on.FileSystemSFTPEnabled() {
		t.Fatal("expected FileSystemSFTPEnabled() = true for local remote with sftp_enabled=true")
	}
	for _, r := range []*Remote{
		{Type: "local", MountPoints: []string{"/mnt/a"}},                         // sftp not enabled
		{Type: "sftp", Params: map[string]string{SFTPEnabledParamKey: "true"}},   // dedicated sftp remote
		{Type: "local", Params: map[string]string{SFTPEnabledParamKey: "false"}}, // explicitly off
	} {
		if r.FileSystemSFTPEnabled() {
			t.Fatalf("expected FileSystemSFTPEnabled() = false for %#v", r)
		}
	}
}

// TestRootScopeOf covers the classification the create-time scope guard reports.
// Every case names what the user actually selected, which is why the type is
// finer than a bool: "整个桶" and "能看到的全部桶" are different mistakes, and a
// filesystem remote's params.root is a directory, not a bucket.
//
// wantOK is the second return value: false means the path cannot be normalised as
// an absolute path (object-storage paths are relative, "bucket/prefix"), so the
// scope guard deliberately defers to the other validators instead of deciding.
func TestRootScopeOf(t *testing.T) {
	s3 := func(params map[string]string) *Remote { return &Remote{Type: "s3", Params: params} }

	cases := []struct {
		name   string
		remote *Remote
		path   string
		want   RootScope
		wantOK bool
	}{
		{"local without root resolves to the host /", &Remote{Type: "local", Params: map[string]string{}}, "", RootFilesystem, true},
		{"path equal to a mount point", &Remote{Type: "local", MountPoints: []string{"/tmp"}}, "/tmp", RootMountPoint, true},
		{"mount point wins over an identical root", &Remote{Type: "local", MountPoints: []string{"/data/x"}, Params: map[string]string{"root": "/data/x"}}, "/data/x", RootMountPoint, true},
		{"filesystem root is not a bucket", &Remote{Type: "local", Params: map[string]string{"root": "/mnt/dir"}}, "/mnt/dir", RootRemoteRoot, true},
		{"filesystem empty path with root", &Remote{Type: "local", Params: map[string]string{"root": "/mnt/dir"}}, "", RootEmpty, true},
		{"bucket-addressed empty path is the whole service", s3(map[string]string{}), "", RootService, true},
		{"bare bucket", s3(map[string]string{}), "pkg-bucket", RootBucket, true},
		{"bare bucket with trailing slash", s3(map[string]string{}), "pkg-bucket/", RootBucket, true},
		{"bare bucket with dot segments", s3(map[string]string{}), "pkg-bucket/.", RootBucket, true},
		{"prefix below a bucket is left to other validators", s3(map[string]string{}), "pkg-bucket/dataset", RootNone, false},
		{"prefix below a bucket as an absolute path", s3(map[string]string{}), "/pkg-bucket/dataset", RootNone, true},
		{"bucket equal to params.root", s3(map[string]string{"root": "cfs-x"}), "cfs-x", RootBucket, true},
		{"prefix root on a bucket backend", s3(map[string]string{"root": "cfs-x/data"}), "cfs-x/data", RootRemoteRoot, true},
		{"empty path with a bucket root", s3(map[string]string{"root": "cfs-x"}), "", RootEmpty, true},
		{"sftp has no buckets", &Remote{Type: "sftp", Params: map[string]string{}}, "data", RootNone, false},
	}
	for _, tc := range cases {
		got, ok := tc.remote.RootScopeOf(tc.path)
		if ok != tc.wantOK {
			t.Errorf("%s: RootScopeOf(%q) ok = %v, want %v", tc.name, tc.path, ok, tc.wantOK)
			continue
		}
		if got != tc.want {
			t.Errorf("%s: RootScopeOf(%q) = %q, want %q", tc.name, tc.path, got, tc.want)
		}
	}
}

// TestBucketOf only reports a whole bucket: a prefix inside one is a dataset.
func TestBucketOf(t *testing.T) {
	remote := &Remote{Type: "s3", Params: map[string]string{}}
	for path, want := range map[string]string{
		"bucket":          "bucket",
		"bucket/":         "bucket",
		"bucket/.":        "bucket",
		"bucket//":        "bucket",
		"bucket/prefix":   "",
		"bucket/prefix/x": "",
		"":                "",
		"/":               "",
	} {
		if got := remote.BucketOf(path); got != want {
			t.Errorf("BucketOf(%q) = %q, want %q", path, got, want)
		}
	}
	if got := (&Remote{Type: "local"}).BucketOf("bucket"); got != "" {
		t.Errorf("a filesystem remote has no buckets, got %q", got)
	}
}
