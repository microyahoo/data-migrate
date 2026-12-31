package agent

import (
	"context"
	"os"
	"strings"
	"testing"
)

func TestDirectoryRemotePathKeepsBucketDirectoryExplicit(t *testing.T) {
	cases := []struct {
		name, fs, dir, want string
	}{
		{name: "S3 prefix without trailing slash", fs: "s3alias:test/usertmp/", dir: "drs", want: "s3alias:test/usertmp/drs/"},
		{name: "S3 prefix source without slash", fs: "s3alias:test/usertmp", dir: "drs", want: "s3alias:test/usertmp/drs/"},
		{name: "S3 bucket root", fs: "s3alias:test/", dir: "drs", want: "s3alias:test/drs/"},
		{name: "S3 remote root with bucket path", fs: "s3alias:", dir: "test/usertmp/drs", want: "s3alias:test/usertmp/drs/"},
		{name: "bare bucket root stays root", fs: "s3alias:test", dir: "", want: "s3alias:test"},
		{name: "local directory unchanged", fs: "/tmp", dir: "drs", want: "/tmp/drs"},
		{name: "local nested directory unchanged", fs: "/tmp/source/", dir: "drs", want: "/tmp/source/drs"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := directoryRemotePath(tc.fs, tc.dir); got != tc.want {
				t.Fatalf("directoryRemotePath(%q, %q) = %q, want %q", tc.fs, tc.dir, got, tc.want)
			}
		})
	}
}

// The selection parser strips the trailing slash for relative result paths.
// The lsf invocation itself must still carry the explicit directory marker or
// a colliding S3 prefix lists only its same-named object.
func TestRcloneLSFDirectoryToWriterMarksRemoteDirectoryTarget(t *testing.T) {
	binary, argsPath := writeRecordingLSF(t, "nested/file.txt\n")
	executor := newListTopLevelExecutor(t, binary, &fakeRclone{})
	var out strings.Builder
	lines, err := executor.rcloneLSFDirectoryToWriter(context.Background(), "s3alias:test/usertmp/", "drs", &out)
	if err != nil {
		t.Fatal(err)
	}
	if lines != 1 || out.String() != "drs/nested/file.txt\n" {
		t.Fatalf("listing = (%d, %q), want one relative file", lines, out.String())
	}
	raw, err := os.ReadFile(argsPath)
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(args) < 2 || args[0] != "lsf" {
		t.Fatalf("rclone args = %q, want lsf target ...", raw)
	}
	if args[1] != "s3alias:test/usertmp/drs/" {
		t.Fatalf("lsf target = %q, want explicit directory marker", args[1])
	}
}
