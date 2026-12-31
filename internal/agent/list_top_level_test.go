package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
)

// writeFakeLSF installs a stand-in rclone binary that answers `lsf` with a
// fixed listing, so the streaming path can be exercised without a real rclone.
func writeFakeLSF(t *testing.T, listing string) string {
	t.Helper()
	dir := t.TempDir()
	output := filepath.Join(dir, "listing.txt")
	if err := os.WriteFile(output, []byte(listing), 0o600); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "fake-rclone")
	body := "#!/bin/sh\ncat " + output + "\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return script
}

// writeHangingLSF installs a stand-in rclone binary that never finishes, so a
// test can prove a listing is cut short by its context rather than the process
// lifetime. `exec` is required: without it the shell forks sleep, killing the
// shell leaves sleep holding stdout open, and the reader blocks anyway.
func writeHangingLSF(t *testing.T) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "hanging-rclone")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexec sleep 30\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return script
}

// writeRecordingLSF installs a stand-in rclone binary that records its argv
// (one argument per line) and then prints the given listing, so a test can
// assert on the flags the Agent passed.
func writeRecordingLSF(t *testing.T, listing string) (binary, argsPath string) {
	t.Helper()
	dir := t.TempDir()
	argsPath = filepath.Join(dir, "args.txt")
	output := filepath.Join(dir, "listing.txt")
	if err := os.WriteFile(output, []byte(listing), 0o600); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "fake-rclone")
	body := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + argsPath + "\ncat " + output + "\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return script, argsPath
}

func newListTopLevelExecutor(t *testing.T, binary string, rclone *fakeRclone) *Executor {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &Executor{ctx: ctx, rclone: rclone, cfg: ExecutorConfig{RcloneBinary: binary}}
}

// The top-level listing must stream: a flat directory with millions of files
// cannot be returned inline (it blows the Agent result outbox, the Server's
// 512MB read limit and — before the timeout fix — the RC client's 30s limit).
// The listing therefore comes from `rclone lsf --max-depth 1`, split into
// directories (trailing slash) and files.
func TestListTopLevelStreamsDirectoriesAndFiles(t *testing.T) {
	binary := writeFakeLSF(t, "clip1.mp4\ndir_a/\nclip2.mp4\ndir_b/\n")
	executor := newListTopLevelExecutor(t, binary, &fakeRclone{})

	listing, err := executor.listTopLevel(context.Background(), "/data/videos", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if listing.Truncated {
		t.Fatal("small listing must not be truncated")
	}
	if strings.Join(listing.Directories, ",") != "dir_a,dir_b" {
		t.Fatalf("directories = %v, want [dir_a dir_b]", listing.Directories)
	}
	if strings.Join(listing.Files, ",") != "clip1.mp4,clip2.mp4" {
		t.Fatalf("files = %v, want [clip1.mp4 clip2.mp4]", listing.Files)
	}
}

// Past the cap the listing stops reading, but the entries it already collected
// are returned. Scan callers discard them (they are about to re-list the whole
// root anyway), while the browse endpoints — which render the first 1000 names
// and filter them by search — have nothing to show without them.
func TestListTopLevelTruncatesAtCapKeepingSample(t *testing.T) {
	var b strings.Builder
	for i := 0; i < defaultMaxTopLevelEntries+10; i++ {
		fmt.Fprintf(&b, "clip%07d.mp4\n", i)
	}
	binary := writeFakeLSF(t, b.String())
	executor := newListTopLevelExecutor(t, binary, &fakeRclone{})

	listing, err := executor.listTopLevel(context.Background(), "/data/videos", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if !listing.Truncated {
		t.Fatalf("listing with %d entries must be truncated", defaultMaxTopLevelEntries+10)
	}
	if len(listing.Files) != defaultMaxTopLevelEntries {
		t.Fatalf("files = %d, want exactly the cap %d", len(listing.Files), defaultMaxTopLevelEntries)
	}
	if listing.Files[0] != "clip0000000.mp4" || listing.Files[len(listing.Files)-1] != "clip0199999.mp4" {
		t.Fatalf("sample must be the first %d names in order, got %q..%q",
			defaultMaxTopLevelEntries, listing.Files[0], listing.Files[len(listing.Files)-1])
	}
}

// A Worker without an rclone binary cannot stream a listing, and the RC
// alternative buffers the whole directory on the rclone side — exactly the
// memory blow-up this file exists to avoid. Every deployment sets the binary
// (k8s RCLONE_BINARY, bare-metal install-agent.sh), so an empty value means a
// misconfiguration; surface it instead of silently degrading to the path that
// cannot survive a huge root.
func TestListTopLevelRequiresRcloneBinary(t *testing.T) {
	executor := newListTopLevelExecutor(t, "", &fakeRclone{})

	_, err := executor.listTopLevel(context.Background(), "/data/videos", "", 0)
	if err == nil || !strings.Contains(err.Error(), "rclone binary is required") {
		t.Fatalf("err = %v, want a missing-binary error", err)
	}
}

// Entry names reach the Server verbatim: they become shard Dirs/Paths, which
// the copy turns into glob filter rules. Trimming them here would silently
// retarget every name that legitimately begins or ends with a space — rclone
// would then match nothing, and the shard would "succeed" having copied
// nothing.
func TestListTopLevelPreservesWhitespaceInNames(t *testing.T) {
	binary := writeFakeLSF(t, " lead.txt\ntrail.txt \n  \n leaddir/\ntrail dir /\n")
	executor := newListTopLevelExecutor(t, binary, &fakeRclone{})

	listing, err := executor.listTopLevel(context.Background(), "/data/videos", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(listing.Files, "|"), " lead.txt|trail.txt |  "; got != want {
		t.Fatalf("files = %q, want %q", got, want)
	}
	if got, want := strings.Join(listing.Directories, "|"), " leaddir|trail dir "; got != want {
		t.Fatalf("directories = %q, want %q", got, want)
	}
}

// rclone prints a NOTICE per unreadable symlink when links are off, and the
// stderr sink is an unbounded buffer, so a source root full of them would
// accumulate megabytes of log text for a listing whose outcome does not depend
// on it. `-q` drops the NOTICEs and keeps the ERROR line the failure path
// reports.
func TestListTopLevelSilencesNoticesButKeepsErrors(t *testing.T) {
	binary, argsPath := writeRecordingLSF(t, "clip.mp4\n")
	executor := newListTopLevelExecutor(t, binary, &fakeRclone{})

	if _, err := executor.listTopLevel(context.Background(), "/data/videos", "", 0); err != nil {
		t.Fatal(err)
	}
	args, err := os.ReadFile(argsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(strings.Split(strings.TrimSpace(string(args)), "\n"), "-q") {
		t.Fatalf("rclone lsf args = %q, want -q so NOTICE spam stays out of the stderr buffer", args)
	}

	// -q must not cost us the reason a listing failed: the error returned to the
	// scan carries the stderr line, which rclone prints at ERROR level.
	failing := filepath.Join(t.TempDir(), "failing-rclone")
	body := "#!/bin/sh\necho 'ERROR : error listing: directory not found' >&2\nexit 3\n"
	if err := os.WriteFile(failing, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	_, err = newListTopLevelExecutor(t, failing, &fakeRclone{}).listTopLevel(context.Background(), "/data/videos", "", 0)
	if err == nil || !strings.Contains(err.Error(), "directory not found") {
		t.Fatalf("err = %v, want the rclone stderr reason to survive -q", err)
	}
}

// When fs itself is the file (remote empty, which is how the scan calls it),
// rclone does not answer operations/stat with an item: it fails the request
// with HTTP 500 "is a file not a directory", exactly like operations/list.
// That failure is the single-file signal and must reach the Server.
func TestListTopLevelDetectsSingleFileSourceFromFsInfoError(t *testing.T) {
	binary := writeFakeLSF(t, "a.txt\n")
	executor := newListTopLevelExecutor(t, binary, &fakeRclone{
		fsInfoErr: &rcloneclient.HTTPError{
			Path:       "operations/fsinfo",
			StatusCode: 500,
			Body:       `{"error":"is a file not a directory","input":{"fs":"/data/videos/a.txt"},"path":"operations/fsinfo","status":500}`,
		},
	})

	listing, err := executor.listTopLevel(context.Background(), "/data/videos/a.txt", "", 0)
	if err == nil || !strings.Contains(err.Error(), "is a file not a directory") {
		t.Fatalf("err = %v listing = %+v, want a not-a-directory error", err, listing)
	}
}

// The probe passes the original fs string (no remote:path split): fsinfo
// constructs the fs root itself and does not list its parent.
func TestListTopLevelFsInfoUsesFullFs(t *testing.T) {
	binary := writeFakeLSF(t, "clip.mp4\n")
	rclone := &fakeRclone{}
	executor := newListTopLevelExecutor(t, binary, rclone)

	if _, err := executor.listTopLevel(context.Background(), "test-vepfs:/training/x", "", 0); err != nil {
		t.Fatal(err)
	}
	rclone.mu.Lock()
	fs := rclone.fsInfoFS
	rclone.mu.Unlock()
	if fs != "test-vepfs:/training/x" {
		t.Fatalf("fsinfo probe = %q, want test-vepfs:/training/x", fs)
	}
}

// A probe failure that is not the single-file signal must not block the
// streaming listing: a slow or statless backend should still get a chance.
func TestListTopLevelFsInfoErrorFallsThroughToListing(t *testing.T) {
	binary := writeFakeLSF(t, "clip.mp4\n")
	executor := newListTopLevelExecutor(t, binary, &fakeRclone{
		fsInfoErr: &rcloneclient.HTTPError{
			Path: "operations/fsinfo", StatusCode: 500, Body: `{"error":"context deadline exceeded"}`,
		},
	})

	listing, err := executor.listTopLevel(context.Background(), "test-vepfs:/training/x", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(listing.Files) != 1 || listing.Files[0] != "clip.mp4" {
		t.Fatalf("listing = %+v, want the streamed file", listing)
	}
}

// rclone lists one directory with a single backend call and prints nothing
// until it returns: on a million-entry SFTP root the first line took 15.8
// minutes. A scan therefore bounds the wait for the first line; past it the
// root is too large to shard by its top-level entries, so the Agent stops the
// listing and reports it truncated (no sample) for the scan to build a
// recursive manifest instead.
func TestListTopLevelForScanStopsWhenFirstEntryIsLate(t *testing.T) {
	executor := newListTopLevelExecutor(t, writeHangingLSF(t), &fakeRclone{})

	started := time.Now()
	listing, err := executor.listTopLevel(context.Background(), "test-vepfs:/videos", "", 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("listing took %s, want it stopped shortly after the first-entry timeout", elapsed)
	}
	if !listing.Truncated || !listing.FirstEntryTimedOut {
		t.Fatalf("listing = %+v, want truncated by the first-entry timeout", listing)
	}
	if len(listing.Files)+len(listing.Directories) != 0 {
		t.Fatalf("a timed-out listing must not carry a sample: %+v", listing)
	}
}

// The bound covers only the wait for the first line. Once rclone has finished
// the directory read and started printing, a slow tail is ordinary output and
// must not cut the listing short.
func TestListTopLevelForScanKeepsListingAfterFirstEntry(t *testing.T) {
	script := filepath.Join(t.TempDir(), "slow-tail-rclone")
	body := "#!/bin/sh\necho a.mp4\nsleep 1\necho sub/\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	executor := newListTopLevelExecutor(t, script, &fakeRclone{})

	// The bound is deliberately loose. This case asserts that a slow tail is not
	// cut short once the first line arrived; it does not assert how fast a shell
	// script starts. A tight bound made the test depend on machine load: under a
	// full `go test ./...` the fork plus first pipe read regularly exceeded 300ms,
	// so the timer fired before "a.mp4" was read and the case failed with
	// truncated=true on a correct implementation.
	listing, err := executor.listTopLevel(context.Background(), "test-vepfs:/videos", "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if listing.Truncated || listing.FirstEntryTimedOut {
		t.Fatalf("listing = %+v, want complete once the first entry arrived in time", listing)
	}
	if strings.Join(listing.Files, "|") != "a.mp4" || strings.Join(listing.Directories, "|") != "sub" {
		t.Fatalf("listing = files %q dirs %q, want a.mp4 and sub", listing.Files, listing.Directories)
	}
}

// A root that answers within the bound is listed exactly as before, so scans
// of ordinary roots keep their per-directory shards.
func TestListTopLevelForScanFastRootUnchanged(t *testing.T) {
	executor := newListTopLevelExecutor(t, writeFakeLSF(t, "clip1.mp4\ndir_a/\n"), &fakeRclone{})

	listing, err := executor.listTopLevel(context.Background(), "/data/videos", "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if listing.Truncated || listing.FirstEntryTimedOut {
		t.Fatalf("listing = %+v, want a complete listing", listing)
	}
	if strings.Join(listing.Files, ",") != "clip1.mp4" || strings.Join(listing.Directories, ",") != "dir_a" {
		t.Fatalf("listing = files %v dirs %v", listing.Files, listing.Directories)
	}
}

// A single-file source is still detected before the listing starts: the
// fsinfo probe does not depend on the first-entry bound.
func TestListTopLevelForScanStillDetectsSingleFile(t *testing.T) {
	executor := newListTopLevelExecutor(t, writeHangingLSF(t), &fakeRclone{
		fsInfoErr: &rcloneclient.HTTPError{
			Path: "operations/fsinfo", StatusCode: 500, Body: `{"error":"is a file not a directory"}`,
		},
	})

	_, err := executor.listTopLevel(context.Background(), "test-vepfs:/videos/a.mp4", "", 200*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "is a file not a directory") {
		t.Fatalf("err = %v, want the single-file signal", err)
	}
}
