package agent

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/logging/loggingtest"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestStatLocalPath pins the three-valued contract and the symlink semantics.
//
// rclone's local backend stats the link itself, so switching the Server to a
// POSIX stat must not turn an existing entry into "does not exist". The one
// intentional difference is is_dir: a link to a directory reports a directory,
// because that is what the user selected.
func TestStatLocalPath(t *testing.T) {
	root := t.TempDir()
	mustWrite := func(name, content string) string {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}

	file := mustWrite("file.txt", "payload\n")
	dir := filepath.Join(root, "dir")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	mustWrite("dir/nested.txt", "nested\n")

	linkToFile := filepath.Join(root, "link-to-file")
	if err := os.Symlink(file, linkToFile); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	linkToDir := filepath.Join(root, "link-to-dir")
	if err := os.Symlink(dir, linkToDir); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	dangling := filepath.Join(root, "dangling")
	if err := os.Symlink(filepath.Join(root, "does-not-exist"), dangling); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	cases := []struct {
		name  string
		path  string
		state agentv1.StatPathState
		isDir bool
	}{
		{name: "regular file", path: file, state: agentv1.StatPathState_STAT_PATH_STATE_PRESENT},
		{name: "regular directory", path: dir, state: agentv1.StatPathState_STAT_PATH_STATE_PRESENT, isDir: true},
		{name: "missing path", path: filepath.Join(root, "nope"), state: agentv1.StatPathState_STAT_PATH_STATE_ABSENT},
		{name: "missing directory", path: filepath.Join(root, "no-dir", "nope"), state: agentv1.StatPathState_STAT_PATH_STATE_ABSENT},
		{name: "symlink to file", path: linkToFile, state: agentv1.StatPathState_STAT_PATH_STATE_PRESENT},
		// The one behavioural change from rclone: a link to a directory is a
		// directory, so the picker treats it as one.
		{name: "symlink to directory", path: linkToDir, state: agentv1.StatPathState_STAT_PATH_STATE_PRESENT, isDir: true},
		// A dangling link exists as an entry, exactly as rclone reports it.
		{name: "dangling symlink", path: dangling, state: agentv1.StatPathState_STAT_PATH_STATE_PRESENT},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result, err := statLocalPath(tc.path)
			if err != nil {
				// Existence must never travel through the error return: callers
				// would have to parse a string to tell absent from failed.
				t.Fatalf("statLocalPath(%q) returned an error: %v", tc.path, err)
			}
			if result.GetState() != tc.state {
				t.Fatalf("state = %v, want %v", result.GetState(), tc.state)
			}
			if result.GetIsDir() != tc.isDir {
				t.Fatalf("is_dir = %v, want %v", result.GetIsDir(), tc.isDir)
			}
		})
	}
}

// TestStatLocalPathTrailingSlashOnFileIsUnknown pins the POSIX contract the
// API relies on: "file.txt/" is ENOTDIR, not "file exists". The API therefore
// has to trim a remote's trailing slash before probing a local file; keeping
// the slash as-is turns an existing file into an inconclusive 502.
func TestStatLocalPathTrailingSlashOnFileIsUnknown(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file.txt")
	if err := os.WriteFile(file, []byte("payload\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plain, err := statLocalPath(file)
	if err != nil {
		t.Fatalf("statLocalPath(%q): %v", file, err)
	}
	if plain.GetState() != agentv1.StatPathState_STAT_PATH_STATE_PRESENT || plain.GetIsDir() {
		t.Fatalf("plain file result = %#v, want PRESENT file", plain)
	}
	for _, path := range []string{file + "/", filepath.Dir(file) + "/"} {
		result, err := statLocalPath(path)
		if err != nil {
			t.Fatalf("statLocalPath(%q) returned an error: %v", path, err)
		}
		want := agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN
		if path == filepath.Dir(file)+"/" {
			want = agentv1.StatPathState_STAT_PATH_STATE_PRESENT
		}
		if result.GetState() != want {
			t.Errorf("statLocalPath(%q) state = %v, want %v (error=%q)", path, result.GetState(), want, result.GetError())
		}
	}
	if result, _ := statLocalPath(file + "/"); result.GetError() == "" {
		t.Error("a file with a trailing slash must explain why it is UNKNOWN")
	}
}

// TestStatLocalPathRejectsRelativePath guards against resolving a relative path
// against the Agent's working directory, which has nothing to do with the remote
// the user selected.
func TestStatLocalPathRejectsRelativePath(t *testing.T) {
	for _, path := range []string{"", ".", "relative/path", "./relative"} {
		result, err := statLocalPath(path)
		if err != nil {
			t.Fatalf("statLocalPath(%q) returned an error: %v", path, err)
		}
		if result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN {
			t.Fatalf("statLocalPath(%q) state = %v, want UNKNOWN", path, result.GetState())
		}
		if result.GetError() == "" {
			t.Fatalf("statLocalPath(%q) must explain why it is unknown", path)
		}
	}
}

// TestStatLocalPathPermissionIsUnknown is the defect this change fixes: a
// permission error used to reach the API as exists=false, telling the user the
// path is gone. It must be UNKNOWN so the picker renders "unknown".
//
// The test is skipped when the process can read the directory anyway (running as
// root, or on a filesystem that ignores mode bits), because then the probe
// legitimately succeeds.
func TestStatLocalPathPermissionIsUnknown(t *testing.T) {
	root := t.TempDir()
	locked := filepath.Join(root, "locked")
	if err := os.MkdirAll(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(locked, "secret.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Skipf("chmod unsupported: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })

	target := filepath.Join(locked, "secret.txt")
	if _, err := os.Lstat(target); err == nil {
		t.Skip("directory is still readable (running as root?); cannot exercise EACCES")
	}
	result, err := statLocalPath(target)
	if err != nil {
		t.Fatalf("statLocalPath returned an error: %v", err)
	}
	if result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN {
		t.Fatalf("state = %v, want UNKNOWN: a permission error must not read as absent", result.GetState())
	}
}

func TestExecutorStatQueryLocalPath(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "file.txt")
	if err := os.WriteFile(file, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	executor := &Executor{}
	result, err := executor.StatQuery(context.Background(), &agentv1.StatQuery{QueryId: "q1", LocalPath: file})
	if err != nil {
		t.Fatalf("StatQuery: %v", err)
	}
	if result.GetQueryId() != "q1" || result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_PRESENT || result.GetIsDir() {
		t.Fatalf("result = %#v", result)
	}
	relative, err := executor.StatQuery(context.Background(), &agentv1.StatQuery{QueryId: "q2", LocalPath: "relative/path"})
	if err != nil {
		t.Fatalf("StatQuery(relative): %v", err)
	}
	if relative.GetState() != agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN || relative.GetError() == "" {
		t.Fatalf("relative result = %#v, want UNKNOWN with a reason", relative)
	}
	if _, err := executor.StatQuery(context.Background(), &agentv1.StatQuery{QueryId: "q3"}); err == nil {
		t.Fatal("StatQuery with no path or fs should fail")
	}
}

func TestExecutorStatQueryRclone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := openExecutorState(t)
	rclone := &statRclone{fakeRclone: &fakeRclone{}, item: &rcloneclient.ListItem{Name: "a.txt", IsDir: false}}
	executor, err := NewExecutor(ctx, state, rclone, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := executor.StatQuery(ctx, &agentv1.StatQuery{QueryId: "q1", Fs: "remote:bucket", Remote: "a.txt"})
	if err != nil {
		t.Fatalf("StatQuery(rclone): %v", err)
	}
	if result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_PRESENT || result.GetIsDir() {
		t.Fatalf("result = %#v", result)
	}

	var calls int
	missing := &statRcloneMissing{fakeRclone: &fakeRclone{}, calls: &calls}
	missingExecutor, err := NewExecutor(ctx, openExecutorState(t), missing, ExecutorConfig{WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1"})
	if err != nil {
		t.Fatal(err)
	}
	result, err = missingExecutor.StatQuery(ctx, &agentv1.StatQuery{QueryId: "q2", Fs: "remote:bucket", Remote: "nope"})
	if err != nil {
		t.Fatalf("StatQuery(missing): %v", err)
	}
	if result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_ABSENT || calls != 1 {
		t.Fatalf("result = %#v calls=%d", result, calls)
	}
}

func TestStatQueryResultFromErrorKeepsHTTPStatus(t *testing.T) {
	result := statQueryResultFromError("q1", &rclonemodel.HTTPError{
		Path:       "operations/stat",
		StatusCode: 404,
		Body:       `{"error":"directory not found"}`,
	})
	if result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN {
		t.Fatalf("state = %v, want UNKNOWN", result.GetState())
	}
	if result.GetHttpStatus() != 404 {
		t.Fatalf("http_status = %d, want 404", result.GetHttpStatus())
	}
	if result.GetError() == "" {
		t.Fatal("error text must be preserved")
	}
}

func TestHandleStatQueryHonorsCommandDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor, err := NewExecutor(ctx, openExecutorState(t), &deadlineAwareRclone{fakeRclone: &fakeRclone{}}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	client := &Client{
		cfg:      ClientConfig{WorkerID: "worker-1", AgentEpoch: "agent-1"},
		executor: executor,
	}
	outbound := make(chan *agentv1.Envelope, 1)
	start := time.Now()
	client.handleStatQuery(context.Background(), outbound, &agentv1.StatQuery{QueryId: "q1", Fs: "remote:bucket", Remote: "x"},
		timestamppb.New(start.Add(-time.Second)))
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("expired query took %v; it ignored the command deadline", elapsed)
	}
	select {
	case envelope := <-outbound:
		t.Fatalf("expired query must let the Server time out instead of answering: %#v", envelope)
	default:
	}
}

func TestHandleStatQueryWithoutExecutorReturnsUnknown(t *testing.T) {
	client := &Client{}
	outbound := make(chan *agentv1.Envelope, 1)
	client.handleStatQuery(context.Background(), outbound, &agentv1.StatQuery{QueryId: "q-nil", LocalPath: "/tmp/x"}, nil)
	select {
	case envelope := <-outbound:
		result := envelope.GetStatQueryResult()
		if result == nil || result.GetQueryId() != "q-nil" || result.GetState() != agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN || result.GetError() == "" {
			t.Fatalf("result = %#v, want UNKNOWN with an explanation", result)
		}
	default:
		t.Fatal("nil executor must answer UNKNOWN instead of crashing")
	}
}

func TestHandleStatQueryLogsDebugConcurrency(t *testing.T) {
	logger, observed := loggingtest.New(t)
	path := filepath.Join(t.TempDir(), "file.txt")
	if err := os.WriteFile(path, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor, err := NewExecutor(ctx, openExecutorState(t), &fakeRclone{}, ExecutorConfig{
		WorkerID: "worker-1", AgentEpoch: "agent-1", RcloneInstanceID: "rclone-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	client := &Client{
		cfg:      ClientConfig{WorkerID: "worker-1", AgentEpoch: "agent-1"},
		lg:       logger,
		executor: executor,
	}
	outbound := make(chan *agentv1.Envelope, 1)
	client.handleStatQuery(context.Background(), outbound, &agentv1.StatQuery{QueryId: "q-log", LocalPath: path}, nil)
	select {
	case <-outbound:
	case <-time.After(time.Second):
		t.Fatal("stat query result was not sent")
	}

	started := observed.FilterMessage("agent stat query started").All()
	if len(started) != 1 {
		t.Fatalf("stat query start logs = %d, want 1", len(started))
	}
	startFields := started[0].ContextMap()
	if startFields["query_id"] != "q-log" || startFields["route"] != "local" ||
		startFields["local_path"] != path || startFields["in_flight"] != int64(1) {
		t.Fatalf("start log fields = %#v", startFields)
	}
	finished := observed.FilterMessage("agent stat query finished").All()
	if len(finished) != 1 {
		t.Fatalf("stat query finish logs = %d, want 1", len(finished))
	}
	finishFields := finished[0].ContextMap()
	if finishFields["query_id"] != "q-log" || finishFields["state"] != agentv1.StatPathState_STAT_PATH_STATE_PRESENT.String() ||
		finishFields["elapsed_ms"] == nil {
		t.Fatalf("finish log fields = %#v", finishFields)
	}
}

// deadlineAwareRclone blocks until the executor's context is done, so a test
// can prove that the query deadline reaches the rclone call instead of only
// bounding the wrapper goroutine.
type deadlineAwareRclone struct {
	*fakeRclone
}

func (f *deadlineAwareRclone) Stat(ctx context.Context, _, _ string) (*rcloneclient.ListItem, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// statRcloneMissing records one rclone Stat call and reports a missing path.
type statRcloneMissing struct {
	*fakeRclone
	calls *int
}

func (f *statRcloneMissing) Stat(context.Context, string, string) (*rcloneclient.ListItem, error) {
	(*f.calls)++
	return nil, nil
}
